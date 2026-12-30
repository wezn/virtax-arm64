import { afterEach, beforeEach, expect, test } from "bun:test";
import { connect, GiB, VirtaxError, type Client, type OciMachine } from "virtax";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { Type } from "../src/internal/codec.js";
import { known } from "../src/internal/failures.js";
import { protos, Wire } from "../src/internal/wire.js";
import { control, givenOrder, type Control } from "../src/testing/control.js";

let cluster: Control;
let client: Client;

beforeEach(async () => {
  cluster = await control();
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
});

afterEach(async () => {
  await client.close();
  await cluster.close();
});

async function aMachine(): Promise<OciMachine> {
  const network = await client.network.create({});
  return client.machine.create({ cpus: 1, memory: GiB(1), from: await client.image.oci("docker.io/library/alpine:3"), devices: [client.machine.device.net({ network })] });
}

async function failure(promise: Promise<unknown>): Promise<unknown> {
  const caught = await promise.then(
    () => undefined,
    (error: unknown) => error,
  );
  expect(caught).toBeInstanceOf(VirtaxError);
  return (caught as VirtaxError).failure;
}

test("a host that passes TLS through and is given a certificate is refused for that first, before its name and its machine", async () => {
  const machine = await aMachine();
  await client.host.create({ hostname: "taken.example.com", to: { machine, port: 80 } });
  const certificate = await client.certificate.issue({ hostnames: ["taken.example.com"], issuer: "internal" });
  expect(await failure(client.host.create({ hostname: "taken.example.com", mode: "pass", certificate, to: { machine: "mch_none", port: 80 } }))).toMatchObject({
    class: "invalid",
    code: "unneeded-certificate",
    message: "a host that passes TLS through has no certificate",
  });
});

test("a host's issuer is looked up before its name is checked, as control chooses it before it proposes the host", async () => {
  const machine = await aMachine();
  await client.host.create({ hostname: "taken.example.com", to: { machine, port: 80 } });
  expect(await failure(client.host.create({ hostname: "taken.example.com", certificate: { issuer: "nobody" }, to: { machine, port: 80 } }))).toMatchObject({
    class: "missing",
    code: "no-such-issuer",
    issuer: "nobody",
  });
});

test("gateways are listed by range and by the machine they point at", async () => {
  const one = await aMachine();
  const other = await aMachine();
  const first = await client.gateway.create({ range: "public", to: one });
  const second = await client.gateway.create({ range: "public", to: other });
  const ids = (gateways: { id: string }[]) => gateways.map((gateway) => gateway.id).sort();
  expect(ids(await client.gateway.list({ range: "public" }))).toEqual(ids([first, second]));
  expect(await client.gateway.list({ range: "web" })).toEqual([]);
  expect(ids(await client.gateway.list({ machine: one }))).toEqual([first.id]);
  expect(await client.gateway.list({ range: "web", machine: one })).toEqual([]);
});

test("a public port says when it was made", async () => {
  const before = Date.now() - 1000;
  const port = await client.port.allocate({ range: "public", protocol: "tcp" });
  expect(port.made).toBeInstanceOf(Date);
  expect(port.made.getTime()).toBeGreaterThanOrEqual(before);
  expect((await client.port.get(port)).made).toEqual(port.made);
});

test("a port of nothing asked of a range is not given", async () => {
  expect(await failure(client.port.allocate({ range: "public", protocol: "tcp", port: 0 }))).toMatchObject({ class: "invalid", code: "not-given", field: "port.port", message: "the request leaves out port.port" });
  expect(await failure(client.port.allocate({ range: "public", protocol: "tcp", port: { from: 0, to: 80 } }))).toMatchObject({ code: "not-given", field: "port.ports.from" });
  expect(await failure(client.gateway.create({ range: "public", port: 0 }))).toMatchObject({ code: "not-given", field: "port.port" });
});

test("a port outside the spans the range gives out is not given out, and a span is cut to them", async () => {
  expect(await failure(client.port.allocate({ range: "public", protocol: "tcp", port: 50000 }))).toMatchObject({ class: "invalid", code: "port-not-given", range: "public", port: 50000 });
  expect(await failure(client.gateway.create({ range: "public", port: 80 }))).toMatchObject({ code: "port-not-given", range: "public", port: 80 });
  expect(await failure(client.port.allocate({ range: "public", protocol: "tcp", port: { from: 45000, to: 50000 } }))).toMatchObject({ class: "exhausted", code: "no-free-port" });
  expect((await client.port.allocate({ range: "public", protocol: "tcp", port: { from: 39990, to: 61010 } })).port).toBe(39990);
  expect((await client.port.allocate({ range: "public", protocol: "udp", port: 61000 })).port).toBe(61000);
});

test("Port.Allocate looks at the range, then the target, then what the range is for, then the port, then the address", async () => {
  expect(await failure(client.port.allocate({ range: "nowhere", protocol: "tcp", to: { machine: "mch_none", net: "main", port: 80 } }))).toMatchObject({ class: "missing", code: "no-such-range" });
  expect(await failure(client.port.allocate({ range: "web", protocol: "tcp", to: { machine: "mch_none", net: "main", port: 80 } }))).toMatchObject({ class: "missing", code: "no-such-machine" });
  expect(await failure(client.port.allocate({ range: "web", protocol: "tcp", port: 50000, address: "192.0.2.1" }))).toMatchObject({ class: "invalid", code: "not-for-ports", range: "web" });
  expect(await failure(client.port.allocate({ range: "public", protocol: "tcp", port: 50000, address: "192.0.2.1" }))).toMatchObject({ code: "port-not-given" });
  expect(await failure(client.port.allocate({ range: "public", protocol: "tcp", port: 2222, address: "192.0.2.1" }))).toMatchObject({ class: "invalid", code: "not-in-range", address: "192.0.2.1" });
});

const KEY = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJdBL44CUm9300laeu1jmBa6W4p7RkF0Uh43utAqf6Hk";

type LeftOut = [field: string, call: () => Promise<unknown>];

function leftOut(client: Client): Record<string, LeftOut[]> {
  const nothing = "" as never;
  const port = (to: number) => ({ machine: "mch_none" as const, net: "main", port: to });
  return {
    "Port.Allocate": [
      ["range", () => client.port.allocate({ range: "", protocol: "tcp", address: "192.0.2.1", port: 70000, to: port(80) })],
      ["address", () => client.port.allocate({ range: "nowhere", protocol: "tcp", address: "", port: 70000, to: port(80) })],
      ["port.port", () => client.port.allocate({ range: "nowhere", protocol: "tcp", address: "192.0.2.1", port: 0, to: port(80) })],
      ["port.ports.from", () => client.port.allocate({ range: "nowhere", protocol: "tcp", address: "192.0.2.1", port: { from: 0, to: 80 }, to: port(80) })],
      ["port.ports.to", () => client.port.allocate({ range: "nowhere", protocol: "tcp", address: "192.0.2.1", port: { from: 80, to: 0 }, to: port(80) })],
      ["to.machine", () => client.port.allocate({ range: "nowhere", protocol: "tcp", address: "192.0.2.1", port: 2222, to: { ...port(80), machine: nothing } })],
      ["to.net", () => client.port.allocate({ range: "nowhere", protocol: "tcp", address: "192.0.2.1", port: 2222, to: { ...port(80), net: "" } })],
      ["to.port", () => client.port.allocate({ range: "nowhere", protocol: "tcp", address: "192.0.2.1", port: 2222, to: port(0) })],
    ],
    "Port.Point": [
      ["port", () => client.port.point(nothing, port(80))],
      ["to.machine", () => client.port.point("prt_none", { ...port(80), machine: nothing })],
      ["to.net", () => client.port.point("prt_none", { ...port(80), net: "" })],
      ["to.port", () => client.port.point("prt_none", port(0))],
    ],
    "Gateway.Create": [
      ["range", () => client.gateway.create({ range: "", address: "192.0.2.1", port: 2222, to: "mch_none", keys: [{ key: "not a key", users: ["root"] }] })],
      ["address", () => client.gateway.create({ range: "nowhere", address: "", port: 2222, to: "mch_none", keys: [{ key: "not a key", users: ["root"] }] })],
      ["port.port", () => client.gateway.create({ range: "nowhere", address: "192.0.2.1", port: 0, to: "mch_none", keys: [{ key: "not a key", users: ["root"] }] })],
      ["port.ports.from", () => client.gateway.create({ range: "nowhere", address: "192.0.2.1", port: { from: 0, to: 80 }, to: "mch_none" })],
      ["port.ports.to", () => client.gateway.create({ range: "nowhere", address: "192.0.2.1", port: { from: 80, to: 0 }, to: "mch_none" })],
      ["to", () => client.gateway.create({ range: "nowhere", address: "192.0.2.1", port: 2222, to: nothing, keys: [{ key: "not a key", users: ["root"] }] })],
      ["keys[0].key", () => client.gateway.create({ range: "nowhere", to: "mch_none", keys: [{ key: "", users: ["root"] }] })],
      ["keys[1].users[1]", () => client.gateway.create({ range: "nowhere", to: "mch_none", keys: [{ key: KEY }, { key: "not a key", users: ["root", ""] }] })],
    ],
    "Gateway.List": [
      ["range", () => client.gateway.list({ range: "", machine: "mch_none" })],
      ["machine", () => client.gateway.list({ range: "nowhere", machine: nothing })],
    ],
    "Host.Create": [
      ["hostname", () => client.host.create({ hostname: "", mode: "pass", certificate: { issuer: "nobody" }, to: { machine: "mch_none", port: 80 } })],
      ["to.machine", () => client.host.create({ hostname: "x.example.com", mode: "pass", certificate: { issuer: "nobody" }, to: { machine: nothing, port: 80 } })],
      ["to.port", () => client.host.create({ hostname: "x.example.com", mode: "pass", certificate: { issuer: "nobody" }, to: { machine: "mch_none", port: 0 } })],
      ["certificate.certificate", () => client.host.create({ hostname: "x.example.com", mode: "pass", certificate: nothing, to: { machine: "mch_none", port: 80 } })],
      ["certificate.issuer", () => client.host.create({ hostname: "x.example.com", mode: "pass", certificate: { issuer: "" }, to: { machine: "mch_none", port: 80 } })],
    ],
    "Host.Point": [
      ["host", () => client.host.point(nothing, { machine: "mch_none", port: 80 })],
      ["to.machine", () => client.host.point("hst_none", { machine: nothing, port: 80 })],
      ["to.port", () => client.host.point("hst_none", { machine: "mch_none", port: 0 })],
    ],
  };
}

const notReachable: Record<string, string[]> = {
  "Port.Allocate": ["port.port_or_range"],
  "Gateway.Create": ["port.port_or_range"],
  "Host.Create": ["certificate.choice"],
};

const givenSource = readFileSync(join(import.meta.dir, "../../../control/bin/src/given.rs"), "utf8");
const operationOf = (module: string, request: string) => `${module.split("_").map((part) => part[0]!.toUpperCase() + part.slice(1)).join("")}.${request}`;

/** Every request given.rs checks, by the operation that takes it: an impl of its own, or one of the ids! or fs_paths! lines. */
const requests: Record<string, { impl: string } | { fields: string[] }> = Object.fromEntries([
  ...[...givenSource.matchAll(/impl Given for (\w+)::(\w+)Request \{/g)].map((found) => [operationOf(found[1]!, found[2]!), { impl: `impl Given for ${found[1]}::${found[2]}Request {` }]),
  ...[...givenSource.slice(givenSource.indexOf("ids! {")).split("\n}")[0]!.matchAll(/(\w+)::(\w+)Request => ([\w.]+);/g)].map((found) => [operationOf(found[1]!, found[2]!), { fields: [found[3]!] }]),
  ...[...givenSource.slice(givenSource.indexOf("fs_paths!(")).split(");")[0]!.matchAll(/(\w+)::(\w+)Request/g)].map((found) => [operationOf(found[1]!, found[2]!), { fields: ["machine", "path", "user"] }]),
]);

/** What the fake serves and does not yet check field by field as control does: each is named here, so that a request given.rs starts to check is never left unseen. */
const notModelled = new Set([
  "Machine.Create", "Machine.List", "Machine.Move", "Machine.Resize", "Machine.Plug", "Machine.Unplug", "Machine.Egress",
  "Inside.Environment", "Inside.Services", "Fs.Rename", "Host.List", "Host.Certify", "Port.List", "Zone.Unset",
  "Certificate.Given", "Certificate.Issue", "Certificate.List", "Network.Create", "Point.List", "Disk.Create", "Disk.FromImage", "Disk.Grow",
  "Secret.CreateStore", "Secret.Set", "Secret.SetAll", "Secret.Remove", "Secret.Get", "Cluster.Join", "Cluster.Events",
]);

const served = new Set([...readFileSync(join(import.meta.dir, "../src/testing/control.ts"), "utf8").matchAll(/^    "([A-Z]\w+\.[A-Z]\w+)": /gm)].map((found) => found[1]!));

const leaves: Record<string, string> = { filled: "", some_filled: "", more_than_nothing: "", bytes_filled: "", given: "", not_given: "", each_filled: "[]" };
const plumbing = new Set(["of", "Ok", "Some", "Err"]);

/** The fields given.rs checks for each request, in the order it checks them, following every helper it calls; a call it cannot follow fails by name. */
function namedByControl(): Record<string, string[]> {
  const source = readFileSync(join(import.meta.dir, "../../../control/bin/src/given.rs"), "utf8");
  const block = (head: string) => {
    const start = source.indexOf(head);
    if (start < 0) throw new Error(`given.rs has no ${head}`);
    let depth = 0;
    for (let at = source.indexOf("{", start); at < source.length; at++) {
      if (source[at] === "{") depth++;
      if (source[at] === "}" && --depth === 0) return source.slice(source.indexOf("{", start) + 1, at);
    }
    throw new Error(`${head} does not end`);
  };
  const argumentsOf = (text: string, open: number) => {
    let depth = 0;
    for (let at = open; at < text.length; at++) {
      if (text[at] === "(") depth++;
      if (text[at] === ")" && --depth === 0) return text.slice(open + 1, at);
    }
    throw new Error(`a call in given.rs does not end: ${text.slice(open, open + 40)}`);
  };
  const walked = new Map<string, string[]>();
  const fieldsOf = (body: string, base: string, where: string): string[] => {
    const lists = new Map([...body.matchAll(/let (\w+) = of\("([a-z_]+)"\)\.at\(\w+\);/g)].map((found) => [found[1]!, `${found[2]}[]`]));
    const pathIn = (args: string): string => {
      const chain = (rest: string) => [...rest.matchAll(/\.then\("([a-z_]+)"\)/g)].map((one) => one[1]).join(".");
      const named = /&of\("([a-z_]+)"\)((?:\.then\("[a-z_]+"\))*)/.exec(args);
      if (named) return [named[1], chain(named[2]!)].filter(Boolean).join(".");
      const listed = /&(\w+)((?:\.then\("[a-z_]+"\))+)/.exec(args);
      if (listed && lists.has(listed[1]!)) return `${lists.get(listed[1]!)}.${chain(listed[2]!)}`;
      const field = /&field((?:\.then\("[a-z_]+"\))*)/.exec(args);
      if (field && base !== "") return [base, chain(field[1]!)].filter(Boolean).join(".");
      throw new Error(`given.rs: cannot tell which field ${where} names in (${args})`);
    };
    const fields: string[] = [];
    for (const call of body.matchAll(/(?<![\w.:]|fn )([a-z_][a-z0-9_]*)\(/g)) {
      const name = call[1]!;
      if (plumbing.has(name)) continue;
      const args = argumentsOf(body, call.index! + name.length);
      if (name in leaves) fields.push(`${pathIn(args)}${leaves[name]}`);
      else if (walked.has(name) || source.includes(`fn ${name}(`)) {
        if (!["target", "host_target", "port_or_range", "certificate_choice"].includes(name)) throw new Error(`given.rs: ${where} calls ${name}, which this test does not walk`);
        if (!walked.has(name)) walked.set(name, fieldsOf(block(`fn ${name}(`), "\u0000", name));
        const prefix = pathIn(args);
        fields.push(...walked.get(name)!.map((inner) => inner.replace("\u0000", prefix)));
      } else throw new Error(`given.rs: ${where} calls ${name}, which this test does not know`);
    }
    return fields;
  };
  return Object.fromEntries(
    Object.entries(requests)
      .filter(([method]) => givenOrder[method] !== undefined)
      .map(([method, request]) => [method, "fields" in request ? request.fields : fieldsOf(block(request.impl), "", request.impl)]),
  );
}

test("the fake's table of what each request must give is given.rs's, in given.rs's order, for every request given.rs checks that the fake serves", () => {
  const control = namedByControl();
  for (const method of Object.keys(givenOrder)) expect([method, givenOrder[method]]).toEqual([method, control[method]]);
  const unseen = Object.keys(requests).filter((method) => served.has(method) && givenOrder[method] === undefined && !notModelled.has(method));
  expect(unseen).toEqual([]);
  expect([...notModelled].filter((method) => givenOrder[method] !== undefined || !served.has(method) || requests[method] === undefined)).toEqual([]);
});

test("the fake names what a request leaves out field by field in control's order, before anything is looked up, and every field it checks is walked", async () => {
  const walked = leftOut(client);
  for (const [method, cases] of Object.entries(walked)) {
    const fields = cases.map(([field]) => field.replace(/\[\d+\]/g, "[]"));
    expect([method, fields]).toEqual([method, givenOrder[method]!.filter((field) => !(notReachable[method] ?? []).includes(field))]);
    for (const [field, call] of cases) {
      expect(await failure(call())).toEqual({ class: "invalid", code: "not-given", field, message: `the request leaves out ${field}` });
    }
  }
});

const bases: Record<string, Record<string, unknown>> = {
  "Host.Create": { hostname: "a.example.com", to: { machine: "mch_none", port: 80 }, certificate: { issuer: "nobody" } },
  "Host.Point": { host: "hst_none", to: { machine: "mch_none", port: 80 } },
  "Port.Allocate": { range: "nowhere", protocol: "PROTOCOL_TCP", address: "192.0.2.1", port: { ports: { from: 80, to: 90 } }, to: { machine: "mch_none", net: "main", port: 80 } },
  "Port.Point": { port: "prt_none", to: { machine: "mch_none", net: "main", port: 80 } },
  "Gateway.Create": { range: "nowhere", address: "192.0.2.1", port: { port: 2222 }, to: "mch_none", keys: [{ key: "k", users: ["root"] }] },
  "Gateway.List": { range: "r", machine: "m" },
  "Gateway.Authorize": { gateway: "gtw_none", key: "k", users: ["root"] },
  "Zone.Set": { zone: "zon_none", name: "www", kind: "RECORD_KIND_A", values: ["192.0.2.1"], ttl: 300 },
};

function typeOf(method: string): Type {
  const [service, name] = method.split(".") as [string, string];
  const snake = service.replace(/([a-z])([A-Z])/g, "$1_$2").toLowerCase();
  return protos().root.lookupService(`virtax.control.${snake}.${service}`).methods[name]!.resolvedRequestType!;
}

function chooseIn(type: Type, message: Record<string, unknown>, member: string): void {
  const choice = type.fields[member]?.partOf;
  if (choice && !choice.name.startsWith("_")) for (const other of choice.oneof) if (other !== member) delete message[other];
}

/** The request with one field left out: a string empty, a number nothing, a choice made of neither, the first of a list. */
function leaveOut(type: Type, message: Record<string, unknown>, path: string[]): void {
  const [head, ...rest] = path as [string, ...string[]];
  const name = head.replace("[]", "");
  const choice = type.oneofs?.[name];
  if (choice && !name.startsWith("_")) {
    for (const member of choice.oneof) delete message[member];
    return;
  }
  const field = type.fields[name]!;
  chooseIn(type, message, name);
  if (rest.length === 0 && !head.endsWith("[]")) {
    message[name] = field.repeated ? [] : field.type === "string" ? "" : 0;
    return;
  }
  if (head.endsWith("[]")) {
    const list = message[name] as unknown[];
    if (rest.length === 0) list[0] = field.type === "string" ? "" : 0;
    else leaveOut(field.resolvedType as Type, list[0] as Record<string, unknown>, rest);
    return;
  }
  const inner = (message[name] ??= {}) as Record<string, unknown>;
  const innerType = field.resolvedType as Type;
  const next = rest[0]!.replace("[]", "");
  if (innerType.fields[next]?.partOf && innerType.fields[next]!.type !== "string" && rest.length > 1) inner[next] ??= { from: 80, to: 90 };
  leaveOut(innerType, inner, rest);
}

/** A request with every field the table names given: a string, bytes, a number, the first member of a choice. */
function filledFor(type: Type, order: readonly string[]): Record<string, unknown> {
  const request: Record<string, unknown> = {};
  const fill = (at: Type, message: Record<string, unknown>, path: string[]) => {
    const [head, ...rest] = path as [string, ...string[]];
    const name = head.replace("[]", "");
    const choice = at.oneofs?.[name];
    if (choice && !name.startsWith("_")) {
      if (!choice.oneof.some((member) => message[member] !== undefined)) fill(at, message, [choice.oneof[0]!]);
      return;
    }
    const field = at.fields[name]!;
    const value = (inner: Type | null) => {
      if (inner) {
        const made: Record<string, unknown> = {};
        if (rest.length > 0) fill(inner, made, rest);
        return made;
      }
      return field.type === "string" ? "x" : field.type === "bytes" ? new Uint8Array([47]) : 1;
    };
    const inner = field.resolvedType instanceof Type ? field.resolvedType : null;
    if (head.endsWith("[]")) message[name] ??= [value(inner)];
    else if (inner && message[name] !== undefined && rest.length > 0) fill(inner, message[name] as Record<string, unknown>, rest);
    else message[name] ??= value(inner);
  };
  for (const path of order) fill(type, request, path.split("."));
  return request;
}

function sameChoice(type: Type, one: string, other: string): boolean {
  const parts = (path: string) => path.split(".").map((part) => part.replace("[]", ""));
  const [a, b] = [parts(one), parts(other)];
  let at = type;
  for (let depth = 0; depth < Math.min(a.length, b.length); depth++) {
    const [x, y] = [at.fields[a[depth]!], at.fields[b[depth]!]];
    if (a[depth] !== b[depth]) return x?.partOf !== undefined && x?.partOf !== null && x.partOf === y?.partOf && !x.partOf.name.startsWith("_");
    if (!(x?.resolvedType instanceof Type)) return false;
    at = x.resolvedType;
  }
  return false;
}

test("with two fields that sit side by side in the fake's table both left out, the fake names the first, for every operation", async () => {
  const wire = new Wire("api.virtax.example", "key-1");
  await wire.open();
  try {
    for (const [method, order] of Object.entries(givenOrder)) {
      const type = typeOf(method);
      for (let at = 0; at + 1 < order.length; at++) {
        const [first, second] = [order[at]!, order[at + 1]!];
        if (sameChoice(type, first, second)) continue;
        const request = structuredClone(bases[method] ?? filledFor(type, order));
        leaveOut(type, request, second.split("."));
        leaveOut(type, request, first.split("."));
        const [service, name] = method.split(".") as [string, string];
        const streams = protos().root.lookupService(`virtax.control.${service.replace(/([a-z])([A-Z])/g, "$1_$2").toLowerCase()}.${service}`).methods[name]!.responseStream;
        const answer = await (streams
          ? (async () => {
              for await (const _ of wire.stream(service, name, request)) break;
            })()
          : wire.unary(service, name, request)
        ).then(
          () => undefined,
          (caught: unknown) => (caught as VirtaxError).failure,
        );
        const named = first.replace(/\[\]/g, "[0]");
        expect([method, first, second, answer]).toMatchObject([method, first, second, { code: "not-given", field: named }]);
      }
    }
  } finally {
    wire.close();
  }
});

test("a from that is no address block is refused at the door as NotABlock, naming the first, before anything is looked up, by every operation that takes blocks", async () => {
  const from = ["198.51.100.7", "203.0.113.0/28", "203.0.113.0/33", "x"];
  const notABlock = { class: "invalid", code: "not-a-block", block: "203.0.113.0/33", message: "this is not a block of addresses" };
  expect(await failure(client.port.allocate({ range: "nowhere", protocol: "tcp", from }))).toEqual(notABlock);
  expect(await failure(client.port.allow("prt_none", from))).toEqual(notABlock);
  expect(await failure(client.gateway.create({ range: "nowhere", to: "mch_none", from }))).toEqual(notABlock);
  expect(await failure(client.gateway.allow("gtw_none", from))).toEqual(notABlock);
  expect(await failure(client.host.create({ hostname: "a.example.com", to: { machine: "mch_none", port: 80 }, certificate: "crt_none", from }))).toEqual(notABlock);
  expect(await failure(client.host.allow("hst_none", from))).toEqual(notABlock);
  expect(await failure(client.port.allow("prt_none", ["192.0.2.0/24", "192.0.2.7/24"]))).toMatchObject({ code: "no-such-port" });
  expect((await client.port.allocate({ range: "public", protocol: "tcp", from: ["192.0.2.0/24", "2001:db8::/32", "192.0.2.7"] })).from).toEqual(["192.0.2.0/24", "2001:db8::/32", "192.0.2.7"]);
});

test("a key that is no key is refused after the range and before the machine is looked up", async () => {
  expect(await failure(client.gateway.create({ range: "public", to: "mch_none", keys: [{ key: "not a key" }] }))).toEqual({ class: "invalid", code: "not-a-key", message: "this is not a public key in OpenSSH's form" });
  expect(await failure(client.gateway.create({ range: "public", to: "mch_none", keys: [{ key: "ssh-ed25519 AAAA" }] }))).toMatchObject({ code: "not-a-key" });
  expect(await failure(client.gateway.create({ range: "nowhere", keys: [{ key: "not a key" }] }))).toMatchObject({ code: "no-such-range" });
  expect(await failure(client.gateway.create({ range: "public", to: "mch_none", keys: [{ key: KEY }] }))).toMatchObject({ code: "no-such-machine" });
});

test("a typed failure has exactly its fields, and every code the Failure type names is known as typed", async () => {
  expect(await failure(client.port.allocate({ range: "public", protocol: "tcp", port: 50000 }))).toEqual({ class: "invalid", code: "port-not-given", range: "public", port: 50000, message: "the range never gives out this port" });
  const named = new Set([...readFileSync(join(import.meta.dir, "../src/errors.ts"), "utf8").matchAll(/code: ((?:"[a-z0-9-]+"(?: \| )?)+)/g)].flatMap((match) => [...match[1]!.matchAll(/"([a-z0-9-]+)"/g)].map((code) => code[1]!)));
  const madeHere = ["disks-not-said"];
  expect([...known].sort()).toEqual([...named].filter((code) => !madeHere.includes(code)).sort());
});

test("pairs of refusals answer the check control makes first", async () => {
  const machine = await aMachine();
  const net = machine.devices.find((device) => device.kind === "net")!.name;
  await client.host.create({ hostname: "taken.example.com", to: { machine, port: 80 } });
  const other = await client.certificate.issue({ hostnames: ["other.example.com"], issuer: "internal" });
  await client.port.allocate({ range: "public", protocol: "tcp", address: "198.51.100.1", port: 2222 });
  const notAPort = (fields: Record<string, unknown>) => ({ code: "not-a-port", ...fields });
  const outOfRange = notAPort({ port: 70000 });
  const pairs: [string, () => Promise<unknown>, Record<string, unknown>][] = [
    ["name taken × missing machine", () => client.host.create({ hostname: "taken.example.com", to: { machine: "mch_none", port: 80 } }), { code: "host-name-taken" }],
    ["name taken × port 70000", () => client.host.create({ hostname: "taken.example.com", to: { machine, port: 70000 } }), outOfRange],
    ["name taken × missing certificate", () => client.host.create({ hostname: "taken.example.com", to: { machine, port: 80 }, certificate: "crt_none" }), { code: "host-name-taken" }],
    ["name taken × certificate not covering", () => client.host.create({ hostname: "taken.example.com", to: { machine, port: 80 }, certificate: other }), { code: "host-name-taken" }],
    ["missing machine × port 70000", () => client.host.create({ hostname: "a.example.com", to: { machine: "mch_none", port: 70000 } }), outOfRange],
    ["missing machine × missing certificate", () => client.host.create({ hostname: "a.example.com", to: { machine: "mch_none", port: 80 }, certificate: "crt_none" }), { code: "no-such-machine" }],
    ["host port 70000 × missing certificate", () => client.host.create({ hostname: "a.example.com", to: { machine, port: 70000 }, certificate: "crt_none" }), outOfRange],
    ["port 70000 × bad address", () => client.port.allocate({ range: "public", protocol: "tcp", port: 70000, address: "192.0.2.1" }), outOfRange],
    ["port 70000 × web range", () => client.port.allocate({ range: "web", protocol: "tcp", port: 70000 }), outOfRange],
    ["span ending before it begins", () => client.port.allocate({ range: "public", protocol: "tcp", port: { from: 3000, to: 2000 } }), notAPort({ ports: { from: 3000, to: 2000 } })],
    ["span ending above 65535", () => client.port.allocate({ range: "public", protocol: "tcp", port: { from: 65000, to: 65536 } }), notAPort({ ports: { from: 65000, to: 65536 } })],
    ["to.port 70000 × not-for-ports", () => client.port.allocate({ range: "web", protocol: "tcp", to: { machine, net, port: 70000 } }), outOfRange],
    ["to.port 70000 × port-not-given", () => client.port.allocate({ range: "public", protocol: "tcp", port: 50000, to: { machine, net, port: 70000 } }), outOfRange],
    ["one port taken", () => client.port.allocate({ range: "public", protocol: "tcp", address: "198.51.100.1", port: 2222 }), { class: "conflict", code: "port-taken", port: 2222, address: "198.51.100.1" }],
    ["a span all taken", () => client.port.allocate({ range: "public", protocol: "tcp", address: "198.51.100.1", port: { from: 2222, to: 2222 } }), { class: "exhausted", code: "no-free-port", address: "198.51.100.1" }],
  ];
  for (const [pair, call, answer] of pairs) {
    expect([pair, await failure(call())]).toMatchObject([pair, answer]);
  }
});

test("gateways are listed whole, and as none for a range or a machine that has none or does not exist", async () => {
  const one = await aMachine();
  const none = await aMachine();
  const gateway = await client.gateway.create({ range: "public", to: one });
  expect((await client.gateway.list()).map((listed) => listed.id)).toEqual([gateway.id]);
  expect(await client.gateway.list({ range: "nowhere" })).toEqual([]);
  expect(await client.gateway.list({ machine: none })).toEqual([]);
  expect(await client.gateway.list({ machine: "mch_none" })).toEqual([]);
});

test("a number that is not a port is refused where it arrives, as the spec's NotAPort, with what was asked; a port of nothing is not given", async () => {
  const machine = await aMachine();
  const port = await client.port.allocate({ range: "public", protocol: "tcp" });
  const host = await client.host.create({ hostname: "app.example.com", to: { machine, port: 80 } });
  const notAPort = { class: "invalid", code: "not-a-port", message: "this is not a port, or not a span of ports" };
  for (const [asked, said] of [
    [65536, { port: 65536 }],
    [70000, { port: 70000 }],
    [{ from: 100, to: 50 }, { ports: { from: 100, to: 50 } }],
    [{ from: 65000, to: 65536 }, { ports: { from: 65000, to: 65536 } }],
  ] as const) {
    expect(await failure(client.port.allocate({ range: "nowhere", protocol: "tcp", port: asked }))).toEqual({ ...notAPort, ...said });
    expect(await failure(client.gateway.create({ range: "nowhere", port: asked }))).toEqual({ ...notAPort, ...said });
  }
  for (const number of [65536, 70000]) {
    const said = { ...notAPort, port: number };
    expect(await failure(client.port.allocate({ range: "nowhere", protocol: "tcp", to: { machine: "mch_none", net: "main", port: number } }))).toEqual(said);
    expect(await failure(client.port.point("prt_none", { machine: "mch_none", net: "main", port: number }))).toEqual(said);
    expect(await failure(client.host.create({ hostname: "app.example.com", mode: "pass", certificate: { issuer: "nobody" }, to: { machine: "mch_none", port: number } }))).toEqual(said);
    expect(await failure(client.host.point("hst_none", { machine: "mch_none", port: number }))).toEqual(said);
  }
  expect(await failure(client.port.allocate({ range: "public", protocol: "tcp", port: 70000, to: { machine, net: "main", port: 0 } }))).toMatchObject({ code: "not-given", field: "to.port" });
  expect(await failure(client.port.point(port, { machine, net: "main", port: 0 }))).toMatchObject({ code: "not-given", field: "to.port" });
  expect(await failure(client.host.create({ hostname: "b.example.com", to: { machine, port: 0 } }))).toMatchObject({ code: "not-given", field: "to.port" });
  expect(await failure(client.host.point(host, { machine, port: 0 }))).toMatchObject({ code: "not-given", field: "to.port" });
  expect(await failure(client.gateway.create({ range: "public", port: { from: 0, to: 70000 } }))).toMatchObject({ code: "not-given", field: "port.ports.from" });
  const net = machine.devices.find((device) => device.kind === "net")!.name;
  expect((await client.port.allocate({ range: "public", protocol: "tcp", port: { from: 65000, to: 65535 }, to: { machine, net, port: 65535 } })).port).toBe(65000);
  expect((await client.port.point(port, { machine, net, port: 65535 })).to?.port).toBe(65535);
  expect((await client.host.point(host, { machine, port: 1 })).to).toEqual({ machine: machine.id, port: 1 });
});

const ED = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIItzvmlY9NWBDhOylN/2CYJ2xtsX/BAlFi7eLQaXgMzf";
const EC = "ecdsa-sha2-nistp256 AAAAE2VjZHNhLXNoYTItbmlzdHAyNTYAAAAIbmlzdHAyNTYAAABBBC0NNu0fJH0fDfA4Ti+BtDXWjxBzTZiLyfN/IQ/eBA3vdp+DizcZI9cJ5Fj+a8uVJkigTZi4oqYvwFg2hbCqOcg=";

function otherCurve(key: string): string {
  const [algorithm, body] = key.split(" ") as [string, string];
  const blob = Buffer.from(body, "base64");
  const at = blob.indexOf("nistp256", 4 + blob.readUInt32BE(0));
  blob.write("nistp384", at);
  return `${algorithm} ${blob.toString("base64")}`;
}

test("a key is judged as control reads it: one line, one space, strict padded base64, the curve the algorithm names", async () => {
  const unpadded = EC.replace(/=+$/, "");
  const rows: [string, string, boolean][] = [
    ["an ed25519 key with a comment", `${ED} person@laptop`, true],
    ["an ecdsa key", EC, true],
    ["a key with a newline at its end", `${ED}\n`, true],
    ["two keys with a newline between", `${ED}\n${EC}`, false],
    ["a tab between algorithm and key", ED.replace(" ", "\t"), false],
    ["two spaces between algorithm and key", ED.replace(" ", "  "), false],
    ["base64 without its padding", unpadded, false],
    ["base64 with one = too many", `${EC}=`, false],
    ["an ecdsa blob naming another curve", otherCurve(EC), false],
    ["a tab inside the comment", `${ED} person\tat laptop`, true],
    ["a byte-order mark before the key", `\ufeff${ED}`, false],
  ];
  for (const [row, key, good] of rows) {
    const answer = await failure(client.gateway.create({ range: "public", to: "mch_none", keys: [{ key }] }));
    expect([row, (answer as { code: string }).code]).toEqual([row, good ? "no-such-machine" : "not-a-key"]);
  }
});

test("Gateway.Authorize judges the key before it looks the gateway up, as control does in its handler", async () => {
  expect(await failure(client.gateway.authorize("gtw_none", "not a key"))).toMatchObject({ class: "invalid", code: "not-a-key" });
  expect(await failure(client.gateway.authorize("gtw_none", `${ED}\n${EC}`))).toMatchObject({ code: "not-a-key" });
  expect(await failure(client.gateway.authorize("gtw_none", ED))).toMatchObject({ class: "missing", code: "no-such-gateway" });
});

test("more than 16 blocks in from is over the limit at the door, after what is not given and before the range or the machine is looked up", async () => {
  const from = Array.from({ length: 17 }, (_, at) => `192.0.2.${at}`);
  const over = { class: "invalid", code: "over-limit" };
  expect(await failure(client.port.allocate({ range: "nowhere", protocol: "tcp", from }))).toMatchObject(over);
  expect(await failure(client.host.create({ hostname: "a.example.com", to: { machine: "mch_none", port: 80 }, from }))).toMatchObject(over);
  expect(await failure(client.port.allocate({ range: "", protocol: "tcp", from }))).toMatchObject({ code: "not-given", field: "range" });
  expect((await client.port.allocate({ range: "public", protocol: "tcp", from: from.slice(1) })).from).toHaveLength(16);
});

test("a net's rules and names are read before they are counted, net by net, as control's door reads them", async () => {
  const machine = await aMachine();
  const network = await client.network.create({});
  const names = (count: number) => Array.from({ length: count }, (_, at) => `n${at}.internal`);
  const rules = (count: number) => Array.from({ length: count }, (_, at) => ({ action: "allow" as const, to: "10.0.0.0/8", ports: [1000 + at] }));
  const unreadable = [{ action: "allow" as const, to: "10.8.0.0/16" }, { action: "allow" as const, to: "nope" }];
  const image = await client.image.oci("docker.io/library/alpine:3");
  const create = (net: { names?: string[]; egress?: readonly { action: "allow"; to: string; ports?: number[] }[] }, name?: string) =>
    client.machine.create({ cpus: 1, memory: GiB(1), from: image, devices: [client.machine.device.net({ network, ...net })], ...(name === undefined ? {} : { name }) });
  const ruleNotRead = (rule: number, what: string) => ({ code: "rule-not-read", rule, what });
  const badNames = [...names(15), "a_b"];
  const pairs: [string, () => Promise<unknown>, Record<string, unknown>][] = [
    ["create: a rule that is no rule × 17 names", () => create({ egress: unreadable, names: names(17) }), ruleNotRead(1, "to")],
    ["plug: a rule that is no rule × 17 names", () => client.machine.addDevice(machine, client.machine.device.net({ network, name: "eth9", egress: unreadable, names: names(17) })), ruleNotRead(1, "to")],
    ["plug on no machine: a rule that is no rule", () => client.machine.addDevice("mch_none", client.machine.device.net({ network, name: "eth9", egress: unreadable })), ruleNotRead(1, "to")],
    ["create: a port past 65535 × 33 rules", () => create({ egress: [...rules(32), { action: "allow", to: "10.0.0.0/8", ports: [70000] }] }), ruleNotRead(32, "ports")],
    ["create: 16 names with one that is no name × a 129-long machine name", () => create({ names: badNames }, "n".repeat(129)), { code: "not-a-name", name: "a_b" }],
    ["create: 17 names with one that is no name", () => create({ names: [...badNames, "x.internal"] }), { code: "over-limit", what: "names" }],
    ["names on no machine: one that is no name", () => client.machine.setNames("mch_none", "eth0", badNames), { code: "not-a-name", name: "a_b" }],
    ["egress: 33 rules", () => client.machine.setEgress(machine, machine.devices.find((device) => device.kind === "net")!.name, rules(33)), { code: "over-limit", what: "rules" }],
    ["egress on no machine: a rule that is no rule × 33 rules", () => client.machine.setEgress("mch_none", "eth0", [...unreadable, ...rules(33)]), ruleNotRead(1, "to")],
  ];
  for (const [pair, call, answer] of pairs) {
    expect([pair, await failure(call())]).toMatchObject([pair, answer]);
  }
  const net = machine.devices.find((device) => device.kind === "net")!.name;
  const set = await client.machine.setNames(machine, net, ["Web.Internal."]);
  expect(set.devices.find((device) => device.kind === "net" && device.name === net)).toMatchObject({ names: ["web.internal"] });
});

test("a given certificate is read from its two secrets and refused when they are no certificate and key, as control's public.rs test has it", async () => {
  const fixture = (name: string) => readFileSync(join(import.meta.dir, `../../../control/bin/tests/fixtures/${name}.pem`), "utf8");
  const store = await client.secret.createStore({ secrets: { cert: fixture("certificate"), key: fixture("key"), nonsense: "nonsense", "another-key": fixture("given/p256.key"), "rsa-key": fixture("given/rsa.key") } });
  const reference = (store: string, name: string) => ({ store, name }) as never;
  const given = (certificate: string, key: string, from = store.id) => client.certificate.given({ certificate: reference(from, certificate), key: reference(store.id, key) });
  const made = await given("cert", "key");
  expect(made.hostnames).toEqual(["app.example.com", "*.preview.example.com"]);
  expect(made.expires?.getTime()).toBe(2_111_447_210_000);
  for (const [certificate, key] of [["key", "key"], ["cert", "cert"], ["nonsense", "key"], ["cert", "another-key"], ["cert", "rsa-key"]] as const) {
    expect(await failure(given(certificate, key))).toEqual({
      class: "invalid",
      code: "not-a-certificate",
      certificate: { store: store.id, name: certificate },
      key: { store: store.id, name: key },
      message: "the secrets do not hold a certificate and the key that goes with it",
    });
  }
  for (const [call, missing] of [
    [() => given("cert", "none"), { store: store.id, name: "none" }],
    [() => given("cert", "key", "sto_none"), { store: "sto_none", name: "cert" }],
    [() => given("nonsense", "none"), { store: store.id, name: "none" }],
  ] as const) {
    expect(await failure(call())).toEqual({ class: "missing", code: "no-such-secret", ...missing, message: "no such secret" });
  }
});

const rule = (action: number, to: string, protocol: number | undefined, ports: string[]) => ({
  action,
  to,
  ...(protocol === undefined ? {} : { protocol }),
  ports: ports.map((port) => (port === "unset" ? {} : port.includes("-") ? { ports: { from: Number(port.split("-")[0]), to: Number(port.split("-")[1]) } } : { port: Number(port) })),
});
const good = (count: number) => Array.from({ length: count }, (_, at) => rule(0, "10.0.0.0/8", undefined, [String(1000 + at)]));
const counted = (count: number, extra: string[]) => [...Array.from({ length: count }, (_, at) => `n${at}.internal`), ...extra];
const names = (given: string[]) => given;
const long = (length: number) => {
  let name = "";
  while (name.length < length) name += (name === "" ? "" : ".") + "a".repeat(Math.min(63, length - name.length - (name === "" ? 0 : 1)));
  return name;
};
const label = (length: number) => `${"a".repeat(length)}.internal`;

/** The pairs of a net's rules and names: the fake's answers here, control's in control/bin/tests/public.rs, one table in both, row for row in the same order. */
const pairsOfNets: [string, string, [ReturnType<typeof rule>[], string[]][], number, string][] = [
    ["create: rule 1 is no rule x 17 names", "create", [[[rule(0, "10.8.0.0/16", undefined, []), rule(0, "nope", undefined, [])], counted(17, [])]], 0, "rule-not-read:1:to"],
    ["plug: rule 1 is no rule x 17 names", "plug", [[[rule(0, "10.8.0.0/16", undefined, []), rule(0, "nope", undefined, [])], counted(17, [])]], 0, "rule-not-read:1:to"],
    ["plug on none: rule 1 is no rule x 17 names", "plug-none", [[[rule(0, "10.8.0.0/16", undefined, []), rule(0, "nope", undefined, [])], counted(17, [])]], 0, "rule-not-read:1:to"],
    ["create: net 1 has 17 names, net 2 a rule that is no rule", "create", [[[], counted(17, [])], [[rule(0, "nope", undefined, [])], counted(0, [])]], 0, "over-limit:names"],
    ["create: 16 names with a_b x a 129-long machine name", "create", [[[], counted(15, ["a_b"])]], 129, "not-a-name:a_b"],
    ["egress: 33 rules", "egress", [[[...good(33)], []]], 0, "over-limit:rules"],
    ["plug: action 7 x to nope", "plug", [[[rule(7, "nope", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:action"],
    ["plug-none: action 7 x to nope", "plug-none", [[[rule(7, "nope", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:action"],
    ["egress: action 7 x to nope", "egress", [[[rule(7, "nope", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:action"],
    ["egress-none: action 7 x to nope", "egress-none", [[[rule(7, "nope", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:action"],
    ["plug: to nope x protocol 9", "plug", [[[rule(0, "nope", 9, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["plug-none: to nope x protocol 9", "plug-none", [[[rule(0, "nope", 9, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["egress: to nope x protocol 9", "egress", [[[rule(0, "nope", 9, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["egress-none: to nope x protocol 9", "egress-none", [[[rule(0, "nope", 9, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["plug: protocol 9 x port 70000", "plug", [[[rule(0, "10.0.0.0/8", 9, ["70000"])], counted(0, [])]], 0, "rule-not-read:0:protocol"],
    ["plug-none: protocol 9 x port 70000", "plug-none", [[[rule(0, "10.0.0.0/8", 9, ["70000"])], counted(0, [])]], 0, "rule-not-read:0:protocol"],
    ["egress: protocol 9 x port 70000", "egress", [[[rule(0, "10.0.0.0/8", 9, ["70000"])], counted(0, [])]], 0, "rule-not-read:0:protocol"],
    ["egress-none: protocol 9 x port 70000", "egress-none", [[[rule(0, "10.0.0.0/8", 9, ["70000"])], counted(0, [])]], 0, "rule-not-read:0:protocol"],
    ["plug: port 0", "plug", [[[rule(0, "10.0.0.0/8", undefined, ["0"])], counted(0, [])]], 0, "rule-not-read:0:ports"],
    ["plug-none: port 0", "plug-none", [[[rule(0, "10.0.0.0/8", undefined, ["0"])], counted(0, [])]], 0, "rule-not-read:0:ports"],
    ["egress: port 0", "egress", [[[rule(0, "10.0.0.0/8", undefined, ["0"])], counted(0, [])]], 0, "rule-not-read:0:ports"],
    ["egress-none: port 0", "egress-none", [[[rule(0, "10.0.0.0/8", undefined, ["0"])], counted(0, [])]], 0, "rule-not-read:0:ports"],
    ["plug: span 9-3", "plug", [[[rule(0, "10.0.0.0/8", undefined, ["9-3"])], counted(0, [])]], 0, "rule-not-read:0:ports"],
    ["plug-none: span 9-3", "plug-none", [[[rule(0, "10.0.0.0/8", undefined, ["9-3"])], counted(0, [])]], 0, "rule-not-read:0:ports"],
    ["egress: span 9-3", "egress", [[[rule(0, "10.0.0.0/8", undefined, ["9-3"])], counted(0, [])]], 0, "rule-not-read:0:ports"],
    ["egress-none: span 9-3", "egress-none", [[[rule(0, "10.0.0.0/8", undefined, ["9-3"])], counted(0, [])]], 0, "rule-not-read:0:ports"],
    ["plug: a port that is neither", "plug", [[[rule(0, "10.0.0.0/8", undefined, ["unset"])], counted(0, [])]], 0, "rule-not-read:0:ports"],
    ["plug-none: a port that is neither", "plug-none", [[[rule(0, "10.0.0.0/8", undefined, ["unset"])], counted(0, [])]], 0, "rule-not-read:0:ports"],
    ["egress: a port that is neither", "egress", [[[rule(0, "10.0.0.0/8", undefined, ["unset"])], counted(0, [])]], 0, "rule-not-read:0:ports"],
    ["egress-none: a port that is neither", "egress-none", [[[rule(0, "10.0.0.0/8", undefined, ["unset"])], counted(0, [])]], 0, "rule-not-read:0:ports"],
    ["plug: 32 good and a 33rd that is no rule", "plug", [[[...good(32), rule(0, "nope", undefined, [])], counted(0, [])]], 0, "rule-not-read:32:to"],
    ["plug-none: 32 good and a 33rd that is no rule", "plug-none", [[[...good(32), rule(0, "nope", undefined, [])], counted(0, [])]], 0, "rule-not-read:32:to"],
    ["egress: 32 good and a 33rd that is no rule", "egress", [[[...good(32), rule(0, "nope", undefined, [])], counted(0, [])]], 0, "rule-not-read:32:to"],
    ["egress-none: 32 good and a 33rd that is no rule", "egress-none", [[[...good(32), rule(0, "nope", undefined, [])], counted(0, [])]], 0, "rule-not-read:32:to"],
    ["plug: 33 good x names with a_b", "plug", [[[...good(33)], counted(1, ["a_b"])]], 0, "over-limit:rules"],
    ["plug-none: 33 good x names with a_b", "plug-none", [[[...good(33)], counted(1, ["a_b"])]], 0, "over-limit:rules"],
    ["egress: 33 good x names with a_b", "egress", [[[...good(33)], counted(0, [])]], 0, "over-limit:rules"],
    ["egress-none: 33 good x names with a_b", "egress-none", [[[...good(33)], counted(0, [])]], 0, "over-limit:rules"],
    ["plug: an IPv6 zone", "plug", [[[rule(0, "fe80::1%eth0", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["plug-none: an IPv6 zone", "plug-none", [[[rule(0, "fe80::1%eth0", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["egress: an IPv6 zone", "egress", [[[rule(0, "fe80::1%eth0", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["egress-none: an IPv6 zone", "egress-none", [[[rule(0, "fe80::1%eth0", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["plug: a prefix of 33", "plug", [[[rule(0, "10.0.0.0/33", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["plug-none: a prefix of 33", "plug-none", [[[rule(0, "10.0.0.0/33", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["egress: a prefix of 33", "egress", [[[rule(0, "10.0.0.0/33", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["egress-none: a prefix of 33", "egress-none", [[[rule(0, "10.0.0.0/33", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["plug: a leading zero", "plug", [[[rule(0, "010.0.0.1", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["plug-none: a leading zero", "plug-none", [[[rule(0, "010.0.0.1", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["egress: a leading zero", "egress", [[[rule(0, "010.0.0.1", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["egress-none: a leading zero", "egress-none", [[[rule(0, "010.0.0.1", undefined, [])], counted(0, [])]], 0, "rule-not-read:0:to"],
    ["plug: a prefix with a plus", "plug", [[[rule(0, "10.0.0.0/+8", undefined, [])], counted(0, [])]], 0, "ok"],
    ["plug-none: a prefix with a plus", "plug-none", [[[rule(0, "10.0.0.0/+8", undefined, [])], counted(0, [])]], 0, "no-such-machine"],
    ["egress: a prefix with a plus", "egress", [[[rule(0, "10.0.0.0/+8", undefined, [])], counted(0, [])]], 0, "ok"],
    ["egress-none: a prefix with a plus", "egress-none", [[[rule(0, "10.0.0.0/+8", undefined, [])], counted(0, [])]], 0, "no-such-machine"],
    ["plug: 17 names with a_b", "plug", [[[], counted(16, ["a_b"])]], 0, "over-limit:names"],
    ["plug-none: 17 names with a_b", "plug-none", [[[], counted(16, ["a_b"])]], 0, "over-limit:names"],
    ["names: 17 names with a_b", "names", [[[], counted(16, ["a_b"])]], 0, "over-limit:names"],
    ["names-none: 17 names with a_b", "names-none", [[[], counted(16, ["a_b"])]], 0, "over-limit:names"],
    ["plug: a name of 253", "plug", [[[], [long(253)]]], 0, "ok"],
    ["plug-none: a name of 253", "plug-none", [[[], [long(253)]]], 0, "no-such-machine"],
    ["names: a name of 253", "names", [[[], [long(253)]]], 0, "ok"],
    ["names-none: a name of 253", "names-none", [[[], [long(253)]]], 0, "no-such-machine"],
    ["plug: a name of 254", "plug", [[[], [long(254)]]], 0, "not-a-name:254"],
    ["plug-none: a name of 254", "plug-none", [[[], [long(254)]]], 0, "not-a-name:254"],
    ["names: a name of 254", "names", [[[], [long(254)]]], 0, "not-a-name:254"],
    ["names-none: a name of 254", "names-none", [[[], [long(254)]]], 0, "not-a-name:254"],
    ["plug: a label of 63", "plug", [[[], [label(63)]]], 0, "ok"],
    ["plug-none: a label of 63", "plug-none", [[[], [label(63)]]], 0, "no-such-machine"],
    ["names: a label of 63", "names", [[[], [label(63)]]], 0, "ok"],
    ["names-none: a label of 63", "names-none", [[[], [label(63)]]], 0, "no-such-machine"],
    ["plug: a label of 64", "plug", [[[], [label(64)]]], 0, "not-a-name:73"],
    ["plug-none: a label of 64", "plug-none", [[[], [label(64)]]], 0, "not-a-name:73"],
    ["names: a label of 64", "names", [[[], [label(64)]]], 0, "not-a-name:73"],
    ["names-none: a label of 64", "names-none", [[[], [label(64)]]], 0, "not-a-name:73"],
    ["plug: x.internal..", "plug", [[[], names(["x.internal.."])]], 0, "not-a-name:x.internal.."],
    ["plug-none: x.internal..", "plug-none", [[[], names(["x.internal.."])]], 0, "not-a-name:x.internal.."],
    ["names: x.internal..", "names", [[[], names(["x.internal.."])]], 0, "not-a-name:x.internal.."],
    ["names-none: x.internal..", "names-none", [[[], names(["x.internal.."])]], 0, "not-a-name:x.internal.."],
    ["plug: -a.internal", "plug", [[[], names(["-a.internal"])]], 0, "ok"],
    ["plug-none: -a.internal", "plug-none", [[[], names(["-a.internal"])]], 0, "no-such-machine"],
    ["names: -a.internal", "names", [[[], names(["-a.internal"])]], 0, "ok"],
    ["names-none: -a.internal", "names-none", [[[], names(["-a.internal"])]], 0, "no-such-machine"],
    ["plug: é.internal", "plug", [[[], names(["é.internal"])]], 0, "not-a-name:é.internal"],
    ["plug-none: é.internal", "plug-none", [[[], names(["é.internal"])]], 0, "not-a-name:é.internal"],
    ["names: é.internal", "names", [[[], names(["é.internal"])]], 0, "not-a-name:é.internal"],
    ["names-none: é.internal", "names-none", [[[], names(["é.internal"])]], 0, "not-a-name:é.internal"],
    ["plug: an empty name", "plug", [[[], names(["x.internal", ""])]], 0, "not-given:device.net.names[1]"],
    ["plug-none: an empty name", "plug-none", [[[], names(["x.internal", ""])]], 0, "not-given:device.net.names[1]"],
    ["names: an empty name", "names", [[[], names(["x.internal", ""])]], 0, "not-given:names[1]"],
    ["names-none: an empty name", "names-none", [[[], names(["x.internal", ""])]], 0, "not-given:names[1]"],
    ["create: an empty name", "create", [[[], names(["x.internal", ""])]], 0, "not-given:devices[1].net.names[1]"],
    ["create: names are kept lowered and without the dot", "create-kept", [[[], names(["Web.Internal.", "x.internal"])]], 0, "kept:web.internal,x.internal"],
    ["plug: names are kept lowered and without the dot", "plug", [[[], names(["Web.Internal.", "x.internal"])]], 0, "kept:web.internal,x.internal"],
    ["names: names are kept lowered and without the dot", "names", [[[], names(["Web.Internal.", "x.internal"])]], 0, "kept:web.internal,x.internal"],
];

test("a net's rules and names are answered as control answers them, row for row", async () => {
  const wire = new Wire("api.virtax.example", "key-1");
  await wire.open();
  try {
    const app = await aMachine();
    const eth0 = app.devices.find((device) => device.kind === "net")!;
    const network = (eth0 as { network: string }).network;
    const net = (name: string, rules: ReturnType<typeof rule>[], given: string[]) => ({ net: { name, network, ...(rules.length > 0 ? { egress: { rules: { rules } } } : {}), names: given } });
    const namesOf = (placed: Record<string, any>, name: string) => (placed["shape"]["devices"].find((device: Record<string, any>) => device["net"]?.["name"] === name)?.["net"]?.["names"] ?? []).join(",");
    const shown = (name: string | undefined) => ([...(name ?? "")].length > 40 ? String([...(name ?? "")].length) : String(name));
    const answered = (failure: Record<string, any>): string => {
      if (failure["code"] === "rule-not-read") return `rule-not-read:${failure["rule"]}:${failure["what"]}`;
      if (failure["code"] === "over-limit") return `over-limit:${failure["what"]}`;
      if (failure["code"] === "not-a-name") return `not-a-name:${shown(failure["name"])}`;
      if (failure["code"] === "not-given") return `not-given:${failure["field"]}`;
      if (failure["code"] === "no-such-machine") return "no-such-machine";
      return `${failure["class"]}: ${failure["message"]}`;
    };
    const answers: [string, string][] = [];
    for (const [at, [label, call, nets, name, expect]] of pairsOfNets.entries()) {
      const machine = call.endsWith("-none") ? "mch_none" : app.id;
      const [rules, given] = nets[0]!;
      let asked: Promise<Record<string, any>>;
      let kept: (placed: Record<string, any>) => string;
      if (call === "create" || call === "create-kept") {
        const disk = call === "create-kept" ? (await client.disk.create({ size: GiB(1) })).id : "dsk_none";
        asked = wire.unary("Machine", "Create", {
          start: { oci: { disk, size: { cpus: 1, memory: 1 << 30 }, inside: { run: { command: ["sleep", "infinity"] } } } },
          ...(name > 0 ? { described: { name: "n".repeat(name) } } : {}),
          devices: [net("eth0", [], []), ...nets.map(([r, n], k) => net(`c${k}`, r, n))],
        });
        kept = (placed) => namesOf(placed, "c0");
      } else if (call.startsWith("plug")) {
        asked = wire.unary("Machine", "Plug", { machine, device: net(`p${at}`, rules, given) });
        kept = (placed) => namesOf(placed, `p${at}`);
      } else if (call.startsWith("names")) {
        asked = wire.unary("Machine", "Names", { machine, net: eth0.name, names: given });
        kept = (placed) => namesOf(placed, eth0.name);
      } else {
        asked = wire.unary("Machine", "Egress", { machine, net: eth0.name, egress: { rules: { rules } } });
        kept = () => "";
      }
      const answer = await asked.then(
        (placed) => (expect.startsWith("kept:") ? `kept:${kept(placed)}` : "ok"),
        (caught: unknown) => answered((caught as VirtaxError).failure as Record<string, any>),
      );
      answers.push([label, answer]);
    }
    expect(answers).toEqual(pairsOfNets.map(([label, , , , expect]) => [label, expect]));
  } finally {
    wire.close();
  }
}, 60_000);

test("the fake takes a given certificate only with its own key, of a kind the ingress serves, as control's read() does", async () => {
  const given = (name: string) => readFileSync(join(import.meta.dir, `../../../control/bin/tests/fixtures/given/${name}.pem`), "utf8");
  const names = ["rsa", "rsa.key", "rsa.pkcs1.key", "rsa2.key", "p256", "p256.key", "p256.sec1.key", "p384", "p384.key", "ed25519", "ed25519.key", "ed25519b.key", "p521", "p521.key", "rsa1024", "rsa1024.key"];
  const store = await client.secret.createStore({ secrets: Object.fromEntries(names.map((name) => [name, given(name)])) });
  const pair = (certificate: string, key: string) => client.certificate.given({ certificate: { store: store.id, name: certificate } as never, key: { store: store.id, name: key } as never });
  for (const [certificate, key] of [["rsa", "rsa.key"], ["rsa", "rsa.pkcs1.key"], ["p256", "p256.key"], ["p256", "p256.sec1.key"], ["p384", "p384.key"], ["ed25519", "ed25519.key"]]) {
    expect([certificate, key, (await pair(certificate!, key!)).hostnames]).toEqual([certificate, key, [`${certificate}.example.com`]]);
  }
  for (const [certificate, key] of [["rsa", "rsa2.key"], ["ed25519", "ed25519b.key"], ["rsa", "p256.key"], ["p384", "ed25519.key"], ["ed25519", "rsa.key"], ["p521", "p521.key"], ["rsa1024", "rsa1024.key"]]) {
    expect([certificate, key, ((await failure(pair(certificate!, key!))) as { code: string }).code]).toEqual([certificate, key, "not-a-certificate"]);
  }
});

test("the fake reads a given certificate secret as the ingress does, as control's certificate.rs test has it", async () => {
  const given = (name: string) => readFileSync(join(import.meta.dir, `../../../control/bin/tests/fixtures/given/${name}.pem`), "utf8");
  const names = ["rsa.key", "rsa.key-first", "p256", "p256.key", "p256.parameters-first", "rsa.x509-label", "rsa.trusted", "rsa8192", "rsa8192.key", "rsa8192.pkcs1.key", "p256.no-public.sec1.key", "p256.no-public.key", "p256.explicit.sec1.key", "p256.explicit.key"];
  const store = await client.secret.createStore({ secrets: Object.fromEntries(names.map((name) => [name, given(name)])) });
  const pair = (certificate: string, key: string) => client.certificate.given({ certificate: { store: store.id, name: certificate } as never, key: { store: store.id, name: key } as never });
  for (const [certificate, key] of [["rsa.key-first", "rsa.key"], ["p256.parameters-first", "p256.key"]]) {
    expect([certificate, key, (await pair(certificate!, key!)).hostnames.length]).toEqual([certificate, key, 1]);
  }
  for (const [certificate, key] of [
    ["rsa.x509-label", "rsa.key"],
    ["rsa.trusted", "rsa.key"],
    ["rsa8192", "rsa8192.key"],
    ["rsa8192", "rsa8192.pkcs1.key"],
    ["p256", "p256.no-public.sec1.key"],
    ["p256", "p256.no-public.key"],
    ["p256", "p256.explicit.sec1.key"],
    ["p256", "p256.explicit.key"],
  ]) {
    expect([certificate, key, ((await failure(pair(certificate!, key!))) as { code: string }).code]).toEqual([certificate, key, "not-a-certificate"]);
  }
});

test("a net's given address no net may have is refused at the door, on a network with a range and on one without", async () => {
  const from = await client.image.oci("docker.io/library/alpine:3");
  const ranged = await client.network.create({ range: "10.232.100.0/24" });
  const plain = await client.network.create({});
  const cases: [typeof ranged, string, string[], string][] = [
    [ranged, "10.232.100.0/24", ["10.232.100.0", "10.232.100.1", "10.232.100.255", "10.232.101.7"], "10.232.100.7"],
    [plain, "10.232.0.0/16", ["10.232.0.0", "10.232.0.1", "10.232.255.255", "192.0.2.1"], "10.232.200.7"],
  ];
  for (const [network, range, refused, fits] of cases) {
    for (const ip of refused) {
      expect(await failure(client.machine.create({ cpus: 1, memory: GiB(1), from, devices: [client.machine.device.net({ network, ip })] }))).toEqual({
        class: "invalid",
        code: "not-of-the-network",
        address: ip,
        range,
        message: "the address is not one of the network's range",
      });
    }
    const machine = await client.machine.create({ cpus: 1, memory: GiB(1), from, devices: [client.machine.device.net({ network, ip: fits })] });
    expect(machine.devices.find((device) => device.kind === "net")).toMatchObject({ ip: fits });
    await client.machine.stop(machine, { wait: true });
    await client.machine.remove(machine);
  }
});
