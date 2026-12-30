import { afterEach, beforeEach, expect, test } from "bun:test";
import { connect, GiB, MiB, VirtaxError, type Client, type Network, type OciMachine } from "virtax";
import { control, type Control } from "../src/testing/control.js";

let cluster: Control;
let client: Client;
let network: Network;

beforeEach(async () => {
  cluster = await control();
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  network = await client.network.create({ name: "surface", labels: { team: "a" }, tags: ["x"] });
});

afterEach(async () => {
  await client.close();
  await cluster.close();
});

async function code(promise: Promise<unknown>): Promise<string> {
  const error = await promise.then(
    () => undefined,
    (caught: unknown) => caught,
  );
  expect(error).toBeInstanceOf(VirtaxError);
  return (error as VirtaxError).failure.code;
}

async function aMachine(name = "m"): Promise<OciMachine> {
  return client.machine.create({
    name,
    cpus: 1,
    memory: GiB(1),
    most: { cpus: 4, memory: GiB(4) },
    from: await client.image.oci("docker.io/library/alpine:3"),
    devices: [client.machine.device.net({ network })],
  });
}

test("networks: described, listed by what describes them, renamed, and their members", async () => {
  expect(network).toEqual({ id: network.id, name: "surface", labels: { team: "a" }, tags: ["x"], made: expect.any(Date) });
  await client.network.create({ name: "other" });
  expect((await client.network.list({ labels: { team: "a" } })).map((n) => n.name)).toEqual(["surface"]);
  expect(await client.network.update(network, { name: "renamed", tags: [] })).toEqual({ id: network.id, name: "renamed", labels: { team: "a" }, made: expect.any(Date) });
  const machine = await aMachine();
  const members = await client.network.members(network);
  expect(members).toEqual([{ machine: machine.id, net: "net0", ip: "10.232.0.2", mac: "02:00:0a:e8:00:02" }]);
});

test("disks: made, grown, listed unused, copied with their labels, and removed", async () => {
  const disk = await client.disk.create({ name: "d", size: GiB(1), labels: { k: "v" } });
  expect(disk).toMatchObject({ size: GiB(1), ready: true, frozen: false });
  expect((await client.disk.grow(disk, { size: GiB(2) })).size).toBe(GiB(2));
  expect(await code(client.disk.grow(disk, { size: MiB(1) }))).toBe("not-smaller");
  expect((await client.disk.copy(disk)).labels).toEqual({ k: "v" });
  expect((await client.disk.list({ unused: true })).length).toBe(2);
  expect((await client.disk.update(disk, { name: "e" })).name).toBe("e");
  expect(await client.waitForReady(disk)).toMatchObject({ id: disk.id, ready: true });
  await client.disk.remove(disk);
  expect(await code(client.disk.get(disk.id))).toBe("no-such-disk");
});

test("machines: listed, pausing and resuming, restarting, watched, egress by rules, shrunk", async () => {
  const machine = await aMachine("watched");
  expect(machine.devices.find((d) => d.kind === "net")?.name).toBe("net0");
  expect((await client.machine.list({ name: "watched", phase: "running", kind: "oci", network: network.id })).map((m) => m.id)).toEqual([machine.id]);
  expect(await client.machine.pause(machine)).toEqual({ machine: machine.id, wanted: "paused" });
  expect(await client.machine.resume(machine)).toEqual({ machine: machine.id, wanted: "running" });
  expect(await client.machine.restart(machine)).toEqual({ machine: machine.id, wanted: "running" });
  const seen: string[] = [];
  const stop = new AbortController();
  const watching = (async () => {
    for await (const now of client.machine.watch(machine, { signal: stop.signal })) {
      seen.push(now.phase);
      if (seen.length === 2) stop.abort();
    }
  })();
  while (seen.length === 0) await new Promise((resolve) => setImmediate(resolve));
  await client.machine.pause(machine);
  await watching;
  expect(seen).toEqual(["running", "paused"]);
  await client.machine.resume(machine);
  const rules = [{ action: "allow" as const, to: "10.0.0.0/8", protocol: "tcp" as const, ports: [443, { from: 8000, to: 8100 }] }, { action: "deny" as const, to: "0.0.0.0/0" }];
  expect((await client.machine.net(await client.machine.setEgress(machine, "net0", rules), "net0")).egress).toEqual(rules);
  expect((await client.machine.setEgress(machine, "net0", false)).devices.find((d) => d.kind === "net")).toMatchObject({ egress: false });
  expect((await client.machine.net(await client.machine.setNames(machine, "net0", ["db", "db.backend.internal"]), "net0")).names).toEqual(["db", "db.backend.internal"]);
  expect((await client.machine.net(await client.machine.setNames(machine, "net0", []), "net0")).names).toEqual([]);
  await client.machine.addCpu(machine, 2);
  expect((await client.machine.removeCpu(machine)).cpus).toBe(2);
  expect((await client.machine.removeMemory(machine, MiB(512))).memory).toBe(MiB(512));
  expect(await code(client.machine.addCpu(machine, 10))).toBe("over-most");
  expect((await client.machine.update(machine, { labels: { a: "b" } })).labels).toEqual({ a: "b" });
  expect(await client.machine.moving(machine)[Symbol.asyncIterator]().next().then(() => undefined, (error: VirtaxError) => error.failure)).toEqual({ class: "conflict", code: "not-moving", machine: machine.id, message: "the machine is not moving" });
});

test("points: listed, described, removed", async () => {
  const machine = await aMachine();
  const point = await client.machine.capture(machine, { name: "p" });
  expect(point).toMatchObject({ kind: "oci", of: machine.id, ready: false });
  expect(Object.keys(point.disks)).toEqual(["boot"]);
  expect((await client.point.update(point, { tags: ["t"] })).tags).toEqual(["t"]);
  expect((await client.point.list({ of: machine.id })).map((p) => p.id)).toEqual([point.id]);
  expect(await client.waitForReady(point)).toMatchObject({ id: point.id, ready: true });
  await client.point.remove(point);
  expect(await code(client.point.get(point.id))).toBe("no-such-point");
});

test("secrets: a store, set one by one and all at once, read by name only", async () => {
  const store = await client.secret.createStore({ name: "s", secrets: { A: "1" } });
  expect(store.secrets).toEqual(["A"]);
  expect(await client.secret.set(store, "B", "2")).toMatchObject({ id: store.id, secrets: ["A", "B"] });
  expect((await client.secret.getStore(store.id)).secrets).toEqual(["A", "B"]);
  expect((await client.secret.setAll(store, { C: "3" })).secrets).toEqual(["C"]);
  await client.secret.remove(client.secret.ref(store, "C"));
  expect(await code(client.secret.remove(client.secret.ref(store, "C")))).toBe("no-such-secret");
  expect((await client.secret.listStores({ name: "s" })).length).toBe(1);
  await client.secret.removeStore(store);
});

test("files: directories, stat, exists, rename, realpath, remove and reading in chunks", async () => {
  const machine = await aMachine();
  const { fs } = client.machine;
  await fs.mkdir(machine, "/data");
  expect((await fs.stat(machine, "/data")).isDir).toBe(true);
  async function* parts() {
    yield new TextEncoder().encode("ab");
    yield new TextEncoder().encode("cd");
  }
  const written = await fs.write(machine, "/data/f", parts());
  expect(written).toMatchObject({ name: "f", path: "/data/f", size: 4, isFile: true, type: "file" });
  expect(await fs.exists(machine, "/data/f")).toBe(true);
  expect(await fs.exists(machine, "/nope")).toBe(false);
  expect((await fs.rename(machine, "/data/f", "/data/g")).name).toBe("g");
  expect(await fs.realpath(machine, "/data/g")).toBe("/data/g");
  const chunks = [];
  for await (const chunk of fs.readStream(machine, "/data/g")) chunks.push(chunk);
  expect(new TextDecoder().decode(chunks[0])).toBe("abcd");
  await fs.remove(machine, "/data/g");
  const error = await fs.stat(machine, "/data/g").catch((caught: unknown) => caught);
  expect((error as VirtaxError).failure).toMatchObject({ class: "missing", code: "not-found", path: "/data/g" });
});

test("gateways: made with keys, pointed, allowed, a key authorized and revoked", async () => {
  const machine = await aMachine();
  const gateway = await client.gateway.create({ range: "public", port: 2222, to: machine, keys: [{ key: "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJdBL44CUm9300laeu1jmBa6W4p7RkF0Uh43utAqf6Hk", users: ["root"] }] });
  expect(gateway).toMatchObject({ address: "198.51.100.0", port: 2222, held: "ingress-1", to: machine.id, hostKey: { fingerprint: "SHA256:fake" } });
  expect(gateway.keys[0]).toMatchObject({ key: "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJdBL44CUm9300laeu1jmBa6W4p7RkF0Uh43utAqf6Hk", users: ["root"] });
  const key = await client.gateway.authorize(gateway, "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIItzvmlY9NWBDhOylN/2CYJ2xtsX/BAlFi7eLQaXgMzf", { name: "two" });
  expect(key.id.startsWith("shk_")).toBe(true);
  await client.gateway.revoke(gateway, key.id);
  expect((await client.gateway.allow(gateway, ["192.0.2.0/24"])).from).toEqual(["192.0.2.0/24"]);
  expect((await client.gateway.point(gateway, undefined)).to).toBeUndefined();
  expect((await client.gateway.update(gateway, { name: "g" })).name).toBe("g");
  expect(await code(client.gateway.create({ range: "web" }))).toBe("not-for-ports");
  await client.gateway.remove(gateway);
});

test("zones, hosts and certificates: records, certify, allow, proxy protocol", async () => {
  const machine = await aMachine();
  const zone = await client.zone.create({ domain: "apps.example.com" });
  const withRecord = await client.zone.set(zone, { name: "www.apps.example.com", kind: "cname", values: ["x.example.com"], ttl: 300 });
  expect(withRecord.records).toEqual([{ name: "www.apps.example.com", kind: "cname", values: ["x.example.com"], ttl: 300, by: "caller" }]);
  expect(await code(client.zone.unset(zone, "nope.apps.example.com", "a"))).toBe("no-such-record");
  expect((await client.zone.unset(zone, "www.apps.example.com", "cname")).records).toEqual([]);
  expect(await code(client.zone.create({ domain: "x.apps.example.com" }))).toBe("zone-taken");
  const host = await client.host.create({ hostname: "a.apps.example.com", to: { machine, port: 80 } });
  expect(host).toMatchObject({ mode: "http", dns: { by: "cluster", zone: zone.id }, ready: true });
  const certificate = await client.certificate.issue({ hostnames: ["*.apps.example.com"], issuer: "letsencrypt-dns" });
  expect(certificate).toMatchObject({ source: { kind: "issuer", issuer: "letsencrypt-dns" }, state: "issued" });
  expect((await client.host.certify(host, certificate)).certificate).toBe(certificate.id);
  expect((await client.host.allow(host, ["192.0.2.0/24"])).from).toEqual(["192.0.2.0/24"]);
  expect((await client.host.proxyProtocol(host, true)).proxyProtocol).toBe(true);
  expect(await code(client.host.create({ hostname: "a.apps.example.com", to: { machine, port: 80 } }))).toBe("host-name-taken");
  expect(await code(client.certificate.issue({ hostnames: ["*.b.example"], issuer: "letsencrypt-http" }))).toBe("cannot-prove-wildcard");
  expect(await client.issuer.get("internal")).toEqual({ name: "internal", kind: "ca", days: 90, default: false });
  expect((await client.issuer.list()).issuers[1]).toEqual({ name: "letsencrypt-dns", kind: "acme", directory: "https://acme-v02.api.letsencrypt.org/directory", challenges: ["dns-01"] });
  expect((await client.issuer.list()).issuers[3]).toMatchObject({ name: "letsencrypt", challenges: ["http-01", "dns-01"] });
  expect((await client.range.get("web")).use).toBe("hosts");
  await client.host.remove(host);
});

test("nodes and the cluster: one node, joining, excluding, the leader as a stream", async () => {
  expect(await client.node.get("control-1")).toEqual({ kind: "control", name: "control-1", at: "127.0.0.1", leading: true, architecture: "x86-64" });
  expect(await client.node.get("worker-1")).toMatchObject({
    kind: "worker",
    membership: "serving",
    health: "alive",
    placement: "included",
    cpus: 8,
    memoryTotal: GiB(32),
    memoryInUse: GiB(10),
    memoryReclaimable: GiB(3),
    memoryGiven: GiB(40),
    pool: GiB(64),
    poolFree: GiB(48),
    memoryPutAway: GiB(2),
    putAwayRoom: GiB(30),
    disk: GiB(1024),
    diskUsed: GiB(200),
    diskUnpushed: GiB(12),
    diskCached: GiB(150),
    overcommit: 1.5,
  });
  expect((await client.node.get("worker-1")).held).toBeUndefined();
  expect(await client.cluster.pool()).toEqual({
    volumes: [
      {
        volume: "pool-0",
        size: GiB(4096),
        used: GiB(100),
        handed: GiB(128),
        by: [
          { node: "worker-1", handed: GiB(64), used: GiB(60) },
          { node: "worker-2", handed: GiB(64), used: GiB(40) },
        ],
      },
    ],
    reserve: GiB(256),
  });
  expect((await client.node.get("worker-2")).pool).toBeUndefined();
  expect(await client.node.join({ kind: "worker", name: "worker-3", at: "10.0.0.13" })).toMatchObject({ name: "worker-3", membership: "serving" });
  expect((await client.node.exclude("worker-3")).placement).toBe("excluded");
  expect((await client.node.include("worker-3")).placement).toBe("included");
  expect(await code(client.node.exclude("ingress-1"))).toBe("not-a-worker");
  expect((await client.node.drain("worker-3", { wait: false })).membership).toBe("draining");
  expect((await client.node.undrain("worker-3")).membership).toBe("serving");
  for await (const leader of client.cluster.leadership()) expect(leader.name).toBe("control-1");
});

test("access: keys need a person", async () => {
  expect(await client.access.me()).toEqual({ person: { id: "person-1", email: "ada@example.com", name: "Ada" }, with: "key_ofprogram" });
  expect(await code(client.access.createKey())).toBe("needs-person");
});

test("a net made with names is found by them, and setNames replaces them", async () => {
  const made = await client.machine.create({
    name: "named",
    cpus: 1,
    memory: GiB(1),
    from: await client.image.oci("docker.io/library/alpine:3"),
    devices: [client.machine.device.net({ network, name: "net0", names: ["db", "db.backend.internal"] })],
  });
  expect((await client.machine.net(made, "net0")).names).toEqual(["db", "db.backend.internal"]);
  expect((await client.machine.net(await client.machine.setNames(made, "net0", ["cache"]), "net0")).names).toEqual(["cache"]);
});

test("the fake refuses to remove a network a machine still has a net on, names a ports range's spans, and answers exec at once", async () => {
  await aMachine("holds-the-network");
  expect(await code(client.network.remove(network))).toBe("network-in-use");
  expect((await client.range.get("public")).only).toEqual([
    { from: 2000, to: 39999 },
    { from: 61000, to: 65535 },
  ]);
  const machine = await aMachine("runs-a-command");
  const ran = await client.machine.exec(machine, ["uname", "-a"]);
  expect([ran.code, new TextDecoder().decode(ran.output)]).toEqual([0, "Linux fake 6.18.0 x86_64 GNU/Linux\n"]);
});

test("a host made or pointed nowhere has no target, and loses it with the machine it pointed at", async () => {
  const machine = await aMachine();
  const nowhere = await client.host.create({ hostname: "nowhere.example.com" });
  expect(nowhere.to).toBeUndefined();
  const there = await client.host.create({ hostname: "there.example.com", to: { machine, port: 80 } });
  expect(there.to).toEqual({ machine: machine.id, port: 80 });
  expect((await client.host.list({ machine })).map((host) => host.id)).toEqual([there.id]);
  expect((await client.host.list()).map((host) => host.to)).toEqual([undefined, { machine: machine.id, port: 80 }]);
  expect((await client.host.point(there, undefined)).to).toBeUndefined();
  await client.host.point(there, { machine, port: 8080 });
  await client.machine.stop(machine);
  await client.machine.remove(machine);
  expect((await client.host.get(there)).to).toBeUndefined();
});

test("a public port and a gateway that point at a removed machine point at nothing from then on", async () => {
  const machine = await aMachine();
  const kept = await aMachine("kept");
  const port = await client.port.allocate({ range: "public", protocol: "tcp", to: { machine, net: "net0", port: 80 } });
  const other = await client.port.allocate({ range: "public", protocol: "tcp", to: { machine: kept, net: "net0", port: 80 } });
  const gateway = await client.gateway.create({ range: "public", port: 2222, to: machine });
  const stays = await client.gateway.create({ range: "public", port: 2223, to: kept });
  await client.machine.stop(machine);
  await client.machine.remove(machine);
  expect((await client.port.get(port)).to).toBeUndefined();
  expect((await client.gateway.get(gateway)).to).toBeUndefined();
  expect((await client.port.get(other)).to).toEqual({ machine: kept.id, net: "net0", port: 80 });
  expect((await client.gateway.get(stays)).to).toBe(kept.id);
});

test("the fake refuses a host or a public port that points at a port that is not one, as the cluster does", async () => {
  const machine = await aMachine();
  const host = await client.host.create({ hostname: "ports.example.com" });
  for (const port of [0, 65536]) {
    const refusals = [
      client.host.create({ hostname: `p${port}.example.com`, to: { machine, port } }),
      client.host.point(host, { machine, port }),
      client.port.allocate({ range: "public", protocol: "tcp", to: { machine, net: "net0", port } }),
    ];
    for (const refused of refusals) {
      const error = await refused.then(
        () => undefined,
        (caught: unknown) => caught,
      );
      expect(error).toBeInstanceOf(VirtaxError);
      expect((error as VirtaxError).failure).toMatchObject(port === 0 ? { class: "invalid", code: "not-given", field: "to.port" } : { class: "invalid", code: "not-a-port", port: 65536 });
    }
  }
  expect((await client.host.point(host, { machine, port: 65535 })).to).toEqual({ machine: machine.id, port: 65535 });
});
