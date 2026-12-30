import { afterEach, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { connect as tcp, type AddressInfo, type Server as TcpServer } from "node:net";
import { createServer } from "node:tls";
import { connect, failed, VirtaxError, type Client } from "virtax";
import { outsideWith } from "../src/internal/wire.js";
import { fake, type Fake } from "../src/testing/fake.js";

const fixture = (name: string) => readFileSync(new URL(`./tls/${name}`, import.meta.url));

const open: (Fake | TcpServer)[] = [];
const clients: Client[] = [];

afterEach(async () => {
  outsideWith(undefined);
  for (const client of clients.splice(0)) await client.close();
  for (const server of open.splice(0)) {
    if ("calls" in server) await server.close();
    else await new Promise((closed) => server.close(closed));
  }
});

const network = { id: "net_n1", name: "office", labels: {}, tags: [], made: { seconds: 1, nanos: 0 } };

async function terminator(name: string, to: number): Promise<number> {
  const server = createServer({ key: fixture(`${name}.key`), cert: fixture(`${name}.pem`), ALPNProtocols: ["h2"] }, (outside) => {
    const inside = tcp(to, "127.0.0.1");
    outside.pipe(inside).pipe(outside);
    outside.on("error", () => inside.destroy());
    inside.on("error", () => outside.destroy());
  });
  open.push(server);
  await new Promise<void>((listening) => server.listen(0, "127.0.0.1", listening));
  return (server.address() as AddressInfo).port;
}

async function behindTls(name: string, trusting: string): Promise<Fake> {
  const server = await fake({ "Network.Get": () => network }, { dial: false });
  open.push(server);
  outsideWith({ port: await terminator(name, server.port), roots: fixture(trusting) });
  return server;
}

async function client(options: { apiKey?: string } = {}): Promise<Client> {
  const made = await connect({ endpoint: "https://localhost", ...options });
  clients.push(made);
  return made;
}

test("https:// is one endpoint over TLS: every call carries the proof and nothing follows a leader", async () => {
  const server = await behindTls("localhost", "authority.pem");
  const c = await client({ apiKey: "secret-1" });
  expect(await c.network.get("net_n1")).toEqual({ id: "net_n1", name: "office", made: expect.any(Date) });
  await c.network.get("net_n1");
  expect(server.calls.map((call) => [call.method, call.authorization])).toEqual([
    ["Network.Get", "Bearer secret-1"],
    ["Network.Get", "Bearer secret-1"],
  ]);
});

test("a certificate the client does not trust is refused", async () => {
  const server = await behindTls("localhost", "another.pem");
  const error = await (await client()).network.get("net_n1").catch((caught: unknown) => caught);
  expect(failed(error, "unavailable")).toBe(true);
  expect((error as VirtaxError).failure.message).toBe("the API at localhost shows a certificate that is not trusted here");
  expect(server.calls).toEqual([]);
});

test("a certificate for another name is refused", async () => {
  const server = await behindTls("elsewhere.example", "authority.pem");
  const error = await (await client()).network.get("net_n1").catch((caught: unknown) => caught);
  expect(failed(error, "unavailable")).toBe(true);
  expect((error as VirtaxError).failure.message).toBe("the API at localhost shows a certificate for another name");
  expect(server.calls).toEqual([]);
});

test("https:// with a port, a path or an address is not an API", async () => {
  for (const endpoint of ["https://localhost:8443", "https://localhost/v1", "https://10.0.0.1", "https://"]) {
    const error = await connect({ endpoint }).catch((caught: unknown) => caught);
    expect(error).toBeInstanceOf(VirtaxError);
    expect((error as VirtaxError).failure).toMatchObject({ class: "invalid", code: "not-an-api" });
  }
});

test("an outside name that DNS does not know has no address", async () => {
  const error = await connect({ endpoint: "https://nowhere.invalid" }).catch((caught: unknown) => caught);
  expect((error as VirtaxError).failure).toMatchObject({ class: "unavailable", code: "no-address" });
});
