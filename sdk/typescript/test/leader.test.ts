import { afterEach, expect, test } from "bun:test";
import { connect, failed, VirtaxError, type Client } from "virtax";
import { waitForLeaderUpTo } from "../src/internal/wire.js";
import { fake, Failed, type Fake } from "../src/testing/fake.js";

const open: Fake[] = [];
const clients: Client[] = [];

afterEach(async () => {
  waitForLeaderUpTo(undefined);
  for (const client of clients.splice(0)) await client.close();
  for (const server of open.splice(0)) await server.close();
});

const network = { id: "net_n1", name: "office", labels: {}, tags: [], made: { seconds: 1, nanos: 0 } };
const noLeader = () => new Failed("unavailable", "no control node is leading right now", {}, "virtax.cluster.NoLeader");

function refusing<T>(times: number, then: () => T): () => T {
  let asked = 0;
  return () => {
    asked += 1;
    if (asked <= times) throw noLeader();
    return then();
  };
}

async function client(handlers: Parameters<typeof fake>[0]): Promise<[Client, Fake]> {
  const server = await fake(handlers);
  open.push(server);
  const made = await connect({ endpoint: "api.virtax.example" });
  clients.push(made);
  return [made, server];
}

const asked = (server: Fake, method: string) => server.calls.filter((call) => call.method === method).length;

test("a call refused for want of a leader is made again until it is answered", async () => {
  const [c, server] = await client({ "Network.Get": refusing(3, () => network) });
  expect(await c.network.get("net_n1")).toEqual({ id: "net_n1", name: "office", made: expect.any(Date) });
  expect(asked(server, "Network.Get")).toBe(4);
});

test("a stream refused for want of a leader is opened again until it answers", async () => {
  const leader = { name: "c-1", at: "10.0.0.1" };
  let opened = 0;
  const [c, server] = await client({
    "Cluster.Leadership": (call) => {
      opened += 1;
      if (opened <= 2) throw noLeader();
      call.write({ leader });
      call.end();
    },
  });
  const seen = [];
  for await (const node of c.cluster.leadership()) seen.push(node.name);
  expect(seen).toEqual(["c-1"]);
  expect(asked(server, "Cluster.Leadership")).toBe(3);
});

test("after the wait without a leader the caller is given the refusal", async () => {
  waitForLeaderUpTo(1_000);
  const [c, server] = await client({ "Network.Get": refusing(Infinity, () => network) });
  const started = Date.now();
  const error = await c.network.get("net_n1").catch((caught: unknown) => caught);
  expect(failed(error, "unavailable")).toBe(true);
  expect((error as VirtaxError).failure).toMatchObject({ class: "unavailable", code: "no-leader" });
  expect(Date.now() - started).toBeGreaterThanOrEqual(500);
  expect(Date.now() - started).toBeLessThanOrEqual(1_500);
  expect(asked(server, "Network.Get")).toBeGreaterThan(1);
});

test("any other failure is given at once", async () => {
  const [c, server] = await client({
    "Network.Get": () => {
      throw new Failed("unavailable", "no control node is leading right now");
    },
    "Machine.Get": () => {
      throw new Failed("missing", "no such machine", { machine: "mch_m9" });
    },
  });
  await c.network.get("net_n1").catch(() => undefined);
  await c.machine.get("mch_m9").catch(() => undefined);
  expect(asked(server, "Network.Get")).toBe(1);
  expect(asked(server, "Machine.Get")).toBe(1);
});
