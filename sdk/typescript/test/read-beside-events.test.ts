import { afterEach, expect, test } from "bun:test";
import { connect, type Client } from "virtax";
import { fake, Failed, type Fake, type Handlers } from "../src/testing/fake.js";

// A wait and a watch read what they follow at least every 3 s beside the events (spec: client.ts, conveniences): a
// read after an event may be answered by a control node that has not applied it yet, and no event may come after it.

const open: Fake[] = [];
const clients: Client[] = [];

afterEach(async () => {
  for (const client of clients.splice(0)) await client.close();
  for (const server of open.splice(0)) await server.close();
});

async function serve(handlers: Handlers): Promise<{ client: Client; server: Fake }> {
  const server = await fake(handlers);
  open.push(server);
  const client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  clients.push(client);
  return { client, server };
}

const shape = { cpus: 1, memory: 1 << 30, kind: "KIND_OCI", devices: [{ block: { name: "boot", disk: "dsk_b" } }] };
const placed = (phase: string) => ({ id: "mch_m1", name: "m", shape, phase, wanted: "PHASE_RUNNING", on: "worker-1" });
const member = (membership: string) => ({ node: { worker: { name: "worker-1", at: "10.0.0.11" } }, membership });
const later = (ms: number) => new Promise((done) => setTimeout(done, ms));
const forever = () => new Promise(() => {});

/** The start is told of before the read after it shows it; the machine is running a moment later, with no event more. */
function startToldBeforeRead(): { handlers: Handlers; reads: () => number } {
  let reads = 0;
  let running = false;
  return {
    reads: () => reads,
    handlers: {
      "Machine.Get": () => {
        reads += 1;
        if (reads === 2) setTimeout(() => (running = true), 100);
        return placed(running ? "PHASE_RUNNING" : "PHASE_STOPPED");
      },
      "Cluster.Events": async (call: any) => {
        while (reads < 1) await later(10);
        call.write({ at: 1, time: { seconds: 10, nanos: 0 }, machine_phase: { machine: "mch_m1", from: "PHASE_STOPPED", to: "PHASE_RUNNING" } });
        await forever();
      },
    },
  };
}

test("until ends once a read shows the machine there, though the event told of it before the read did", async () => {
  const { client } = await serve(startToldBeforeRead().handlers);
  const started = Date.now();
  const now = await client.machine.until("mch_m1", "running", { signal: AbortSignal.timeout(10_000) });
  expect(now.phase).toBe("running");
  expect(Date.now() - started).toBeLessThan(6_000);
}, 15_000);

test("a watch gives the machine as a read beside the events shows it", async () => {
  const { client } = await serve(startToldBeforeRead().handlers);
  const changes = client.machine.watch("mch_m1", { signal: AbortSignal.timeout(10_000) })[Symbol.asyncIterator]();
  expect((await changes.next()).value?.phase).toBe("stopped");
  const next = await changes.next();
  expect(next.value?.phase).toBe("running");
  await changes.return?.();
}, 15_000);

test("a watch the caller leaves reads no more, and its stream of events is ended", async () => {
  let reads = 0;
  let ended = false;
  const { client } = await serve({
    "Machine.Get": () => {
      reads += 1;
      return placed("PHASE_RUNNING");
    },
    "Cluster.Events": async (call: any) => {
      await new Promise((done) => call.on("cancelled", done));
      ended = true;
    },
  });
  for await (const now of client.machine.watch("mch_m1")) {
    expect(now.phase).toBe("running");
    break;
  }
  const before = reads;
  await later(7_000);
  expect(reads).toBe(before);
  expect(ended).toBe(true);
}, 15_000);

test("a watch the caller leaves after a read beside the events ends its stream too", async () => {
  let ended = false;
  let phase = "PHASE_STOPPED";
  const { client } = await serve({
    "Machine.Get": () => placed(phase),
    "Cluster.Events": async (call: any) => {
      await new Promise((done) => call.on("cancelled", done));
      ended = true;
    },
  });
  setTimeout(() => (phase = "PHASE_RUNNING"), 500);
  const seen: string[] = [];
  for await (const now of client.machine.watch("mch_m1")) {
    seen.push(now.phase);
    if (now.phase === "running") break;
  }
  expect(seen).toEqual(["stopped", "running"]);
  await later(200);
  expect(ended).toBe(true);
}, 15_000);

test("a watch ends when a read beside the events finds the machine removed, with no event of it", async () => {
  let removed = false;
  const { client } = await serve({
    "Machine.Get": () => {
      if (removed) throw new Failed("missing", "no such machine", { machine: "mch_m1" });
      return placed("PHASE_RUNNING");
    },
    "Cluster.Events": forever,
  });
  setTimeout(() => (removed = true), 500);
  const seen: string[] = [];
  const started = Date.now();
  for await (const now of client.machine.watch("mch_m1", { signal: AbortSignal.timeout(10_000) })) seen.push(now.phase);
  expect(seen).toEqual(["running"]);
  expect(Date.now() - started).toBeLessThan(6_000);
}, 15_000);

test("until a machine removed meanwhile, with no event of it, ends with no-such-machine", async () => {
  let removed = false;
  const { client } = await serve({
    "Machine.Get": () => {
      if (removed) throw new Failed("missing", "no such machine", { machine: "mch_m1" });
      return placed("PHASE_STOPPED");
    },
    "Cluster.Events": forever,
  });
  setTimeout(() => (removed = true), 500);
  const failed = await client.machine.until("mch_m1", "running", { signal: AbortSignal.timeout(10_000) }).then(
    () => undefined,
    (error: unknown) => error,
  );
  expect((failed as { failure?: { code?: string } }).failure?.code).toBe("no-such-machine");
}, 15_000);

test("a drain's wait reads the worker beside the events: drained with no event after the one told before the read", async () => {
  let reads = 0;
  let drained = false;
  const { client } = await serve({
    "Cluster.Drain": () => member("MEMBERSHIP_DRAINING"),
    "Cluster.Node": () => {
      reads += 1;
      if (reads === 2) setTimeout(() => (drained = true), 100);
      return { member: member(drained ? "MEMBERSHIP_DRAINED" : "MEMBERSHIP_DRAINING") };
    },
    "Cluster.Events": async (call: any) => {
      while (reads < 1) await later(10);
      call.write({ at: 1, time: { seconds: 10, nanos: 0 }, node_membership: { node: "worker-1", from: "MEMBERSHIP_DRAINING", to: "MEMBERSHIP_DRAINED" } });
      await forever();
    },
  });
  const now = await client.node.drain("worker-1", { signal: AbortSignal.timeout(10_000) });
  expect(now.membership).toBe("drained");
}, 15_000);

test("a drain's wait ends with the worker serving when someone has meanwhile undrained it", async () => {
  let membership = "MEMBERSHIP_DRAINING";
  const { client } = await serve({
    "Cluster.Drain": () => member("MEMBERSHIP_DRAINING"),
    "Cluster.Node": () => ({ member: member(membership) }),
    "Cluster.Events": forever,
  });
  setTimeout(() => (membership = "MEMBERSHIP_SERVING"), 500);
  const now = await client.node.drain("worker-1", { signal: AbortSignal.timeout(10_000) });
  expect(now.membership).toBe("serving");
}, 15_000);

test("a drain's wait does not end on a read that shows the worker serving before any has shown it draining", async () => {
  let reads = 0;
  const { client } = await serve({
    "Cluster.Drain": () => member("MEMBERSHIP_DRAINING"),
    // A control node that has not applied the drain yet answers the first read.
    "Cluster.Node": () => {
      reads += 1;
      return { member: member(reads === 1 ? "MEMBERSHIP_SERVING" : reads === 2 ? "MEMBERSHIP_DRAINING" : "MEMBERSHIP_DRAINED") };
    },
    "Cluster.Events": forever,
  });
  const now = await client.node.drain("worker-1", { signal: AbortSignal.timeout(15_000) });
  expect(now.membership).toBe("drained");
}, 20_000);
