import { afterEach, expect, test } from "bun:test";
import { connect, type Client } from "virtax";
import { fake, Failed, type Fake, type Handlers } from "../src/testing/fake.js";

const open: Fake[] = [];
const clients: Client[] = [];

afterEach(async () => {
  for (const client of clients.splice(0)) await client.close();
  for (const server of open.splice(0)) await server.close();
});

const shape = { cpus: 1, memory: 1 << 30, kind: "KIND_OCI", devices: [{ block: { name: "boot", disk: "dsk_b" } }] };
const placed = (phase: string, name = "m") => ({ id: "mch_m1", name, shape, phase, wanted: "PHASE_RUNNING", on: "worker-1" });
const member = (membership: string) => ({ node: { worker: { name: "worker-1", at: "10.0.0.11" } }, membership });

const never = () => new Promise(() => {});
const endsAtOnce = async () => {};
// The events of a control node that stops while it answers them: an event, then unavailable, never an end.
const cutAfterOne = async (call: any) => {
  call.write({ at: 1, time: { seconds: 10, nanos: 0 }, machine_called_off: { machine: "mch_m1", doing: "DOING_START", why: "a test" } });
  await new Promise((later) => setTimeout(later, 50));
  throw new Failed("unavailable", "the control node that answered is stopping: this was cut short, not ended; ask again");
};

async function serve(handlers: Handlers): Promise<Client> {
  open.push(await fake(handlers));
  const client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  clients.push(client);
  return client;
}

const outcome = (promise: Promise<unknown>) =>
  promise.then(
    (value) => ({ resolved: value }),
    (error: unknown) => ({ rejected: error }),
  );

test("until given up never answers as if the machine were there", async () => {
  const client = await serve({ "Machine.Get": () => placed("PHASE_RUNNING"), "Cluster.Events": never });
  const ended = await outcome(client.machine.until("mch_m1", "hibernated", { signal: AbortSignal.timeout(300) }));
  expect("rejected" in ended).toBe(true);
});

test("until follows again when the events end under it, and answers once the machine is there", async () => {
  let now = placed("PHASE_RUNNING");
  const client = await serve({ "Machine.Get": () => now, "Cluster.Events": endsAtOnce });
  setTimeout(() => (now = placed("PHASE_STOPPED")), 400);
  const stopped = await client.machine.until("mch_m1", "stopped");
  expect(stopped.phase).toBe("stopped");
});

test("watch goes on when the events end under it while the machine is still there", async () => {
  let now = placed("PHASE_RUNNING");
  const client = await serve({ "Machine.Get": () => now, "Cluster.Events": endsAtOnce });
  const changes = client.machine.watch("mch_m1", { signal: AbortSignal.timeout(5_000) })[Symbol.asyncIterator]();
  expect((await changes.next()).value?.name).toBe("m");
  setTimeout(() => (now = placed("PHASE_RUNNING", "renamed")), 300);
  const next = await changes.next();
  expect(next.done).toBe(false);
  expect(next.value?.name).toBe("renamed");
  await changes.return?.();
});

test("a drain waited on and given up never answers as if the worker were drained", async () => {
  const client = await serve({
    "Cluster.Drain": () => member("MEMBERSHIP_DRAINING"),
    "Cluster.Node": () => ({ member: member("MEMBERSHIP_DRAINING") }),
    "Cluster.Events": never,
  });
  const ended = await outcome(client.node.drain("worker-1", { signal: AbortSignal.timeout(300) }));
  expect("rejected" in ended).toBe(true);
});

test("a drain waited on follows again when the events end under it", async () => {
  let membership = "MEMBERSHIP_DRAINING";
  const client = await serve({
    "Cluster.Drain": () => member("MEMBERSHIP_DRAINING"),
    "Cluster.Node": () => ({ member: member(membership) }),
    "Cluster.Events": endsAtOnce,
  });
  setTimeout(() => (membership = "MEMBERSHIP_DRAINED"), 400);
  expect((await client.node.drain("worker-1", { signal: AbortSignal.timeout(10_000) })).membership).toBe("drained");
});

test("a disk waited for and given up is not answered as ready", async () => {
  const client = await serve({ "Disk.Ready": never });
  const ended = await outcome(client.waitForReady({ id: "dsk_d1", size: 1, ready: false, frozen: false, made: new Date(0) }, { signal: AbortSignal.timeout(300) }));
  expect("rejected" in ended).toBe(true);
});

test("watch goes on when its events are cut by a control node that stops", async () => {
  let now = placed("PHASE_RUNNING");
  const client = await serve({ "Machine.Get": () => now, "Cluster.Events": cutAfterOne });
  const changes = client.machine.watch("mch_m1", { signal: AbortSignal.timeout(5_000) })[Symbol.asyncIterator]();
  expect((await changes.next()).value?.name).toBe("m");
  setTimeout(() => (now = placed("PHASE_RUNNING", "renamed")), 300);
  const next = await changes.next();
  expect(next.done).toBe(false);
  expect(next.value?.name).toBe("renamed");
  await changes.return?.();
});

test("a drain waited on follows again when its events are cut by a control node that stops", async () => {
  let membership = "MEMBERSHIP_DRAINING";
  const client = await serve({
    "Cluster.Drain": () => member("MEMBERSHIP_DRAINING"),
    "Cluster.Node": () => ({ member: member(membership) }),
    "Cluster.Events": cutAfterOne,
  });
  setTimeout(() => (membership = "MEMBERSHIP_DRAINED"), 400);
  expect((await client.node.drain("worker-1", { signal: AbortSignal.timeout(10_000) })).membership).toBe("drained");
});
