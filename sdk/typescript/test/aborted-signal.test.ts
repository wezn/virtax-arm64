import { afterEach, expect, test } from "bun:test";
import { connect, type Client } from "virtax";
import { fake, type Fake } from "../src/testing/fake.js";

let server: Fake | undefined;
let client: Client | undefined;

afterEach(async () => {
  await client?.close();
  await server?.close();
  client = undefined;
  server = undefined;
});

const never = () => new Promise(() => {});

/** A call given a signal aborted already asks nothing, and fails at once with the signal's reason (client/client.ts): a follow or a wait under it never begins, and what it would ask is not sent. With the connection up, as the abort was looked at only while it was not. */
test("a call given a signal aborted already asks nothing and fails at once with its reason", async () => {
  server = await fake({
    "Machine.Names": () => ({}),
    "Inside.Logs": never,
    "Cluster.Events": never,
    "Machine.Move": ({ request }) => ({ machine: request.machine, wanted: "PHASE_RUNNING" }),
    "Machine.Start": ({ request }) => ({ machine: request.machine, wanted: "PHASE_RUNNING" }),
    "Machine.Get": never,
    "Inside.Exec": never,
    "Inside.Call": never,
  });
  client = await connect({ endpoint: "api.virtax.example" });
  await client.machine.setNames("mch_m1", "net0", []).catch(() => {});
  const asked = server.calls.length;
  const stop = new AbortController();
  stop.abort(new Error("enough"));
  const signal = stop.signal;
  const calls: [string, () => Promise<unknown>][] = [
    ["logs, followed", async () => {
      for await (const _ of client!.machine.logs("mch_m1", { follow: true, signal })) void _;
    }],
    ["move", () => client!.machine.move("mch_m1", { signal })],
    ["start, waited for", () => client!.machine.start("mch_m1", { wait: true, signal })],
    ["until", () => client!.machine.until("mch_m1", "running", { signal })],
    ["exec", () => client!.machine.exec("mch_m1", ["true"], { signal })],
    ["a guest's service", () => client!.machine.service("mch_m1", "metrics").unary("Read", new Uint8Array(), { signal })],
  ];
  for (const [what, call] of calls) {
    const started = Date.now();
    const given = await Promise.race([call().then(() => "answered", (error: unknown) => error), new Promise((resolve) => setTimeout(() => resolve("still going"), 2_000))]);
    expect([what, (given as Error).message ?? given]).toEqual([what, "enough"]);
    expect(Date.now() - started).toBeLessThan(1_000);
  }
  expect(server.calls.slice(asked).map((call) => call.method)).toEqual([]);
});
