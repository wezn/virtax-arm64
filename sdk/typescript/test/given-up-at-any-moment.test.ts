import { afterEach, expect, test } from "bun:test";
import * as grpc from "@grpc/grpc-js";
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
/** A duplex that is answered at once and then never again, until its caller goes. */
const opensAndWaits = (call: grpc.ServerDuplexStream<any, any>) =>
  new Promise<void>((resolve) => {
    call.once("data", () => call.sendMetadata(new grpc.Metadata()));
    call.on("cancelled", () => resolve());
    call.on("finish", () => resolve());
  });

/** How a call given up ends: "given up" when it fails with the signal's reason, "ended" when it ends of itself, "still going" when it does neither within a second. */
async function ending(work: Promise<unknown>): Promise<string> {
  return Promise.race([
    work.then(
      () => "ended",
      (error: unknown) => ((error as Error).message === "enough" ? "given up" : (error as Error).message),
    ),
    new Promise<string>((resolve) => setTimeout(() => resolve("still going"), 1_000)),
  ]);
}

const drained = async (stream: AsyncIterable<unknown>) => {
  for await (const _ of stream) void _;
};

/** A call given up by its caller at any moment ends as given up (client/client.ts): here the moment just after it is made, while the connection is up and the call is not yet open. One given up before it was sent asks nothing. */
test("each kind of call given up just after it is made ends then and there, and asks nothing it had not sent", async () => {
  server = await fake({
    "Machine.Move": never,
    "Inside.Logs": never,
    "Cluster.Leadership": never,
    "Inside.Exec": opensAndWaits,
    "Inside.Tunnel": opensAndWaits,
    "Inside.Call": opensAndWaits,
    "Machine.Names": () => ({}),
  });
  client = await connect({ endpoint: "api.virtax.example" });
  await client.machine.setNames("mch_m1", "net0", []).catch(() => {});
  const asked = server.calls.length;
  const kinds: [string, (signal: AbortSignal) => Promise<unknown>, string][] = [
    ["a move", (signal) => client!.machine.move("mch_m1", { signal }), "given up"],
    ["logs followed", (signal) => drained(client!.machine.logs("mch_m1", { follow: true, signal })), "ended"],
    ["the leadership", (signal) => drained(client!.cluster.leadership({ signal })), "ended"],
    ["an exec", (signal) => client!.machine.exec("mch_m1", ["cat"], { signal }), "given up"],
    ["a tunnel read", async (signal) => drained((await client!.machine.tunnel("mch_m1", 80, { signal })).output), "ended"],
    ["a guest's service", (signal) => client!.machine.service("mch_m1", "metrics").unary("Read", new Uint8Array(), { signal }), "given up"],
  ];
  for (const [what, call, ends] of kinds) {
    const stop = new AbortController();
    const going = call(stop.signal);
    stop.abort(new Error("enough"));
    expect([what, await ending(going)]).toEqual([what, ends]);
  }
  expect(server.calls.slice(asked).map((call) => call.method)).not.toContain("Machine.Move");
});

/** Given up while the client still waits for a connection (here its API has gone away, and the client waits for one to answer): the wait ends then, not when the connection would next be tried. */
test("a call given up while its connection is slow to open ends at once", async () => {
  server = await fake({ "Machine.Names": () => ({}) });
  client = await connect({ endpoint: "api.virtax.example" });
  await client.machine.setNames("mch_m1", "net0", []).catch(() => {});
  await server.close();
  server = undefined;
  const stop = new AbortController();
  const going = client.machine.move("mch_m1", { signal: stop.signal });
  await Bun.sleep(100);
  const started = Date.now();
  stop.abort(new Error("enough"));
  expect(await ending(going)).toBe("given up");
  expect(Date.now() - started).toBeLessThan(300);
});
