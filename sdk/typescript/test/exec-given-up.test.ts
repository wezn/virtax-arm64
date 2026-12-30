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

const encoder = new TextEncoder();

/** A command or a guest's service that writes the first part of its answer and then nothing more, until the call is cut. */
const writesPart = (answer: object) => (call: grpc.ServerDuplexStream<any, any>) =>
  new Promise<void>((resolve) => {
    call.once("data", () => {
      call.sendMetadata(new grpc.Metadata());
      call.write(answer);
    });
    call.on("cancelled", () => resolve());
    call.on("finish", () => resolve());
  });

/** A call to a command or a guest's service that the caller gives up fails as given up, and never answers as if it had ended or were whole (client/client.ts). */
test("an exec, a process and a guest's service given up by their signal fail with its reason, never answering what had come", async () => {
  server = await fake({
    "Inside.Exec": writesPart({ output: encoder.encode("part of a dump") }),
    "Inside.Call": writesPart({ bytes: encoder.encode("part of an answer") }),
  });
  client = await connect({ endpoint: "api.virtax.example" });
  const given = (stop: AbortController, call: Promise<unknown>) => {
    setTimeout(() => stop.abort(new Error("enough")), 200);
    return Promise.race([call.then((answer) => ({ answer }), (error: unknown) => error), new Promise((resolve) => setTimeout(() => resolve("still going"), 3_000))]);
  };

  let stop = new AbortController();
  expect(((await given(stop, client.machine.exec("mch_m1", ["pg_dump", "app"], { signal: stop.signal }))) as Error).message).toBe("enough");

  stop = new AbortController();
  const process = await client.machine.spawn("mch_m1", ["pg_dump", "app"], { signal: stop.signal });
  const exit = given(stop, process.exit);
  const output = (async () => {
    for await (const _ of process.output) void _;
  })().then(() => "ended", (error: unknown) => (error as Error).message);
  expect(((await exit) as Error).message).toBe("enough");
  expect(await output).toBe("enough");

  stop = new AbortController();
  const metrics = client.machine.service("mch_m1", "metrics");
  expect(((await given(stop, metrics.unary("Read", new Uint8Array(), { signal: stop.signal }))) as Error).message).toBe("enough");
});

/** A tunnel or a console has no answer a caller could take for whole, and giving it up or closing it is how a caller ends one: what is read of it ends where it is, quietly, while a command given up still fails with the reason. */
test("a tunnel and a console given up by their signal or closed while read end quietly; an exec still fails with the reason", async () => {
  server = await fake({
    "Inside.Tunnel": writesPart({ bytes: encoder.encode("part of a page") }),
    "Machine.Console": writesPart({ bytes: encoder.encode("login: ") }),
    "Inside.Exec": writesPart({ output: encoder.encode("part of a dump") }),
  });
  client = await connect({ endpoint: "api.virtax.example" });
  const read = async (output: AsyncIterable<Uint8Array>) => {
    let bytes = 0;
    for await (const chunk of output) bytes += chunk.length;
    return bytes;
  };
  const ended = (reading: Promise<number>) =>
    Promise.race([reading.then((bytes) => ({ ended: bytes > 0 }), (error: unknown) => (error as Error).message), new Promise((resolve) => setTimeout(() => resolve("still going"), 3_000))]);
  const opens = [
    ["tunnel", (signal?: AbortSignal) => client!.machine.tunnel("mch_m1", 8080, signal ? { signal } : {})],
    ["console", (signal?: AbortSignal) => client!.machine.console("mch_m1", signal ? { signal } : {})],
  ] as const;
  for (const [what, open] of opens) {
    const stop = new AbortController();
    const given = await open(stop.signal);
    setTimeout(() => stop.abort(new Error("enough")), 200);
    expect([what, "given up", await ended(read(given.output))]).toEqual([what, "given up", { ended: true }]);
    const closed = await open();
    setTimeout(() => void closed.close(), 200);
    expect([what, "closed", await ended(read(closed.output))]).toEqual([what, "closed", { ended: true }]);
  }
  const stop = new AbortController();
  setTimeout(() => stop.abort(new Error("enough")), 200);
  expect(await client.machine.exec("mch_m1", ["pg_dump", "app"], { signal: stop.signal }).then(() => "answered", (error: unknown) => (error as Error).message)).toBe("enough");
});
