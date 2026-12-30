import { afterEach, expect, test } from "bun:test";
import { connect, type Client } from "virtax";
import { control, type Control } from "virtax/testing";

// A list of every machine is one answer: a cluster of a few thousand machines answers more than grpc-js's default
// 4 MiB, and the list is read whole all the same.

let cluster: Control | undefined;
let client: Client | undefined;

afterEach(async () => {
  await client?.close();
  await cluster?.close();
});

test("a list past 4 MiB is read whole", async () => {
  const count = 3_000;
  const machines = Array.from({ length: count }, (_, at) => ({
    id: `mch_${String(at).padStart(20, "0")}`,
    name: "web",
    on: "worker-1",
    phase: "PHASE_STOPPED",
    wanted: "PHASE_STOPPED",
    made: { seconds: 1_796_000_000, nanos: 0 },
    shape: { cpus: 1, memory: 1 << 30, kind: "KIND_OCI", devices: [] },
    labels: { note: "x".repeat(2048) },
  }));
  cluster = await control({ handlers: { "Machine.List": () => ({ machines }) } });
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  const listed = await client.machine.list();
  expect(listed.length).toBe(count);
});

test("a request past what control reads is exhausted, as in every SDK", async () => {
  // Control's tonic refuses a request past what it reads with OUT_OF_RANGE, in these words (rules/grpc `tooLong`).
  // The fake here is grpc-js's server, which would refuse it with a status of its own, so the handler says control's.
  const grpc = await import("@grpc/grpc-js");
  cluster = await control({
    handlers: {
      "Machine.List": () => {
        throw Object.assign(new Error("Error, decoded message length too large: found 5242890 bytes, the limit is: 4194304 bytes"), { code: grpc.status.OUT_OF_RANGE, details: "Error, decoded message length too large: found 5242890 bytes, the limit is: 4194304 bytes", metadata: new grpc.Metadata() });
      },
    },
  });
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  const refused = await client.machine.list().then(
    () => undefined,
    (error: unknown) => (error as { failure?: { class?: string } }).failure?.class,
  );
  expect(refused).toBe("exhausted");
});
