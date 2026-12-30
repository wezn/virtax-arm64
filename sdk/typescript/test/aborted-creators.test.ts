import { afterEach, expect, test } from "bun:test";
import { GiB, connect, type Client } from "virtax";
import { fake, type Fake } from "../src/testing/fake.js";

let server: Fake | undefined;
let client: Client | undefined;

afterEach(async () => {
  await client?.close();
  await server?.close();
  client = undefined;
  server = undefined;
});

/** A call given a signal aborted already asks nothing (client/client.ts): a disk made or a point taken and waited for is never made, so nothing is left behind that the caller was never told of. */
test("the disks' makers and capture, waited for with a signal aborted already, make nothing and fail with its reason", async () => {
  const made = { size: GiB(1), ready: false };
  server = await fake({
    "Machine.Names": () => ({}),
    "Disk.Create": () => ({ id: "dsk_d1", ...made }),
    "Disk.Copy": () => ({ id: "dsk_d2", ...made }),
    "Disk.FromImage": () => ({ id: "dsk_d3", ...made }),
    "Disk.FromUrl": () => ({ id: "dsk_d4", ...made }),
    "Machine.Capture": () => ({ id: "pnt_p1", of: "mch_m1", shape: { kind: "KIND_OCI", cpus: 1, memory: GiB(1), devices: [] }, disks: [], ready: false }),
  });
  client = await connect({ endpoint: "api.virtax.example" });
  await client.machine.setNames("mch_m1", "net0", []).catch(() => {});
  const asked = server.calls.length;
  const stop = new AbortController();
  stop.abort(new Error("enough"));
  const waiting = { wait: true, signal: stop.signal } as const;
  const calls: [string, () => Promise<unknown>][] = [
    ["disk.create", () => client!.disk.create({ size: GiB(1) }, waiting)],
    ["disk.copy", () => client!.disk.copy("dsk_d0", {}, waiting)],
    ["disk.fromImage", () => client!.disk.fromImage("docker.io/library/busybox:1.37", {}, waiting)],
    ["disk.fromUrl", () => client!.disk.fromUrl("https://example.com/os.raw", {}, waiting)],
    ["machine.capture", () => client!.machine.capture("mch_m1", {}, waiting)],
  ];
  for (const [what, call] of calls) {
    const given = await call().then(() => "answered", (error: unknown) => error);
    expect([what, (given as Error).message ?? given]).toEqual([what, "enough"]);
  }
  expect(server.calls.slice(asked).map((call) => call.method)).toEqual([]);
});
