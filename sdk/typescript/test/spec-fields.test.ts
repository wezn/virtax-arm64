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

const made = { seconds: 1_798_761_600, nanos: 0 };
const at = new Date(1_798_761_600_000);
const shape = { cpus: 1, memory: 1 << 30, kind: "KIND_OCI", devices: [{ block: { name: "boot", disk: "dsk_frozen" } }] };

/** A disk, a machine, a point and a network say what the spec and the API say of them (machine/model.ts Disk and Made, cluster/cluster.ts Placed): each when it was made; a disk what its image says and why it could not be made; a machine the point it carries on from and how long it is given to shut down. */
test("each thing read says what the spec and the API say of it", async () => {
  server = await fake({
    "Disk.Get": () => ({
      id: "dsk_d1",
      size: 1 << 30,
      ready: false,
      frozen: false,
      made,
      failed: "the image has no variant of x86-64",
      says: { image: "docker.io/library/nginx:1.29", command: ["/usr/bin/nginx"], args: ["-g", "daemon off;"], env: { PATH: "/usr/bin" }, workdir: "/", stop_signal: "SIGQUIT" },
    }),
    "Machine.Get": () => ({ id: "mch_m1", shape, phase: "PHASE_RUNNING", wanted: "PHASE_STOPPED", on: "worker-0", made, from: "pnt_p1", gently: 30 }),
    "Point.Get": () => ({ id: "pnt_p1", of: "mch_m1", shape, disks: [{ name: "boot", disk: "dsk_frozen" }], ready: true, made }),
    "Network.Get": () => ({ id: "net_n1", name: "office", made }),
  });
  client = await connect({ endpoint: "api.virtax.example" });
  const disk = await client.disk.get("dsk_d1");
  expect([disk.made, disk.failed]).toEqual([at, "the image has no variant of x86-64"]);
  expect(disk.says).toEqual({ image: "docker.io/library/nginx:1.29", command: ["/usr/bin/nginx"], args: ["-g", "daemon off;"], env: { PATH: "/usr/bin" }, workdir: "/", stopSignal: "SIGQUIT" });
  const machine = await client.machine.get("mch_m1");
  expect([machine.made, machine.from, machine.gently]).toEqual([at, "pnt_p1", 30]);
  expect((await client.point.get("pnt_p1")).made).toEqual(at);
  expect((await client.network.get("net_n1")).made).toEqual(at);
});

test("what the API leaves out is not there", async () => {
  server = await fake({
    "Disk.Get": () => ({ id: "dsk_d1", size: 1 << 30, ready: true, frozen: false, made }),
    "Machine.Get": () => ({ id: "mch_m1", shape, phase: "PHASE_RUNNING", wanted: "PHASE_RUNNING", on: "worker-0", made }),
  });
  client = await connect({ endpoint: "api.virtax.example" });
  const disk = await client.disk.get("dsk_d1");
  expect(["says" in disk, "failed" in disk]).toEqual([false, false]);
  const machine = await client.machine.get("mch_m1");
  expect(["from" in machine, "gently" in machine]).toEqual([false, false]);
});
