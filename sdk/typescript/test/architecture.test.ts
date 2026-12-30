import { afterEach, expect, test } from "bun:test";
import { connect, GiB, VirtaxError, type Client, type CreateEfi, type CreateOci } from "virtax";
import { control, type Control } from "../src/testing/control.js";

let cluster: Control | undefined;
let client: Client | undefined;

afterEach(async () => {
  await client?.close();
  await cluster?.close();
  cluster = undefined;
  client = undefined;
});

async function serve(options: Parameters<typeof control>[0] = {}): Promise<Client> {
  cluster = await control(options);
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  return client;
}

async function refusal(promise: Promise<unknown>): Promise<VirtaxError["failure"]> {
  const error = await promise.then(
    () => undefined,
    (caught: unknown) => caught,
  );
  expect(error).toBeInstanceOf(VirtaxError);
  return (error as VirtaxError).failure;
}

const asked = (method: string): Record<string, any>[] => cluster!.server.calls.filter((call) => call.method === method).map((call) => call.request as Record<string, any>);

test("a disk from an image is of the variant asked for, and of x86-64 when none is", async () => {
  const c = await serve();
  const arm = await c.disk.fromImage("docker.io/library/nginx:1.29", { architecture: "arm64" });
  const plain = await c.disk.fromImage("docker.io/library/nginx:1.29");
  expect(arm.architecture).toBe("arm64");
  expect(plain.architecture).toBe("x86-64");
  const [first, second] = asked("Disk.FromImage");
  expect(first!["architecture"]).toBe("ARCHITECTURE_ARM64");
  expect(second!["architecture"]).toBeUndefined();
  const image = await c.image.oci("docker.io/library/nginx:1.29", { architecture: "arm64" });
  expect((await c.disk.get(image.disk)).architecture).toBe("arm64");
  expect(asked("Disk.FromImage")[2]!["architecture"]).toBe("ARCHITECTURE_ARM64");
});

test("a machine needs its boot disk's architecture, an efi machine the one said, and one from a point the point's", async () => {
  const c = await serve();
  const arm = await c.image.oci("docker.io/library/nginx:1.29", { architecture: "arm64" });
  const machine = await c.machine.create({ from: arm, cpus: 1, memory: GiB(1) });
  expect(machine.needs).toEqual({ architecture: "arm64", interruptController: "gic-v3" });
  const point = await c.machine.capture(machine);
  expect(point.needs).toEqual({ architecture: "arm64", interruptController: "gic-v3" });

  const raw = () => c.image.efi({ url: "https://images.example/win.raw" });
  const efi = await c.machine.create({ from: await raw(), cpus: 1, memory: GiB(1), architecture: "x86-64" });
  expect(efi.needs.architecture).toBe("x86-64");
  expect(asked("Machine.Create").at(-1)!["start"]["efi"]["architecture"]).toBe("ARCHITECTURE_X86_64");
  const unsaid = await c.machine.create({ from: await raw(), cpus: 1, memory: GiB(1) });
  expect(unsaid.needs.architecture).toBe("x86-64");
  expect(asked("Machine.Create").at(-1)!["start"]["efi"]["architecture"]).toBeUndefined();

  expect(await refusal(c.machine.create({ from: await raw(), cpus: 1, memory: GiB(1), architecture: "arm64" }))).toEqual({
    class: "unavailable",
    code: "no-firmware-there",
    architecture: "arm64",
    message: "efi machines of arm64 are not there yet: the firmware for them is not part of virtax",
  });
  const spare = await c.image.oci("docker.io/library/nginx:1.29", { architecture: "arm64" });
  expect(await refusal(c.machine.create({ from: { kind: "efi", disk: spare.disk }, cpus: 1, memory: GiB(1), architecture: "x86-64" }))).toEqual({
    class: "conflict",
    code: "other-architecture",
    disk: spare.disk,
    diskArchitecture: "arm64",
    machine: "x86-64",
    message: "the boot disk is of another architecture than the machine",
  });
});

test("an oci machine and one from a point take no architecture: it is their disk's or their point's", () => {
  const oci: CreateOci = { from: { kind: "oci", disk: "dsk_a", defaults: { command: [], args: [], env: {} } } };
  const efi: CreateEfi = { from: { kind: "efi", disk: "dsk_b" }, architecture: "arm64" };
  // @ts-expect-error an oci machine is of its boot disk's architecture
  const wrong: CreateOci = { ...oci, architecture: "arm64" };
  expect([oci, efi, wrong]).toHaveLength(3);
});

test("each node says its architecture, and the totals say each architecture's", async () => {
  const c = await serve();
  const nodes = await c.node.list();
  expect(nodes.map((one) => [one.name, one.kind === "worker" ? one.has?.architecture : one.architecture])).toEqual([
    ["control-1", "x86-64"],
    ["worker-1", "x86-64"],
    ["worker-2", "x86-64"],
    ["ingress-1", "x86-64"],
  ]);
  expect((await c.cluster.totals()).byArchitecture.map((one) => [one.architecture, one.workers])).toEqual([["x86-64", 2]]);
});

test("a control of a build before architectures is read without a fault: what it does not say is not there, and a machine is x86-64", async () => {
  const c = await serve({
    handlers: {
      "Cluster.Nodes": () => ({ controls: [{ name: "control-1", at: "127.0.0.1" }], members: [{ node: { worker: { name: "worker-1", at: "10.0.0.11" } }, membership: "MEMBERSHIP_SERVING", health: "HEALTH_ALIVE" }], leader: "control-1" }),
      "Cluster.Totals": () => ({ workers: 1, machines: 0, cpus: 8, memory: 0, memory_used: 0, pool: 0, pool_used: 0 }),
      "Disk.Get": () => ({ id: "dsk_old", size: 1024 ** 3, ready: true, says: { image: "docker.io/library/nginx:1.29", command: [], args: [], env: {} } }),
    },
  });
  const [control, worker] = await c.node.list();
  expect("architecture" in control!).toBe(false);
  expect("has" in worker!).toBe(false);
  expect((await c.cluster.totals()).byArchitecture).toEqual([]);
  expect("architecture" in (await c.disk.get("dsk_old"))).toBe(false);
  const image = await c.image.oci("docker.io/library/nginx:1.29");
  const machine = await c.machine.create({ from: image, cpus: 1, memory: GiB(1) });
  delete (cluster!.state.machines.get(machine.id) as Record<string, unknown>)["needs"];
  expect((await c.machine.get(machine)).needs).toEqual({ architecture: "x86-64" });
});

test("an arm64 oci machine has the interrupt controller said, a gic-v2 at most 8 processors, and an x86-64 one none", async () => {
  const c = await serve();
  const arm = () => c.image.oci("docker.io/library/nginx:1.29", { architecture: "arm64" });
  const v2 = await c.machine.create({ from: await arm(), cpus: 4, memory: GiB(1), interruptController: "gic-v2" });
  expect(v2.needs).toEqual({ architecture: "arm64", interruptController: "gic-v2" });
  expect(asked("Machine.Create").at(-1)!["start"]["oci"]["interrupt_controller"]).toBe("INTERRUPT_CONTROLLER_GIC_V2");
  expect((await c.machine.capture(v2)).needs.interruptController).toBe("gic-v2");
  expect(await refusal(c.machine.create({ from: await arm(), cpus: 4, most: { cpus: 16, memory: GiB(2) }, memory: GiB(1), interruptController: "gic-v2" }))).toEqual({
    class: "invalid",
    code: "gic-v2-processors",
    cpus: 16,
    message: "a machine with a gic-v2 has at most 8 processors",
  });
  const x86 = await c.image.oci("docker.io/library/nginx:1.29");
  expect(await refusal(c.machine.create({ from: x86, cpus: 1, memory: GiB(1), interruptController: "gic-v3" }))).toEqual({
    class: "invalid",
    code: "no-interrupt-controller-there",
    architecture: "x86-64",
    message: "only an arm64 machine has an interrupt controller to choose",
  });
  const plain = await c.machine.create({ from: await c.image.oci("docker.io/library/nginx:1.29"), cpus: 1, memory: GiB(1) });
  expect(plain.needs).toEqual({ architecture: "x86-64" });
});

test("an efi machine and one from a point take no interrupt controller, by their types", () => {
  // @ts-expect-error an efi machine has no interrupt controller to choose
  const efi: CreateEfi = { from: { kind: "efi", disk: "dsk_b" }, interruptController: "gic-v2" };
  expect(efi).toBeDefined();
});

test("a worker says the interrupt controllers it gives", async () => {
  const c = await serve({
    handlers: {
      "Cluster.Nodes": () => ({
        controls: [],
        members: [
          { node: { worker: { name: "pi-one", at: "10.0.0.11" } }, has: { architecture: "ARCHITECTURE_ARM64", interrupt_controllers: ["INTERRUPT_CONTROLLER_GIC_V2"] }, membership: "MEMBERSHIP_SERVING", health: "HEALTH_ALIVE" },
          { node: { worker: { name: "x86", at: "10.0.0.12" } }, has: { architecture: "ARCHITECTURE_X86_64" }, membership: "MEMBERSHIP_SERVING", health: "HEALTH_ALIVE" },
        ],
        leader: "control-1",
      }),
    },
  });
  const [pi, x86] = await c.node.list();
  expect(pi!.has).toEqual({ architecture: "arm64", interruptControllers: ["gic-v2"] });
  expect(x86!.has).toEqual({ architecture: "x86-64" });
});

test("a machine of more than 64 processors, to start with or as its most, of either architecture, is refused and nothing is made", async () => {
  const c = await serve();
  const refused = (cpus: number) => ({ class: "invalid", code: "too-many-processors", cpus, message: "a machine has at most 64 processors" }) as const;
  const x86 = await c.image.oci("docker.io/library/nginx:1.29");
  const arm = await c.image.oci("docker.io/library/nginx:1.29", { architecture: "arm64" });
  const before = (await c.machine.list()).length;
  expect(await refusal(c.machine.create({ from: x86, cpus: 65, memory: GiB(1) }))).toEqual(refused(65));
  expect(await refusal(c.machine.create({ from: x86, cpus: 1, most: { cpus: 128, memory: GiB(2) }, memory: GiB(1) }))).toEqual(refused(128));
  expect(await refusal(c.machine.create({ from: arm, cpus: 2, most: { cpus: 65, memory: GiB(2) }, memory: GiB(1) }))).toEqual(refused(65));
  expect((await c.machine.list()).length).toBe(before);
  const most = await c.machine.create({ from: x86, cpus: 1, most: { cpus: 64, memory: GiB(2) }, memory: GiB(1) });
  expect(most.shape.most?.cpus).toBe(64);
});
