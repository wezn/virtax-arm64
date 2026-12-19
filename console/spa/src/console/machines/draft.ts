import type { NodeName } from "@/api/types/cluster";
import type { Architecture, BlockName, Bytes, NetName } from "@/api/types/machine";
import { bootBlock, type Described, type Device, type Disk, type DiskId, type Network, type Egress, type Environment, type InterruptController, type NetworkId, type Point, type PointId, type Run, type CredentialId, type Start, type UsesService } from "@/api/types/model";
import { fail, failed, type Failure } from "@/kit/failure";
import { api } from "../console";
import { useKept } from "../current";
import { about } from "../about";

export type Origin = "oci" | "efi" | "point";

export type Boot =
  | { by: "image"; image: string; signIn?: boolean; credential?: CredentialId }
  | { by: "url"; url: string }
  | { by: "disk"; disk?: DiskId }
  | { by: "copy" }
  | { by: "same" };

export type LinedUp = { name: BlockName | NetName } & (
  | { kind: "block"; use: "copy" | "same" }
  | { kind: "net"; network: NetworkId; address?: string; egress?: Egress; names?: string[] }
);

export type Draft = {
  origin: Origin;
  boot: Boot;
  point?: PointId;
  linedUp: LinedUp[];
  cpus?: number;
  memory?: Bytes;
  custom: boolean;
  most?: { cpus?: number; memory?: Bytes };
  run: Run;
  environment: Environment;
  services: UsesService[];
  devices: Device[];
  on?: NodeName;
  architecture?: Architecture;
  interruptController?: InterruptController;
  described: Described;
};

export type Size = { cpus: number; memory: Bytes };

const GiB = 1024 ** 3;

export const sizes: Size[] = [
  { cpus: 1, memory: 1 * GiB },
  { cpus: 2, memory: 4 * GiB },
  { cpus: 4, memory: 8 * GiB },
  { cpus: 8, memory: 16 * GiB },
];

export type Starting = "image" | "disk" | "point" | "efi";

export function startOf(draft: Draft): Starting {
  return draft.origin === "point" ? "point" : draft.boot.by === "image" ? "image" : draft.boot.by === "url" ? "efi" : "disk";
}

const lastNetworkKey = "virtax.lastNetwork";

export function preferredNetwork(networks: Network[]): Network | undefined {
  const last = typeof localStorage === "undefined" ? null : localStorage.getItem(lastNetworkKey);
  const kept = networks.find((network) => network.id === last);
  if (kept) return kept;
  return [...networks].sort((a, b) => String(a.made).localeCompare(String(b.made)))[0];
}

export const blank: Draft = {
  origin: "oci",
  boot: { by: "image", image: "" },
  linedUp: [],
  cpus: sizes[0].cpus,
  memory: sizes[0].memory,
  custom: false,
  run: {},
  environment: {},
  services: [],
  devices: [],
  described: {},
};

export function blankFrom(from?: { point: PointId } | { disk: DiskId }): Draft {
  if (from === undefined) return blank;
  if ("point" in from) return { ...blank, origin: "point", boot: { by: "copy" }, point: from.point };
  return { ...blank, boot: { by: "disk", disk: from.disk } };
}

export function linedUpFor(point: Point): LinedUp[] {
  return point.shape.devices
    .filter((device) => !(device.kind === "block" && device.name === bootBlock))
    .map((device): LinedUp => (device.kind === "block" ? { kind: "block", name: device.name, use: "copy" } : { kind: "net", name: device.name, network: device.network, egress: device.egress, ...(device.names?.length ? { names: device.names } : {}) }));
}

export type Step = { says: string; state: "waiting" | "doing" | "done" | "failed" };

const says = {
  boot: "Make the boot disk",
  bootReady: "Wait for the boot disk to be ready",
  copies: "Make the copies of the point's other disks",
  create: "Create the machine",
} as const;

export function stepsOf(draft: Draft): Step[] {
  const making = draft.boot.by === "image" || draft.boot.by === "url" || draft.boot.by === "copy";
  const copies = draft.origin === "point" && draft.linedUp.some((device) => device.kind === "block" && device.use === "copy");
  return [...(making ? [says.boot, says.bootReady] : []), ...(copies ? [says.copies] : []), says.create].map((one) => ({ says: one, state: "waiting" }));
}

function most(draft: Draft, cpus: number, memory: Bytes): { most?: { cpus: number; memory: Bytes } } {
  if (draft.most?.cpus === undefined && draft.most?.memory === undefined) return {};
  return { most: { cpus: draft.most.cpus ?? cpus, memory: draft.most.memory ?? memory } };
}

function kept(made: string[]): Record<string, unknown> {
  return made.length > 0 ? { kept: made.map((disk) => `disk ${disk} was made and stays`) } : {};
}

async function readied(disk: Disk, made: string[]): Promise<Disk | Failure> {
  const answer = await api.disk.ready({ disk: disk.id });
  if (failed(answer)) return { ...answer, ...kept(made) };
  if (answer.failed !== undefined) return fail("unavailable", "the disk could not be made", { disk: disk.id, why: answer.failed, ...kept(made) });
  return answer;
}

async function nowHas(point: Point, name: BlockName): Promise<DiskId | Failure> {
  const machine = await api.machine.get({ machine: point.of });
  if (failed(machine)) return machine;
  const block = machine.shape.devices.find((device) => device.kind === "block" && device.name === name);
  if (block === undefined || block.kind !== "block") return fail("missing", "the machine the point was taken of no longer has the disk", { machine: point.of, block: name });
  return block.disk;
}

export async function make(draft: Draft, told: (steps: Step[]) => void = () => {}): Promise<{ machine: string } | Failure> {
  const steps = stepsOf(draft);
  const mark = (step: string, state: Step["state"]) => {
    const at = steps.findIndex((one) => one.says === step);
    if (at >= 0) steps[at] = { ...steps[at], state };
    told([...steps]);
  };
  const made: string[] = [];
  const failing = (step: string, failure: Failure): Failure => {
    mark(step, "failed");
    return { ...failure, ...kept(made) };
  };
  told([...steps]);

  const described = draft.described;
  const boot = draft.boot;
  let point: Point | undefined;
  if (draft.origin === "point") {
    if (draft.point === undefined) return fail("invalid", "no point was chosen");
    const answer = await api.point.get({ point: draft.point });
    if (failed(answer)) return failing(steps[0].says, answer);
    point = answer;
  }

  let bootDisk: DiskId;
  if (boot.by === "image" || boot.by === "url" || boot.by === "copy") {
    mark(says.boot, "doing");
    let disk: Disk | Failure;
    if (boot.by === "image") {
      disk = await api.disk.fromImage({
        image: boot.image,
        ...(boot.credential ? { credentials: boot.credential } : {}),
        ...(draft.architecture ? { architecture: draft.architecture } : {}),
        ...described,
      });
    } else if (boot.by === "url") {
      disk = await api.disk.fromUrl({ url: boot.url, ...described });
    } else {
      const from = point?.disks.find((one) => one.name === bootBlock);
      disk = from === undefined ? fail("missing", "the point has no boot disk", { point: draft.point }) : await api.disk.copy({ disk: from.disk, ...described });
    }
    if (failed(disk)) return failing(says.boot, disk);
    made.push(disk.id);
    mark(says.boot, "done");
    mark(says.bootReady, "doing");
    const ready = await readied(disk, made);
    if (failed(ready)) return failing(says.bootReady, ready);
    mark(says.bootReady, "done");
    bootDisk = disk.id;
  } else if (boot.by === "same") {
    const disk = point === undefined ? fail("invalid", "no point was chosen") : await nowHas(point, bootBlock);
    if (failed(disk)) return failing(says.create, disk);
    bootDisk = disk;
  } else {
    if (boot.disk === undefined) return failing(says.create, fail("invalid", "no boot disk was chosen"));
    bootDisk = boot.disk;
  }

  const blocks: Device[] = [];
  if (point !== undefined) {
    const copying = draft.linedUp.some((device) => device.kind === "block" && device.use === "copy");
    if (copying) mark(says.copies, "doing");
    for (const device of draft.linedUp) {
      if (device.kind === "net") {
        blocks.push({ kind: "net", name: device.name, network: device.network, address: device.address, egress: device.egress, ...(device.names?.length ? { names: device.names } : {}) });
        continue;
      }
      if (device.use === "same") {
        const disk = await nowHas(point, device.name);
        if (failed(disk)) return failing(copying ? says.copies : says.create, disk);
        blocks.push({ kind: "block", name: device.name, disk });
        continue;
      }
      const from = point.disks.find((one) => one.name === device.name);
      if (from === undefined) return failing(says.copies, fail("missing", "the point has no disk of this name", { point: point.id, block: device.name }));
      const copy = await api.disk.copy({ disk: from.disk, ...described });
      if (failed(copy)) return failing(says.copies, copy);
      made.push(copy.id);
      const ready = await readied(copy, made);
      if (failed(ready)) return failing(says.copies, ready);
      blocks.push({ kind: "block", name: device.name, disk: copy.id });
    }
    if (copying) mark(says.copies, "done");
  }

  mark(says.create, "doing");
  const cpus = draft.cpus ?? 1;
  const memory = draft.memory ?? 1024 ** 3;
  const inside = {
    ...draft.run,
    ...draft.environment,
    ...(draft.services.length > 0 ? { services: draft.services } : {}),
  };
  const start: Start =
    draft.origin === "point"
      ? { from: { point: draft.point as PointId, disk: bootDisk } }
      : draft.origin === "efi"
        ? { from: { kind: "efi", disk: bootDisk, ...(draft.architecture ? { architecture: draft.architecture } : {}) }, cpus, memory, ...most(draft, cpus, memory) }
        : { from: { kind: "oci", disk: bootDisk, ...(draft.interruptController ? { interruptController: draft.interruptController } : {}) }, cpus, memory, ...most(draft, cpus, memory), ...inside };
  const placed = await api.machine.create({ ...start, ...described, devices: [...blocks, ...draft.devices], on: draft.on });
  if (failed(placed)) return failing(says.create, placed);
  mark(says.create, "done");
  const firstNet = draft.devices.find((device) => device.kind === "net");
  if (firstNet?.kind === "net" && typeof localStorage !== "undefined") localStorage.setItem(lastNetworkKey, firstNet.network);
  return { machine: placed.id };
}

export function useFreeDisks(): Disk[] {
  const disks = useKept(() => api.disk.list({ frozen: false, unused: true }), about.disk, []);
  return disks.state === "ready" ? disks.value.disks.filter((disk) => disk.ready) : [];
}

export function useNetworks(): Network[] {
  const listed = useKept(() => api.network.list({}), about.network, []);
  return listed.state === "ready" ? listed.value.networks : [];
}

export function useWorkers(): NodeName[] {
  const nodes = useKept(() => api.cluster.nodes({}), about.node, []);
  if (nodes.state !== "ready") return [];
  return nodes.value.members
    .filter((member) => member.kind === "worker" && member.membership === "serving" && member.placement === "included" && member.health === "alive")
    .map((member) => member.name);
}
