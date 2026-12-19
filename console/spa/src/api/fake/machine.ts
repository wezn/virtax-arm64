import type { Api } from "../api";
import type { NodeName, Placed } from "../types/cluster";
import type { NoSuchNode, NotWorker } from "../types/control";
import type { Chunk } from "../types/init";
import type { Architecture, BlockName, MachineAddress, MachineId, NetName, NoSuchMachine, Phase, WrongPhase } from "../types/machine";
import { needed, type AddressTaken, type GicV2Processors, type InterruptController, type Needs, type NoInterruptControllerThere, type NotOfTheNetwork, type OtherArchitecture, type Size, type Device, type DiskFrozen, type DiskInUse, type Inside, type NoRoom, type NoSuchDisk, type NoSuchNetwork, type NoSuchSecret, type NoSuchStore, type NotReady, type SecretRef } from "../types/model";
import type { NoSuchGuestService } from "../types/services";
import { read, stream, write, type Ctx } from "./answer";
import { diskFrozen, noSuchDisk, secretMissing, user } from "./disk";
import { bootLog, seedLogs, treeOf } from "./logs";
import { noSuchNetwork } from "./network";
import { noSuchPoint } from "./point";
import { lacks, move, moving, place, want } from "./phases";
import { shell } from "./shell";
import { changed, describe, described, emit, id, later, matches, now, type World } from "./state";
import { decode, encode } from "./tree";

export const noSuchMachine = (machine: MachineId): NoSuchMachine => ({ failure: "missing", reason: "no such machine", machine });
export const wrongPhase = (phase: Phase): WrongPhase => ({ failure: "conflict", reason: "the machine cannot do this in the phase it is in", phase });
const noRoom: NoRoom = { failure: "exhausted", reason: "no worker has room for the machine" };

/** The interrupt controller of a new arm64 machine that says none: gic-v3 where any arm64 worker gives one, gic-v2 where arm64 workers are members and none does. */
function controllerNotSaid(world: World): InterruptController {
  const arm = world.members.filter((member) => member.kind === "worker" && member.has?.architecture === "arm64");
  if (arm.some((member) => member.kind === "worker" && (member.has?.interruptControllers ?? ["gic-v3"]).includes("gic-v3"))) return "gic-v3";
  return arm.length > 0 ? "gic-v2" : "gic-v3";
}

const otherArchitecture = (disk: string, diskArchitecture: Architecture, machine: Architecture): OtherArchitecture => ({
  failure: "conflict",
  reason: "the boot disk is of another architecture than the machine",
  disk,
  diskArchitecture,
  machine,
});

export function addressTaken(world: World, address: MachineAddress): AddressTaken | undefined {
  const taken = world.machines.some((machine) => machine.shape.devices.some((device) => device.kind === "net" && device.address === address));
  return taken ? { failure: "conflict", reason: "another net in the cluster has the address", address } : undefined;
}

/** The block every net's address comes from in the fake: no network of it has a range of its own. */
const BLOCK = "10.20.0.0/16";

/** A given address a net may have: one of the block, not its own address, its gateway's or its last. */
export function notOfTheNetwork(address: MachineAddress): NotOfTheNetwork | undefined {
  const refused: NotOfTheNetwork = { failure: "invalid", reason: "the address is not one of the network's range", address, range: BLOCK };
  const parts = address.split(".");
  if (parts.length !== 4 || parts.some((part) => !/^(0|[1-9][0-9]{0,2})$/.test(part) || Number(part) > 255)) return refused;
  const at = parts.reduce((sum, part) => sum * 256 + Number(part), 0);
  const [start, length] = BLOCK.split("/");
  const first = start.split(".").reduce((sum, part) => sum * 256 + Number(part), 0);
  const last = first + 2 ** (32 - Number(length)) - 1;
  return at < first + 2 || at >= last ? refused : undefined;
}

export function freeAddress(world: World): MachineAddress {
  for (;;) {
    const address = `10.20.${Math.floor(Math.random() * 4)}.${2 + Math.floor(Math.random() * 250)}`;
    if (!addressTaken(world, address)) return address;
  }
}

type DeviceTrouble = NoSuchDisk | NotReady | DiskInUse | DiskFrozen | NoSuchNetwork | AddressTaken | NotOfTheNetwork;

function checkDevice(world: World, device: Device, self?: MachineId): DeviceTrouble | undefined {
  if (device.kind === "block") {
    const disk = world.disks.find((each) => each.id === device.disk);
    if (!disk) return noSuchDisk(device.disk);
    if (!disk.ready) return { failure: "conflict", reason: "it is still being made", disk: disk.id };
    if (disk.frozen) return diskFrozen(disk.id);
    const machine = user(world, disk.id);
    if (machine && machine !== self) return { failure: "conflict", reason: "a machine has the disk as a block", disk: disk.id, machine };
    return undefined;
  }
  if (!world.networks.some((each) => each.id === device.network)) return noSuchNetwork(device.network);
  if (device.address) return notOfTheNetwork(device.address) ?? addressTaken(world, device.address);
  return undefined;
}

function withAddress(world: World, device: Device): Device {
  if (device.kind === "net" && !device.address) return { ...device, address: freeAddress(world) };
  return { ...device };
}

function secretTrouble(world: World, inside: Inside | undefined): NoSuchStore | NoSuchSecret | NoSuchGuestService | undefined {
  if (!inside) return undefined;
  const refs: SecretRef[] = [];
  for (const value of Object.values(inside.env ?? {})) if (typeof value !== "string") refs.push(value);
  for (const file of inside.files ?? []) refs.push(file.secret);
  for (const store of inside.envFrom ?? []) if (!world.stores.some((each) => each.id === store)) return { failure: "missing", reason: "no such secret store", store };
  for (const ref of refs) {
    if (!world.stores.some((each) => each.id === ref.store)) return { failure: "missing", reason: "no such secret store", store: ref.store };
    const missing = secretMissing(world, ref);
    if (missing) return missing;
  }
  for (const uses of inside.services ?? []) {
    if (!world.guestServices.some((each) => each.name === uses.service)) return { failure: "missing", reason: "the configuration has no such guest service", service: uses.service };
  }
  return undefined;
}

function node(world: World, name: NodeName): NoSuchNode | NotWorker | undefined {
  const member = world.members.find((each) => each.name === name);
  if (member?.kind === "worker") return undefined;
  if (member || world.controls.some((each) => each.name === name)) return { failure: "invalid", reason: "the node is not a worker", node: name };
  return { failure: "missing", reason: "no such node", node: name };
}

export function found(world: World, machine: MachineId): Placed | NoSuchMachine {
  return world.machines.find((each) => each.id === machine) ?? noSuchMachine(machine);
}

function phased(world: World, machine: MachineId, allowed: Phase[]): Placed | NoSuchMachine | WrongPhase {
  const placed = world.machines.find((each) => each.id === machine);
  if (!placed) return noSuchMachine(machine);
  if (moving(placed) || !allowed.includes(placed.phase)) return wrongPhase(placed.phase);
  return placed;
}

export function machineArea(ctx: Ctx): Api["machine"] {
  return {
    create: (request) =>
      write(ctx, (world) => {
        const extra = request.devices ?? [];
        const names = new Set<BlockName | NetName>(["boot"]);
        for (const device of extra) {
          if (names.has(device.name)) return { failure: "invalid" as const, reason: "two devices of a machine have the same name" as const, name: device.name };
          names.add(device.name);
        }
        const from = request.from;
        const boot = world.disks.find((each) => each.id === from.disk);
        if (!boot) return noSuchDisk(from.disk);
        let kind: "oci" | "efi";
        let size: { cpus: number; memory: number; most?: { cpus: number; memory: number } };
        let inside: Inside | undefined;
        let devices: Device[];
        let inherit = {};
        let needs: Architecture = "x86-64";
        let controller: InterruptController | undefined;
        if ("point" in from) {
          const point = world.points.find((each) => each.id === from.point);
          if (!point) return noSuchPoint(from.point);
          if (!point.ready && !world.machines.some((each) => each.id === point.of)) return { failure: "conflict" as const, reason: "it is still being made" as const, point: point.id };
          kind = point.shape.kind;
          needs = needed(point);
          controller = point.needs?.interruptController ?? (needs === "arm64" ? "gic-v3" : undefined);
          if (boot.architecture !== undefined && boot.architecture !== needs) return otherArchitecture(boot.id, boot.architecture, needs);
          size = { cpus: point.shape.cpus, memory: point.shape.memory, most: point.shape.most };
          const source = world.machines.find((each) => each.id === point.of);
          inside = source?.inside ? structuredClone(source.inside) : undefined;
          inherit = { labels: point.labels, tags: point.tags };
          for (const device of extra) {
            const had = point.shape.devices.find((each) => each.name === device.name);
            if (!had || had.kind !== device.kind) return { failure: "conflict" as const, reason: "the devices do not line up with the point the machine is to start from" as const, device: device.name };
          }
          devices = point.shape.devices.map((device) => {
            const given = extra.find((each) => each.name === device.name);
            if (device.name === "boot" && device.kind === "block") return { ...device, disk: from.disk };
            if (given) return given;
            if (device.kind === "net") return { ...device, address: undefined };
            return device;
          });
        } else {
          kind = from.kind;
          if (from.kind === "efi") {
            needs = from.architecture ?? "x86-64";
            if (needs === "arm64") return { failure: "unavailable" as const, reason: "efi machines of arm64 are not there yet: the firmware for them is not part of virtax" as const, architecture: needs };
            if (boot.architecture !== undefined && boot.architecture !== needs) return otherArchitecture(boot.id, boot.architecture, needs);
          } else {
            needs = boot.architecture ?? "x86-64";
            if (from.interruptController !== undefined && needs !== "arm64") {
              const refused: NoInterruptControllerThere = { failure: "invalid", reason: "only an arm64 machine has an interrupt controller to choose", architecture: needs };
              return refused;
            }
            if (needs === "arm64") controller = from.interruptController ?? controllerNotSaid(world);
          }
          const sized = request as Size;
          size = { cpus: sized.cpus, memory: sized.memory, most: sized.most };
          if (controller === "gic-v2") {
            const over = [sized.cpus, sized.most?.cpus].find((cpus) => cpus !== undefined && cpus > 8);
            if (over !== undefined) {
              const refused: GicV2Processors = { failure: "invalid", reason: "a machine with a gic-v2 has at most 8 processors", cpus: over };
              return refused;
            }
            if (!sized.most) size.most = { cpus: 8, memory: sized.memory };
          }
          if (from.kind === "oci") {
            const given = request as Inside;
            if (!given.command && !boot.says) return { failure: "invalid" as const, reason: "no command was given, and the boot disk was not made from an image that says what to run" as const, disk: boot.id };
            inside = {
              ...given,
              command: given.command ?? boot.says?.command,
              args: given.args ?? (given.command ? [] : boot.says?.args),
              ...(given.workdir ?? boot.says?.workdir ? { workdir: given.workdir ?? boot.says?.workdir } : {}),
              ...(given.user ?? boot.says?.user ? { user: given.user ?? boot.says?.user } : {}),
            };
            for (const key of ["from", "cpus", "memory", "most", "devices", "on", "name", "labels", "tags"]) delete (inside as Record<string, unknown>)[key];
          }
          devices = [{ kind: "block", name: "boot", disk: boot.id }, ...extra];
        }
        for (const device of devices) {
          const trouble = checkDevice(world, device);
          if (trouble) return trouble;
        }
        const trouble = secretTrouble(world, inside);
        if (trouble) return trouble;
        if (request.on) {
          const bad = node(world, request.on);
          if (bad) return bad;
        }
        const wanted: Needs = controller ? { architecture: needs, interruptController: controller } : { architecture: needs };
        if (request.on) {
          const named = world.members.find((member) => member.name === request.on);
          const lacking = named?.kind === "worker" ? lacks(named.has, wanted) : [];
          if (lacking.length > 0) return { ...noRoom, lacks: lacking };
        }
        const on = request.on ?? place(world, undefined, wanted);
        if (!on) return noRoom;
        const machine: Placed = {
          id: id("mch"),
          ...described(request, inherit),
          shape: { cpus: size.cpus, memory: size.memory, most: size.most ?? { cpus: size.cpus, memory: size.memory }, kind, devices: devices.map((device) => withAddress(world, device)) },
          phase: "stopped",
          wanted: "running",
          on,
          needs: wanted,
          made: now(),
        };
        if (inside) machine.inside = inside;
        world.machines.push(machine);
        emit(world, { what: "machine-created", machine: machine.id });
        if (kind === "oci") seedLogs(world, machine, 0);
        want(world, machine, "running");
        return machine;
      }),
    get: (request) => read(ctx, (world) => found(world, request.machine)),
    list: (request) =>
      read(ctx, (world) => ({
        machines: world.machines.filter(
          (machine) =>
            matches(machine, request) &&
            (!request.on || machine.on === request.on) &&
            (!request.phase || machine.phase === request.phase) &&
            (!request.kind || machine.shape.kind === request.kind) &&
            (!request.network || machine.shape.devices.some((device) => device.kind === "net" && device.network === request.network)) &&
            (!request.disk || machine.shape.devices.some((device) => device.kind === "block" && device.disk === request.disk)),
        ),
      })),
    update: (request) =>
      write(ctx, (world) => {
        const machine = found(world, request.machine);
        if ("failure" in machine) return machine;
        describe(machine, request);
        changed(world, "machine", machine.id);
        return machine;
      }),
    remove: (request) =>
      write(ctx, (world) => {
        const machine = phased(world, request.machine, ["stopped", "hibernated"]);
        if ("failure" in machine) return machine;
        world.machines = world.machines.filter((each) => each !== machine);
        for (const host of world.hosts.filter((each) => each.to?.machine === machine.id)) {
          delete host.to;
          changed(world, "host", host.id);
        }
        world.trees.delete(machine.id);
        world.logs.delete(machine.id);
        emit(world, { what: "machine-removed", machine: machine.id });
        return { removed: machine.id };
      }),
    start: (request) =>
      write(ctx, (world) => {
        const found = world.machines.find((each) => each.id === request.machine);
        const doubted = found && world.disks.find((disk) => disk.doubtful !== undefined && found.shape.devices.some((device) => device.kind === "block" && device.disk === disk.id));
        if (doubted) return { failure: "conflict" as const, reason: "what the disk holds cannot be vouched for: a layer it shares names a place in the pool that another layer holds" as const, disk: doubted.id };
        const machine = phased(world, request.machine, ["stopped"]);
        if ("failure" in machine) return machine;
        if (!place(world, undefined, machine.needs) && !machine.on) return noRoom;
        return want(world, machine, "running");
      }),
    stop: (request) =>
      write(ctx, (world) => {
        const machine = world.machines.find((each) => each.id === request.machine);
        if (!machine) return noSuchMachine(request.machine);
        if (machine.wanted === "stopped") return wrongPhase(machine.phase);
        return want(world, machine, "stopped");
      }),
    pause: (request) =>
      write(ctx, (world) => {
        const machine = phased(world, request.machine, ["running"]);
        if ("failure" in machine) return machine;
        return want(world, machine, "paused");
      }),
    resume: (request) =>
      write(ctx, (world) => {
        const machine = phased(world, request.machine, ["paused"]);
        if ("failure" in machine) return machine;
        return want(world, machine, "running");
      }),
    hibernate: (request) =>
      write(ctx, (world) => {
        const machine = phased(world, request.machine, ["running", "paused"]);
        if ("failure" in machine) return machine;
        return want(world, machine, "hibernated");
      }),
    wake: (request) =>
      write(ctx, (world) => {
        const machine = phased(world, request.machine, ["hibernated"]);
        if ("failure" in machine) return machine;
        if (!place(world, undefined, machine.needs)) return noRoom;
        return want(world, machine, "running");
      }),
    capture: (request) =>
      write(ctx, (world) => {
        const machine = phased(world, request.machine, ["running", "paused", "hibernated"]);
        if ("failure" in machine) return machine;
        const disks = machine.shape.devices.flatMap((device) => {
          if (device.kind !== "block") return [];
          const source = world.disks.find((each) => each.id === device.disk);
          const frozen = { id: id("dsk"), size: source?.size ?? 0, ready: true, frozen: true, ...described({}, machine), made: now(), ...(source?.says ? { says: structuredClone(source.says) } : {}) };
          world.disks.push(frozen);
          emit(world, { what: "disk-created", disk: frozen.id });
          return [{ name: device.name, disk: frozen.id }];
        });
        const point = { id: id("pnt"), of: machine.id, ...described(request, machine), shape: structuredClone(machine.shape), disks, ready: false, made: now(), needs: { architecture: needed(machine) } };
        world.points.push(point);
        emit(world, { what: "point-captured", point: point.id, of: machine.id });
        later(2500, 5000, () => {
          const now = world.points.find((each) => each.id === point.id);
          if (!now) return;
          now.ready = true;
          emit(world, { what: "point-ready", point: now.id, of: now.of });
        });
        return point;
      }),
    move: (request) =>
      write(ctx, (world) => {
        const machine = world.machines.find((each) => each.id === request.machine);
        if (!machine) return noSuchMachine(request.machine);
        if (request.to) {
          const bad = node(world, request.to);
          if (bad) return bad;
        }
        if (moving(machine) || machine.phase !== "running") return wrongPhase(machine.phase);
        const to = request.to ?? place(world, machine.on, machine.needs);
        if (!to) return noRoom;
        move(world, machine, to);
        return machine;
      }),
    resize: (request) =>
      write(ctx, (world) => {
        const machine = phased(world, request.machine, ["running"]);
        if ("failure" in machine) return machine;
        const most = machine.shape.most ?? { cpus: machine.shape.cpus, memory: machine.shape.memory };
        if ((request.cpus ?? 0) > most.cpus || (request.memory ?? 0) > most.memory) return { failure: "invalid" as const, reason: "more than the machine can be grown to" as const, most };
        if (request.cpus) machine.shape.cpus = request.cpus;
        if (request.memory) machine.shape.memory = request.memory;
        changed(world, "machine", machine.id);
        return machine;
      }),
    plug: (request) =>
      write(ctx, (world) => {
        const machine = phased(world, request.machine, ["running", "stopped"]);
        if ("failure" in machine) return machine;
        if (machine.shape.devices.some((device) => device.name === request.device.name)) {
          return { failure: "conflict" as const, reason: "the machine has a block or a net of this name already" as const, name: request.device.name };
        }
        const trouble = checkDevice(world, request.device, machine.id);
        if (trouble) return trouble;
        machine.shape.devices.push(withAddress(world, request.device));
        changed(world, "machine", machine.id);
        return machine;
      }),
    unplug: (request) =>
      write(ctx, (world) => {
        const machine = phased(world, request.machine, ["running", "stopped"]);
        if ("failure" in machine) return machine;
        if (request.name === "boot") return { failure: "conflict" as const, reason: "a machine cannot lose the block it starts from" as const, block: request.name };
        if (!machine.shape.devices.some((device) => device.name === request.name)) return { failure: "missing" as const, reason: "the machine has no block or net of this name" as const, name: request.name };
        machine.shape.devices = machine.shape.devices.filter((device) => device.name !== request.name);
        changed(world, "machine", machine.id);
        return machine;
      }),
    egress: (request) =>
      write(ctx, (world) => {
        const machine = found(world, request.machine);
        if ("failure" in machine) return machine;
        const net = machine.shape.devices.find((device) => device.kind === "net" && device.name === request.net);
        if (!net || net.kind !== "net") return { failure: "missing" as const, reason: "the machine has no block or net of this name" as const, name: request.net };
        net.egress = request.egress;
        changed(world, "machine", machine.id);
        return machine;
      }),
    names: (request) =>
      write(ctx, (world) => {
        const machine = found(world, request.machine);
        if ("failure" in machine) return machine;
        const net = machine.shape.devices.find((device) => device.kind === "net" && device.name === request.net);
        if (!net || net.kind !== "net") return { failure: "missing" as const, reason: "the machine has no block or net of this name" as const, name: request.net };
        if (request.names.length > 16) return { failure: "invalid" as const, reason: "a name, a label or a tag is longer than it may be, or there are too many of something" as const, what: "names" as const };
        if (request.names.length === 0) delete net.names;
        else net.names = request.names;
        changed(world, "machine", machine.id);
        return machine;
      }),
    console: (request) =>
      stream<Chunk, Chunk, NoSuchMachine | WrongPhase>(ctx, (world, out) => {
        const machine = world.machines.find((each) => each.id === request.machine);
        if (!machine) return out.end(noSuchMachine(request.machine));
        if (machine.phase !== "running") return out.end(wrongPhase(machine.phase));
        const lines = bootLog(machine, machine.shape.kind === "efi");
        const tree = treeOf(world, machine);
        const write = (text: string): void => out.item({ bytes: encode(text) });
        const pending: string[] = [];
        let current: ReturnType<typeof shell> | undefined;
        const open = (): void => {
          current = shell(machine, tree, "root", { write, exit: () => out.after(600, open) });
          for (const text of pending.splice(0)) current.type(text);
        };
        let index = 0;
        const tick = (): void => {
          if (index < lines.length) {
            write(`${lines[index]}\r\n`);
            index++;
            out.after(index < 4 ? 60 : 30 + Math.floor(Math.random() * 120), tick);
          } else open();
        };
        out.after(0, tick);
        const watch = (): void => {
          const now = world.machines.find((each) => each.id === machine.id);
          if (!now) out.end(noSuchMachine(machine.id));
          else if (now.phase !== "running" && now.phase !== "paused") {
            write("\r\n[ virtax ] the machine stopped\r\n");
            out.end();
          }
        };
        out.every(800, 1200, watch);
        return {
          send: (chunk) => {
            const text = decode(chunk.bytes);
            if (current) current.type(text);
            else pending.push(text);
          },
        };
      }),
  };
}
