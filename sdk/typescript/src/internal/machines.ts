import type { Bytes, Cancel, Described, DiskId, Duplex, Json, MachineId, Matching, NetworkId, NodeName, Ref, Seconds, ServiceName } from "../common.js";
import type { Egress, Network, Rule } from "../network.js";
import type { Disk } from "../disk.js";
import { notANumber } from "./given.js";
import type { Point } from "../point.js";
import type { SecretRef } from "../secret.js";
import type { GuestChannel } from "../services.js";
import { channelOver } from "./channel.js";
import { FollowedAgain } from "./followed-again.js";
import type { MachineFs } from "../fs.js";
import type {
  Arrival,
  Waiting,
  BlockState,
  CreateMachine,
  Device,
  DeviceBuilders,
  DeviceState,
  Environment,
  ExecOptions,
  Kind,
  Machine,
  Machines,
  MoveProgress,
  NetState,
  OciMachine,
  Phase,
  Process,
  Shape,
  UsesService,
  Wanted,
} from "../machine.js";
import { VirtaxError } from "../errors.js";
import { bytes, concat, described, describing, enumValue, matching, needsOut, present, ref, time, word } from "./convert.js";
import { inward, outward } from "./ids.js";
import { beside, readAgain, untilCut, type Wire } from "./wire.js";
import { Files } from "./fs.js";
import { pieces } from "./pieces.js";
import { pointOut, Points$ } from "./points.js";

type W = Record<string, any>;

export function kindOut(wire: unknown): Kind {
  return word(wire, "kind") as Kind;
}

function progressOut(wire: W): MoveProgress {
  return {
    machine: outward("machine", wire["machine"]),
    from: wire["from"],
    to: wire["to"],
    step: word(wire["step"], "step") as MoveProgress["step"],
    ...(present(wire, "round") ? { round: Number(wire["round"]) } : {}),
    ...(present(wire, "remaining") ? { remaining: Number(wire["remaining"]) } : {}),
    ...(present(wire, "held_still") ? { heldStill: Number(wire["held_still"]) } : {}),
    ...(present(wire, "why") ? { why: wire["why"] } : {}),
  };
}

export function phaseOut(wire: unknown): Phase {
  return word(wire, "phase") as Phase;
}

/** A net's egress as the cluster keeps it. One that says nothing, which an older build could keep, is shown as what a worker does with it: nothing. */
export function egressOut(wire: W | undefined): Egress {
  if (wire === undefined || wire === null) return true;
  if (present(wire, "rules")) return (wire["rules"]["rules"] ?? []).map(ruleOut);
  if (present(wire, "everything")) return Boolean(wire["everything"]);
  return false;
}

export function portOrRangeOut(wire: W): number | { from: number; to: number } {
  return present(wire, "ports") ? { from: wire["ports"]["from"], to: wire["ports"]["to"] } : wire["port"];
}

export function portOrRangeIn(port: number | { from: number; to: number }): W {
  if (port === null || port === undefined) throw notANumber("port", port);
  return typeof port === "object" ? { ports: { from: port.from, to: port.to } } : { port };
}

function ruleOut(wire: W): Rule {
  const rule: { action: "allow" | "deny"; to: string; protocol?: "tcp" | "udp" | "icmp"; ports?: (number | { from: number; to: number })[] } = {
    action: word(wire["action"], "action") as "allow" | "deny",
    to: wire["to"],
  };
  if (present(wire, "protocol")) rule.protocol = word(wire["protocol"], "protocol") as "tcp" | "udp" | "icmp";
  if (Array.isArray(wire["ports"]) && wire["ports"].length > 0) rule.ports = wire["ports"].map(portOrRangeOut);
  return rule;
}

export function egressIn(egress: Egress): W {
  if (typeof egress === "boolean") return { everything: egress };
  return {
    rules: {
      rules: egress.map((rule) => ({
        action: enumValue(rule.action, "action"),
        to: rule.to,
        ...(rule.protocol ? { protocol: enumValue(rule.protocol, "protocol") } : {}),
        ports: (rule.ports ?? []).map(portOrRangeIn),
      })),
    },
  };
}

export function deviceOut(wire: W): Device {
  if (wire["block"] || wire["kind"] === "block") {
    const block = wire["block"];
    const device: { kind: "block"; name: string; disk: DiskId; mountAt?: string } = { kind: "block", name: block["name"], disk: outward("disk", block["disk"]) };
    if (present(block, "mount_at")) device.mountAt = block["mount_at"];
    return device;
  }
  const net = wire["net"];
  const device: { kind: "net"; name: string; network: NetworkId; ip?: string; egress?: Egress; names?: string[] } = { kind: "net", name: net["name"], network: outward("network", net["network"]) };
  if (present(net, "address") && net["address"] !== "") device.ip = net["address"];
  if (present(net, "egress")) device.egress = egressOut(net["egress"]);
  if ((net["names"] ?? []).length > 0) device.names = [...net["names"]];
  return device;
}

export function deviceIn(device: Device): W {
  if (device.kind === "block") {
    return { block: { name: device.name, disk: inward("disk", device.disk), ...(device.mountAt !== undefined ? { mount_at: device.mountAt } : {}) } };
  }
  return {
    net: {
      name: device.name,
      network: inward("network", device.network),
      ...(device.ip !== undefined ? { address: device.ip } : {}),
      ...(device.egress !== undefined ? { egress: egressIn(device.egress) } : {}),
      ...(device.names !== undefined ? { names: [...device.names] } : {}),
    },
  };
}

export function shapeOut(wire: W): Shape {
  const shape: { kind: Kind; cpus: number; memory: Bytes; most?: { cpus: number; memory: Bytes }; devices: Device[] } = {
    kind: kindOut(wire["kind"]),
    cpus: wire["cpus"],
    memory: wire["memory"],
    devices: (wire["devices"] ?? []).map(deviceOut),
  };
  if (present(wire, "most")) shape.most = { cpus: wire["most"]["cpus"], memory: wire["most"]["memory"] };
  return shape;
}

export function mac(address: string): string {
  return ["02", "00", ...address.split(".").map((part) => Number(part).toString(16).padStart(2, "0"))].join(":");
}

export function secretRefOut(wire: W): SecretRef {
  return { store: outward("store", wire["store"]), name: wire["name"] };
}

export function secretRefIn(ref: SecretRef): W {
  return { store: inward("store", ref.store), name: ref.name };
}

function envOut(wire: W | undefined): Record<string, string | SecretRef> {
  const env: Record<string, string | SecretRef> = {};
  for (const [name, value] of Object.entries(wire ?? {})) {
    if (typeof value === "string") env[name] = value;
    else if (present(value, "secret")) env[name] = secretRefOut(value["secret"]);
    else env[name] = value["value"] ?? "";
  }
  return env;
}

function envIn(env: Readonly<Record<string, string | SecretRef>>): W {
  const out: W = {};
  for (const [name, value] of Object.entries(env)) out[name] = typeof value === "string" ? { value } : { secret: secretRefIn(value) };
  return out;
}

export function jsonOut(wire: unknown): Json {
  if (typeof wire !== "string" || wire === "") return null;
  return JSON.parse(wire) as Json;
}

function servicesOut(wire: W[] | undefined): UsesService[] {
  return (wire ?? []).map((used) => (present(used, "config") ? { service: used["service"], config: jsonOut(used["config"]) } : { service: used["service"] }));
}

function servicesIn(services: readonly UsesService[]): W[] {
  return services.map((used) => ({ service: used.service, ...(used.config !== undefined ? { config: JSON.stringify(used.config) } : {}) }));
}

export function environmentIn(environment: Partial<Environment>): W {
  const out: W = {};
  if (environment.env !== undefined) out["env"] = envIn(environment.env);
  if (environment.envFrom !== undefined) out["env_from"] = environment.envFrom.map((store) => inward("store", ref(store)));
  if (environment.files !== undefined) {
    out["files"] = environment.files.map((file) => ({
      path: file.path,
      secret: secretRefIn(file.secret),
      ...(file.mode !== undefined ? { mode: file.mode } : {}),
      ...(file.user !== undefined ? { user: file.user } : {}),
    }));
  }
  return out;
}

function environmentOf(inside: W | undefined): Environment {
  const environment: W = inside?.["environment"] ?? {};
  return {
    env: envOut(environment["env"]),
    envFrom: (environment["env_from"] ?? []).map((store: string) => outward("store", store)),
    files: (environment["files"] ?? []).map((file: W) => ({
      path: file["path"],
      secret: secretRefOut(file["secret"]),
      ...(present(file, "mode") ? { mode: file["mode"] } : {}),
      ...(present(file, "user") ? { user: file["user"] } : {}),
    })),
  };
}

/** How often a wait reads the machine although no event about it came, in case its stream of events is lost. */
const guardEvery = 3_000;
const followAgainAfter = 250;

function pause(ms: number, signal: AbortSignal | undefined): Promise<boolean> {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve(false);
    const stop = () => {
      clearTimeout(timer);
      resolve(false);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", stop);
      resolve(true);
    }, ms);
    signal?.addEventListener("abort", stop, { once: true });
  });
}

export function machineOut(wire: W): Machine {
  const shape = shapeOut(wire["shape"]);
  const id = outward("machine", wire["id"]);
  const devices: DeviceState[] = shape.devices.map((device): DeviceState => {
    if (device.kind === "block") {
      const state: { kind: "block"; name: string; disk: DiskId; boot: boolean; mountAt?: string } = {
        kind: "block",
        name: device.name,
        disk: device.disk,
        boot: device.name === "boot",
      };
      if (device.mountAt !== undefined) state.mountAt = device.mountAt;
      return state;
    }
    const ip = device.ip ?? "";
    return {
      kind: "net",
      name: device.name,
      network: device.network,
      ip,
      mac: ip === "" ? "" : mac(ip),
      egress: device.egress ?? true,
      names: device.names ?? [],
    };
  });
  const common = {
    ...described(wire),
    id,
    shape,
    cpus: shape.cpus,
    memory: shape.memory,
    devices,
    on: wire["on"] ?? "",
    ...(present(wire, "moving") && wire["moving"] ? { moving: wire["moving"] } : {}),
    ...(wire["arriving"]?.["from"] ? { arriving: { from: wire["arriving"]["from"] } } : {}),
    ...(present(wire, "held_still_at_most") ? { heldStillAtMost: Number(wire["held_still_at_most"]) } : {}),
    ...(present(wire, "gently") ? { gently: Number(wire["gently"]) } : {}),
    ...(present(wire, "from") && wire["from"] ? { from: outward("point", wire["from"]) } : {}),
    made: time(wire["made"]),
    phase: phaseOut(wire["phase"]),
    wanted: phaseOut(wire["wanted"]),
    needs: needsOut(wire["needs"]),
    ...(present(wire, "waiting") && wire["waiting"] ? { waiting: wire["waiting"] } : {}),
    ...(present(wire, "called_off") && wire["called_off"]
      ? { calledOff: { doing: word(wire["called_off"]["doing"], "doing") as "move" | "hibernation" | "start" | "run", why: wire["called_off"]["why"] ?? "", at: time(wire["called_off"]["at"]) } }
      : {}),
  };
  if (shape.kind === "efi") return { ...common, kind: "efi" };
  const inside: W = wire["inside"] ?? {};
  const run: W = inside["run"] ?? {};
  const machine: OciMachine = {
    ...common,
    kind: "oci",
    command: run["command"] ?? [],
    args: run["args"] ?? [],
    ...(present(run, "workdir") ? { workdir: run["workdir"] } : {}),
    ...(present(run, "user") ? { user: run["user"] } : {}),
    ...(present(run, "stop_signal") && run["stop_signal"] ? { stopSignal: run["stop_signal"] } : {}),
    env: envOut(inside["environment"]?.["env"]),
    services: servicesOut(inside["services"]),
    ...(wire["ended"] === "signal" ? { ended: { signal: wire["signal"] } } : wire["ended"] === "code" ? { ended: { code: wire["code"] } } : {}),
  };
  return machine;
}

function runIn(options: W): W {
  const out: W = {};
  if (options["command"] !== undefined) out["command"] = [...options["command"]];
  if (options["args"] !== undefined) out["args"] = [...options["args"]];
  if (options["workdir"] !== undefined) out["workdir"] = options["workdir"];
  if (options["user"] !== undefined) out["user"] = options["user"];
  if (options["whenItEnds"] !== undefined) out["when_it_ends"] = enumValue(options["whenItEnds"], "when_it_ends");
  if (options["stopSignal"] !== undefined) out["stop_signal"] = options["stopSignal"];
  return out;
}

/** A phase, or a move to the worker its answer said it was going to (undefined only when the answer did not say). */
type Until = { phase: Phase } | { moved: NodeName | undefined; from: NodeName | undefined };
type Doing = "move" | "hibernation" | "start" | "run";

/** What a move's wait has seen of the move so far. `switched`: its switch, a read with the machine on `to` or the event that it moved there (a
 * record merely arriving from elsewhere may be an earlier move's, far behind). `current`: a read at or past the move's agreement, one with the machine
 * moving to `to`, or the switch, or a call-off's event since the events were followed; before that a read may still show the call-off of the move
 * before it, which this move cleared only once it was applied. */
type Seen = { switched: boolean; current: boolean };

function judged(now: Machine, until: Until, asked: Doing | undefined, seen: Seen = { switched: false, current: false }): Arrival | undefined {
  if ("moved" in until && until.moved !== undefined) return moved(now, until.from, until.moved, seen);
  if (asked !== undefined && now.calledOff?.doing === asked) return { calledOff: now, doing: now.calledOff.doing, why: now.calledOff.why };
  if ("moved" in until) {
    if (now.wanted !== "running" && now.wanted !== "paused") return { overtaken: now };
    // Only a move whose answer did not say where it was going: it has got there once no move is under way and none arrives.
    return now.moving === undefined && now.arriving === undefined && (now.phase === "running" || now.phase === "paused") ? { arrived: now } : undefined;
  }
  if (now.wanted !== until.phase) return { overtaken: now };
  return now.phase === until.phase ? { arrived: now } : undefined;
}

/**
 * The one predicate of a waited move from `from` to `to`, the same as vx's and the Rust SDK's, judged on each read in this order: landed, whatever is
 * asked of the machine afterwards (on `to` and no longer arriving there, or arriving elsewhere from `to`, which it can only be once it had landed
 * there); a call-off the cluster recorded, counted only while the machine is not on `to` and only once a read is known to be at or past this move
 * (`Seen`), before which it may be the move's before it; overtaken, when someone has meanwhile asked for it to be
 * other than running or paused; undone, on `from` with nothing under way, nothing arriving and no call-off, as a bring-back leaves it on a cluster
 * below rules 9, which records none, and only once the switch was seen (a read with it on `to`, or the event that it moved to `to`), since
 * a read from a node behind the move's agreement shows the very same record from before the move; on a third worker with nothing under way and
 * nothing arriving, moved on or placed again before a read saw it land: overtaken; otherwise, read again. Known and left so: a move that lands and a
 * second that lands it back on `from` before any read saw the first reads as undone, since the switch was seen.
 */
function moved(now: Machine, from: NodeName | undefined, to: NodeName, seen: Seen): Arrival | undefined {
  if ((now.on === to && now.arriving === undefined) || now.arriving?.from === to) return { arrived: now };
  if (now.calledOff?.doing === "move" && now.on !== to && seen.current) return { calledOff: now, doing: "move", why: now.calledOff.why };
  if (now.wanted !== "running" && now.wanted !== "paused") return { overtaken: now };
  if (now.moving !== undefined || now.arriving !== undefined || now.on === undefined) return undefined;
  if (now.on === from) return seen.switched ? { calledOff: now, doing: "move", why: `the move was undone: the machine is on ${from} again` } : undefined;
  return now.on !== to ? { overtaken: now } : undefined;
}

/** Whether an event speaks of the machine; every one does when the events followed are the machine's own. */
function about(event: W, machine: string | undefined): boolean {
  if (machine === undefined) return true;
  const body: W = event[event["what"]] ?? {};
  return body["machine"] === machine || body["id"] === machine || body["of"] === machine;
}

export class Machines$ implements Machines {
  readonly device: DeviceBuilders = {
    block: (options) => ({
      kind: "block",
      name: options.name ?? "",
      disk: ref(options.disk),
      ...(options.mountAt !== undefined ? { mountAt: options.mountAt } : {}),
    }),
    net: (options) => ({
      kind: "net",
      name: options.name ?? "",
      network: ref(options.network),
      ...(options.ip !== undefined ? { ip: options.ip } : {}),
      ...(options.egress !== undefined ? { egress: options.egress } : {}),
      ...(options.names !== undefined ? { names: [...options.names] } : {}),
    }),
  };

  readonly fs: MachineFs;

  constructor(private readonly wire: Wire) {
    this.fs = new Files(wire);
  }

  out(wire: W): Machine {
    return machineOut(wire);
  }

  create(options: any, waiting?: any): Promise<any>;
  async create(options: CreateMachine, waiting?: Waiting): Promise<Machine | Arrival> {
    if (waiting?.wait) {
      return this.#arrive(undefined, async () => (await this.create(options)).id, { phase: "running" }, "start", waiting.signal);
    }
    const given = options as W;
    const from = given["from"] as W;
    const request: W = {
      ...describing(options as Described),
      devices: named(options.devices ?? []).map(deviceIn),
    };
    if (given["on"] !== undefined) request["on"] = given["on"];
    if ("point" in from) {
      for (const field of ["cpus", "memory", "most", "command", "args", "workdir", "user", "whenItEnds", "stopSignal", "env", "envFrom", "files", "services"]) {
        if (given[field] !== undefined) throw new VirtaxError({ class: "invalid", code: "not-from-a-point", proposed: true, message: `a machine from a point takes no ${field}` });
      }
      request["start"] = { point: { point: inward("point", from["point"]), disk: inward("disk", from["disk"]) } };
    } else {
      const size: W = { cpus: given["cpus"] ?? 1, memory: given["memory"] ?? 1024 ** 3 };
      if (given["most"] !== undefined) size["most"] = { cpus: given["most"].cpus, memory: given["most"].memory };
      const disk = inward("disk", from["disk"]);
      if (from["kind"] === "efi") {
        request["start"] = { efi: { disk, size, ...(given["architecture"] !== undefined ? { architecture: enumValue(given["architecture"], "architecture") } : {}) } };
      } else {
        const inside: W = { run: runIn(given), environment: environmentIn(given as Environment) };
        if (given["services"] !== undefined) inside["services"] = servicesIn(given["services"]);
        request["start"] = { oci: { disk, size, inside, ...(given["interruptController"] !== undefined ? { interrupt_controller: enumValue(given["interruptController"], "interrupt_controller") } : {}) } };
      }
    }
    return this.out(await this.wire.unary("Machine", "Create", request));
  }

  async get(machine: Ref<Machine>): Promise<Machine> {
    return this.out(await this.wire.unary("Machine", "Get", { machine: inward("machine", ref(machine)) }));
  }

  async list(options: { on?: NodeName; phase?: Phase; kind?: Kind; network?: Ref<Network>; disk?: Ref<Disk> } & Matching = {}): Promise<Machine[]> {
    const request: W = matching(options);
    if (options.on !== undefined) request["on"] = options.on;
    if (options.phase !== undefined) request["phase"] = enumValue(options.phase, "phase");
    if (options.kind !== undefined) request["kind"] = enumValue(options.kind, "kind");
    if (options.network !== undefined) request["network"] = inward("network", ref(options.network));
    if (options.disk !== undefined) request["disk"] = inward("disk", ref(options.disk));
    return ((await this.wire.unary("Machine", "List", request))["machines"] ?? []).map(machineOut);
  }

  update = async (machine: Ref<Machine>, as: Described): Promise<Machine> =>
    this.out(await this.wire.unary("Machine", "Update", { machine: inward("machine", ref(machine)), ...describing(as) }));

  async *watch(machine: Ref<Machine>, options: Cancel = {}): AsyncIterable<Machine> {
    const id = ref(machine);
    let given: Machine | undefined;
    const followed = new FollowedAgain();
    for (;;) {
      const after = followed.after();
      const request: W = { machine: inward("machine", id), follow: true, ...(after !== undefined ? { after } : {}) };
      // Its own end as well as the caller's, so that a watch that ends between events ends the stream under it.
      const stop = new AbortController();
      const signal = options.signal ? AbortSignal.any([options.signal, stop.signal]) : stop.signal;
      try {
        const events = await this.wire.follow("Cluster", "Events", request, { ...options, signal });
        if (given === undefined) {
          given = await this.get(id);
          yield given;
        } else {
          const now = await this.#present(id);
          if (now === undefined) return;
          if (JSON.stringify(now) !== JSON.stringify(given)) {
            given = now;
            yield now;
          }
        }
        // Beside the events the machine is read every few seconds: a read after an event may be answered by a control
        // node that has not applied it yet, and no event may come after it.
        for await (const event of beside(untilCut(events, options.signal), guardEvery, stop)) {
          let now: Machine | undefined;
          if (event === readAgain) {
            now = await this.#present(id);
            if (now === undefined) return;
          } else {
            if (!followed.fresh(event)) continue;
            if (event["what"] === "machine_removed" || (event["what"] === "changed" && event["changed"]?.["gone"])) return;
            now = await this.get(id);
          }
          if (JSON.stringify(now) === JSON.stringify(given)) continue;
          given = now;
          yield now;
        }
      } finally {
        stop.abort();
      }
      // The events ended or were cut (their control node stopped) under the watch: given up by the caller, it ends;
      // else it follows them again from where they stopped, a moment later, so that a stream that keeps ending does
      // not spin.
      if (!(await pause(followAgainAfter, options.signal))) return;
    }
  }

  /** The machine, or nothing once it has been removed. */
  async #present(id: MachineId): Promise<Machine | undefined> {
    try {
      return await this.get(id);
    } catch (error) {
      if (error instanceof VirtaxError && error.failure.code === "no-such-machine") return undefined;
      throw error;
    }
  }

  async until(machine: Ref<Machine>, phase: Phase, options: Cancel = {}): Promise<Machine> {
    for await (const now of this.watch(machine, options)) {
      if (now.phase === phase) return now;
    }
    // The watch ends when the caller gives the wait up or the machine is removed: never answered as arrived.
    if (options.signal?.aborted) throw options.signal.reason;
    const now = await this.get(ref(machine));
    if (now.phase === phase) return now;
    return this.until(machine, phase, options);
  }

  async net(machine: Ref<Machine>, name: string): Promise<NetState> {
    const found = (await this.get(ref(machine))).devices.find((device) => device.kind === "net" && device.name === name);
    if (!found) throw new VirtaxError({ class: "missing", code: "no-such-device", name, message: "the machine has no block or net of this name" });
    return found as NetState;
  }

  async block(machine: Ref<Machine>, name: string): Promise<BlockState> {
    const found = (await this.get(ref(machine))).devices.find((device) => device.kind === "block" && device.name === name);
    if (!found) throw new VirtaxError({ class: "missing", code: "no-such-device", name, message: "the machine has no block or net of this name" });
    return found as BlockState;
  }

  remove(machine: Ref<Machine>, options?: { disks: "boot" | "all" }): Promise<any>;
  async remove(machine: Ref<Machine>, options?: { disks: "boot" | "all" }): Promise<{ removed: MachineId; disks?: DiskId[]; left: DiskId[] }> {
    const answer = await this.wire.unary("Machine", "Remove", { machine: inward("machine", ref(machine)) });
    const removed = outward("machine", answer["removed"]);
    const left: DiskId[] = (answer["left"] ?? []).map((disk: string) => outward("disk", disk));
    if (options === undefined) return { removed, left };
    if (left.length === 0) {
      throw new VirtaxError({ class: "unavailable", code: "disks-not-said", machine: removed, message: "the control node did not say which disks the machine had, so none of them was removed" });
    }
    const going = options.disks === "all" ? left : left.slice(0, 1);
    const disks: DiskId[] = [];
    for (const disk of going) {
      await this.wire.unary("Disk", "Remove", { disk: inward("disk", disk) });
      disks.push(disk);
    }
    return { removed, disks, left: left.filter((disk) => !disks.includes(disk)) };
  }

  async #wanted(operation: string, machine: Ref<Machine>, extra: W = {}): Promise<Wanted> {
    const answer = await this.wire.unary("Machine", operation, { machine: inward("machine", ref(machine)), ...extra });
    return { machine: outward("machine", answer["machine"]), wanted: phaseOut(answer["wanted"]) };
  }

  #lifecycle(operation: string, machine: Ref<Machine>, until: Until, asked: Doing | undefined, waiting?: Waiting, extra: W = {}): Promise<Wanted | Arrival> {
    if (!waiting?.wait) return this.#wanted(operation, machine, extra);
    const id = ref(machine);
    return this.#arrive(id, async () => this.#wanted(operation, id, extra), until, asked, waiting.signal);
  }

  start(machine: any, waiting?: any): Promise<any>;
  start(machine: Ref<Machine>, waiting?: Waiting): Promise<Wanted | Arrival> {
    return this.#lifecycle("Start", machine, { phase: "running" }, "start", waiting);
  }

  stop(machine: any, options?: any): Promise<any>;
  stop(machine: Ref<Machine>, options: { force?: boolean; grace?: Seconds } & Partial<Waiting> = {}): Promise<Wanted | Arrival> {
    const extra = { ...(options.force !== undefined ? { force: options.force } : {}), ...(options.grace !== undefined ? { grace: options.grace } : {}) };
    return this.#lifecycle("Stop", machine, { phase: "stopped" }, undefined, options.wait ? (options as Waiting) : undefined, extra);
  }

  restart(machine: any, options?: any): Promise<any>;
  async restart(machine: Ref<Machine>, options: { force?: boolean; grace?: Seconds } & Partial<Waiting> = {}): Promise<Wanted | Arrival> {
    const id = ref(machine);
    const { wait, signal, ...stopping } = options;
    await this.#until(id, () => this.stop(id, stopping), (now) => (phaseOut(now["phase"]) === "stopped" ? true : undefined), signal);
    return wait ? this.start(id, { wait, ...(signal ? { signal } : {}) }) : this.start(id);
  }

  /** Runs `act`, then waits until the machine is where `until` says, and says how that ended. */
  #arrive(id: MachineId | undefined, act: () => Promise<unknown>, until: Until, asked: Doing | undefined, signal?: AbortSignal): Promise<Arrival> {
    return this.#until(id, act, (placed) => judged(machineOut(placed), until, asked), signal);
  }

  /**
   * Runs `act`, then waits until `check` answers for the machine. The cluster's events about the machine are followed
   * from before `act`, and the machine is read again whenever one arrives, so the wait ends as soon as the cluster has
   * agreed; it is also read every few seconds, and the events followed again from where they stopped, in case they are lost.
   */
  async #until<T>(id: MachineId | undefined, act: () => Promise<unknown>, check: (placed: W) => T | undefined, signal?: AbortSignal, seen?: (event: W) => void): Promise<T> {
    // A wait given up before it begins asks nothing: a listener added to a signal aborted already is never called.
    if (signal?.aborted) throw signal.reason;
    let machine = id === undefined ? undefined : inward("machine", id);
    const ending = new AbortController();
    const end = () => ending.abort(signal?.reason);
    signal?.addEventListener("abort", end, { once: true });
    const followed = new FollowedAgain();
    // The first stream must have started before anything is asked, or the wait fails having asked nothing: what is done
    // before it starts is told to no one, and a read cannot tell a call-off from the one before it. One followed again
    // later carries on from the position before the last event seen, which more events may share, and is read for on a
    // period meanwhile.
    const follow = async (first = false): Promise<AsyncIterator<W> | undefined> => {
      try {
        const after = followed.after();
        const request: W = { follow: true, ...(machine !== undefined ? { machine } : {}), ...(after !== undefined ? { after } : {}) };
        return (await this.wire.follow("Cluster", "Events", request, { signal: ending.signal }))[Symbol.asyncIterator]();
      } catch (error) {
        if (first || ending.signal.aborted) throw error;
        return undefined;
      }
    };
    const read = async (): Promise<T | undefined> => check(await this.wire.unary("Machine", "Get", { machine }, { signal: ending.signal }));
    try {
      let events = await follow(true);
      const made = await act();
      machine ??= inward("machine", made as MachineId);
      let done = await read();
      let pending: Promise<IteratorResult<W>> | undefined;
      while (done === undefined) {
        if (events === undefined) {
          if (!(await pause(guardEvery, ending.signal))) throw ending.signal.reason;
          events = await follow();
          done = await read();
          continue;
        }
        pending ??= events.next();
        let timer: ReturnType<typeof setTimeout> | undefined;
        const guard = new Promise<"guard">((resolve) => (timer = setTimeout(() => resolve("guard"), guardEvery)));
        const got = await Promise.race([pending.then((next) => ({ next }), (error: unknown) => ({ error })), guard]);
        clearTimeout(timer);
        if (got !== "guard") {
          pending = undefined;
          if ("error" in got || got.next.done) {
            if (ending.signal.aborted) throw ending.signal.reason;
            events = await follow();
          } else {
            if (!followed.fresh(got.next.value)) continue;
            if (!about(got.next.value, machine)) continue;
            seen?.(got.next.value);
          }
        }
        done = await read();
      }
      return done;
    } finally {
      signal?.removeEventListener("abort", end);
      ending.abort();
    }
  }

  pause(machine: any, waiting?: any): Promise<any>;
  pause(machine: Ref<Machine>, waiting?: Waiting): Promise<Wanted | Arrival> {
    return this.#lifecycle("Pause", machine, { phase: "paused" }, undefined, waiting);
  }

  resume(machine: any, waiting?: any): Promise<any>;
  resume(machine: Ref<Machine>, waiting?: Waiting): Promise<Wanted | Arrival> {
    return this.#lifecycle("Resume", machine, { phase: "running" }, undefined, waiting);
  }

  hibernate(machine: any, waiting?: any): Promise<any>;
  hibernate(machine: Ref<Machine>, waiting?: Waiting): Promise<Wanted | Arrival> {
    return this.#lifecycle("Hibernate", machine, { phase: "hibernated" }, "hibernation", waiting);
  }

  wake(machine: any, waiting?: any): Promise<any>;
  wake(machine: Ref<Machine>, waiting?: Waiting): Promise<Wanted | Arrival> {
    return this.#lifecycle("Wake", machine, { phase: "running" }, "start", waiting);
  }

  capture(machine: any, options?: Described, waiting?: Waiting): Promise<any>;
  async capture(machine: Ref<Machine>, options: Described = {}, waiting?: Waiting): Promise<Point> {
    // A capture given up before it begins asks nothing: no point is taken and left behind.
    if (waiting?.signal?.aborted) throw waiting.signal.reason;
    const taken = pointOut(await this.wire.unary("Machine", "Capture", { machine: inward("machine", ref(machine)), ...describing(options) }));
    if (!waiting?.wait) return taken;
    return new Points$(this.wire).ready(taken, waiting.signal !== undefined ? { signal: waiting.signal } : {});
  }

  move(machine: any, options?: any): Promise<any>;
  async move(machine: Ref<Machine>, options: { to?: NodeName; heldStillAtMost?: number } & Cancel & Partial<Waiting> = {}): Promise<Machine | Arrival> {
    const id = ref(machine);
    const request = {
      machine: inward("machine", id),
      ...(options.to !== undefined ? { to: options.to } : {}),
      ...(options.heldStillAtMost !== undefined ? { held_still_at_most: options.heldStillAtMost } : {}),
    };
    if (options.wait) {
      const until: { moved: NodeName | undefined; from: NodeName | undefined } = { moved: undefined, from: undefined };
      const ask = async () => {
        const answer = await this.wire.unary("Machine", "Move", request);
        until.moved = answer["moving"] || undefined;
        // Where it was is known only from an answer that has it moving; one that does not say where it goes says nothing of where it was.
        until.from = until.moved !== undefined ? answer["on"] || undefined : undefined;
        return answer;
      };
      const was: Seen = { switched: false, current: false };
      const check = (placed: W) => {
        const now = machineOut(placed);
        if (until.moved !== undefined && now.on === until.moved) was.switched = was.current = true;
        if (until.moved !== undefined && now.moving === until.moved) was.current = true;
        return judged(now, until, "move", was);
      };
      const seen = (event: W) => {
        if (until.moved !== undefined && event["machine_moved"]?.["to"] === until.moved) was.switched = was.current = true;
        if (event["machine_called_off"] !== undefined && event["machine_called_off"] !== null) was.current = true;
      };
      return this.#until(id, ask, check, options.signal, seen);
    }
    return this.out(await this.wire.unary("Machine", "Move", request, options));
  }

  async back(machine: Ref<Machine>, options: { silent?: boolean } & Cancel = {}): Promise<Machine> {
    return this.out(
      await this.wire.unary("Machine", "Back", { machine: inward("machine", ref(machine)), ...(options.silent ? { silent: true } : {}) }, options),
    );
  }

  async *moving(machine: Ref<Machine>, options: Cancel = {}): AsyncIterable<MoveProgress> {
    for await (const progress of this.wire.stream("Machine", "Moving", { machine: inward("machine", ref(machine)) }, options)) yield progressOut(progress);
  }

  async addDevice(machine: Ref<Machine>, device: Device): Promise<Machine> {
    const id = ref(machine);
    const named = device.name === "" ? { ...device, name: await this.#nextName(id, device.kind) } : device;
    return this.out(await this.wire.unary("Machine", "Plug", { machine: inward("machine", id), device: deviceIn(named) }));
  }

  async addBlock(machine: Ref<Machine>, options: { disk: Ref<Disk>; mountAt?: string }): Promise<Machine> {
    const id = ref(machine);
    return this.addDevice(id, this.device.block({ ...options, name: await this.#nextName(id, "block") }));
  }

  async addNet(machine: Ref<Machine>, options: { network: Ref<Network>; ip?: string; egress?: Egress; names?: readonly string[] }): Promise<Machine> {
    const id = ref(machine);
    return this.addDevice(id, this.device.net({ ...options, name: await this.#nextName(id, "net") }));
  }

  async #nextName(machine: MachineId, kind: "block" | "net"): Promise<string> {
    const taken = new Set((await this.get(machine)).shape.devices.map((device) => device.name));
    for (let index = 0; ; index += 1) if (!taken.has(`${kind}${index}`)) return `${kind}${index}`;
  }

  async removeDevice(machine: Ref<Machine>, name: string): Promise<Machine> {
    return this.out(await this.wire.unary("Machine", "Unplug", { machine: inward("machine", ref(machine)), name }));
  }

  async #resize(machine: Ref<Machine>, change: (now: Machine) => { cpus?: number; memory?: number }): Promise<Machine> {
    const now = await this.get(ref(machine));
    return this.out(await this.wire.unary("Machine", "Resize", { machine: inward("machine", now.id), ...change(now) }));
  }

  async resize(machine: Ref<Machine>, size: { cpus?: number; memory?: Bytes }): Promise<Machine> {
    const request: W = { machine: inward("machine", ref(machine)) };
    if (size.cpus !== undefined) request["cpus"] = size.cpus;
    if (size.memory !== undefined) request["memory"] = size.memory;
    return this.out(await this.wire.unary("Machine", "Resize", request));
  }

  addCpu(machine: Ref<Machine>, count = 1): Promise<Machine> {
    return this.#resize(machine, (now) => ({ cpus: now.cpus + count }));
  }

  addMemory(machine: Ref<Machine>, amount: Bytes): Promise<Machine> {
    return this.#resize(machine, (now) => ({ memory: now.memory + amount }));
  }

  removeCpu(machine: Ref<Machine>, count = 1): Promise<Machine> {
    return this.#resize(machine, (now) => ({ cpus: now.cpus - count }));
  }

  removeMemory(machine: Ref<Machine>, amount: Bytes): Promise<Machine> {
    return this.#resize(machine, (now) => ({ memory: now.memory - amount }));
  }

  async setEgress(machine: Ref<Machine>, net: string, egress: Egress): Promise<Machine> {
    return this.out(await this.wire.unary("Machine", "Egress", { machine: inward("machine", ref(machine)), net, egress: egressIn(egress) }));
  }

  async setNames(machine: Ref<Machine>, net: string, names: readonly string[]): Promise<Machine> {
    return this.out(await this.wire.unary("Machine", "Names", { machine: inward("machine", ref(machine)), net, names: [...names] }));
  }

  async console(machine: Ref<Machine>, options: Cancel = {}): Promise<Duplex> {
    const call = this.wire.duplex("Machine", "Console", options, true);
    await call.send({ machine: inward("machine", ref(machine)) });
    return chunks(call, "typed");
  }

  async setEnvironment(machine: OciMachine | MachineId, environment: Environment): Promise<OciMachine> {
    return (await this.out(await this.wire.unary("Inside", "Environment", { machine: inward("machine", ref(machine)), environment: environmentIn(environment) }))) as OciMachine;
  }

  async setEnv(machine: OciMachine | MachineId, name: string, value: string | SecretRef | undefined): Promise<OciMachine> {
    const raw = await this.wire.unary("Machine", "Get", { machine: inward("machine", ref(machine)) });
    const environment = environmentOf(raw["inside"]);
    const env = { ...environment.env };
    if (value === undefined) delete env[name];
    else env[name] = value;
    return this.setEnvironment(machine, { ...environment, env });
  }

  async #services(machine: OciMachine | MachineId, change: (services: UsesService[]) => UsesService[]): Promise<OciMachine> {
    const raw = await this.wire.unary("Machine", "Get", { machine: inward("machine", ref(machine)) });
    const services = change(servicesOut(raw["inside"]?.["services"]));
    return (await this.out(await this.wire.unary("Inside", "Services", { machine: raw["id"], services: servicesIn(services) }))) as OciMachine;
  }

  addService(machine: OciMachine | MachineId, service: UsesService): Promise<OciMachine> {
    return this.#services(machine, (services) => [...services.filter((used) => used.service !== service.service), service]);
  }

  configureService(machine: OciMachine | MachineId, service: ServiceName, config: Json): Promise<OciMachine> {
    return this.#services(machine, (services) => services.map((used) => (used.service === service ? { service, config } : used)));
  }

  removeService(machine: OciMachine | MachineId, service: ServiceName): Promise<OciMachine> {
    return this.#services(machine, (services) => services.filter((used) => used.service !== service));
  }

  service(machine: OciMachine | MachineId, service: ServiceName): GuestChannel {
    return guestChannel(this.wire, ref(machine), service);
  }

  async exec(
    machine: OciMachine | MachineId,
    command: readonly string[],
    options: ExecOptions & { input?: Uint8Array | string } = {},
  ): Promise<{ code: number; output: Uint8Array; errors: Uint8Array }> {
    const { input, ...rest } = options;
    const process = await this.spawn(machine, command, rest);
    if (input !== undefined) await process.write(input);
    await process.end();
    const output: Uint8Array[] = [];
    const errors: Uint8Array[] = [];
    await Promise.all([
      (async () => {
        for await (const chunk of process.output) output.push(chunk);
      })(),
      (async () => {
        for await (const chunk of process.errors) errors.push(chunk);
      })(),
    ]);
    const exit = await process.exit;
    return { code: "code" in exit ? exit.code : 128, output: concat(output), errors: concat(errors) };
  }

  async spawn(machine: OciMachine | MachineId, command: readonly string[], options: ExecOptions = {}): Promise<Process> {
    const call = this.wire.duplex("Inside", "Exec", options);
    const exec: W = { machine: inward("machine", ref(machine)), command: [...command] };
    if (options.cwd !== undefined) exec["cwd"] = options.cwd;
    if (options.env !== undefined) exec["env"] = { ...options.env };
    if (options.user !== undefined) exec["user"] = options.user;
    if (options.terminal !== undefined) exec["terminal"] = { ...options.terminal };
    if (options.timeout !== undefined) exec["timeout"] = options.timeout;
    if (options.as !== undefined) exec["as"] = options.as;
    if (options.keep !== undefined) exec["keep"] = options.keep;
    const { machine: id, ...rest } = exec;
    await call.send({ start: { machine: id, exec: rest } });
    const again =
      options.keep === true && options.as !== undefined ? this.again(machine, options.as) : undefined;
    return started(call, new Kept(options.terminal !== undefined), 0, again);
  }

  async join(machine: OciMachine | MachineId, as: string, options: { had?: number } & Cancel = {}): Promise<Process> {
    const call = this.wire.duplex("Inside", "Join", options);
    const start: W = { machine: inward("machine", ref(machine)), exec: as };
    if (options.had !== undefined) start["had"] = options.had;
    await call.send({ start });
    return started(call);
  }

  /** How a command kept under `as` is joined again by its own process. */
  private again(machine: OciMachine | MachineId, as: string): Again {
    const again: Again = async (had, kept, options) => {
      const call = this.wire.duplex("Inside", "Join", options);
      await call.send({ start: { machine: inward("machine", ref(machine)), exec: as, had } });
      const process = await started(call, kept, had, again);
      // Init says it first and at once; one before joins said it never does, and the join goes on with nothing written again.
      const read = await Promise.race([process.read, new Promise<undefined>((resolve) => setTimeout(() => resolve(undefined), 5_000).unref?.())]);
      if (read !== undefined) {
        const typed = kept.from(read);
        // The end goes after the bytes, as they all go on the call at once and in order.
        await Promise.all([
          ...[...pieces(typed)].map((part) => call.send({ typed: { bytes: part } })),
          ...(kept.endsAgain(read) ? [call.send({ typed: { end: true } })] : []),
        ]);
      } else void process.read.then((late) => late !== undefined && console.warn(`virtax: the join of ${as} said what its command read after 5 s: what it had not read is not written again`));
      return process;
    };
    return again;
  }

  connect(
    machine: OciMachine | MachineId,
    options: { shell?: string; user?: string; terminal?: { columns: number; rows: number } } & Cancel = {},
  ): Promise<Process> {
    return this.spawn(machine, [options.shell ?? "/bin/sh"], {
      terminal: options.terminal ?? { columns: 80, rows: 24 },
      ...(options.user !== undefined ? { user: options.user } : {}),
      ...(options.signal !== undefined ? { signal: options.signal } : {}),
    });
  }

  async tunnel(machine: OciMachine | MachineId, port: number, options: Cancel = {}): Promise<Duplex> {
    const call = this.wire.duplex("Inside", "Tunnel", options, true);
    await call.send({ start: { machine: inward("machine", ref(machine)), port: { port }, halves: true } });
    return halves(call);
  }

  async *logs(
    machine: OciMachine | MachineId,
    options: { follow?: boolean; tail?: number } & Cancel = {},
  ): AsyncIterable<{ at: Date; stream: "output" | "errors"; line: string }> {
    const request: W = { machine: inward("machine", ref(machine)) };
    if (options.follow !== undefined) request["follow"] = options.follow;
    if (options.tail !== undefined) request["tail"] = options.tail;
    for await (const line of this.wire.stream("Inside", "Logs", request, options)) {
      yield { at: time(line["at"]), stream: word(line["stream"], "stream") as "output" | "errors", line: line["line"] };
    }
  }
}

/**
 * The devices of a machine being made, each given no name given the next free name of its kind: free of every name the
 * caller gave in the list and of the names given before it, as addDevice names one.
 */
function named(devices: readonly Device[]): Device[] {
  const used = new Set(devices.map((device) => device.name).filter((name) => name !== ""));
  return devices.map((device) => {
    if (device.name !== "") return device;
    let index = 0;
    while (used.has(`${device.kind}${index}`)) index += 1;
    const name = `${device.kind}${index}`;
    used.add(name);
    return { ...device, name };
  });
}

export function failing<T>(error: Error): AsyncIterable<T> {
  return {
    [Symbol.asyncIterator]: () => ({
      next: () => Promise.reject(error),
    }),
  };
}

function chunks(call: ReturnType<Wire["duplex"]>, field: "typed" | "chunk"): Duplex {
  return {
    output: (async function* () {
      for await (const answer of call.answers) yield new Uint8Array(answer["bytes"] ?? []);
    })(),
    // Every piece is put on the call at once, in order, so that what is said after a write not awaited comes after
    // all of it.
    write: async (data) => {
      await Promise.all([...pieces(bytes(data))].map((part) => call.send({ [field]: { bytes: part } })));
    },
    end: () => call.end(),
    close: async () => call.cancel(),
  };
}

/** What was written to a kept command, the last 4 MiB of it, so that a join after its call broke writes again what the command had not read. */
class Kept {
  static readonly most = 4 << 20;
  private chunks: Uint8Array[] = [];
  private size = 0;
  /** Where in all that was written the bytes kept begin. */
  private begins = 0;
  /** Whether the command's input was ended. */
  ended = false;

  constructor(readonly terminal = false) {}

  /**
   * Whether a join that has `read` bytes of the command's input writes its end again: when the end was written, on its
   * own input always, for an end it already has is let fall; on a terminal, where an end is a key that a shell takes
   * for exit, only when the command had not read all that was written, so that the end cannot have come.
   */
  endsAgain(read: number): boolean {
    return this.ended && (!this.terminal || read < this.begins + this.size);
  }

  keep(bytes: Uint8Array): void {
    this.chunks.push(bytes.slice());
    this.size += bytes.length;
    while (this.size > Kept.most && this.chunks.length > 0) {
      const over = this.size - Kept.most;
      const front = this.chunks[0]!;
      if (front.length > over) {
        this.chunks[0] = front.subarray(over);
        this.size -= over;
        this.begins += over;
      } else {
        this.chunks.shift();
        this.size -= front.length;
        this.begins += front.length;
      }
    }
  }

  /** What was written from byte `read` on, of what is kept. */
  from(read: number): Uint8Array {
    const all = concat(this.chunks);
    return all.subarray(Math.min(all.length, Math.max(0, read - this.begins)));
  }
}

type Again = (had: number, kept: Kept, options?: Cancel) => Promise<Process>;

/**
 * A tunnel with halves: each direction ends by itself. `end` says the end of what is written, and `output` ends where
 * the machine's end ends what it sends, while what is still written goes on reaching it: the call is held open until
 * both have ended. Leaving `output` before its end closes the tunnel, as it always has. Through a control or a machine
 * of a build before halves, `output` ends where the call does.
 */
function halves(call: ReturnType<Wire["duplex"]>): Duplex {
  const tunnel = chunks(call, "chunk");
  let theirs: Promise<void> | undefined;
  let ours = false;
  return {
    ...tunnel,
    output: (async function* () {
      const answers = call.answers[Symbol.asyncIterator]();
      let ended = false;
      try {
        for (;;) {
          const next = await answers.next();
          if (next.done) {
            theirs = Promise.resolve();
            return;
          }
          if (next.value["ended"] === true) {
            ended = true;
            return;
          }
          yield new Uint8Array(next.value["bytes"] ?? []);
        }
      } finally {
        if (ended) theirs = drained(answers);
        else await answers.return?.(undefined);
      }
    })(),
    end: async () => {
      ours = true;
      await call.send({ chunk: { ended: true } });
      await call.end();
    },
    // Once both directions have ended, the tunnel is let finish rather than cut, so that the machine's end reads
    // all that was sent to it.
    close: async () => {
      if (ours && theirs !== undefined) await theirs;
      else call.cancel();
    },
  };
}

/** What is left of a call's answers read to their end, so that the call stays open until it is over. */
async function drained(answers: AsyncIterator<unknown>): Promise<void> {
  try {
    while (!(await answers.next()).done);
  } catch {
    // the call broke after its last answer that mattered
  }
}

/** A process once control has answered its call's headers: by then a kept command is kept under its name, so a join that follows finds it; a refusal before that is thrown here. */
async function started(
  call: ReturnType<Wire["duplex"]>,
  kept = new Kept(),
  had = 0,
  again?: Again,
): Promise<Process & { read: Promise<number | undefined> }> {
  const process = processOf(call, kept, had, again);
  await Promise.race([call.answered, process.exit.then(() => undefined)]);
  return process;
}

function processOf(
  call: ReturnType<Wire["duplex"]>,
  kept: Kept,
  hadBefore: number,
  again: Again | undefined,
): Process & { read: Promise<number | undefined> } {
  let had = hadBefore;
  let gone = 0;
  // What a join is told first of what was typed: none for an exec, or from an init before joins said it.
  let told: (read: number | undefined) => void = () => {};
  const read = new Promise<number | undefined>((resolve) => {
    told = resolve;
  });
  const output = queue<Uint8Array>();
  const errors = queue<Uint8Array>();
  let exited: (value: { code: number } | { signal: string } | { taken: true }) => void = () => {};
  let broken: (error: unknown) => void = () => {};
  const exit = new Promise<{ code: number } | { signal: string } | { taken: true }>((resolve, reject) => {
    exited = resolve;
    broken = reject;
  });
  let finished = false;
  const finish = (how: { code: number } | { signal: string } | { taken: true }) => {
    finished = true;
    exited(how);
    output.end();
    errors.end();
  };
  void (async () => {
    try {
      for await (const written of call.answers) {
        if (written["written"] !== "joined") told(undefined);
        if (written["written"] === "output") {
          had += written["output"].length;
          output.push(new Uint8Array(written["output"]));
        } else if (written["written"] === "errors") {
          had += written["errors"].length;
          errors.push(new Uint8Array(written["errors"]));
        } else if (written["written"] === "joined") told(Number(written["joined"]["read"] ?? 0));
        else if (written["written"] === "missed") {
          // What is gone counts in what was had: the next join goes on after it, and is not given it again.
          gone += Number(written["missed"]);
          had += Number(written["missed"]);
        }
        else if (written["written"] === "exited") {
          const how = written["exited"];
          finish(how["exited"] === "signal" ? { signal: how["signal"] } : { code: how["code"] ?? 0 });
          break;
        } else if (written["written"] === "taken") {
          finish({ taken: true });
          break;
        }
      }
      if (!finished) finish({ signal: "lost" });
    } catch (error) {
      told(undefined);
      if (finished) return;
      broken(error);
      output.fail(error);
      errors.fail(error);
    }
  })();
  exit.catch(() => {});
  return {
    output: output.iterable,
    errors: errors.iterable,
    exit,
    read,
    had: () => had,
    missed: () => gone,
    joinAgain: (options) =>
      again !== undefined
        ? again(had, kept, options)
        : Promise.reject(new Error("only a command started with keep and as is joined again by its process")),
    write: async (data) => {
      const typed = bytes(data);
      kept.keep(typed);
      await Promise.all([...pieces(typed)].map((part) => call.send({ typed: { bytes: part } })));
    },
    end: async () => {
      kept.ended = true;
      await call.send({ typed: { end: true } });
      await call.end();
    },
    close: async () => call.cancel(),
    resize: (size) => call.send({ typed: { resize: { columns: size.columns, rows: size.rows } } }),
    signal: (signal) => call.send({ typed: { signal: enumValue(signal, "signal") } }),
  };
}

export function queue<T>() {
  const items: T[] = [];
  const waiting: { resolve: (result: IteratorResult<T>) => void; reject: (error: unknown) => void }[] = [];
  let done = false;
  let failure: unknown;
  return {
    push(item: T) {
      const next = waiting.shift();
      if (next) next.resolve({ value: item, done: false });
      else items.push(item);
    },
    end() {
      done = true;
      for (const next of waiting.splice(0)) next.resolve({ value: undefined, done: true });
    },
    fail(error: unknown) {
      failure = error;
      done = true;
      for (const next of waiting.splice(0)) next.reject(error);
    },
    iterable: {
      [Symbol.asyncIterator]: () => ({
        next: (): Promise<IteratorResult<T>> => {
          const item = items.shift();
          if (item !== undefined) return Promise.resolve({ value: item, done: false });
          if (failure !== undefined) return Promise.reject(failure);
          if (done) return Promise.resolve({ value: undefined, done: true });
          return new Promise((resolve, reject) => waiting.push({ resolve, reject }));
        },
      }),
    } as AsyncIterable<T>,
  };
}

export function guestChannel(wire: Wire, machine: MachineId, service: ServiceName): GuestChannel {
  return channelOver(machine, service, (options) => wire.duplex("Inside", "Call", options), (id) => inward("machine", id));
}

