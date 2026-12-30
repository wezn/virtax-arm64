import type { Bytes, Cancel, Described, DiskId, Duplex, Json, MachineId, Matching, NetworkId, NodeName, PointId, Ref, Seconds, ServiceName, Update } from "./common.js";
import type { Disk } from "./disk.js";
import type { EfiImage, EfiResume, OciImage, OciResume } from "./image.js";
import type { Egress, Network } from "./network.js";
import type { EfiPoint, OciPoint, Point } from "./point.js";
import type { SecretRef, SecretStore } from "./secret.js";
import type { MachineFs } from "./fs.js";
import type { GuestChannel } from "./services.js";

export interface BlockDevice {
  readonly kind: "block";
  readonly name: string;
  readonly disk: DiskId;
  readonly mountAt?: string;
}

export interface NetDevice {
  readonly kind: "net";
  readonly name: string;
  readonly network: NetworkId;
  readonly ip?: string;
  readonly egress?: Egress;
  readonly names?: readonly string[];
}

export type Device = BlockDevice | NetDevice;

export interface BlockState {
  readonly kind: "block";
  readonly name: string;
  readonly disk: DiskId;
  readonly boot: boolean;
  readonly mountAt?: string;
  readonly io?: { readonly read: Bytes; readonly written: Bytes };
}

export interface NetState {
  readonly kind: "net";
  readonly name: string;
  readonly network: NetworkId;
  readonly ip: string;
  readonly mac: string;
  readonly egress: Egress;
  readonly names: readonly string[];
  readonly traffic?: { readonly received: Bytes; readonly sent: Bytes };
}

export type DeviceState = BlockState | NetState;

export type Kind = "oci" | "efi";

/** The architecture of a host's processors, and of what runs on them: a machine runs only on a worker of its own. */
export type Architecture = "x86-64" | "arm64";

/** What a machine needs of the worker it runs on, key by key: its architecture, for now alone. Fixed when the machine is made, never changed. */
export interface Needs {
  /** The architecture of what the machine is made from: an oci machine's is its boot disk's, an efi machine's is the one said when it was made, and a machine made from a point needs what the point's machine needed. */
  readonly architecture: Architecture;
  /** For an arm64 machine, the interrupt controller it has for life; not there for an x86-64 machine, which needs none. */
  readonly interruptController?: InterruptController;
}

/** An arm64 machine's interrupt controller: `gic-v3`, a GICv3 with its ITS; `gic-v2`, a GICv2 with no ITS, for a machine of at most 8 processors. A machine runs only on a worker that gives it. */
export type InterruptController = "gic-v3" | "gic-v2";

/** What a worker has of what a machine can need, key by key, in the shape of `Needs`. */
export interface Has {
  /** The architecture of the worker's host. */
  readonly architecture: Architecture;
  /** For an arm64 worker, every interrupt controller its host's KVM gives a machine; not there for an x86-64 worker. */
  readonly interruptControllers?: readonly InterruptController[];
}

/** One key of what a machine needs that a worker does not cover, with what the worker has and what the machine needs of it. */
export type Lacking =
  | { readonly key: "architecture"; readonly has: Architecture; readonly needs: Architecture }
  | { readonly key: "interruptController"; readonly has: readonly InterruptController[]; readonly needs: InterruptController };

export interface Wanted {
  readonly machine: MachineId;
  readonly wanted: Phase;
}

export interface Run {
  command?: readonly string[];
  args?: readonly string[];
  workdir?: string;
  /** The user the command runs as, by name or number: this one when given, else the one the image names, else root. */
  user?: string;
  whenItEnds?: "stop" | "restart" | "restart-on-failure";
  /** The signal that asks the command to end when the machine is stopped, by its name, such as `TERM` or `RTMIN+3`, in place of the one the image names; `TERM` when the image names none. An image whose command is a system manager such as systemd and that names no stop signal should be given `RTMIN+3`, the signal that shuts systemd down. */
  stopSignal?: string;
}

export interface Environment {
  env?: Readonly<Record<string, string | SecretRef>>;
  envFrom?: readonly Ref<SecretStore>[];
  files?: readonly { readonly path: string; readonly secret: SecretRef; readonly mode?: number; readonly user?: string }[];
}

export interface UsesService {
  readonly service: ServiceName;
  readonly config?: Json;
}

export type Phase = "stopped" | "running" | "paused" | "hibernated";

export interface Shape {
  readonly kind: Kind;
  readonly cpus: number;
  readonly memory: Bytes;
  readonly most?: { readonly cpus: number; readonly memory: Bytes };
  readonly devices: readonly Device[];
}

interface MachineCommon extends Described {
  readonly id: MachineId;
  readonly shape: Shape;
  /** What it needs of the worker it runs on. */
  readonly needs: Needs;
  readonly cpus: number;
  readonly memory: Bytes;
  readonly devices: readonly DeviceState[];
  readonly on: NodeName;
  /** The machine's phase, not its command's: `running` says the machine runs, not that its command is well. When an oci machine's command ends, the machine stops, unless `whenItEnds` says to start the command again in the same machine; then a command that keeps failing leaves the machine `running`, and only what it writes (`logs`) says how it goes. `ended` says how the command last ended once the machine stopped by itself. */
  readonly phase: Phase;
  /** The phase the machine is wanted in. A call such as `start` changes this at once; the machine's worker then brings `phase` to it. */
  readonly wanted: Phase;
  /** Why the machine is not yet as it is wanted, in plain words, when that is known; gone once it is as wanted. */
  readonly waiting?: string;
  /** The last move, hibernation or start of the machine that was called off, why and when. A start is called off when nothing can ever make it happen, as when the point the machine was to carry on from has failed: the machine then rests stopped. It goes as soon as a later move, hibernation or start is asked for. */
  readonly calledOff?: { readonly doing: "move" | "hibernation" | "start" | "run"; readonly why: string; readonly at: Date };
  readonly moving?: NodeName;
  /** There from the change that moved the machine to the worker it is on until that worker says it runs, or is paused, there: the worker it came from still holds it still, whole, and it may still be brought back (`back`). */
  readonly arriving?: { readonly from: NodeName };
  /** While it is moving, when the move asked for a span of its own: the longest it may be held still for the switch, in milliseconds. */
  readonly heldStillAtMost?: number;
  /** While a running machine is wanted stopped and the stop was not forced: how long it is given to shut down by itself before it is ended. */
  readonly gently?: Seconds;
  /** The point the machine carries on from when it next starts: the one it was made from until it has started once, and its own while it is hibernated. */
  readonly from?: PointId;
  /** When the machine was made. */
  readonly made: Date;
}

export interface OciMachine extends MachineCommon {
  readonly kind: "oci";
  readonly command: readonly string[];
  readonly args: readonly string[];
  readonly workdir?: string;
  readonly user?: string;
  readonly stopSignal?: string;
  readonly env: Readonly<Record<string, string | SecretRef>>;
  readonly services: readonly UsesService[];
  readonly ended?: { readonly code: number } | { readonly signal: string };
}

export interface EfiMachine extends MachineCommon {
  readonly kind: "efi";
}

export type Machine = OciMachine | EfiMachine;

interface CreateCommon extends Described {
  devices?: readonly Device[];
  on?: NodeName;
}

interface Size {
  /** How many processors it has: 1 unless given, as `vx machine create` gives it. */
  cpus?: number;
  /** How much memory it has: 1 GiB unless given, as `vx machine create` gives it. */
  memory?: Bytes;
  /** How far it may be grown while it runs. Without it, it cannot be grown past what it starts with: the room to grow is set aside when its guest first boots, and a machine made from a point carries the room of the machine the point was taken of. So the limit is given when a machine is first made from a disk or an image, and not later. Memory is added in steps of 128 MiB from what it started with, so a limit on memory is kept as the largest size of whole steps that is not more than what was asked. */
  most?: { cpus: number; memory: Bytes };
}

export interface CreateOci extends CreateCommon, Size, Run, Environment {
  from: OciImage;
  services?: readonly UsesService[];
  /** An oci machine is of its boot disk's architecture. */
  architecture?: never;
  /** For an arm64 machine, the interrupt controller it has for life: `gic-v3`, or `gic-v2` for a machine of at most 8 processors, which runs only on workers that give one; unless given, what the cluster chooses. Refused for a boot disk of another architecture (`no-interrupt-controller-there`), and for a gic-v2 with more than 8 processors (`gic-v2-processors`). */
  interruptController?: InterruptController;
}

export interface CreateEfi extends CreateCommon, Size {
  from: EfiImage;
  /** The architecture of the system on its boot disk, which a disk that brings its own system does not say; unless given, what the cluster chooses. A boot disk of another architecture is refused (`other-architecture`), and so is arm64 while virtax carries no firmware for it (`no-firmware-there`). */
  architecture?: Architecture;
  /** An efi machine has no interrupt controller to choose. */
  interruptController?: never;
}

/** A machine made from a point carries on from it: it is of the point's kind and size, and runs what the point's machine ran, with the same environment and secrets. Change those after it is made, with `setEnvironment`, `setEnv`, `addService` or the file operations. */
export interface CreateResumed<From extends OciResume | EfiResume> extends CreateCommon {
  from: From;
  /** A machine made from a point is of the point's architecture. */
  architecture?: never;
  /** A machine made from a point has the point's interrupt controller. */
  interruptController?: never;
  cpus?: never;
  memory?: never;
  most?: never;
  command?: never;
  args?: never;
  workdir?: never;
  stopSignal?: never;
  user?: never;
  whenItEnds?: never;
  env?: never;
  envFrom?: never;
  files?: never;
  services?: never;
}

export type CreateMachine = CreateOci | CreateEfi | CreateResumed<OciResume> | CreateResumed<EfiResume>;

export interface Process extends Duplex {
  readonly errors: AsyncIterable<Uint8Array>;
  resize(size: { columns: number; rows: number }): Promise<void>;
  signal(signal: "INT" | "TERM" | "KILL" | "HUP"): Promise<void>;
  /** How the command ended, or `{ taken: true }` when another caller joined it (`join`): it runs on, for them. Given up by its `signal`, it fails with the signal's reason, as `output` and `errors` do. */
  readonly exit: Promise<{ code: number } | { signal: string } | { taken: true }>;
  /** How many bytes of what the command wrote, output and errors together, this caller has had so far, those of the calls before a `joinAgain` too, and those a join was told are gone ({@link Process.missed}). */
  had(): number;
  /** How many bytes of what the command wrote a join was told are gone: more came while its call was broken than init keeps. */
  missed(): number;
  /**
   * Joins again a command started with `keep` and `as` whose call broke, going on exactly after what this caller has
   * had, and writing again what was written to it that the command had not read, the last 4 MiB of it, before it
   * answers: nothing it wrote and nothing written to it is lost or given twice, unless more than is kept came
   * meanwhile ({@link Process.missed}). When its input was ended, the end is written again after those bytes, for it may
   * have been lost with the call; on a terminal only when the command had not read all that was written, as an end
   * there is a key.
   */
  joinAgain(options?: Cancel): Promise<Process>;
}

export interface ExecOptions extends Cancel {
  cwd?: string;
  /** Variables over the machine's own. The command always sees the machine's environment, the values of its secrets included. */
  env?: Readonly<Record<string, string>>;
  /** The user of the machine the command runs as: root unless given, even when the machine's own command runs as another user. File operations instead run as the machine's user unless given. */
  user?: string;
  terminal?: { columns: number; rows: number };
  timeout?: Seconds;
  /** A name the command is joined again by (`join`) once the call that started it has broken; it means something only with `keep`. */
  as?: string;
  /** Leave the command running when whoever asked for it goes away. Unless said, a command whose caller is gone is asked to end, and ended three seconds later if it still runs. */
  keep?: boolean;
}

/**
 * How a wait on a machine ended: it got where it was asked to be; what was asked was called off, with the cluster's
 * own words for why; or someone asked for something else of the machine meanwhile, which for a move includes a machine
 * found on a third worker with nothing under way: it was moved on from where it went, or placed again, before a read saw
 * it land. Each carries the machine as it is then. Tell them apart with `"arrived" in arrival` and so on.
 */
export type Arrival =
  | { readonly arrived: Machine }
  | { readonly calledOff: Machine; readonly doing: "move" | "hibernation" | "start" | "run"; readonly why: string }
  | { readonly overtaken: Machine };

/**
 * Asks, then waits until the machine is there, and answers with an {@link Arrival}. The cluster's events are followed
 * from before the call is made, and the machine is read once it is made and whenever an event speaks of it. The wait
 * has no time limit of its own; aborting `signal` gives up the wait only, never what was asked.
 */
export type Waiting = { wait: true } & Cancel;

/** How a move is going, as the worker the machine is leaving tells it. */
export interface MoveProgress {
  readonly machine: MachineId;
  readonly from: NodeName;
  readonly to: NodeName;
  readonly step: "preparing" | "copying-memory" | "switching-over" | "done" | "failed";
  /** Which round of its memory has just been sent, from 0. */
  readonly round?: number;
  /** The memory still to send. It falls as rounds go by, and rises when the machine writes faster than it is copied. */
  readonly remaining?: Bytes;
  /** Milliseconds: how long the machine was held still for the switch, once that has happened. */
  readonly heldStill?: number;
  /** In plain words, why it failed: the same words the cluster's events give for a move that is called off. */
  readonly why?: string;
}

type Inside = OciMachine | MachineId;

export interface DeviceBuilders {
  block(options: { disk: Ref<Disk>; name?: string; mountAt?: string }): BlockDevice;
  net(options: { network: Ref<Network>; name?: string; ip?: string; egress?: Egress; names?: readonly string[] }): NetDevice;
}

export interface Machines {
  readonly device: DeviceBuilders;

  /** Makes a machine and wants it running. Answers when the cluster has taken it, before the machine runs: its `phase` becomes `running` once its worker has started it. With `{ wait: true }` it answers once the machine runs ({@link Waiting}). */
  create(options: CreateResumed<OciResume>): Promise<OciMachine>;
  create(options: CreateResumed<EfiResume>): Promise<EfiMachine>;
  create(options: CreateEfi): Promise<EfiMachine>;
  create(options: CreateOci): Promise<OciMachine>;
  create(options: CreateMachine, waiting: Waiting): Promise<Arrival>;

  get(machine: Ref<Machine>): Promise<Machine>;
  list(options?: { on?: NodeName; phase?: Phase; kind?: Kind; network?: Ref<Network>; disk?: Ref<Disk> } & Matching): Promise<Machine[]>;
  update: Update<Machine>;
  /** The machine as it is now, then again each time something of it changes, until it is removed. An event that changes nothing of the machine gives nothing. Beside the events it reads the machine at least every 3 s, so a change no event told of is still seen. */
  watch(machine: Ref<Machine>, options?: Cancel): AsyncIterable<Machine>;
  /** Waits until the machine is in `phase`, without asking anything of it, and answers it as it is then: so a machine whose command ends by itself is waited for until it has stopped, and `ended` then says how its command ended. A machine removed meanwhile ends the wait with `no-such-machine`. The cluster's events are followed from before the machine is read; there is no time limit of its own, and aborting `signal` gives up the wait only. A machine nothing carries to `phase` is waited for until the wait is given up. */
  until(machine: Ref<Machine>, phase: Phase, options?: Cancel): Promise<Machine>;
  net(machine: Ref<Machine>, name: string): Promise<NetState>;
  block(machine: Ref<Machine>, name: string): Promise<BlockState>;
  /** Removes a stopped or a hibernated machine with the one call `remove`, and answers the disks it leaves, its boot disk first: they stay, as things of their own. */
  remove(machine: Ref<Machine>): Promise<{ removed: MachineId; left: DiskId[] }>;
  /**
   * Removes the machine, then its boot disk alone (`"boot"`) or every disk it leaves (`"all"`), one `disk.remove`
   * after another, and answers the disks removed and those still left. The first disk that cannot be removed ends it
   * with that disk's failure; the machine and the disks before that one are removed by then. An answer that names no
   * disk at all, as a control node of a build before it named them gives, or one that could not tell which disks the
   * machine had at that change, ends it with `disks-not-said`: no disk is removed, and the machine is.
   */
  remove(machine: Ref<Machine>, options: { disks: "boot" | "all" }): Promise<{ removed: MachineId; disks: DiskId[]; left: DiskId[] }>;

  /** These change what is wanted of the machine and answer with it at once, before the machine is in that phase. With `{ wait: true }` they answer once it is there ({@link Waiting}). */
  start(machine: Ref<Machine>): Promise<Wanted>;
  start(machine: Ref<Machine>, waiting: Waiting): Promise<Arrival>;
  stop(machine: Ref<Machine>, options?: { force?: boolean; grace?: Seconds }): Promise<Wanted>;
  stop(machine: Ref<Machine>, options: { force?: boolean; grace?: Seconds } & Waiting): Promise<Arrival>;
  /** Stops the machine, waits until it has stopped, then starts it: a stop, a start and the reads in between. */
  restart(machine: Ref<Machine>, options?: { force?: boolean; grace?: Seconds }): Promise<Wanted>;
  restart(machine: Ref<Machine>, options: { force?: boolean; grace?: Seconds } & Waiting): Promise<Arrival>;

  pause(machine: Ref<Machine>): Promise<Wanted>;
  pause(machine: Ref<Machine>, waiting: Waiting): Promise<Arrival>;
  resume(machine: Ref<Machine>): Promise<Wanted>;
  resume(machine: Ref<Machine>, waiting: Waiting): Promise<Arrival>;

  hibernate(machine: Ref<Machine>): Promise<Wanted>;
  hibernate(machine: Ref<Machine>, waiting: Waiting): Promise<Arrival>;
  wake(machine: Ref<Machine>): Promise<Wanted>;
  wake(machine: Ref<Machine>, waiting: Waiting): Promise<Arrival>;


  /** Takes a point of the machine. It answers once the cluster has agreed, with a point that is not ready yet: it can start machines on the worker the machine is on at once, and on any worker once all of it is in the pool. With `{ wait: true }` it answers once the point is ready, through the API's own `ready`: two calls; a point that could not be kept ends the wait with `point-failed` and why. */
  capture(machine: OciMachine, options?: Described, waiting?: Waiting): Promise<OciPoint>;
  capture(machine: EfiMachine, options?: Described, waiting?: Waiting): Promise<EfiPoint>;
  capture(machine: Machine | MachineId, options?: Described, waiting?: Waiting): Promise<Point>;

  /** Moves a running or a paused machine to another worker without stopping it. `heldStillAtMost`, in milliseconds, such as 50, is the longest the machine may be held still for the switch rather than what the cluster is set to: the rounds of the move aim at it, and a switch that cannot be done within it is called off, leaving the machine running where it was. */
  move(machine: Ref<Machine>, options?: { to?: NodeName; heldStillAtMost?: number } & Cancel): Promise<Machine>;
  /** Moves the machine and waits until it runs, or is paused, on the worker the move's answer said it was going to ({@link Waiting}), and that worker no longer holds it as arriving: until then the worker it came from can still bring it back, and a move brought back ends in its call-off. */
  move(machine: Ref<Machine>, options: { to?: NodeName; heldStillAtMost?: number } & Waiting): Promise<Arrival>;
  /** Brings back a machine the cluster moved to a worker which has not run it: it is on the worker it came from again, which lets it run on. The worker it moved to is asked first whether it runs it; when that worker is silent, only `silent` (the caller has made sure it does not run the machine) brings it back. Under the cluster's second rules. */
  back(machine: Ref<Machine>, options?: { silent?: boolean } & Cancel): Promise<Machine>;
  /** How the move of a machine goes, as the worker it is leaving tells it: where it stands now, then again at each step and after each round of its memory, and at the end whether it is done or failed, after which nothing more comes. A machine that is not moving fails as `not-moving`. */
  moving(machine: Ref<Machine>, options?: Cancel): AsyncIterable<MoveProgress>;

  /**
   * Gives the machine one more block or net, under the name it has: one call. A device without a name gets the next
   * free name of its kind, `block0` or `net0` and so on: reads the machine, then adds the device. Two unnamed devices
   * added at once can pick the same name, and the second is refused with `name-in-use`; where that matters, give each
   * a name of your own.
   */
  addDevice(machine: Ref<Machine>, device: Device): Promise<Machine>;
  /**
   * Gives the machine the disk as one more block under the next free name, `block0`, `block1` and so on: reads the
   * machine, then adds the block. Two callers at once can pick the same name, and the second is refused with
   * `name-in-use`; where that matters, use `addDevice` with a name of your own.
   */
  addBlock(machine: Ref<Machine>, options: { disk: Ref<Disk>; mountAt?: string }): Promise<Machine>;
  /**
   * Gives the machine one more net on the network under the next free name, `net0`, `net1` and so on: reads the
   * machine, then adds the net. Two callers at once can pick the same name, and the second is refused with
   * `name-in-use`; where that matters, use `addDevice` with a name of your own.
   */
  addNet(machine: Ref<Machine>, options: { network: Ref<Network>; ip?: string; egress?: Egress; names?: readonly string[] }): Promise<Machine>;
  removeDevice(machine: Ref<Machine>, name: string): Promise<Machine>;
  /** Gives a running machine this many processors, this much memory or both, with the one call `resize`: memory changes in steps of 128 MiB from what it started with, and never past what the machine may be grown to (`over-most`). */
  resize(machine: Ref<Machine>, size: { cpus?: number; memory?: Bytes }): Promise<Machine>;
  addCpu(machine: Ref<Machine>, count?: number): Promise<Machine>;
  addMemory(machine: Ref<Machine>, amount: Bytes): Promise<Machine>;
  removeCpu(machine: Ref<Machine>, count?: number): Promise<Machine>;
  removeMemory(machine: Ref<Machine>, amount: Bytes): Promise<Machine>;

  setEgress(machine: Ref<Machine>, net: string, egress: Egress): Promise<Machine>;
  setNames(machine: Ref<Machine>, net: string, names: readonly string[]): Promise<Machine>;

  /** The machine's serial console. Closed, or given up by its `signal`, its `output` ends where it is, without a failure. */
  console(machine: Ref<Machine>, options?: Cancel): Promise<Duplex>;

  setEnvironment(machine: Inside, environment: Environment): Promise<OciMachine>;
  setEnv(machine: Inside, name: string, value: string | SecretRef | undefined): Promise<OciMachine>;

  addService(machine: Inside, service: UsesService): Promise<OciMachine>;
  configureService(machine: Inside, service: ServiceName, config: Json): Promise<OciMachine>;
  removeService(machine: Inside, service: ServiceName): Promise<OciMachine>;
  service(machine: Inside, service: ServiceName): GuestChannel;

  /** Runs a command inside an oci machine and answers when it has ended; given up by its `signal`, it fails with the signal's reason, never with what had come. It runs as root unless `user` is given, with the machine's environment, secrets' values included. */
  exec(
    machine: Inside,
    command: readonly string[],
    options?: ExecOptions & { input?: Uint8Array | string },
  ): Promise<{ code: number; output: Uint8Array; errors: Uint8Array }>;
  spawn(machine: Inside, command: readonly string[], options?: ExecOptions): Promise<Process>;
  /** Joins again a kept command by the name it was given (`as`): what is written to it from now on is its input, and what it writes comes here. The caller that had it is told `{ taken: true }`. */
  join(machine: Inside, as: string, options?: { had?: number } & Cancel): Promise<Process>;
  connect(machine: Inside, options?: { shell?: string; user?: string; terminal?: { columns: number; rows: number } } & Cancel): Promise<Process>;
  /** A connection to a port inside an oci machine. Each direction ends by itself: `end` ends what is written, and `output` ends where the machine's end ends what it sends, while what is written after still reaches it. Closed, or given up by its `signal`, its `output` ends where it is, without a failure. */
  tunnel(machine: Inside, port: number, options?: Cancel): Promise<Duplex>;

  readonly fs: MachineFs;

  logs(machine: Inside, options?: { follow?: boolean; tail?: number } & Cancel): AsyncIterable<{ at: Date; stream: "output" | "errors"; line: string }>;
}
