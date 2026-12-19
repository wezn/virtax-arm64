import type { Api } from "../api";
import type { ArchitectureTotals, Member, NodeName, NodeNameTaken, PoolVolumeSeen, Totals } from "../types/cluster";
import type { Architecture } from "../types/machine";
import { needed } from "../types/model";
import type { Event, NoSuchNode, NotDrained, NotWorker } from "../types/control";
import { read, stream, write, type Ctx } from "./answer";
import { move, place } from "./phases";
import { between, emit, type World } from "./state";

const noSuchNode = (node: NodeName): NoSuchNode => ({ failure: "missing", reason: "no such node", node });
const notWorker = (node: NodeName): NotWorker => ({ failure: "invalid", reason: "the node is not a worker", node });

type WorkerMember = Extract<Member, { kind: "worker" }>;

function become(member: WorkerMember, membership: WorkerMember["membership"]): void {
  member.membership = membership;
}

function worker(world: World, node: NodeName): WorkerMember | NoSuchNode | NotWorker {
  const member = world.members.find((each) => each.name === node);
  if (member?.kind === "worker") return member;
  if (member || world.controls.some((each) => each.name === node)) return notWorker(node);
  return noSuchNode(node);
}

export function drainAway(world: World, node: NodeName): void {
  const step = (): void => {
    const member = world.members.find((each) => each.name === node);
    if (!member || member.kind !== "worker" || member.membership !== "draining") return;
    const left = world.machines.filter((machine) => machine.on === node && machine.phase !== "hibernated");
    if (left.length === 0) {
      become(member, "drained");
      emit(world, { what: "node-membership", node, to: "drained" });
      return;
    }
    const machine = left[0];
    const to = place(world, node, machine.needs);
    if (to && machine.phase === "running") move(world, machine, to, 0, 0);
    else {
      if (to) machine.on = to;
      else delete machine.on;
      emit(world, { what: "changed", of: "machine", id: machine.id });
    }
    setTimeout(step, between(1500, 3500));
  };
  setTimeout(step, between(1500, 3000));
}

export function matchesEvent(event: Event, request: { machine?: string; node?: string }): boolean {
  if (request.machine) {
    const about = "machine" in event ? event.machine : "of" in event && event.what !== "changed" ? event.of : event.what === "changed" ? event.id : undefined;
    if (about !== request.machine) return false;
  }
  if (request.node) {
    const about = "node" in event ? [event.node] : event.what === "machine-moved" ? [event.from, event.to] : event.what === "changed" && event.of === "node" ? [event.id] : [];
    if (!about.includes(request.node)) return false;
  }
  return true;
}

export function clusterArea(ctx: Ctx): Api["cluster"] {
  return {
    join: (request) =>
      write(ctx, (world) => {
        if (world.controls.some((control) => control.name === request.node.name)) {
          const taken: NodeNameTaken = { failure: "conflict", reason: "a control node of the cluster has this name", node: request.node.name };
          return taken;
        }
        const member: Member<{ membership: "serving" }> =
          request.node.kind === "worker"
            ? { ...request.node, membership: "serving", placement: "included", health: "alive" }
            : { ...request.node, membership: "serving", health: "alive" };
        world.members = world.members.filter((each) => each.name !== member.name);
        world.members.push(member);
        emit(world, { what: "node-joined", node: member.name });
        return member;
      }),
    drain: (request) =>
      write(ctx, (world) => {
        const member = worker(world, request.node);
        if ("failure" in member) return member;
        if (member.membership === "serving") {
          become(member, "draining");
          emit(world, { what: "node-membership", node: member.name, to: "draining" });
          drainAway(world, member.name);
        }
        return { ...member, membership: "draining" as const };
      }),
    exclude: (request) =>
      write(ctx, (world) => {
        const member = worker(world, request.node);
        if ("failure" in member) return member;
        if (member.placement !== "excluded") {
          member.placement = "excluded";
          emit(world, { what: "node-placement", node: member.name, to: "excluded" });
        }
        return member;
      }),
    include: (request) =>
      write(ctx, (world) => {
        const member = worker(world, request.node);
        if ("failure" in member) return member;
        if (member.placement !== "included") {
          member.placement = "included";
          emit(world, { what: "node-placement", node: member.name, to: "included" });
        }
        return member;
      }),
    undrain: (request) =>
      write(ctx, (world) => {
        const member = worker(world, request.node);
        if ("failure" in member) return member;
        if (member.membership !== "serving") {
          become(member, "serving");
          emit(world, { what: "node-membership", node: member.name, to: "serving" });
        }
        return { ...member, membership: "serving" as const };
      }),
    leave: (request) =>
      write(ctx, (world) => {
        const member = world.members.find((each) => each.name === request.node);
        if (!member) return noSuchNode(request.node);
        if (member.kind === "worker" && member.membership !== "drained") {
          const failure: NotDrained = { failure: "conflict", reason: "the worker still has machines on it", node: member.name };
          return failure;
        }
        world.members = world.members.filter((each) => each !== member);
        emit(world, { what: "node-left", node: member.name });
        return { left: member.name };
      }),
    nodes: () =>
      read(ctx, (world) => {
        const out: { controls: typeof world.controls; members: Member[]; leader?: NodeName } = { controls: world.controls, members: world.members };
        if (world.leader) out.leader = world.leader;
        return out;
      }),
    totals: () =>
      read(ctx, (world): Totals => {
        const workers = world.members.flatMap((member) => (member.kind === "worker" ? [member] : []));
        const of = (member: WorkerMember): Architecture => member.has?.architecture ?? "x86-64";
        const architectures: Architecture[] = ["x86-64", "arm64"];
        const byArchitecture: ArchitectureTotals[] = architectures
          .map((architecture) => {
            const these = workers.filter((member) => of(member) === architecture);
            return {
              architecture,
              workers: these.length,
              machines: world.machines.filter((machine) => needed(machine) === architecture).length,
              cpus: these.reduce((sum, member) => sum + (member.cpus ?? 0), 0),
              memory: these.reduce((sum, member) => sum + (member.memoryTotal ?? 0), 0),
              memoryUsed: these.reduce((sum, member) => sum + (member.memoryInUse ?? 0), 0),
            };
          })
          .filter((one) => one.architecture === "x86-64" || one.workers > 0);
        const sum = (pick: (one: ArchitectureTotals) => number) => byArchitecture.reduce((total, one) => total + pick(one), 0);
        return {
          workers: workers.length,
          machines: world.machines.length,
          cpus: sum((one) => one.cpus),
          memory: sum((one) => one.memory),
          memoryUsed: sum((one) => one.memoryUsed),
          pool: 0,
          poolUsed: 0,
          byArchitecture,
        };
      }),
    pool: () =>
      read(ctx, () => {
        const TiB = 1024 ** 4;
        const GiB = 1024 ** 3;
        const full = typeof localStorage !== "undefined" && localStorage.getItem("virtax.pool") === "full";
        const volumes: PoolVolumeSeen[] = [
          {
            volume: "vast-pool-0",
            size: 8 * TiB,
            used: full ? 7.9 * TiB : 3.1 * TiB,
            handed: full ? 7.95 * TiB : 3.6 * TiB,
            by: [
              { node: "wrk-0", handed: (full ? 4 : 1.8) * TiB, used: (full ? 3.98 : 1.6) * TiB },
              { node: "wrk-1", handed: (full ? 3.95 : 1.8) * TiB, used: (full ? 3.92 : 1.5) * TiB },
            ],
          },
          {
            volume: "vast-pool-1",
            size: 8 * TiB,
            used: full ? 7.92 * TiB : 1.2 * TiB,
            handed: full ? 7.96 * TiB : 1.5 * TiB,
            by: [
              { node: "wrk-2", handed: (full ? 4 : 0.9) * TiB, used: (full ? 3.97 : 0.7) * TiB },
              { node: "wrk-3", handed: (full ? 3.96 : 0.6) * TiB, used: (full ? 3.95 : 0.5) * TiB },
            ],
          },
        ];
        if (typeof localStorage !== "undefined" && localStorage.getItem("virtax.pool") === "pieces") {
          const pieces = (volume: string, by: [string, number, number][]): PoolVolumeSeen => ({
            volume,
            size: 2 * TiB,
            used: by.reduce((sum, [, used]) => sum + used * GiB, 0),
            handed: by.reduce((sum, [, , handed]) => sum + handed * GiB, 0),
            by: by.map(([node, used, handed]) => ({ node, used: used * GiB, handed: handed * GiB })),
          });
          return {
            volumes: [
              pieces("198.51.100.180:4420/example-block", [["wrk-0", 197.7, 320], ["wrk-1", 142.3, 256], ["wrk-2", 61, 128], ["wrk-3", 9.4, 64]]),
              pieces("198.51.100.181:4420/example-block", [["wrk-0", 201.2, 320], ["wrk-1", 188.9, 320], ["wrk-2", 40.1, 64]]),
            ],
            reserve: 256 * GiB,
          };
        }
        return { volumes, reserve: 256 * GiB };
      }),
    node: (request) =>
      read(ctx, (world) => world.controls.find((each) => each.name === request.node) ?? world.members.find((each) => each.name === request.node) ?? noSuchNode(request.node)),
    leadership: () =>
      stream(ctx, (world, out) => {
        const leader = world.controls.find((each) => each.name === world.leader);
        if (leader) out.item({ leader });
        const hear = (next: (typeof world.controls)[number]): void => out.item({ leader: next });
        world.led.add(hear);
        out.cleanup(() => world.led.delete(hear));
      }),
    events: (request) =>
      stream(ctx, (world, out) => {
        if (request.after !== undefined) {
          for (const event of world.events) if (event.at > request.after && matchesEvent(event, request)) out.item(event);
        }
        if (request.follow === false) {
          out.end();
          return;
        }
        const hear = (event: Event): void => {
          if (matchesEvent(event, request)) out.item(event);
        };
        world.heard.add(hear);
        out.cleanup(() => world.heard.delete(hear));
      }),
  };
}
