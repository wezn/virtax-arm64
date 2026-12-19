import type { Has, InterruptController, Lacking, Needs } from "../types/model";
import type { NodeName, Placed, Wanted } from "../types/cluster";
import type { Phase } from "../types/machine";
import { log, seedLogs, startLines, flavour } from "./logs";
import { between, changed, emit, type World } from "./state";

/** What a worker gives: gic-v3 for an arm64 one that says none, nothing for an x86-64 one. */
function gives(has: Has): InterruptController[] {
  if (has.architecture !== "arm64") return [];
  return has.interruptControllers ?? ["gic-v3"];
}

/** Every key of needs the worker's has does not cover, the interrupt controller looked at once the architecture is. */
export function lacks(has: Has = { architecture: "x86-64" }, needs: Needs = { architecture: "x86-64" }): Lacking[] {
  if (has.architecture !== needs.architecture) return [{ key: "architecture", has: has.architecture, needs: needs.architecture }];
  if (needs.interruptController && !gives(has).includes(needs.interruptController)) return [{ key: "interruptController", has: gives(has), needs: needs.interruptController }];
  return [];
}

export function place(world: World, avoid?: NodeName, needs: Needs = { architecture: "x86-64" }): NodeName | undefined {
  const workers = world.members.filter(
    (member) =>
      member.kind === "worker" &&
      member.membership === "serving" &&
      member.placement === "included" &&
      member.health === "alive" &&
      member.name !== avoid &&
      lacks(member.has, needs).length === 0,
  );
  if (workers.length === 0) return undefined;
  const load = (name: NodeName): number => world.machines.filter((machine) => machine.on === name && machine.phase !== "stopped").length;
  return [...workers].sort((a, b) => load(a.name) - load(b.name))[0].name;
}

export function settle(world: World, machine: Placed, low = 900, high = 2200): void {
  const previous = world.moving.get(machine.id);
  if (previous) clearTimeout(previous);
  const timer = setTimeout(() => {
    world.moving.delete(machine.id);
    const now = world.machines.find((each) => each.id === machine.id);
    if (!now || now.phase === now.wanted) return;
    const from = now.phase;
    now.phase = now.wanted;
    if (now.phase === "hibernated") delete now.on;
    if (now.phase === "running" && !now.on) now.on = place(world, undefined, now.needs);
    if (now.phase === "running" && (from === "stopped")) {
      delete now.ended;
      if (!world.logs.has(now.id)) seedLogs(world, now, 0);
      for (const line of startLines(flavour(world, now))) log(world, now.id, line);
    }
    if (now.phase === "stopped" && from !== "hibernated" && now.shape.kind === "oci") {
      now.ended = { signal: "SIGTERM" };
      log(world, now.id, { stream: "errors", line: "received SIGTERM, shutting down" });
    }
    emit(world, { what: "machine-phase", machine: now.id, from, to: now.phase });
  }, between(low, high));
  world.moving.set(machine.id, timer);
}

export function want(world: World, machine: Placed, to: Phase): Wanted {
  machine.wanted = to;
  if (to === "running" && !machine.on) machine.on = place(world, undefined, machine.needs);
  changed(world, "machine", machine.id);
  settle(world, machine);
  return { machine: machine.id, wanted: to };
}

export function move(world: World, machine: Placed, to: NodeName, low = 1500, high = 3500): void {
  setTimeout(() => {
    const now = world.machines.find((each) => each.id === machine.id);
    if (!now || !now.on || now.on === to || now.phase !== "running") return;
    const from = now.on;
    now.on = to;
    emit(world, { what: "machine-moved", machine: now.id, from, to });
  }, between(low, high));
}

export function moving(machine: Placed): boolean {
  return machine.phase !== machine.wanted;
}
