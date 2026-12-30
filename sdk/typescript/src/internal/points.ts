import type { Cancel, Described, DiskId, Matching, NodeName, Ref } from "../common.js";
import type { Machine } from "../machine.js";
import type { Point, Points } from "../point.js";
import { VirtaxError } from "../errors.js";
import { describing, described, matching, needsOut, pinnedOut, present, ref, time } from "./convert.js";
import { inward, outward } from "./ids.js";
import { shapeOut } from "./machines.js";
import type { Wire } from "./wire.js";

type W = Record<string, any>;

export function pointOut(wire: W): Point {
  const shape = shapeOut(wire["shape"]);
  const disks: Record<string, DiskId> = {};
  for (const disk of wire["disks"] ?? []) disks[disk["name"]] = outward("disk", disk["disk"]);
  return {
    ...described(wire),
    id: outward("point", wire["id"]),
    of: outward("machine", wire["of"]),
    shape,
    disks,
    ready: Boolean(wire["ready"]),
    ...(present(wire, "failed") && wire["failed"] !== "" ? { failed: wire["failed"] } : {}),
    ...(present(wire, "doubtful") && wire["doubtful"] !== "" ? { doubtful: wire["doubtful"] } : {}),
    needs: needsOut(wire["needs"]),
    ...pinnedOut(wire),
    made: time(wire["made"]),
    kind: shape.kind,
  } as Point;
}

export class Points$ implements Points {
  constructor(private readonly wire: Wire) {}

  async get(point: Ref<Point>): Promise<Point> {
    return pointOut(await this.wire.unary("Point", "Get", { point: inward("point", ref(point)) }));
  }

  async list(options: { of?: Ref<Machine> } & Matching = {}): Promise<Point[]> {
    const request: W = matching(options);
    if (options.of !== undefined) request["of"] = inward("machine", ref(options.of));
    return ((await this.wire.unary("Point", "List", request))["points"] ?? []).map(pointOut);
  }

  update = async (point: Ref<Point>, as: Described): Promise<Point> =>
    pointOut(await this.wire.unary("Point", "Update", { point: inward("point", ref(point)), ...describing(as) }));

  async ready(point: Ref<Point>, cancel: Cancel = {}): Promise<Point> {
    const answered = pointOut(await this.wire.unary("Point", "Ready", { point: inward("point", ref(point)) }, cancel));
    if (answered.failed !== undefined) {
      throw new VirtaxError({ class: "conflict", code: "point-failed", point: answered.id, why: answered.failed, message: "the point could not be kept, and never becomes ready" });
    }
    return answered;
  }

  async pin(point: Ref<Point>, options: { on?: readonly NodeName[] } = {}): Promise<Point> {
    return pointOut(await this.wire.unary("Point", "Pin", { point: inward("point", ref(point)), on: [...(options.on ?? [])] }));
  }

  async unpin(point: Ref<Point>): Promise<Point> {
    return pointOut(await this.wire.unary("Point", "Unpin", { point: inward("point", ref(point)) }));
  }

  async remove(point: Ref<Point>): Promise<void> {
    await this.wire.unary("Point", "Remove", { point: inward("point", ref(point)) });
  }
}
