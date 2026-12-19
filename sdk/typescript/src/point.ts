import type { Described, DiskId, MachineId, Matching, PointId, Ref, Update } from "./common.js";
import type { Machine, Needs, Shape } from "./machine.js";

interface PointCommon extends Described {
  readonly id: PointId;
  readonly of: MachineId;
  readonly shape: Shape;
  readonly disks: Readonly<Record<string, DiskId>>;
  readonly ready: boolean;
  /** Why the point can never become ready: its machine stopped, was removed, or lost its worker before all of the point was kept. Such a point starts no machine and can only be removed. */
  readonly failed?: string;
  /** Why what one of the point's disks holds cannot be vouched for, in the same words as that disk's `doubtful`: a layer it shares was told whole naming a place in the pool that another layer holds. */
  readonly doubtful?: string;
  /** What its machine needed of a worker, and what a machine made from it needs. */
  readonly needs: Needs;
}

export interface OciPoint extends PointCommon {
  readonly kind: "oci";
}
export interface EfiPoint extends PointCommon {
  readonly kind: "efi";
}
export type Point = OciPoint | EfiPoint;

export interface Points {
  get(point: Ref<Point>): Promise<Point>;
  list(options?: { of?: Ref<Machine> } & Matching): Promise<Point[]>;
  update: Update<Point>;
  remove(point: Ref<Point>): Promise<void>;
}
