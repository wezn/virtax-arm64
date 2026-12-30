import type { Described, DiskId, MachineId, Matching, NodeName, PointId, Ref, Update } from "./common.js";
import type { Pinned } from "./disk.js";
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
  /** There when the point is pinned: how far the cluster has got with keeping it on every worker of its architecture. */
  readonly pinned?: Pinned;
  /** When the point was taken. */
  readonly made: Date;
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

  /** Pins a point: the cluster keeps all of it, its memory, its state and each of its disks, on the own disk of every worker of its architecture, or of the workers given in `on`, so that a machine made from it wakes without reading the pool, and placement puts such a machine on a worker that has it when it can. Answers at once, with the point as it is then; a point pinned already is kept where this pin says from then on. Refused whole with `no-room-to-pin` when a worker's own disk has no room for all of it, with `not-ready` while the point is being kept, and with `no-such-node`, `not-a-worker` or `worker-other-architecture` for a worker given that is none of its architecture; and with `rules-not-agreed` while the cluster has not agreed to rules 9. */
  pin(point: Ref<Point>, options?: { on?: readonly NodeName[] }): Promise<Point>;

  /** Stops keeping a point on every worker: each keeps what it has of it as any layer of the pool, while there is room. A point that was not pinned stays as it is. Refused with `rules-not-agreed` while the cluster has not agreed to rules 9. */
  unpin(point: Ref<Point>): Promise<Point>;

  remove(point: Ref<Point>): Promise<void>;
}
