import type { Bytes, Described, DiskId, Matching, NodeName, Ref, Update } from "./common.js";
import type { Architecture, Waiting } from "./machine.js";
import type { RegistryCredential } from "./registry.js";
import type { SecretRef } from "./secret.js";

/**
 * A disk. A machine's flush of it is answered as soon as the storage server on its worker has the write, in memory,
 * and the worker pushes it to the pool in the background. A worker that is told to stop pushes everything first; only
 * a worker that dies without warning loses what it had not pushed yet, never more than one layer may have unpushed.
 * No setting makes a flush wait for the pool.
 */
export interface Disk extends Described {
  readonly id: DiskId;
  readonly size: Bytes;
  /** Whether the disk can be used. A disk made by `create`, `copy` or from an image is not ready at first; `client.waitForReady(disk)` waits until it is. A machine refuses a disk that is not ready (`not-ready`). */
  readonly ready: boolean;
  readonly frozen: boolean;
  /** For a disk made from an OCI image: what the image itself says to run, kept with every copy of it. */
  readonly says?: ImageSays;
  /** Why the disk could not be made; such a disk never becomes ready. */
  readonly failed?: string;
  /** When the disk was made. */
  readonly made: Date;
  /** Why a disk that is not ready yet is waiting, in plain words, while it waits. */
  readonly waiting?: string;
  /** Why what the disk holds cannot be vouched for: a layer it shares was told whole naming a place in the pool that another layer holds. Such a disk is not copied and no machine is started from it (`disk-in-doubt`). */
  readonly doubtful?: string;
  /** The worker whose local store does not have the disk's newest writes, as it said: such a disk can be removed and is not used (`disk-lost`) unless that worker's store comes back with them. From rules 12. */
  readonly lost?: NodeName;
  /** For a disk made from an image, the architecture of the image's variant it was made of, kept with every copy; not there for a disk made empty or from a URL, which says nothing of what it holds, nor for one the cluster made before it knew architectures. */
  readonly architecture?: Architecture;
  /** There when the disk is pinned: how far the cluster has got with keeping it on every worker of its architecture. */
  readonly pinned?: Pinned;
}

/** What an OCI image itself says to run: what a machine gets for whatever it does not set. */
export interface ImageSays {
  readonly image: string;
  readonly command: readonly string[];
  readonly args: readonly string[];
  readonly env: Readonly<Record<string, string>>;
  readonly workdir?: string;
  readonly user?: string;
  readonly stopSignal?: string;
}

/** How far the cluster has got with keeping a pinned disk or point on every worker that could run a machine made from it. Pinning is worked towards, never waited for: each worker fetches what it lacks by itself. */
export interface Pinned {
  /** The workers that have all of it on their own disks now. */
  readonly on: readonly NodeName[];
  /** The workers it is pinned to, when it was pinned to some and not to all. */
  readonly to?: readonly NodeName[];
  /** How many workers it is to be on: those it was pinned to, or else every worker of its architecture the cluster has. It is on all of them when `on` names that many, and on none yet while there is no such worker. A disk that says no architecture, one made empty or from a URL, is kept on every worker of the cluster. */
  readonly workers: number;
  /** Why a worker has not all of it yet, in plain words, when that is known: it is being fetched, or that worker's own disk has no room for it. */
  readonly waiting?: string;
}

export interface Disks {
  /** Makes an empty disk, in the background: it answers at once with a disk that is not ready yet. With `{ wait: true }` it answers once the disk is ready, through the API's own `ready`: two calls. A machine refuses a disk that is not ready (`not-ready`). */
  create(options: { size: Bytes } & Described, waiting?: Waiting): Promise<Disk>;

  /** Copies a disk, in the background: it answers at once with a copy that is not ready yet. With `{ wait: true }` it answers once the copy is ready: two calls. */
  copy(disk: Ref<Disk>, options?: Described, waiting?: Waiting): Promise<Disk>;

  /** Makes a disk from an OCI image, such as `docker.io/library/nginx:1.27`, in the background: it answers at once with a disk that is not ready yet, and the disk is ready when the image has been turned into a block. `credentials` signs in to the image's registry: as registry credentials saved earlier, which have to be for that registry (`other-registry`), or as a user and password given for this one image. `architecture` says which of the image's variants to make the disk of; unless given, what the cluster chooses, and the disk fails when the image has none of it. With `{ wait: true }` it answers once the disk is ready, through the API's own `ready`: two calls. */
  fromImage(image: string, options?: { credentials?: Ref<RegistryCredential> | { username: string; password: string | SecretRef }; architecture?: Architecture } & Described, waiting?: Waiting): Promise<Disk>;

  /** Makes a disk that holds, byte for byte, the raw disk image a URL serves, in the background: it answers at once with a disk that is not ready yet, and the disk is ready when all of it has arrived. With `{ wait: true }` it answers once the disk is ready: two calls. */
  fromUrl(url: string, options?: Described, waiting?: Waiting): Promise<Disk>;

  grow(disk: Ref<Disk>, options: { size: Bytes }): Promise<Disk>;

  get(disk: Ref<Disk>): Promise<Disk>;
  list(options?: { frozen?: boolean; unused?: boolean } & Matching): Promise<Disk[]>;
  update: Update<Disk>;

  /** Pins a disk: the cluster keeps all of it, every layer it reads from, on the own disk of every worker of its architecture, or of the workers given in `on`, so that a machine made from it starts without reading the pool, and placement puts such a machine on a worker that has it when it can. Of a disk that is not frozen, only what no longer changes is kept. Answers at once, with the disk as it is then (`pinned` says how far it has got); a disk pinned already is kept where this pin says from then on. Refused whole with `no-room-to-pin` when a worker's own disk has no room for all of it, with `not-ready` while the disk is being made, and with `no-such-node`, `not-a-worker` or `worker-other-architecture` for a worker given that is none of its architecture; and with `rules-not-agreed` while the cluster has not agreed to rules 9. */
  pin(disk: Ref<Disk>, options?: { on?: readonly NodeName[] }): Promise<Disk>;

  /** Stops keeping a disk on every worker: each keeps what it has of it as any layer of the pool, while there is room. A disk that was not pinned stays as it is. Refused with `rules-not-agreed` while the cluster has not agreed to rules 9. */
  unpin(disk: Ref<Disk>): Promise<Disk>;

  remove(disk: Ref<Disk>): Promise<void>;
}
