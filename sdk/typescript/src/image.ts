import type { Cancel, Described, DiskId, PointId, Ref } from "./common.js";
import type { Disk } from "./disk.js";
import type { Architecture } from "./machine.js";
import type { EfiPoint, OciPoint } from "./point.js";
import type { RegistryCredential } from "./registry.js";
import type { SecretRef } from "./secret.js";

interface ImageCommon {
  readonly disk: DiskId;
}

export interface OciImage extends ImageCommon {
  readonly kind: "oci";
  readonly reference?: string;
  readonly digest?: string;
  readonly defaults: {
    readonly command: readonly string[];
    readonly args: readonly string[];
    readonly env: Readonly<Record<string, string>>;
    readonly workdir?: string;
    readonly user?: string;
    /** The signal the image names to end its command, when it names one. */
    readonly stopSignal?: string;
  };
}

export interface EfiImage extends ImageCommon {
  readonly kind: "efi";
}

export interface OciResume extends ImageCommon {
  readonly kind: "oci";
  readonly point: PointId;
}
export interface EfiResume extends ImageCommon {
  readonly kind: "efi";
  readonly point: PointId;
}

export type Image = OciImage | EfiImage | OciResume | EfiResume;

export interface Images {
  /** Makes a disk from an OCI image, or reads one made before, and waits until the disk is ready: it answers with an image a machine can be made from at once. `credentials` signs in to the image's registry: as registry credentials saved earlier, which have to be for that registry (`other-registry`), or as a user and password given for this one image. `architecture` says which of the image's variants to make the disk of, as `disk.fromImage` takes it. Give `signal` to stop waiting. */
  oci(reference: string, options?: { credentials?: Ref<RegistryCredential> | { username: string; password: string | SecretRef }; architecture?: Architecture } & Described & Cancel): Promise<OciImage>;
  oci(disk: Ref<Disk>, options?: Cancel): Promise<OciImage>;

  efi(disk: Ref<Disk>): Promise<EfiImage>;
  /** Makes a disk from a raw disk image at a URL and waits until it is ready. Give `signal` to stop waiting. */
  efi(from: { url: string }, options?: Described & Cancel): Promise<EfiImage>;

  /** Waits until the point is ready, then, unless `disk` is given, copies the point's boot disk and waits until the copy is ready: it answers with what `machine.create` takes to carry on from the point. A point that can never become ready ends it with `point-failed`. Give `signal` to stop waiting; the copy, once asked for, stays. */
  point(point: OciPoint, options?: { disk?: Ref<Disk> } & Cancel): Promise<OciResume>;
  point(point: EfiPoint, options?: { disk?: Ref<Disk> } & Cancel): Promise<EfiResume>;
}
