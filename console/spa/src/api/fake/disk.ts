import { registryOf } from "@/console/registries/words";
import { noSuchCredential } from "./registry";
import type { Api } from "../api";
import type { Disk, DiskFrozen, DiskId, NoSuchDisk, NoSuchSecret, SecretRef } from "../types/model";
import { read, until, write, type Ctx } from "./answer";
import { says } from "./seed";
import { changed, describe, described, emit, id, later, matches, now, type World } from "./state";

const GiB = 1024 ** 3;

export const noSuchDisk = (disk: DiskId): NoSuchDisk => ({ failure: "missing", reason: "no such disk", disk });
export const diskFrozen = (disk: DiskId): DiskFrozen => ({ failure: "conflict", reason: "a frozen disk can be copied, and no machine can have it as a block", disk });

export function secretMissing(world: World, ref: SecretRef): NoSuchSecret | undefined {
  const store = world.stores.find((each) => each.id === ref.store);
  if (store?.secrets.includes(ref.name)) return undefined;
  return { failure: "missing", reason: "no such secret", secret: ref };
}

export function user(world: World, disk: DiskId): string | undefined {
  return world.machines.find((machine) => machine.shape.devices.some((device) => device.kind === "block" && device.disk === disk))?.id;
}

function made(world: World, disk: Disk, low: number, high: number, failure?: string): void {
  world.disks.push(disk);
  emit(world, { what: "disk-created", disk: disk.id });
  later(low, high, () => {
    const now = world.disks.find((each) => each.id === disk.id);
    if (!now) return;
    if (failure) {
      now.failed = failure;
      changed(world, "disk", now.id);
      return;
    }
    now.ready = true;
    emit(world, { what: "disk-ready", disk: now.id });
  });
}

export function diskArea(ctx: Ctx): Api["disk"] {
  return {
    create: (request) =>
      write(ctx, (world) => {
        const disk: Disk = { id: id("dsk"), size: request.size, ready: false, frozen: false, ...described(request), made: now() };
        made(world, disk, 1200, 2500);
        return disk;
      }),
    fromImage: (request) =>
      write(ctx, (world) => {
        const credentials = request.credentials;
        if (typeof credentials === "string") {
          const credential = world.credentials.find((each) => each.id === credentials);
          if (!credential) return noSuchCredential(credentials);
          const registry = registryOf(request.image);
          if (registry !== undefined && credential.registry !== registry) {
            return { failure: "invalid" as const, reason: "the credential is for another registry than the image's" as const, credential: credential.id, registry: credential.registry, image: request.image };
          }
        } else if (credentials && typeof credentials.password !== "string") {
          const missing = secretMissing(world, credentials.password);
          if (missing) return missing;
        }
        const disk: Disk = { id: id("dsk"), size: 10 * GiB, ready: false, frozen: false, says: says(request.image), architecture: request.architecture ?? "x86-64", ...described(request), made: now() };
        const broken = /(:|@)(missing|nope|404)|does-not-exist/.test(request.image) ? `manifest unknown: ${request.image} was not found in the registry` : undefined;
        made(world, disk, 2500, 5000, broken);
        return disk;
      }),
    fromUrl: (request) =>
      write(ctx, (world) => {
        const disk: Disk = { id: id("dsk"), size: 64 * GiB, ready: false, frozen: false, ...described(request), made: now() };
        const broken = /^https?:\/\//.test(request.url) && !request.url.includes("404") ? undefined : `could not fetch ${request.url}: 404 Not Found`;
        made(world, disk, 3000, 6000, broken);
        return disk;
      }),
    copy: (request) =>
      write(ctx, (world) => {
        const source = world.disks.find((each) => each.id === request.disk);
        if (!source) return noSuchDisk(request.disk);
        if (!source.ready) return { failure: "conflict" as const, reason: "it is still being made" as const, disk: source.id };
        if (source.doubtful !== undefined) return { failure: "conflict" as const, reason: "what the disk holds cannot be vouched for: a layer it shares names a place in the pool that another layer holds" as const, disk: source.id };
        const disk: Disk = { id: id("dsk"), size: source.size, ready: true, frozen: false, ...described(request, source), made: now() };
        if (source.says) disk.says = structuredClone(source.says);
        if (source.architecture) disk.architecture = source.architecture;
        world.disks.push(disk);
        emit(world, { what: "disk-created", disk: disk.id });
        emit(world, { what: "disk-ready", disk: disk.id });
        return disk;
      }),
    grow: (request) =>
      write(ctx, (world) => {
        const disk = world.disks.find((each) => each.id === request.disk);
        if (!disk) return noSuchDisk(request.disk);
        if (disk.frozen) return diskFrozen(disk.id);
        if (request.size <= disk.size) return { failure: "invalid" as const, reason: "a disk can be made larger, never smaller" as const, size: disk.size };
        disk.size = request.size;
        changed(world, "disk", disk.id);
        return disk;
      }),
    get: (request) => read(ctx, (world) => world.disks.find((each) => each.id === request.disk) ?? noSuchDisk(request.disk)),
    list: (request) =>
      read(ctx, (world) => ({
        disks: world.disks.filter(
          (disk) => matches(disk, request) && (request.frozen === undefined || disk.frozen === request.frozen) && (!request.unused || user(world, disk.id) === undefined),
        ),
      })),
    update: (request) =>
      write(ctx, (world) => {
        const disk = world.disks.find((each) => each.id === request.disk);
        if (!disk) return noSuchDisk(request.disk);
        describe(disk, request);
        changed(world, "disk", disk.id);
        return disk;
      }),
    ready: (request) =>
      read(ctx, async (world) => {
        if (!world.disks.some((each) => each.id === request.disk)) return noSuchDisk(request.disk);
        return until(() => {
          const disk = world.disks.find((each) => each.id === request.disk);
          if (!disk) return noSuchDisk(request.disk);
          return disk.ready || disk.failed ? disk : undefined;
        });
      }),
    remove: (request) =>
      write(ctx, (world) => {
        const disk = world.disks.find((each) => each.id === request.disk);
        if (!disk) return noSuchDisk(request.disk);
        const machine = user(world, disk.id);
        if (machine) return { failure: "conflict" as const, reason: "a machine has the disk as a block" as const, disk: disk.id, machine };
        const point = world.points.find((each) => each.disks.some((held) => held.disk === disk.id));
        if (point) return { failure: "conflict" as const, reason: "a point still has the disk" as const, disk: disk.id, point: point.id };
        world.disks = world.disks.filter((each) => each !== disk);
        emit(world, { what: "disk-removed", disk: disk.id });
        return { removed: disk.id };
      }),
  };
}
