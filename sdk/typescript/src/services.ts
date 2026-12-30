import type { Cancel, Json, MachineId, Ref, ServiceName } from "./common.js";
import type { SecretRef, SecretStore } from "./secret.js";
import type { Machine } from "./machine.js";

export type Hook = "before-capture" | "after-start-from-point" | "after-wake";

export interface GuestService {
  readonly name: ServiceName;
  readonly hooks: readonly Hook[];
  readonly image: string;
  readonly command: readonly string[];
  readonly keeps?: string;
}

export interface GuestServiceContract {
  init(request: { config: Json; machine: MachineId; why: "started" | "config-changed" }): Promise<void>;
  hook(request: { moment: Hook }): Promise<void>;
}

export interface GuestServices {
  get(name: ServiceName): Promise<GuestService>;
  list(): Promise<GuestService[]>;
}

export interface GuestChannel {
  readonly machine: MachineId;
  readonly service: ServiceName;
  /** Calls `method` with `request` as its one message, encoded: an empty one is one message of no bytes. Given up by its `signal`, it fails with the signal's reason, never with the part of the answer that had come. */
  unary(method: string, request: Uint8Array, options?: Cancel): Promise<Uint8Array>;
  /**
   * Opens a call of `method`: each `send` is one whole message of the request, encoded, and each answer one of the
   * answer. A call ended with nothing sent has no message, which an operation that takes one refuses.
   */
  stream(method: string, options?: Cancel): Promise<{
    readonly answers: AsyncIterable<Uint8Array>;
    send(request: Uint8Array): Promise<void>;
    end(): Promise<void>;
  }>;
  as<Typed>(make: (channel: GuestChannel) => Typed): Typed;
}

export interface HostService {
  readonly name: ServiceName;
  readonly address: string;
  readonly image: string;
  readonly command?: readonly string[];
  readonly args?: readonly string[];
  readonly config?: Json;
  readonly env?: Readonly<Record<string, string | SecretRef>>;
  readonly envFrom?: readonly Ref<SecretStore>[];
}

export interface HostServices {
  get(name: ServiceName): Promise<HostService>;
  list(): Promise<HostService[]>;
}

export interface HostServiceRuntime {
  readonly listen: string;
  readonly config: Json;
  whoIs(address: string): Promise<Machine | undefined>;
  service(machine: Ref<Machine>, service: ServiceName): GuestChannel;
  close(): void;
}

export async function hostServiceRuntime(options: { args?: readonly string[] } = {}): Promise<HostServiceRuntime> {
  const { Runtime$, startedWith } = await import("./internal/hosted.js");
  return new Runtime$(startedWith(options.args ?? process.argv.slice(2)));
}

export interface ServedGuestService {
  readonly socket: string;
  close(): Promise<void>;
}

export async function serveGuestService(
  contract: GuestServiceContract,
  options: { args?: readonly string[]; methods?: Readonly<Record<string, (request: Uint8Array) => Promise<Uint8Array>>> } = {},
): Promise<ServedGuestService> {
  const { serveGuest } = await import("./internal/guest.js");
  return serveGuest(contract, options.args ?? process.argv.slice(2), options.methods ?? {});
}
