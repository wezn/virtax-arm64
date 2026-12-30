import { isIP } from "node:net";
import * as grpc from "@grpc/grpc-js";
import { Root, Type } from "../internal/codec.js";
import { dialWith, lookedUp, outsideNow, outsideWith, protos } from "../internal/wire.js";
import { byReason, kebab, renamed } from "../internal/failures.js";

/** A method's answer. A stream's handler may say `startsLate`, in milliseconds: its stream is started (its headers sent) only then, as a control slow to start it does. */
export type Handler = ((call: any, callback?: grpc.sendUnaryData<unknown>) => unknown) & { startsLate?: number };
export type Handlers = Record<string, Handler>;

export interface Fake {
  readonly port: number;
  readonly calls: { method: string; request: unknown; authorization: string | undefined }[];
  close(): Promise<void>;
}

const statusRoot = new Root("status");

const codes = {
  invalid: grpc.status.INVALID_ARGUMENT,
  forbidden: grpc.status.PERMISSION_DENIED,
  missing: grpc.status.NOT_FOUND,
  conflict: grpc.status.FAILED_PRECONDITION,
  exhausted: grpc.status.RESOURCE_EXHAUSTED,
  unavailable: grpc.status.UNAVAILABLE,
} as const;

export class Failed extends Error {
  constructor(
    readonly cls: keyof typeof codes,
    readonly reason: string,
    readonly fields: object = {},
    readonly type?: string,
  ) {
    super(reason);
  }

  status(): grpc.ServiceError {
    const metadata = new grpc.Metadata();
    const type = this.type ?? detailFor(this.reason);
    if (type === undefined) return Object.assign(new Error(this.reason), { code: codes[this.cls], details: this.reason, metadata });
    const { root } = protos();
    let detail: Type | undefined;
    try {
      detail = lookedUp(root, type);
    } catch {
      detail = undefined;
    }
    const status = statusRoot.lookupType("google.rpc.Status");
    const bytes = status
      .encode(
        status.fromObject({
          code: codes[this.cls],
          message: this.reason,
          details: [{ type_url: `type.googleapis.com/${type}`, value: detail === undefined ? new Uint8Array() : detail.encode(detail.fromObject(this.fields)).finish() }],
        }),
      )
      .finish();
    metadata.set("grpc-status-details-bin", Buffer.from(bytes));
    return Object.assign(new Error(this.reason), { code: codes[this.cls], details: this.reason, metadata });
  }
}

function detailFor(reason: string): string | undefined {
  const code = byReason[reason];
  if (code === undefined) return undefined;
  const found: string[] = [];
  for (const nested of protos().root.typesArray) {
    const name = nested.name;
    if ((renamed[name] ?? (name === "NoSuchSshKey" ? "no-such-ssh-key" : kebab(name))) === code) found.push(nested.fullName.slice(1));
  }
  return found.sort((a, b) => Number(b.startsWith("virtax.control.")) - Number(a.startsWith("virtax.control.")))[0];
}

function services(): Map<string, grpc.ServiceDefinition> {
  const { definition } = protos();
  const found = new Map<string, grpc.ServiceDefinition>();
  for (const [name, value] of Object.entries(definition)) {
    if (!("format" in value)) found.set(name.slice(name.lastIndexOf(".") + 1), value as grpc.ServiceDefinition);
  }
  return found;
}

function unimplemented(name: string): grpc.ServiceError {
  return Object.assign(new Error(`${name} is not faked`), { code: grpc.status.UNIMPLEMENTED, details: `${name} is not faked`, metadata: new grpc.Metadata() });
}

function asStatus(error: unknown): grpc.ServiceError {
  if (error instanceof Failed) return error.status();
  if (error instanceof Error && typeof (error as Partial<grpc.ServiceError>).code === "number") {
    const given = error as Partial<grpc.ServiceError>;
    return Object.assign(new Error(error.message), { code: given.code!, details: given.details ?? error.message, metadata: given.metadata ?? new grpc.Metadata() });
  }
  const message = error instanceof Error ? error.message : String(error);
  return Object.assign(new Error(message), { code: grpc.status.INTERNAL, details: message, metadata: new grpc.Metadata() });
}

export async function fake(handlers: Handlers, at: { address?: string; port?: number; dial?: boolean } = {}): Promise<Fake> {
  const server = new grpc.Server();
  const calls: Fake["calls"] = [];
  for (const [service, definition] of services()) {
    const implementation: grpc.UntypedServiceImplementation = {};
    for (const [method, shape] of Object.entries(definition)) {
      const name = `${service}.${method}`;
      const handler = handlers[name];
      const record = (call: any, request: unknown) =>
        calls.push({ method: name, request, authorization: call.metadata.get("authorization")[0]?.toString() });
      if (!shape.requestStream && !shape.responseStream) {
        implementation[method] = async (call: any, callback: grpc.sendUnaryData<unknown>) => {
          record(call, call.request);
          if (!handler) return callback(unimplemented(name));
          try {
            callback(null, await handler(call));
          } catch (error) {
            callback(asStatus(error));
          }
        };
      } else if (shape.requestStream && !shape.responseStream) {
        implementation[method] = async (call: any, callback: grpc.sendUnaryData<unknown>) => {
          record(call, undefined);
          if (!handler) return callback(unimplemented(name));
          try {
            callback(null, await handler(call));
          } catch (error) {
            callback(asStatus(error));
          }
        };
      } else {
        implementation[method] = async (call: any) => {
          record(call, call.request);
          if (!handler) return call.emit("error", unimplemented(name));
          if (shape.responseStream && !shape.requestStream) {
            if (handler.startsLate) await new Promise((later) => setTimeout(later, handler.startsLate));
            call.sendMetadata(new grpc.Metadata());
          }
          try {
            await handler(call);
            if (!call.writableEnded) call.end();
          } catch (error) {
            call.emit("error", asStatus(error));
          }
        };
      }
    }
    server.addService(definition, implementation);
  }
  const port = await new Promise<number>((resolve, reject) =>
    server.bindAsync(`${at.address ?? "127.0.0.1"}:${at.port ?? 0}`, grpc.ServerCredentials.createInsecure(), (error, bound) => (error ? reject(error) : resolve(bound))),
  );
  const before = outsideNow();
  if (at.dial !== false) {
    dialWith({ resolve: async (name) => [isIP(name) ? name : (at.address ?? "127.0.0.1")], port });
    outsideWith({ port, fake: at.address ?? "127.0.0.1" });
  }
  return {
    port,
    calls,
    close: () =>
      new Promise<void>((resolve) => {
        dialWith(undefined);
        if (at.dial !== false) outsideWith(before);
        server.tryShutdown(() => resolve());
        setTimeout(() => server.forceShutdown(), 100).unref();
      }),
  };
}
