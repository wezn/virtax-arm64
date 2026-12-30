import * as grpc from "@grpc/grpc-js";
import { readFileSync } from "node:fs";
import type { Json, Ref, ServiceName } from "../common.js";
import type { Machine } from "../machine.js";
import type { GuestChannel, HostServiceRuntime } from "../services.js";
import { VirtaxError } from "../errors.js";
import { machineOut } from "./machines.js";
import { channelOver, type Opened } from "./channel.js";
import { ref } from "./convert.js";
import { endQuietly, failureOf, sendQuietly, serviceIn, type Cancel, type Method } from "./wire.js";

type W = Record<string, any>;

export interface Started {
  readonly listen: string;
  readonly config: Json;
  readonly worker: string;
}

const given = (args: readonly string[], name: string): string | undefined =>
  args.find((arg) => arg.startsWith(`--${name}=`))?.slice(name.length + 3);

export function startedWith(args: readonly string[]): Started {
  const listen = given(args, "listen");
  const config = given(args, "config");
  const worker = given(args, "worker");
  if (listen === undefined || config === undefined || worker === undefined) {
    throw new VirtaxError({
      class: "invalid",
      code: "not-a-host-service",
      proposed: true,
      message: "a host service is started by its worker with --listen=, --config= and --worker=",
    });
  }
  let read: Json;
  try {
    read = JSON.parse(readFileSync(config, "utf8")) as Json;
  } catch {
    throw new VirtaxError({ class: "invalid", code: "unreadable-config", proposed: true, message: `the config at ${config} is not JSON that can be read` });
  }
  return { listen, config: read, worker };
}

let hostedMethods: Record<string, Method> | undefined;

function methods(): Record<string, Method> {
  hostedMethods ??= serviceIn("virtax/cluster/hosted.proto", "virtax.cluster.Hosted");
  return hostedMethods;
}

export class Runtime$ implements HostServiceRuntime {
  readonly listen: string;
  readonly config: Json;
  readonly #client: grpc.Client;

  constructor(started: Started) {
    this.listen = started.listen;
    this.config = started.config;
    this.#client = new grpc.Client(`unix://${started.worker}`, grpc.credentials.createInsecure());
  }

  whoIs(address: string): Promise<Machine | undefined> {
    const found = methods()["WhoIs"]!;
    return new Promise((resolve, reject) => {
      this.#client.makeUnaryRequest(found.path, found.requestSerialize, found.responseDeserialize, { address }, new grpc.Metadata(), {}, (error, answer) => {
        if (!error) return resolve(machineOut(answer as W));
        const failure = failureOf(error);
        if (failure.failure.class === "missing") return resolve(undefined);
        reject(failure);
      });
    });
  }

  service(machine: Ref<Machine>, service: ServiceName): GuestChannel {
    return channelOver(ref(machine), service, (options) => this.#open(options));
  }

  #open(options: Cancel): Opened {
    if (options.signal?.aborted) throw options.signal.reason;
    const found = methods()["Call"]!;
    const call = this.#client.makeBidiStreamRequest(found.path, found.requestSerialize, found.responseDeserialize, new grpc.Metadata(), {});
    call.on("error", () => {});
    const abort = () => call.cancel();
    options.signal?.addEventListener("abort", abort, { once: true });
    return {
      send: (request) => sendQuietly(call, request),
      end: async () => endQuietly(call),
      answers: (async function* () {
        try {
          for await (const answer of call) yield answer as W;
        } catch (error) {
          if (options.signal?.aborted) throw options.signal.reason;
          throw failureOf(error as grpc.ServiceError);
        } finally {
          options.signal?.removeEventListener("abort", abort);
        }
      })(),
    };
  }

  close(): void {
    this.#client.close();
  }
}
