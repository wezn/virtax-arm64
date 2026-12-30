import * as grpc from "@grpc/grpc-js";
import { conversion, definitionOf, Enum, Root, Type, type MethodDefinition } from "./codec.js";
import { asGiven } from "./given.js";
import { lookup } from "node:dns/promises";
import { connect as handshake } from "node:tls";
import { VirtaxError, type FailureClass } from "../errors.js";
import { failure, type Detail } from "./failures.js";

export const apiPort = 7400;

export interface Dialer {
  resolve(name: string): Promise<string[]>;
  port: number;
}

const dns: Dialer = {
  async resolve(name) {
    return (await lookup(name, { all: true })).map((found) => found.address);
  },
  port: apiPort,
};

let dialer = dns;

/**
 * Events followed, as they come, until they end or are cut: a control node that stops fails the streams it still
 * answers (unavailable), and that is taken as their end, to be followed again; a failure of any other kind, or one
 * after the caller gave up, is thrown.
 */
export async function* untilCut<T>(events: AsyncIterable<T>, signal?: AbortSignal): AsyncGenerator<T> {
  try {
    yield* events;
  } catch (error) {
    if (!(error instanceof VirtaxError) || error.failure.class !== "unavailable" || signal?.aborted) throw error;
  }
}

/** What `beside` gives when EVERY ms passed with no event: the thing waited on is to be read again. */
export const readAgain: unique symbol = Symbol("read again");

/**
 * EVENTS as they come, and `readAgain` each time EVERY ms pass without one, so that a wait or a watch reads what it
 * follows beside its events. An event asked for when the time passed is not dropped: it is the next one given. Ending
 * early (a return, or a failure of the caller) leaves the asked-for event to `stop`, which ends the stream under it.
 */
export async function* beside<T>(events: AsyncIterable<T>, every: number, stop: AbortController): AsyncGenerator<T | typeof readAgain> {
  const iterator = events[Symbol.asyncIterator]();
  let pending: Promise<IteratorResult<T>> | undefined;
  try {
    for (;;) {
      pending ??= iterator.next();
      let timer: ReturnType<typeof setTimeout> | undefined;
      const guard = new Promise<typeof readAgain>((resolve) => (timer = setTimeout(() => resolve(readAgain), every)));
      const got = await Promise.race([pending, guard]).finally(() => clearTimeout(timer));
      if (got === readAgain) {
        yield readAgain;
        continue;
      }
      pending = undefined;
      if (got.done) return;
      yield got.value;
    }
  } finally {
    if (pending !== undefined) {
      pending.catch(() => {});
      stop.abort();
    }
  }
}

export function dialWith(next: Dialer | undefined): void {
  dialer = next ?? dns;
}

export const outsidePort = 443;

export interface Outside {
  port: number;
  roots?: Buffer;
  /** Reach this address in place of the name, without TLS: only the testing fake sets it. */
  fake?: string;
}

const theWeb: Outside = { port: outsidePort };

let outside = theWeb;

export function outsideWith(next: Outside | undefined): void {
  outside = next ?? theWeb;
}

export function outsideNow(): Outside {
  return outside;
}

const https = "https://";

export function outsideHost(endpoint: string): string | undefined {
  if (!endpoint.startsWith(https)) return undefined;
  const host = endpoint.slice(https.length).replace(/\/$/, "");
  const label = /^(?!-)[A-Za-z0-9-]{1,63}(?<!-)$/;
  const labels = host.replace(/\.$/, "").split(".");
  const name = host.length > 0 && host.length <= 253 && labels.every((part) => label.test(part)) && !labels.every((part) => /^[0-9]+$/.test(part));
  if (!name) {
    throw new VirtaxError({ class: "invalid", code: "not-an-api", proposed: true, message: `${endpoint} is not https:// and a name in DNS, written without a port or a path` });
  }
  return host;
}

export interface Watcher {
  /** Called as any call begins, quiet ones too; it refuses the call by throwing, and may give options for it. */
  opening?(): grpc.CallOptions | undefined;
  sending?(operation: string, request: object): object;
  started(operation: string): void;
  answered(operation: string, answer: unknown): void;
  failed(operation: string, error: VirtaxError): void;
}

let watcher: Watcher | undefined;

export function watchWith(next: Watcher | undefined): void {
  watcher = next;
}

let standingProof: string | undefined;

export function proveWith(proof: string | undefined): void {
  standingProof = proof;
}

// How the protocol's messages are written and read is in the SDK's own code (codec.ts, by the tables tools/codec.ts made
// from the .proto files): no file is read and nothing is made from the definitions as a program starts.
export { conversion };

function load(): { root: Root; definition: Record<string, Record<string, MethodDefinition>> } {
  const root = new Root("control");
  return { root, definition: definitionOf(root) };
}

/** The sets of definitions a service other than the control API's is in, by the .proto file that defines it. */
const services: Record<string, string> = {
  "virtax/cluster/hosted.proto": "hosted",
  "virtax/init/guest.proto": "guest",
};

export function serviceIn(file: string, name: string): Record<string, Method> {
  const set = services[file];
  if (set === undefined) throw notInApi(name);
  const found = definitionOf(new Root(set))[name];
  if (found === undefined) throw notInApi(name);
  return found as unknown as Record<string, Method>;
}

let loaded: ReturnType<typeof load> | undefined;

export function protos(): ReturnType<typeof load> {
  loaded ??= load();
  return loaded;
}

export interface Method {
  readonly path: string;
  readonly requestStream: boolean;
  readonly responseStream: boolean;
  readonly requestSerialize: (value: unknown) => Buffer;
  readonly responseDeserialize: (bytes: Buffer) => unknown;
}

export function method(service: string, name: string): Method {
  const { definition } = protos();
  const full = Object.keys(definition).find((key) => key.startsWith("virtax.control.") && key.endsWith(`.${service}`) && !("format" in definition[key]!));
  const found = full === undefined ? undefined : (definition[full] as Record<string, Method>)[name];
  if (found === undefined) throw notInApi(`${service}.${name}`);
  return found;
}

export function notInApi(what: string): VirtaxError {
  return new VirtaxError({ class: "invalid", code: "not-in-api", proposed: true, message: `${what} is not in the control API yet` });
}

const classes: Partial<Record<grpc.status, FailureClass>> = {
  [grpc.status.INVALID_ARGUMENT]: "invalid",
  [grpc.status.PERMISSION_DENIED]: "forbidden",
  [grpc.status.NOT_FOUND]: "missing",
  [grpc.status.FAILED_PRECONDITION]: "conflict",
  [grpc.status.RESOURCE_EXHAUSTED]: "exhausted",
  // OUT_OF_RANGE is the library's own status for a message past what one side reads, whichever side (rules/grpc `tooLong`).
  [grpc.status.OUT_OF_RANGE]: "exhausted",
  [grpc.status.UNAVAILABLE]: "unavailable",
};

const statusType = new Root("status").lookupType("google.rpc.Status");

function detailNamed(bytes: string | Buffer | undefined): string | undefined {
  if (!(bytes instanceof Uint8Array) || bytes.byteLength === 0) return undefined;
  try {
    const status = statusType.toObject(statusType.decode(bytes)) as { details?: { type_url: string }[] };
    const first = status.details?.[0]?.type_url;
    return first === undefined ? undefined : first.slice(first.lastIndexOf("/") + 1);
  } catch {
    return undefined;
  }
}

/** Sends REQUEST on CALL, or lets it fall once the API has ended the call: a write that cannot be made then ends
 * nothing, and what the call answered up to its end is read whole. It settles once the write is made or let fall. */
export function sendQuietly(call: grpc.ClientWritableStream<unknown> | grpc.ClientDuplexStream<unknown, unknown>, request: unknown): Promise<void> {
  return new Promise<void>((resolve) => {
    if (call.destroyed || call.writableEnded) return resolve();
    try {
      call.write(request, () => resolve());
    } catch {
      resolve();
    }
  });
}

/** Ends what is sent on CALL, or lets it fall once the API has ended the call. */
export function endQuietly(call: grpc.ClientWritableStream<unknown> | grpc.ClientDuplexStream<unknown, unknown>): void {
  if (call.destroyed || call.writableEnded) return;
  try {
    call.end();
  } catch {
    // Over by now: nothing more is sent.
  }
}

export function failureOf(error: grpc.ServiceError): VirtaxError {
  const cls = classes[error.code];
  const bytes = error.metadata?.get("grpc-status-details-bin")[0];
  if (detailNamed(bytes) === "virtax.cluster.OutcomeUnknown") {
    return new VirtaxError({ class: "unavailable", code: "outcome-unknown", message: error.details || "the call may or may not have been carried out" });
  }
  const detail = detailOf(bytes);
  if (error.code === grpc.status.DEADLINE_EXCEEDED) {
    return new VirtaxError({ class: "unavailable", code: "timed-out", message: error.details || "the call took longer than it was given" });
  }
  if (error.code === grpc.status.UNIMPLEMENTED && (error.details === "" || error.details === "Not yet implemented")) {
    return new VirtaxError({ class: "unavailable", code: "not-in-api", proposed: true, message: "the API does not do this yet" });
  }
  if (error.code === grpc.status.CANCELLED) {
    return new VirtaxError({ class: "unavailable", code: "cancelled", message: error.details || "the call was cancelled" });
  }
  if (cls === undefined) {
    const code = (grpc.status[error.code] ?? "unknown").toLowerCase().replaceAll("_", "-");
    return new VirtaxError({ class: "unavailable", code, proposed: true, message: error.details || code });
  }
  return new VirtaxError(failure(cls, error.details, detail));
}

function words(type: Type, value: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [name, field] of Object.entries(type.fields)) {
    const raw = value[name];
    const kind = field.resolve().resolvedType;
    if (kind instanceof Enum && (typeof raw === "string" || Array.isArray(raw))) {
      const names = Object.keys(kind.values);
      // The enum's own name, as Protocol Buffers prefixes its values (InterruptController's INTERRUPT_CONTROLLER_GIC_V2);
      // else what every value shares, for an enum whose values are not so named.
      const own = kind.name.replace(/([a-z0-9])([A-Z])/g, "$1_$2").toUpperCase() + "_";
      const shared = names.every((one) => one.startsWith(own))
        ? own
        : names.reduce((prefix, other) => {
            while (!other.startsWith(prefix)) prefix = prefix.slice(0, prefix.lastIndexOf("_", prefix.length - 2) + 1);
            return prefix;
          }, names[0] ?? "");
      const said = (one: unknown) => (typeof one === "string" ? one.slice(shared.length).toLowerCase().replaceAll("_", "-") : one);
      out[name] = Array.isArray(raw) ? raw.map(said) : said(raw);
    } else if (kind instanceof Type && Array.isArray(raw)) {
      out[name] = raw.map((one) => words(kind, one as Record<string, unknown>));
    } else if (kind instanceof Type && raw && typeof raw === "object" && !(raw instanceof Uint8Array)) {
      out[name] = words(kind, raw as Record<string, unknown>);
    } else {
      out[name] = raw;
    }
  }
  return out;
}

/** A failure's type by its name; one of init's, which control passes on under init's name, by the same message the control API declares for it. */
export function lookedUp(root: Root, name: string): Type {
  try {
    return root.lookupType(name);
  } catch (missing) {
    if (!name.startsWith("virtax.init.")) throw missing;
    return root.lookupType(`virtax.control.inside.${name.slice("virtax.init.".length)}`);
  }
}

function detailOf(bytes: string | Buffer | undefined): Detail | undefined {
  if (!(bytes instanceof Uint8Array) || bytes.byteLength === 0) return undefined;
  try {
    const status = statusType.toObject(statusType.decode(bytes)) as { details?: { type_url: string; value?: Uint8Array }[] };
    const { root } = protos();
    for (const any of status.details ?? []) {
      const name = any.type_url.slice(any.type_url.lastIndexOf("/") + 1);
      const type = lookedUp(root, name);
      const value = any.value ?? new Uint8Array();
      return { type: name, fields: words(type, type.toObject(type.decode(value), { longs: Number, enums: String, defaults: true, oneofs: false })) };
    }
  } catch {}
  return undefined;
}

export const leaderWait = 10_000;
let leaderWaitNow = leaderWait;

export function waitForLeaderUpTo(ms: number | undefined): void {
  leaderWaitNow = ms ?? leaderWait;
}

const firstPause = 200;
const longestPause = 1_000;

function noLeader(error: grpc.ServiceError): boolean {
  if (error.code !== grpc.status.UNAVAILABLE) return false;
  const bytes = error.metadata?.get("grpc-status-details-bin")[0];
  if (!(bytes instanceof Uint8Array) || bytes.byteLength === 0) return false;
  try {
    const status = statusType.toObject(statusType.decode(bytes)) as { details?: { type_url: string }[] };
    return (status.details ?? []).some((any) => any.type_url.slice(any.type_url.lastIndexOf("/") + 1) === "virtax.cluster.NoLeader");
  } catch {
    return false;
  }
}

class Waiting {
  readonly #started = Date.now();
  #pause = firstPause;

  left(): number {
    return this.#started + leaderWaitNow - Date.now();
  }

  again(error: grpc.ServiceError): number | undefined {
    if (!noLeader(error)) return undefined;
    if (this.left() < this.#pause) return undefined;
    const pause = this.#pause;
    this.#pause = Math.min(this.#pause * 2, longestPause);
    return pause;
  }
}

function pausing(ms: number, signal: AbortSignal | undefined): Promise<boolean> {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve(false);
    const done = (going: boolean) => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", stop);
      resolve(going);
    };
    const stop = () => done(false);
    const timer = setTimeout(() => done(true), ms);
    signal?.addEventListener("abort", stop, { once: true });
  });
}

const untrustedCodes = new Set([
  "UNABLE_TO_VERIFY_LEAF_SIGNATURE",
  "UNABLE_TO_GET_ISSUER_CERT",
  "UNABLE_TO_GET_ISSUER_CERT_LOCALLY",
  "SELF_SIGNED_CERT_IN_CHAIN",
  "DEPTH_ZERO_SELF_SIGNED_CERT",
  "CERT_UNTRUSTED",
  "CERT_HAS_EXPIRED",
  "CERT_NOT_YET_VALID",
  "CERT_REVOKED",
  "CERT_SIGNATURE_FAILURE",
]);

function certificateOf(host: string, port: number, roots: Buffer | undefined): Promise<"untrusted" | "misnamed" | undefined> {
  return new Promise((resolve) => {
    const socket = handshake({ host, port, servername: host, ALPNProtocols: ["h2"], ...(roots === undefined ? {} : { ca: roots }) }, () => {
      socket.destroy();
      resolve(undefined);
    });
    socket.setTimeout(2_000, () => {
      socket.destroy();
      resolve(undefined);
    });
    socket.on("error", (error: NodeJS.ErrnoException) => {
      resolve(error.code === "ERR_TLS_CERT_ALTNAME_INVALID" ? "misnamed" : untrustedCodes.has(error.code ?? "") ? "untrusted" : undefined);
    });
  });
}

export const flowWindow = 32 << 20;
// The most one answer of the control API may be, as in every client: a list of every machine is one message, and a
// cluster of a few thousand machines answers more than grpc-js's default 4 MiB.
export const mostAnswer = 2 ** 30;
// A control node that goes silent is called no more within about six seconds: each connection is asked every 3 s
// whether its node is still there, and one whose answer takes more than 3 s is ended, so that its calls fail and the
// next call goes to another node. A ping is a few bytes on a connection that carries calls anyway, never a call's cost.
const channelOptions: grpc.ChannelOptions = {
  "grpc-node.flow_control_window": flowWindow,
  "grpc.max_receive_message_length": mostAnswer,
  "grpc.keepalive_time_ms": 3_000,
  "grpc.keepalive_timeout_ms": 3_000,
  "grpc.keepalive_permit_without_calls": 1,
};
// The API as the outside reaches it is never pinged: what answers there is the operator's own balancer, which may
// count pings and end the connection for them, and there is no other node to move to.
const outsideOptions: grpc.ChannelOptions = { "grpc-node.flow_control_window": flowWindow, "grpc.max_receive_message_length": mostAnswer };

function hostPort(address: string, port: number): string {
  return address.includes(":") ? `[${address}]:${port}` : `${address}:${port}`;
}

export interface Cancel {
  signal?: AbortSignal | undefined;
}

export class Wire {
  readonly #endpoint: string;
  readonly #outside: string | undefined;
  readonly #metadata: grpc.Metadata;
  readonly #clients = new Map<string, grpc.Client>();
  readonly #streams = new Set<grpc.Call>();
  #known: string[] = [];
  #next = 0;
  #leader: string | undefined;
  #closed = false;

  constructor(endpoint: string, proof: string | undefined) {
    this.#endpoint = endpoint;
    this.#outside = outsideHost(endpoint);
    this.#metadata = new grpc.Metadata();
    proof ??= standingProof;
    if (proof !== undefined) this.#metadata.set("authorization", `Bearer ${proof}`);
  }

  async open(): Promise<void> {
    if (this.#outside !== undefined) {
      if (outside.fake !== undefined) return;
      const found = await lookup(this.#outside, { all: true }).catch(() => []);
      if (found.length === 0) {
        throw new VirtaxError({ class: "unavailable", code: "no-address", proposed: true, message: `${this.#endpoint} has no address` });
      }
      return;
    }
    this.#known = await dialer.resolve(this.#endpoint);
    if (this.#known.length === 0) {
      throw new VirtaxError({ class: "unavailable", code: "no-address", proposed: true, message: `${this.#endpoint} has no address` });
    }
    await this.findLeader();
  }

  async findLeader(): Promise<void> {
    if (this.#outside !== undefined) return;
    try {
      const nodes = (await this.unary("Cluster", "Nodes", {}, undefined, true)) as { controls?: { name: string; at: string }[]; leader?: string };
      const leader = nodes.controls?.find((control) => control.name === nodes.leader);
      const at = leader === undefined ? undefined : (await dialer.resolve(leader.at))[0];
      // A leader at an address of its own is followed only once it answers there: from behind a tunnel or a proxy
      // its own address may not be reachable, and calls then keep going through the node that answered.
      this.#leader = at !== undefined && (this.#known.includes(at) || (await this.#reachable(at, 1_000))) ? at : undefined;
    } catch {
      this.#leader = undefined;
    }
  }

  async #reachable(address: string, within: number): Promise<boolean> {
    const target = hostPort(address, dialer.port);
    let client = this.#clients.get(target);
    if (client === undefined) {
      client = new grpc.Client(target, grpc.credentials.createInsecure(), channelOptions);
      this.#clients.set(target, client);
    }
    const probed = client;
    return new Promise<boolean>((resolve) => probed.waitForReady(Date.now() + within, (error) => resolve(!error)));
  }

  #client(): grpc.Client {
    if (this.#outside !== undefined) return this.#outsideClient(this.#outside);
    const address = this.#leader ?? this.#known[this.#next % this.#known.length];
    if (address === undefined) throw new VirtaxError({ class: "unavailable", code: "not-connected", proposed: true, message: "the client is not connected" });
    const target = hostPort(address, dialer.port);
    let client = this.#clients.get(target);
    if (client === undefined) {
      client = new grpc.Client(target, grpc.credentials.createInsecure(), channelOptions);
      this.#clients.set(target, client);
    }
    return client;
  }

  #outsideClient(host: string): grpc.Client {
    const target = outside.fake !== undefined ? hostPort(outside.fake, outside.port) : outside.port === outsidePort ? host : `${host}:${outside.port}`;
    let client = this.#clients.get(target);
    if (client === undefined) {
      const credentials = outside.fake !== undefined ? grpc.credentials.createInsecure() : grpc.credentials.createSsl(outside.roots ?? null);
      client = new grpc.Client(target, credentials, outsideOptions);
      this.#clients.set(target, client);
    }
    return client;
  }

  async #ready(waiting: Waiting, signal: AbortSignal | undefined): Promise<grpc.Client> {
    let probed = false;
    for (;;) {
      const client = this.#client();
      const slice = Math.min(waiting.left(), 1_000);
      // The wait for the connection ends as soon as the call is given up, and a call given up meanwhile goes no further.
      const ready =
        slice > 0 &&
        (await new Promise<boolean>((resolve) => {
          const abort = () => resolve(false);
          signal?.addEventListener("abort", abort, { once: true });
          client.waitForReady(Date.now() + slice, (error) => {
            signal?.removeEventListener("abort", abort);
            resolve(!error);
          });
        }));
      if (signal?.aborted) throw signal.reason;
      if (ready) return client;
      if (this.#outside !== undefined && outside.fake === undefined && !probed) {
        probed = true;
        const refused = await certificateOf(this.#outside, outside.port, outside.roots);
        if (refused !== undefined) throw this.#plain(refused);
      }
      if (signal?.aborted) throw signal.reason;
      if (this.#closed || waiting.left() <= 0) throw this.#plain("does-not-answer");
      if (this.#outside === undefined) {
        if (this.#leader !== undefined) this.#leader = undefined;
        else this.#next += 1;
      }
    }
  }

  #plain(what: "does-not-answer" | "broke" | "untrusted" | "misnamed"): VirtaxError {
    const at = this.#outside === undefined ? undefined : `the API at ${this.#outside}`;
    const messages = {
      "does-not-answer": at === undefined ? "no control node of the API answers" : `${at} does not answer`,
      broke: at === undefined ? "the connection to a control node broke before it answered" : `the connection to ${at} broke before it answered`,
      untrusted: `${at} shows a certificate that is not trusted here`,
      misnamed: `${at} shows a certificate for another name`,
    };
    const codes = { "does-not-answer": "api-unreachable", broke: "connection-lost", untrusted: "certificate-refused", misnamed: "certificate-refused" } as const;
    return new VirtaxError({ class: "unavailable", code: codes[what], message: messages[what] });
  }

  #failed(error: grpc.ServiceError): VirtaxError {
    const local = error.code === grpc.status.UNAVAILABLE && !error.metadata?.get("content-type").length;
    if (this.#outside === undefined && error.code === grpc.status.UNAVAILABLE && !error.metadata?.get("grpc-status-details-bin").length) {
      if (this.#leader !== undefined) this.#leader = undefined;
      else this.#next += 1;
      if (!this.#closed) void this.findLeader();
    }
    return local ? this.#plain("broke") : failureOf(error);
  }

  /** What a call is made with; a call given a signal aborted already asks nothing, and fails at once with its reason. */
  #options(cancel?: Cancel): { call: grpc.CallOptions; signal: AbortSignal | undefined } {
    if (this.#closed) throw new VirtaxError({ class: "unavailable", code: "closed", message: "the client is closed" });
    if (cancel?.signal?.aborted) throw cancel.signal.reason;
    return { call: watcher?.opening?.() ?? {}, signal: cancel?.signal };
  }

  unary(service: string, name: string, request: object, cancel?: Cancel, quiet = false): Promise<any> {
    const found = method(service, name);
    let options: grpc.CallOptions;
    let signal: AbortSignal | undefined;
    try {
      ({ call: options, signal } = this.#options(cancel));
    } catch (refusal) {
      return Promise.reject(refusal);
    }
    const operation = `${service}.${name}`;
    const watching = quiet ? undefined : watcher;
    request = watching?.sending?.(operation, request) ?? request;
    try {
      asGiven(protos().root, found.path, request);
    } catch (refusal) {
      return Promise.reject(refusal);
    }
    watching?.started(operation);
    const waiting = new Waiting();
    return new Promise((resolve, reject) => {
      const attempt = async () => {
        let client: grpc.Client;
        try {
          client = await this.#ready(waiting, signal);
        } catch (failure) {
          watching?.failed(operation, failure as VirtaxError);
          return reject(failure);
        }
        // Given up between the connection and the call: nothing is sent.
        if (signal?.aborted) return reject(signal.reason);
        const call = client.makeUnaryRequest(found.path, found.requestSerialize, found.responseDeserialize, request, this.#metadata, options, (error, answer) => {
          signal?.removeEventListener("abort", abort);
          const pause = error ? waiting.again(error) : undefined;
          if (error && pause !== undefined && !this.#closed) {
            void pausing(pause, signal).then((going) => (going && !this.#closed ? void attempt() : give(error)));
          } else if (error) {
            give(error);
          } else {
            watching?.answered(operation, answer);
            resolve(answer);
          }
        });
        const abort = () => call.cancel();
        signal?.addEventListener("abort", abort, { once: true });
      };
      const give = (error: grpc.ServiceError) => {
        if (signal?.aborted) return reject(signal.reason);
        const failure = this.#failed(error);
        watching?.failed(operation, failure);
        reject(failure);
      };
      void attempt();
    });
  }

  async upload(service: string, name: string, requests: AsyncIterable<object> | Iterable<object>, cancel?: Cancel): Promise<any> {
    const found = method(service, name);
    const each = Symbol.asyncIterator in requests ? requests[Symbol.asyncIterator]() : requests[Symbol.iterator]();
    const first = await each.next();
    if (!first.done) asGiven(protos().root, found.path, first.value);
    const rest = (async function* () {
      if (first.done) return;
      yield first.value;
      for (let next = await each.next(); !next.done; next = await each.next()) yield next.value;
    })();
    return this.#upload(found, service, name, rest, cancel);
  }

  #upload(found: Method, service: string, name: string, requests: AsyncIterable<object>, cancel?: Cancel): Promise<any> {
    const { call: options, signal } = this.#options(cancel);
    const operation = `${service}.${name}`;
    const watching = watcher;
    watching?.started(operation);
    return new Promise((resolve, reject) => {
      void this.#ready(new Waiting(), signal).then(
        (client) => (signal?.aborted ? reject(signal.reason) : this.#uploading(client, found, options, signal, operation, watching, requests, resolve, reject)),
        (failure: VirtaxError) => {
          watching?.failed(operation, failure);
          reject(failure);
        },
      );
    });
  }

  #uploading(
    client: grpc.Client,
    found: Method,
    options: grpc.CallOptions,
    signal: AbortSignal | undefined,
    operation: string,
    watching: Watcher | undefined,
    requests: AsyncIterable<object> | Iterable<object>,
    resolve: (answer: unknown) => void,
    reject: (error: unknown) => void,
  ): void {
    {
      const call = this.#held(client.makeClientStreamRequest(found.path, found.requestSerialize, found.responseDeserialize, this.#metadata, options, (error, answer) => {
        signal?.removeEventListener("abort", abort);
        if (error) {
          const failure = this.#failed(error);
          watching?.failed(operation, failure);
          reject(failure);
        } else {
          watching?.answered(operation, answer);
          resolve(answer);
        }
      }));
      const abort = () => call.cancel();
      signal?.addEventListener("abort", abort, { once: true });
      // Once the API has answered, refused or not, what is still to be sent is let fall: its answer is the call's.
      let answered = false;
      call.once("status", () => {
        answered = true;
      });
      void (async () => {
        try {
          for await (const request of requests) {
            asGiven(protos().root, found.path, request);
            if (answered || call.destroyed) return;
            let full = false;
            try {
              full = !call.write(request);
            } catch {
              return;
            }
            if (full) await new Promise((drained) => {
              call.once("drain", drained);
              call.once("close", drained);
            });
          }
          endQuietly(call);
        } catch (error) {
          call.cancel();
          reject(error);
        }
      })();
    }
  }

  stream(service: string, name: string, request: object, cancel?: Cancel): AsyncIterable<any> {
    const found = method(service, name);
    try {
      asGiven(protos().root, found.path, request);
    } catch (refusal) {
      return (async function* () {
        throw refusal;
      })();
    }
    let options: grpc.CallOptions;
    let signal: AbortSignal | undefined;
    try {
      ({ call: options, signal } = this.#options(cancel));
    } catch (refusal) {
      return (async function* () {
        throw refusal;
      })();
    }
    const waiting = new Waiting();
    const open = async () => {
      const client = await this.#ready(waiting, signal);
      const call = this.#held(client.makeServerStreamRequest(found.path, found.requestSerialize, found.responseDeserialize, request, this.#metadata, options));
      call.on("error", () => {});
      return call;
    };
    return this.#answers(`${service}.${name}`, open, signal, waiting, true, true);
  }

  /** Opens a server stream and answers once the server has started it, so that what happens from then on is in it. */
  async follow(service: string, name: string, request: object, cancel?: Cancel): Promise<AsyncIterable<any>> {
    const found = method(service, name);
    asGiven(protos().root, found.path, request);
    const { call: options, signal } = this.#options(cancel);
    const waiting = new Waiting();
    const client = await this.#ready(waiting, signal);
    if (signal?.aborted) throw signal.reason;
    const call = this.#held(client.makeServerStreamRequest(found.path, found.requestSerialize, found.responseDeserialize, request, this.#metadata, options));
    call.on("error", () => {});
    if (signal?.aborted) call.cancel();
    else signal?.addEventListener("abort", () => call.cancel(), { once: true });
    // The operation is asked for only once the stream has started: control fixes where a stream begins when it starts
    // it, so everything from then on is in it, the call-off of what is asked included; asked for before, what is done
    // before the stream starts would be told to no one, and a read cannot tell a call-off from the one before it. A
    // stream that has not started within 10 s fails the wait, nothing asked.
    await new Promise<void>((resolve, reject) => {
      const done = () => {
        clearTimeout(timer);
        call.off("metadata", started);
        call.off("error", failed);
      };
      const started = () => {
        done();
        resolve();
      };
      const failed = (error: grpc.ServiceError) => {
        done();
        reject(this.#failed(error));
      };
      const timer = setTimeout(() => {
        done();
        call.cancel();
        reject(new VirtaxError({ class: "unavailable", code: "timed-out", message: "the cluster's events did not start within 10 s, so nothing was asked; ask again, or ask without waiting" }));
      }, 10_000);
      call.once("metadata", started);
      call.once("error", failed);
    });
    return this.#answers(`${service}.${name}`, async () => call, signal, waiting, false, true);
  }

  /**
   * A call both ways. `quiet` is for one that is not an answer a caller could take for whole, a tunnel or a console:
   * given up by its signal or closed by its caller, what it answers ends as it is, which is how it is closed.
   */
  duplex(service: string, name: string, cancel?: Cancel, quiet = false): Duplex {
    const found = method(service, name);
    const { call: options, signal } = this.#options(cancel);
    let call: grpc.ClientDuplexStream<unknown, unknown> | undefined;
    let closed = false;
    let written = false;
    // Once the API has ended the call (a command is over, a tunnel's other end has closed), what is still sent is let
    // fall: what the call answered up to then is read whole, and nothing said after it fails.
    let over = false;
    let headers: () => void = () => {};
    const answered = new Promise<void>((resolve) => {
      headers = resolve;
    });
    const opened = () => {
      if (call === undefined) {
        call = this.#held(this.#client().makeBidiStreamRequest(found.path, found.requestSerialize, found.responseDeserialize, this.#metadata, options));
        call.on("error", () => {});
        call.once("metadata", () => headers());
        call.once("status", (status: grpc.StatusObject) => {
          over = true;
          if (status.code === grpc.status.OK) headers();
        });
        call.once("close", () => {
          over = true;
        });
      }
      return call;
    };
    return {
      // Given up, a call to a command or a guest's service fails as given up: its end is never taken for the end of
      // the command or of the answer.
      answers: this.#answers(`${service}.${name}`, async () => opened(), signal, new Waiting(), false, quiet, quiet ? () => closed : undefined),
      send: (request) =>
        new Promise<void>((resolve, reject) => {
          try {
            asGiven(protos().root, found.path, request);
          } catch (refused) {
            if (!written) call?.cancel();
            throw refused;
          }
          written = true;
          if (over) return resolve();
          void sendQuietly(opened(), request).then(resolve);
        }),
      end: async () => {
        if (!over) endQuietly(opened());
      },
      cancel: () => {
        closed = true;
        call?.cancel();
      },
      answered,
    };
  }

  async *#answers(
    operation: string,
    open: () => Promise<grpc.ClientReadableStream<unknown> | grpc.ClientDuplexStream<unknown, unknown>>,
    signal: AbortSignal | undefined,
    waiting: Waiting,
    again: boolean,
    /** Whether a stream given up ends as it is, as what is read or followed does; else it fails with the reason. */
    endsWhenGivenUp: boolean,
    /** Whether the caller has closed it, which ends it as it is. */
    closedHere?: () => boolean,
  ): AsyncGenerator<any> {
    let call: grpc.ClientReadableStream<unknown> | grpc.ClientDuplexStream<unknown, unknown> | undefined;
    const abort = () => call?.cancel();
    signal?.addEventListener("abort", abort, { once: true });
    const watching = watcher;
    watching?.started(operation);
    let failed = false;
    try {
      call = await open();
      // Given up while the call was being opened: the listener had no call to cancel then.
      if (signal?.aborted) call.cancel();
      for (;;) {
        let answered = false;
        try {
          for await (const answer of call) {
            answered = true;
            yield answer;
          }
          break;
        } catch (error) {
          const pause = again && !answered && !signal?.aborted ? waiting.again(error as grpc.ServiceError) : undefined;
          if (pause === undefined || !(await pausing(pause, signal)) || this.#closed) throw error;
          call = await open();
          if (signal?.aborted) call.cancel();
        }
      }
    } catch (error) {
      // Given up while the client still connected: as given up, a stream that ends when given up quietly.
      if (signal?.aborted && error === signal.reason) {
        if (endsWhenGivenUp) return;
        throw error;
      }
      if (error instanceof VirtaxError) {
        failed = true;
        watching?.failed(operation, error);
        throw error;
      }
      if (closedHere?.() && (error as grpc.ServiceError).code === grpc.status.CANCELLED) return;
      if (signal?.aborted && (error as grpc.ServiceError).code === grpc.status.CANCELLED) {
        if (endsWhenGivenUp) return;
        throw signal.reason;
      }
      const failure = this.#failed(error as grpc.ServiceError);
      failed = true;
      watching?.failed(operation, failure);
      throw failure;
    } finally {
      if (!failed) watching?.answered(operation, undefined);
      signal?.removeEventListener("abort", abort);
      call?.cancel();
    }
  }

  /** A stream call, remembered until it ends, so that closing the client ends it: closing a channel lets calls already open go on. */
  #held<T extends grpc.Call>(call: T): T {
    this.#streams.add(call);
    call.on("status", () => this.#streams.delete(call));
    return call;
  }

  close(): void {
    this.#closed = true;
    for (const call of this.#streams) call.cancel();
    this.#streams.clear();
    for (const client of this.#clients.values()) client.close();
    this.#clients.clear();
  }
}

export interface Duplex {
  readonly answers: AsyncIterable<any>;
  send(request: object): Promise<void>;
  end(): Promise<void>;
  cancel(): void;
  /** Settles once the server has answered the call's headers, or the call has ended without them. */
  readonly answered: Promise<void>;
}
