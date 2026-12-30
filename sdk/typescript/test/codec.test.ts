import { expect, test } from "bun:test";
import protobuf from "protobufjs";
import { Root, Type, conversion, deepest } from "../src/internal/codec.js";
import * as protocol from "../src/internal/protocol.js";
import { loaded, setFiles, written } from "../tools/codec.js";

// The SDK's codec, held to the one it had before: protobufjs's, loaded from the same .proto files, read and written
// with @grpc/proto-loader's options. For every message of every set: the same bytes for the same object, and the
// same object for the same bytes, both ways, by draws from each message's own fields with their edges.

const SEED = Number(process.env["VIRTAX_CODEC_SEED"] ?? 20261226);
const DRAWS = Number(process.env["VIRTAX_CODEC_DRAWS"] ?? 12);

const sets = setFiles();
const oldRoots: Record<string, protobuf.Root> = { control: loaded(sets.control), hosted: loaded(sets.hosted), guest: loaded(sets.guest) };
const newRoots: Record<string, Root> = { control: new Root("control"), hosted: new Root("hosted"), guest: new Root("guest") };

/** The same seed, the same draws (mulberry32). */
function random(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const edges: Record<string, unknown[]> = {
  uint32: [0, 1, 127, 128, 2 ** 31, 2 ** 32 - 1],
  int32: [0, -1, 1, 2 ** 31 - 1, -(2 ** 31), -128],
  uint64: [0, 1, 2 ** 31, 2 ** 32, 2 ** 53 - 1, 2 ** 53, 2 ** 53 + 2, 2 ** 64, "18446744073709551615", "9007199254740993"],
  int64: [0, -1, 2 ** 31, 2 ** 32, 2 ** 53 - 1, -(2 ** 53), 2 ** 53 + 2, -(2 ** 63), 2 ** 63, "-9223372036854775808", "9223372036854775807"],
  double: [0, -0, 1.5, -1e300, Number.MAX_VALUE, Number.MIN_VALUE, Number.POSITIVE_INFINITY, Number.NaN],
  bool: [true, false],
  string: ["", "a", "é漢字🙂", "\u{FEFF}lead", "x".repeat(300), "a\u0000b"],
};

/** A value for FIELD, drawn: one of its kind's edges or a value of its own. */
function drawn(field: protobuf.Field, draw: () => number, depth: number): unknown {
  const pick = <T>(of: T[]): T => of[Math.floor(draw() * of.length)]!;
  if (field.resolvedType instanceof protobuf.Enum) {
    const names = Object.keys(field.resolvedType.values);
    return draw() < 0.85 ? pick(names) : draw() < 0.5 ? field.resolvedType.values[pick(names)] : 1000 + Math.floor(draw() * 1000);
  }
  if (field.resolvedType instanceof protobuf.Type) return depth >= 3 ? {} : object(field.resolvedType, draw, depth + 1);
  switch (field.type) {
    case "bytes":
      return draw() < 0.2 ? new Uint8Array() : Uint8Array.from({ length: Math.floor(draw() * (draw() < 0.1 ? 5000 : 40)) }, () => Math.floor(draw() * 256));
    case "string":
      return draw() < 0.6 ? pick(edges["string"]!) : Array.from({ length: Math.floor(draw() * 20) }, () => String.fromCodePoint(Math.floor(draw() * 0x2fff) + 32)).join("");
    default: {
      const own = edges[field.type];
      if (own === undefined) throw new Error(`no draws for ${field.type}`);
      if (draw() < 0.7) return pick(own);
      if (field.type === "double") return (draw() - 0.5) * 1e6;
      if (field.type === "bool") return draw() < 0.5;
      const span = field.type.endsWith("64") ? 2 ** 40 : 2 ** 20;
      const value = Math.floor(draw() * span);
      return field.type.startsWith("u") ? value : value - span / 2;
    }
  }
}

/** An object for TYPE: each field given or left out, one member of each one-of or none, repeated and maps of any size. */
function object(type: protobuf.Type, draw: () => number, depth = 0): Record<string, unknown> {
  const made: Record<string, unknown> = {};
  const chosen = new Map<string, string | null>();
  for (const oneof of type.oneofsArray) chosen.set(oneof.name, draw() < 0.25 ? null : oneof.oneof[Math.floor(draw() * oneof.oneof.length)]!);
  for (const field of type.fieldsArray) {
    field.resolve();
    if (field.partOf && chosen.get(field.partOf.name) !== field.name) continue;
    if (!field.partOf && draw() < 0.2) continue;
    if (field.map) {
      const entries: Record<string, unknown> = {};
      const count = draw() < 0.1 ? 30 : Math.floor(draw() * 4);
      for (let at = 0; at < count; at++) entries[pickKey(draw, at)] = drawn(field, draw, depth);
      made[field.name] = entries;
    } else if (field.repeated) {
      const count = draw() < 0.1 ? 60 : Math.floor(draw() * 4);
      made[field.name] = Array.from({ length: count }, () => drawn(field, draw, depth));
    } else made[field.name] = drawn(field, draw, depth);
  }
  return made;
}

function pickKey(draw: () => number, at: number): string {
  const keys = ["", "a", "é", "key with space", "__proto__", `k${at}`];
  return draw() < 0.5 ? keys[Math.floor(draw() * keys.length)]! : `k${at}-${Math.floor(draw() * 1000)}`;
}

/** An object as text, keys in their order and bytes as bytes, so that two objects equal here are the same object. */
function said(value: unknown): string {
  return JSON.stringify(plain(value));
}

function plain(value: unknown): unknown {
  if (value instanceof Uint8Array) return { [Buffer.isBuffer(value) ? "Buffer" : value.constructor.name]: [...Buffer.from(value.buffer, value.byteOffset, value.byteLength)] };
  if (typeof value === "number" && (!Number.isFinite(value) || Object.is(value, -0))) return `number ${Object.is(value, -0) ? "-0" : value}`;
  if (Array.isArray(value)) return value.map(plain);
  if (value !== null && typeof value === "object") {
    const out: [string, unknown][] = [];
    for (const key of Object.keys(value)) out.push([key, plain((value as Record<string, unknown>)[key])]);
    return { entries: out };
  }
  return value;
}

// As the SDK reads: a call's messages (proto-loader's options), and a failure's details (wire.ts detailOf).
const options = [conversion, { longs: Number, enums: String, defaults: true, oneofs: false }] as const;

/** Old and new, written and read both ways, for OBJECT as TYPE; a reason, or nothing when the two agree. */
function disagreement(set: string, name: string, given: Record<string, unknown>): string | undefined {
  const oldType = oldRoots[set]!.lookupType(name);
  const newType = newRoots[set]!.lookupType(name);
  let oldBytes: Uint8Array;
  try {
    oldBytes = oldType.encode(oldType.fromObject(given)).finish();
  } catch (refused) {
    let newRefused: unknown;
    try {
      newType.encode(newType.fromObject(given)).finish();
    } catch (error) {
      newRefused = error;
    }
    if (newRefused === undefined) return `the old codec refused ${said(given)} (${(refused as Error).message}) and the new did not`;
    return undefined;
  }
  const newBytes = newType.encode(newType.fromObject(given)).finish();
  if (Buffer.compare(Buffer.from(oldBytes), Buffer.from(newBytes)) !== 0) return `bytes differ for ${said(given)}:\nold ${Buffer.from(oldBytes).toString("hex")}\nnew ${Buffer.from(newBytes).toString("hex")}`;
  for (const option of options) {
    const oldRead = said(oldType.toObject(oldType.decode(Buffer.from(newBytes)), option));
    const newRead = said(newType.toObject(newType.decode(Buffer.from(oldBytes)), option));
    if (oldRead !== newRead) return `read differs (${said(option)}) for ${said(given)}:\nold ${oldRead}\nnew ${newRead}`;
  }
  return undefined;
}

test("the code's tables are the .proto files' own (bun tools/codec.ts makes them again)", async () => {
  const committed = await Bun.file(new URL("../src/internal/protocol.ts", import.meta.url)).text();
  expect(committed === written()).toBe(true);
});

test(`every message, drawn ${DRAWS} times from its fields with their edges, is written and read as the old codec did (seed ${SEED})`, () => {
  const draw = random(SEED);
  const found: string[] = [];
  let checked = 0;
  for (const [set, root] of Object.entries(oldRoots)) {
    for (const name of protocol.sets[set]!.messages) {
      const type = root.lookupType(name);
      for (let one = 0; one < DRAWS; one++) {
        const given = object(type, draw);
        const reason = disagreement(set, name, given);
        checked++;
        if (reason !== undefined) found.push(`${set} ${name}: ${reason}`);
        if (found.length >= 5) break;
      }
    }
  }
  if (found.length > 0) throw new Error(`seed ${SEED}: ${found.length} disagreements of ${checked}, the first:\n${found.slice(0, 5).join("\n\n")}`);
  expect(checked).toBeGreaterThan(741 * DRAWS);
}, 600_000);

test("every request and answer of every operation, each field at its edges, is written and read as the old codec did", () => {
  const found: string[] = [];
  for (const [set, root] of Object.entries(oldRoots)) {
    for (const service of newRoots[set]!.servicesArray) {
      for (const one of service.methodsArray) {
        for (const type of [one.resolvedRequestType, one.resolvedResponseType]) {
          const name = type.fullName.slice(1);
          const oldType = root.lookupType(name);
          for (let edge = 0; edge < 8; edge++) {
            // Every field given, its kind's edge numbered EDGE, every member of every one-of in turn.
            const given: Record<string, unknown> = {};
            for (const field of oldType.fieldsArray) {
              field.resolve();
              if (field.partOf && !field.partOf.name.startsWith("_") && field.partOf.oneof[edge % field.partOf.oneof.length] !== field.name) continue;
              const value = valueAt(field, edge);
              given[field.name] = field.map ? { [`k${edge}`]: value, "": value } : field.repeated ? [value, value] : value;
            }
            const reason = disagreement(set, name, given);
            if (reason !== undefined) found.push(`${set} ${name}: ${reason}`);
          }
        }
      }
    }
  }
  expect(found.slice(0, 3)).toEqual([]);
});

function valueAt(field: protobuf.Field, edge: number): unknown {
  if (field.resolvedType instanceof protobuf.Enum) {
    const names = Object.keys(field.resolvedType.values);
    return edge === 7 ? 4242 : names[edge % names.length];
  }
  if (field.resolvedType instanceof protobuf.Type) return {};
  if (field.type === "bytes") return edge % 2 === 0 ? new Uint8Array() : new Uint8Array([0, 255, edge]);
  const own = edges[field.type]!;
  return own[edge % own.length];
}

test("a number past 2^53 is given as the old codec gave it: the nearest a number holds", () => {
  const type = newRoots["control"]!.lookupType("virtax.cluster.Placed");
  const field = type.fieldsArray.find((one) => one.kind === "uint64");
  expect(field).toBeDefined();
  for (const value of [2 ** 53 + 2, "9007199254740993", "18446744073709551615"]) {
    const bytes = type.encode(type.fromObject({ [field!.name]: value })).finish();
    const oldType = oldRoots["control"]!.lookupType("virtax.cluster.Placed");
    expect(type.toObject(type.decode(bytes), conversion)[field!.name]).toBe(oldType.toObject(oldType.decode(bytes), conversion)[field!.name] as number);
  }
});

test("the depth messages may be in one another is protobufjs's and protoc's own", () => {
  expect(deepest).toBe(100);
  expect(Type).toBeDefined();
});

test("a failure's status, read with no options as the SDK reads it, is the old codec's own", () => {
  const oldStatus = protobuf.Root.fromJSON({
    nested: { google: { nested: { rpc: { nested: {
      Status: { fields: { code: { type: "int32", id: 1 }, message: { type: "string", id: 2 }, details: { rule: "repeated", type: "Any", id: 3 } } },
      Any: { fields: { type_url: { type: "string", id: 1 }, value: { type: "bytes", id: 2 } } },
    } } } } },
  }).lookupType("google.rpc.Status");
  const newStatus = new Root("status").lookupType("google.rpc.Status");
  for (const given of [{}, { code: 5, message: "no such machine", details: [{ type_url: "type.googleapis.com/virtax.machine.NoSuchMachine", value: new Uint8Array([10, 1, 109]) }] }, { code: -1, details: [{}] }]) {
    const bytes = oldStatus.encode(oldStatus.fromObject(given)).finish();
    expect(Buffer.from(newStatus.encode(newStatus.fromObject(given)).finish()).equals(Buffer.from(bytes))).toBe(true);
    expect(said(newStatus.toObject(newStatus.decode(Buffer.from(bytes))))).toBe(said(oldStatus.toObject(oldStatus.decode(Buffer.from(bytes)))));
  }
});
