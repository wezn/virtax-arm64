import { afterEach, expect, test } from "bun:test";
import protobuf from "protobufjs";
import { connect, type Client } from "virtax";
import { conversion, deepest, Root, Type } from "../src/internal/codec.js";
import { messages, sets } from "../src/internal/protocol.js";
import { protos } from "../src/internal/wire.js";
import { control, type Control } from "../src/testing/control.js";
import { loaded, setFiles } from "../tools/codec.js";

// What an honest peer may send that the SDK's own encoder never writes, read as the codec before it read it
// (protobufjs, with @grpc/proto-loader's options); and what no honest peer sends, refused as a failure, never a hang,
// a crash or an allocation the size of a length the bytes claim.

const oldRoot = loaded(setFiles().control);
const newRoot = new Root("control");

const old = (name: string, bytes: Uint8Array) => {
  const type = oldRoot.lookupType(name);
  return type.toObject(type.decode(bytes), conversion);
};
const ours = (name: string, bytes: Uint8Array) => {
  const type: Type = newRoot.lookupType(name);
  return type.toObject(type.decode(bytes), conversion);
};

/** What reading BYTES as NAME comes to: the object, or the failure's text. */
function outcome(read: (name: string, bytes: Uint8Array) => unknown, name: string, bytes: Uint8Array): { object: unknown } | { failed: string } {
  try {
    return { object: read(name, bytes) };
  } catch (error) {
    return { failed: error instanceof Error ? error.message : String(error) };
  }
}

/** Both codecs read BYTES as NAME alike: the same object, its keys in the same order, or both refuse. */
function alike(name: string, bytes: Uint8Array): unknown {
  const before = outcome(old, name, bytes);
  const now = outcome(ours, name, bytes);
  if ("failed" in before) {
    expect(now).toHaveProperty("failed");
    return before;
  }
  expect(now).toHaveProperty("object");
  const object = (now as { object: unknown }).object;
  expect(object).toStrictEqual(before.object);
  expect(order(object)).toEqual(order(before.object));
  return object;
}

function order(value: unknown): unknown {
  if (value === null || typeof value !== "object" || Buffer.isBuffer(value)) return null;
  if (Array.isArray(value)) return value.map(order);
  return Object.entries(value).map(([key, one]) => [key, order(one)]);
}

// The wire, written by hand.
function varint(value: bigint | number): number[] {
  let left = BigInt.asUintN(64, BigInt(value));
  const out: number[] = [];
  do {
    const low = Number(left & 127n);
    left >>= 7n;
    out.push(left === 0n ? low : low | 128);
  } while (left !== 0n);
  return out;
}
const key = (id: number, wire: number) => varint((BigInt(id) << 3n) | BigInt(wire));
const delimited = (id: number, body: number[]) => [...key(id, 2), ...varint(body.length), ...body];
const text = (id: number, value: string) => delimited(id, [...Buffer.from(value)]);
const bytes = (...parts: number[][]) => new Uint8Array(parts.flat());

const ofControl = new Set(sets.control!.messages);
const WIRE: Record<string, number> = { double: 1, float: 5, fixed32: 5, sfixed32: 5, fixed64: 1, sfixed64: 1 };

/** A scalar of KIND on the wire, without its key. */
function scalar(kind: string, value: number | bigint | boolean): number[] {
  if (kind === "double") {
    const out = Buffer.alloc(8);
    out.writeDoubleLE(Number(value));
    return [...out];
  }
  if (kind === "bool") return varint(value ? 1 : 0);
  return varint(typeof value === "boolean" ? Number(value) : value);
}

const samples: Record<string, (number | bigint | boolean)[]> = {
  uint32: [0, 1, 300, 2 ** 32 - 1],
  int32: [0, -1, 2 ** 31 - 1, -(2 ** 31)],
  uint64: [0, 1, 2n ** 53n + 1n, 2n ** 64n - 1n],
  int64: [0, -1, -(2n ** 63n), 2n ** 63n - 1n],
  bool: [true, false, true],
  double: [0, -0, 1.5, Number.NaN, Number.POSITIVE_INFINITY],
  enum: [0, 1, 2, 999],
};

test("a repeated number is read the same packed, not packed, and both in one message, for every kind the control API repeats", () => {
  const seen = new Set<string>();
  for (const [name, table] of Object.entries(messages)) {
    if (!ofControl.has(name)) continue;
    for (const [, id, kind, , how] of table.fields) {
      if (!(how & 1) || how & 2 || !(kind in samples) || seen.has(kind)) continue;
      seen.add(kind);
      const values = samples[kind]!;
      const wire = WIRE[kind] ?? 0;
      const unpacked = values.flatMap((value) => [...key(id, wire), ...scalar(kind, value)]);
      const packed = delimited(
        id,
        values.flatMap((value) => scalar(kind, value)),
      );
      const fromUnpacked = alike(name, bytes(unpacked));
      const fromPacked = alike(name, bytes(packed));
      expect(fromPacked).toStrictEqual(fromUnpacked);
      const both = alike(name, bytes(packed, unpacked, delimited(id, [])));
      expect(((both as Record<string, unknown[]>)[table.fields.find(([, at]) => at === id)![0]] ?? []).length).toBe(values.length * 2);
    }
  }
  // The kinds the control API repeats that a packed form is defined for.
  expect([...seen].sort()).toEqual(expect.arrayContaining(["enum"]));
});

const LICENSE = "virtax.control.license.LicenseNamed";
const at = (seconds: number, nanos: number) => [...key(1, 0), ...varint(seconds), ...key(2, 0), ...varint(nanos)];

test("fields out of their order are read as in their order", () => {
  const fields = [text(1, "0123"), text(2, "Example GmbH"), delimited(3, at(1_800_000_000, 5)), delimited(4, at(1_900_000_000, 0)), [...key(5, 0), ...varint(14)], text(6, "cl_7f3a")];
  const inOrder = alike(LICENSE, bytes(...fields));
  expect(alike(LICENSE, bytes(...fields.slice().reverse()))).toStrictEqual(inOrder);
  expect(alike(LICENSE, bytes(fields[4]!, fields[0]!, fields[5]!, fields[2]!, fields[1]!, fields[3]!))).toStrictEqual(inOrder);
});

test("a field given twice: the last of a number or a text wins, a message is merged, a one-of's last member is the one", () => {
  const twice = alike(LICENSE, bytes(text(1, "first"), [...key(5, 0), ...varint(3)], text(1, "last"), [...key(5, 0), ...varint(14)], delimited(3, [...key(1, 0), ...varint(7)]), delimited(3, [...key(2, 0), ...varint(9)]))) as Record<string, unknown>;
  expect(twice["id"]).toBe("last");
  expect(twice["grace"]).toBe(14);
  expect(twice["issued"]).toStrictEqual({ seconds: 7, nanos: 9 });
  // A later default takes an earlier value away, as protobufjs's decoder does.
  expect((alike(LICENSE, bytes([...key(5, 0), ...varint(14)], [...key(5, 0), ...varint(0)])) as Record<string, unknown>)["grace"]).toBe(0);
  // proto3 optional, given twice: the last, the empty text kept as set.
  expect((alike(LICENSE, bytes(text(6, "a"), text(6, ""))) as Record<string, unknown>)["cluster"]).toBe("");

  // A one-of whose members came one after the other, and one member twice (merged).
  const EVENT = "virtax.control.cluster.Event";
  const event = newRoot.lookupType(EVENT);
  const members = event.oneofsArray.find((oneof) => !oneof.isProto3Optional && oneof.oneof.length > 2)!;
  const [first, second] = members.oneof.map((member) => event.fields[member]!).filter((field) => field.type !== "google.protobuf.Timestamp" && field.resolvedType instanceof Type);
  const switched = alike(EVENT, bytes(delimited(first!.id, text(1, "m1")), delimited(second!.id, text(1, "m2")))) as Record<string, unknown>;
  expect(switched[members.name]).toBe(second!.name);
  expect(switched).not.toHaveProperty(first!.name);
  alike(EVENT, bytes(delimited(second!.id, text(1, "m2")), delimited(first!.id, text(1, "m1")), delimited(first!.id, [...key(2, 0), ...varint(1)])));
});

test("unknown fields of every wire type are passed over, groups within groups too, and a known field on a wire type not its own", () => {
  const plain = [text(1, "0123"), [...key(5, 0), ...varint(14)]];
  const expected = alike(LICENSE, bytes(...plain));
  const group = (id: number, ...inner: number[][]) => [...key(id, 3), ...inner.flat(), ...key(id, 4)];
  const unknown = [
    [...key(1000, 0), ...varint(2n ** 64n - 1n)],
    [...key(1001, 1), 1, 2, 3, 4, 5, 6, 7, 8],
    delimited(1002, [9, 9, 9]),
    [...key(1003, 5), 1, 2, 3, 4],
    group(1004, [...key(1, 0), 1], delimited(2, [1, 2]), group(3, [...key(4, 5), 0, 0, 0, 0]), [...key(5, 1), 0, 0, 0, 0, 0, 0, 0, 0]),
    // Field 1 (a text) as a number, field 5 (a number) as a length-delimited field: neither taken.
    [...key(1, 0), 42],
    delimited(5, [1, 2, 3]),
    // The largest field number.
    [...key(2 ** 29 - 1, 0), 1],
  ];
  expect(alike(LICENSE, bytes(...unknown, ...plain))).toStrictEqual(expected);
  expect(alike(LICENSE, bytes(plain[0]!, ...unknown, plain[1]!))).toStrictEqual(expected);
  expect(alike(LICENSE, bytes(...plain, ...unknown))).toStrictEqual(expected);
});

test("an enum's value newer than the definitions is read as the codec before read it: its number", () => {
  const HAS = "virtax.machine.Has";
  const has = alike(HAS, bytes([...key(1, 0), ...varint(4242)], delimited(2, [...varint(1), ...varint(77)]), [...key(2, 0), ...varint(78)])) as Record<string, unknown>;
  expect(has["architecture"]).toBe(4242);
  expect((has["interrupt_controllers"] as unknown[]).slice(1)).toEqual([77, 78]);
  expect((alike(HAS, bytes([...key(1, 0), ...varint(-5)])) as Record<string, unknown>)["architecture"]).toBe(-5);
});

test("a bool is true when any bit of its varint is set, past the low 32 too, in every bool field of the protocol", () => {
  const EGRESS = "virtax.machine.Egress";
  const bools: [string, number[], boolean][] = [
    ["2^63", varint(2n ** 63n), true],
    ["2^32", varint(2n ** 32n), true],
    ["2^35 + 2^63", varint(2n ** 35n + 2n ** 63n), true],
    ["1", varint(1), true],
    ["2^64 - 1", varint(2n ** 64n - 1n), true],
    ["0 in ten bytes", [0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0], false],
    ["0", varint(0), false],
  ];
  for (const [said, value, expected] of bools) {
    const read = alike(EGRESS, bytes(key(1, 0), value)) as Record<string, unknown>;
    expect([said, read["everything"]]).toEqual([said, expected]);
  }
  // Every field of the protocol that is a bool (none is repeated or a map value), read with 2^63.
  for (const [name, table] of Object.entries(messages)) {
    if (!ofControl.has(name)) continue;
    for (const [field, id, kind, , how] of table.fields) {
      if (kind !== "bool" || how & 2) continue;
      const read = alike(name, bytes(key(id, 0), varint(2n ** 63n))) as Record<string, unknown>;
      expect([name, field, read[field]]).toEqual([name, field, how & 1 ? [true] : true]);
    }
  }
});

/** Reads BYTES as NAME with the codec of the SDK, and says how it failed, and how long and how much it took. */
function refused(name: string, given: Uint8Array, before = true): string {
  const heap = process.memoryUsage();
  const started = performance.now();
  const result = outcome(ours, name, given);
  const took = performance.now() - started;
  const grown = process.memoryUsage().arrayBuffers - heap.arrayBuffers;
  expect(result).toHaveProperty("failed");
  expect(took).toBeLessThan(1000);
  expect(grown).toBeLessThan(16 * 1024 * 1024);
  // The codec before refused it too.
  if (before) expect(outcome(old, name, given)).toHaveProperty("failed");
  return (result as { failed: string }).failed;
}

test("a length that runs past the end is refused, the largest a length may claim with no allocation of its size", () => {
  expect(refused(LICENSE, bytes([...key(1, 2), ...varint(100), 1, 2, 3]))).toContain("index out of range");
  for (const claimed of [2 ** 31 - 1, 2 ** 32 - 1]) {
    expect(refused(LICENSE, bytes([...key(1, 2), ...varint(claimed), 1, 2, 3]))).toMatch(/index out of range|invalid length encoding/);
    expect(refused(LICENSE, bytes([...key(3, 2), ...varint(claimed), 1, 2, 3]))).toMatch(/index out of range|invalid length encoding/);
    expect(refused(LICENSE, bytes([...key(1000, 2), ...varint(claimed)]))).toMatch(/index out of range|invalid length encoding/);
    expect(refused("virtax.machine.Has", bytes([...key(2, 2), ...varint(claimed), 1]))).toMatch(/index out of range|invalid length encoding/);
  }
  // A nested message whose own length runs past its parent's, though not past the end.
  expect(refused(LICENSE, bytes([...key(3, 2), 2, ...key(1, 2), 5], text(1, "abcdef")))).toContain("index out of range");
});

test("a varint longer than ten bytes is refused: a value, a tag, a length", () => {
  const long = Array(11).fill(0x80).concat([1]);
  expect(refused(LICENSE, bytes(key(5, 0), long))).toContain("invalid varint");
  expect(refused(LICENSE, bytes(delimited(3, [...key(1, 0), ...long])))).toContain("invalid varint");
  // A key or a length is five bytes at most, as protobufjs reads them.
  expect(refused(LICENSE, bytes(long))).toContain("invalid tag encoding");
  expect(refused(LICENSE, bytes([0x88, 0x80, 0x80, 0x80, 0x10]))).toContain("invalid tag encoding");
  expect(refused(LICENSE, bytes(key(1, 2), long, [1]))).toContain("invalid length encoding");
  expect(refused(LICENSE, bytes(key(1, 2), [0xff, 0xff, 0xff, 0xff, 0x08]))).toContain("invalid length encoding");
  // The one place the codec refuses what the codec before took: an unknown field's varint past ten bytes, which no
  // encoder writes (protobufjs passed over a varint of any length).
  expect(refused(LICENSE, bytes(key(1000, 0), long), false)).toContain("invalid varint");
  expect("object" in outcome(old, LICENSE, bytes(key(1000, 0), long))).toBe(true);
});

test("a message cut short anywhere is refused, or read as the codec before read the same bytes", () => {
  const whole = bytes(text(1, "0123456789abcdef"), text(2, "Example GmbH é漢"), delimited(3, at(1_800_000_000, 5)), [...key(5, 0), ...varint(2 ** 32 - 1)], text(6, "cl"));
  let failed = 0;
  for (let cut = 0; cut < whole.length; ++cut) {
    const result = alike(LICENSE, whole.subarray(0, cut));
    if (result !== null && typeof result === "object" && "failed" in result) {
      failed += 1;
      expect(outcome(ours, LICENSE, whole.subarray(0, cut))).toHaveProperty("failed");
    }
  }
  expect(failed).toBeGreaterThan(whole.length / 2);
  for (const [cutOff] of [[bytes(key(1001, 1), [1, 2, 3])], [bytes(key(1003, 5), [1])], [bytes(key(1004, 3), key(1, 0))], [bytes(key(1004, 3))]]) refused(LICENSE, cutOff!);
});

test(`nesting deeper than ${deepest} is refused at the same depth as before, and a hundred thousand deep with no overflow of the stack`, () => {
  // The control API's messages do not hold themselves, so their nesting is bounded by the definitions; a group
  // (in an unknown field) is the one thing that nests as deep as the bytes say.
  const nested = (depth: number) => bytes(Array.from({ length: depth }, (_, at) => key(1000 + at, 3)).flat(), Array.from({ length: depth }, (_, at) => key(1000 + depth - 1 - at, 4)).flat());
  const deepestTaken = [deepest - 1, deepest, deepest + 1, deepest + 2].filter((depth) => "object" in outcome(ours, LICENSE, nested(depth)));
  expect(deepestTaken).toEqual([deepest - 1, deepest, deepest + 1, deepest + 2].filter((depth) => "object" in outcome(old, LICENSE, nested(depth))));
  expect(deepestTaken.length).toBeGreaterThan(0);
  expect(deepestTaken.length).toBeLessThan(4);
  expect(refused(LICENSE, nested(100_000))).toContain("max depth exceeded");
  // Deep within a message held in a message, the bound counts the messages too.
  const within = bytes(delimited(3, [...nested(deepest)]));
  alike(LICENSE, within);
});

test("what no wire carries is refused: field number 0, wire types 6 and 7, a group's end not its own, an end with no group", () => {
  refused(LICENSE, bytes([0, 1]));
  refused(LICENSE, bytes(key(1000, 6), [1]));
  refused(LICENSE, bytes(key(1000, 7), [1]));
  refused(LICENSE, bytes(key(1000, 3), key(1001, 4)));
  refused(LICENSE, bytes(key(1000, 3), [0, 0]));
  alike(LICENSE, bytes(key(1000, 4)));
});

let cluster: Control | undefined;
let client: Client | undefined;
let restore: (() => void) | undefined;
afterEach(async () => {
  restore?.();
  await client?.close();
  await cluster?.close();
  cluster = client = restore = undefined;
});

test("an answer that is not a message is a failure of the call, and the next call is answered", async () => {
  // The fake writes, for this one method, whatever bytes the answer names, in place of the answer.
  const method = (protos().definition["virtax.control.license.License"] as Record<string, { responseSerialize: (value: unknown) => Buffer }>)["Get"]!;
  const serialize = method.responseSerialize;
  restore = () => (method.responseSerialize = serialize);
  method.responseSerialize = (value) => ((value as { raw?: Uint8Array }).raw ? Buffer.from((value as { raw: Uint8Array }).raw) : serialize(value));
  const answers: unknown[] = [
    { raw: bytes(key(1, 2), varint(2 ** 32 - 1)) },
    { raw: bytes(Array(11).fill(0x80), [1]) },
    { raw: bytes(Array.from({ length: 5000 }, (_, at) => key(1000 + at, 3)).flat()) },
    { cluster: "cl_7f3a", none: {} },
  ];
  let next = 0;
  cluster = await control({ handlers: { "License.Get": () => answers[next++] } });
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  for (let garbage = 0; garbage < 3; ++garbage) {
    const failed = await client.license.get().then(
      () => undefined,
      (error: unknown) => error,
    );
    expect(failed).toBeInstanceOf(Error);
  }
  expect(await client.license.get()).toEqual({ cluster: "cl_7f3a", state: "none" } as never);
});

// protobufjs is still what reads the codec before; the old Writer is taken only to be sure the two agree on what
// they write for the bytes above.
test("the hand-written wire is the wire protobufjs writes", () => {
  const writer = protobuf.Writer.create();
  writer.uint32((5 << 3) | 0).uint64(2 ** 32 - 1 as never).uint32((1 << 3) | 2).string("é");
  expect([...writer.finish()]).toEqual([...bytes(key(5, 0), varint(2 ** 32 - 1), text(1, "é"))]);
});
