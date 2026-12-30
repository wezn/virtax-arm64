// How the SDK writes and reads the protocol's messages: by the tables of protocol.ts, which tools/codec.ts makes from
// the .proto files when the package is built. Nothing is made from text and no file is read: a program bundled with
// the SDK, or run where code may not be made from text, writes and reads as any other.
//
// It writes and reads as the codec the SDK had before did (protobufjs's, through @grpc/proto-loader, with keepCase,
// longs: Number, enums: String, defaults: true, oneofs: true): the same bytes for the same object, and the same object
// for the same bytes, a 64-bit number past 2^53 and an enum value of a newer control among them. test/codec.test.ts
// holds it to that codec.
import * as protocol from "./protocol.js";

/** One field: its name, number, kind (a scalar's own name, "enum" or "message"), the type it names, and how it is held. */
export type FieldTable = [name: string, id: number, kind: string, type: string | null, how: number];
/** One message: its fields in the order they are declared, and its one-ofs (the declared ones and proto3 optional's). */
export type MessageTable = { fields: FieldTable[]; oneofs: [name: string, members: string[], optional: boolean][] };
/** One enum: its values in the order they are declared. */
export type EnumTable = [name: string, value: number][];
/** One service: each method's name, request, answer, and whether each is a stream. */
export type ServiceTable = [name: string, request: string, response: string, requestStream: boolean, responseStream: boolean][];

const REPEATED = 1;
const MAP = 2;

/** How deep messages may be in one another, as protoc's and protobufjs's readers bound it. */
export const deepest = 100;

const NodeBuffer: typeof Buffer | undefined = typeof Buffer === "undefined" ? undefined : Buffer;

/** Bytes as the SDK has always given them: a Buffer where there is one (Node, Bun), else a Uint8Array. */
function bytesOf(array: Uint8Array | number[]): Uint8Array {
  if (NodeBuffer === undefined) return array instanceof Uint8Array ? array : Uint8Array.from(array);
  return NodeBuffer.isBuffer(array) ? array : NodeBuffer.from(array);
}

/** The bytes from START to END of BUF without a copy: a Buffer over them where there is one, as protobufjs read them. */
function bufferOver(buf: Uint8Array, start: number, end: number): Uint8Array {
  return NodeBuffer === undefined ? buf.subarray(start, end) : NodeBuffer.from(buf.buffer, buf.byteOffset + start, end - start);
}

// ---- the wire -------------------------------------------------------------------------------------------------------

// The kinds of field the protocol has (tools/codec.ts refuses any other), by number, for the codec's switches.
const DOUBLE = 1;
const UINT32 = 2;
const INT32 = 3;
const ENUM = 4;
const BOOL = 5;
const STRING = 6;
const BYTES = 7;
const UINT64 = 8;
const INT64 = 9;
const MESSAGE = 10;
const CODE: Record<string, number> = { double: DOUBLE, uint32: UINT32, int32: INT32, enum: ENUM, bool: BOOL, string: STRING, bytes: BYTES, uint64: UINT64, int64: INT64, message: MESSAGE };
/** Each kind's wire type. */
const WIRE = [-1, 1, 0, 0, 0, 0, 2, 2, 0, 0, 2];

function varintSize(value: number): number {
  return value < 128 ? 1 : value < 16384 ? 2 : value < 2097152 ? 3 : value < 268435456 ? 4 : 5;
}

// A 64-bit number's two halves, as the last split() left them.
let LO = 0;
let HI = 0;

/** Splits a 64-bit number (a number of at most 2^53 in size, or a bigint) into LO and HI, as two's complement. */
function split(value: number | bigint): void {
  if (typeof value === "number") {
    const size = value < 0 ? -value : value;
    let lo = size >>> 0;
    let hi = ((size - lo) / 4294967296) >>> 0;
    if (value < 0) {
      lo = (~lo + 1) >>> 0;
      hi = (~hi + (lo === 0 ? 1 : 0)) >>> 0;
    }
    LO = lo;
    HI = hi;
  } else {
    const bits = BigInt.asUintN(64, value);
    LO = Number(bits & 0xffffffffn);
    HI = Number(bits >> 32n);
  }
}

function longSize(lo: number, hi: number): number {
  const part1 = ((lo >>> 28) | (hi << 4)) >>> 0;
  const part2 = hi >>> 24;
  if (part2 !== 0) return part2 < 128 ? 9 : 10;
  if (part1 !== 0) return part1 < 16384 ? (part1 < 128 ? 5 : 6) : part1 < 2097152 ? 7 : 8;
  return varintSize(lo);
}

/** A string's length as UTF-8, a lone surrogate as three bytes, as protobufjs writes it. */
function utf8Length(value: string): number {
  if (value.length > 64 && NodeBuffer !== undefined) return NodeBuffer.byteLength(value, "utf8");
  let length = 0;
  for (let at = 0; at < value.length; ++at) {
    const c = value.charCodeAt(at);
    if (c < 128) length += 1;
    else if (c < 2048) length += 2;
    else if ((c & 0xfc00) === 0xd800 && at + 1 < value.length && (value.charCodeAt(at + 1) & 0xfc00) === 0xdc00) {
      ++at;
      length += 4;
    } else length += 3;
  }
  return length;
}

const wellFormed = (value: string): boolean => typeof (value as { isWellFormed?: () => boolean }).isWellFormed === "function" && (value as unknown as { isWellFormed: () => boolean }).isWellFormed();

/** Where a message is written: a buffer of the size measured beforehand, filled once. */
class Out {
  readonly buf: Uint8Array;
  pos = 0;
  #view: DataView | undefined;
  constructor(size: number) {
    this.buf = NodeBuffer === undefined ? new Uint8Array(size) : NodeBuffer.allocUnsafe(size);
  }

  uint32(value: number): void {
    const buf = this.buf;
    while (value > 127) {
      buf[this.pos++] = (value & 127) | 128;
      value >>>= 7;
    }
    buf[this.pos++] = value;
  }

  int32(value: number): void {
    if (value < 0) this.long(value >>> 0, 0xffffffff);
    else this.uint32(value);
  }

  long(lo: number, hi: number): void {
    const buf = this.buf;
    while (hi !== 0) {
      buf[this.pos++] = (lo & 127) | 128;
      lo = ((lo >>> 7) | (hi << 25)) >>> 0;
      hi >>>= 7;
    }
    while (lo > 127) {
      buf[this.pos++] = (lo & 127) | 128;
      lo >>>= 7;
    }
    buf[this.pos++] = lo;
  }

  double(value: number): void {
    this.#view ??= new DataView(this.buf.buffer, this.buf.byteOffset, this.buf.byteLength);
    this.#view.setFloat64(this.pos, value, true);
    this.pos += 8;
  }

  raw(bytes: Uint8Array): void {
    this.buf.set(bytes, this.pos);
    this.pos += bytes.length;
  }

  /** VALUE, whose length as UTF-8 is LENGTH, as protobufjs writes it. */
  string(value: string, length: number): void {
    const buf = this.buf;
    if (value.length > 64 && NodeBuffer !== undefined && (length === value.length || wellFormed(value))) {
      this.pos += (buf as Buffer).write(value, this.pos, length, length === value.length ? "latin1" : "utf8");
      return;
    }
    let pos = this.pos;
    for (let at = 0; at < value.length; ++at) {
      let c = value.charCodeAt(at);
      if (c < 128) buf[pos++] = c;
      else if (c < 2048) {
        buf[pos++] = (c >> 6) | 192;
        buf[pos++] = (c & 63) | 128;
      } else if ((c & 0xfc00) === 0xd800 && at + 1 < value.length && (value.charCodeAt(at + 1) & 0xfc00) === 0xdc00) {
        c = 0x10000 + ((c & 0x03ff) << 10) + (value.charCodeAt(++at) & 0x03ff);
        buf[pos++] = (c >> 18) | 240;
        buf[pos++] = ((c >> 12) & 63) | 128;
        buf[pos++] = ((c >> 6) & 63) | 128;
        buf[pos++] = (c & 63) | 128;
      } else {
        buf[pos++] = (c >> 12) | 224;
        buf[pos++] = ((c >> 6) & 63) | 128;
        buf[pos++] = (c & 63) | 128;
      }
    }
    this.pos = pos;
  }
}

// A byte-order mark is kept as a character of the string, as protobufjs keeps it.
const strict = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

class Reader {
  pos = 0;
  #view: DataView | undefined;
  constructor(
    readonly buf: Uint8Array,
    public len: number = buf.length,
  ) {}

  #outOfRange(size: number): RangeError {
    return new RangeError(`index out of range: ${this.pos} + ${size} > ${this.len}`);
  }

  #byte(): number {
    if (this.pos >= this.len) throw this.#outOfRange(1);
    return this.buf[this.pos++]!;
  }

  /** A varint of up to ten bytes, a 64-bit one: a number where it is at most 2^53 in size, else a bigint. */
  long(signed: boolean): number | bigint {
    let lo = 0;
    let hi = 0;
    let byte = 0;
    done: {
      for (let at = 0; at < 4; ++at) {
        byte = this.#byte();
        lo = (lo | ((byte & 127) << (at * 7))) >>> 0;
        if (byte < 128) break done;
      }
      byte = this.#byte();
      lo = (lo | ((byte & 127) << 28)) >>> 0;
      hi = (byte & 127) >> 4;
      if (byte < 128) break done;
      for (let at = 0; at < 5; ++at) {
        byte = this.#byte();
        hi = (hi | ((byte & 127) << (at * 7 + 3))) >>> 0;
        if (byte < 128) break done;
      }
      throw new Error("invalid varint encoding");
    }
    if (!signed || hi >>> 31 === 0) return hi < 0x200000 ? hi * 4294967296 + lo : (BigInt(hi) << 32n) | BigInt(lo);
    const low = (~lo + 1) >>> 0;
    const high = (~hi + (low === 0 ? 1 : 0)) >>> 0;
    return high < 0x200000 ? -(high * 4294967296 + low) : BigInt.asIntN(64, (BigInt(hi) << 32n) | BigInt(lo));
  }

  uint32(): number {
    let value = 0;
    for (let shift = 0; shift < 35; shift += 7) {
      const byte = this.#byte();
      if (shift < 32) value = (value | ((byte & 127) << shift)) >>> 0;
      if (byte < 128) return value;
    }
    // Past five bytes, the rest of a ten-byte varint is the upper half of a 64-bit one: passed over.
    for (let more = 0; more < 5; ++more) if (this.#byte() < 128) return value;
    throw new Error("invalid varint encoding");
  }

  int32(): number {
    return this.uint32() | 0;
  }

  /** A field's key: at most five bytes, its value within 32 bits, as protobufjs reads one. */
  tag(): number {
    let value = 0;
    for (let at = 0; at < 4; ++at) {
      const byte = this.#byte();
      value = (value | ((byte & 127) << (7 * at))) >>> 0;
      if (byte < 128) return value;
    }
    const last = this.#byte();
    if (last >= 128 || (last & 112) !== 0) throw new Error("invalid tag encoding");
    return (value | ((last & 15) << 28)) >>> 0;
  }

  /** A length: at most five bytes, below 2^31, as protobufjs reads one. */
  size(): number {
    let value = 0;
    for (let at = 0; at < 4; ++at) {
      const byte = this.#byte();
      value = (value | ((byte & 127) << (7 * at))) >>> 0;
      if (byte < 128) return value;
    }
    const last = this.#byte();
    if (last > 7) throw new Error("invalid length encoding");
    return (value | (last << 28)) >>> 0;
  }

  double(): number {
    if (this.pos + 8 > this.len) throw this.#outOfRange(8);
    this.#view ??= new DataView(this.buf.buffer, this.buf.byteOffset, this.buf.byteLength);
    const value = this.#view.getFloat64(this.pos, true);
    this.pos += 8;
    return value;
  }

  bytes(): Uint8Array {
    const length = this.size();
    if (this.pos + length > this.len) throw this.#outOfRange(length);
    const start = this.pos;
    this.pos += length;
    return bufferOver(this.buf, start, this.pos);
  }

  string(): string {
    const length = this.size();
    if (this.pos + length > this.len) throw this.#outOfRange(length);
    const buf = this.buf;
    const start = this.pos;
    const end = (this.pos += length);
    if (length === 0) return "";
    if (length <= 64) {
      let ascii = true;
      for (let at = start; at < end; ++at) {
        if (buf[at]! >= 128) {
          ascii = false;
          break;
        }
      }
      if (ascii) {
        if (length > 16) return String.fromCharCode.apply(null, buf.subarray(start, end) as unknown as number[]);
        let text = "";
        for (let at = start; at < end; ++at) text += String.fromCharCode(buf[at]!);
        return text;
      }
    }
    return strict.decode(buf.subarray(start, end));
  }

  skip(length: number): void {
    if (this.pos + length > this.len) throw this.#outOfRange(length);
    this.pos += length;
  }

  /** A bool: true when any bit of its varint of at most ten bytes is set, past the low 32 too, as protobufjs reads it. */
  bool(): boolean {
    let value = false;
    for (let at = 0; at < 10; ++at) {
      const byte = this.#byte();
      if (byte & 127) value = true;
      if (byte < 128) return value;
    }
    throw new Error("invalid varint encoding");
  }

  /** Passes over a varint of at most ten bytes. */
  skipVarint(): void {
    for (let at = 0; at < 10; ++at) if (this.#byte() < 128) return;
    throw new Error("invalid varint encoding");
  }

  /** Passes over a field of WIRE_TYPE whose tag was just read, a group with all it holds. */
  skipType(wireType: number, depth: number, tag?: number): void {
    if (depth > deepest) throw new Error("max depth exceeded");
    if (tag !== undefined && tag >>> 3 === 0) throw new Error("illegal tag: field number 0");
    switch (wireType) {
      case 0:
        this.skipVarint();
        return;
      case 1:
        this.skip(8);
        return;
      case 2:
        this.skip(this.size());
        return;
      case 3: {
        for (;;) {
          const inner = this.tag();
          if (inner >>> 3 === 0) throw new Error("illegal tag: field number 0");
          if ((inner & 7) === 4) {
            if (tag !== undefined && inner >>> 3 !== tag >>> 3) throw new Error("invalid end group tag");
            return;
          }
          this.skipType(inner & 7, depth + 1, inner);
        }
      }
      case 5:
        this.skip(4);
        return;
      default:
        throw new Error(`invalid wire type ${wireType} at offset: ${this.pos}`);
    }
  }
}

// ---- reflection, as much of protobufjs's as the SDK reads -----------------------------------------------------------

export class Enum {
  readonly fullName: string;
  /** Each value by its name, and (through valuesById) each name by its value, as protobufjs's Enum has them. */
  readonly values: Record<string, number>;
  readonly valuesById: Record<number, string>;
  constructor(
    readonly name: string,
    full: string,
    table: EnumTable,
  ) {
    this.fullName = `.${full}`;
    this.valuesById = Object.create(null) as Record<number, string>;
    for (const [one, value] of table) this.valuesById[value] = one;
    this.values = Object.create(this.valuesById) as Record<string, number>;
    for (const [one, value] of table) this.values[one] = value;
  }
}

export class OneOf {
  readonly fieldsArray: Field[] = [];
  constructor(
    readonly name: string,
    readonly oneof: string[],
    readonly isProto3Optional: boolean,
  ) {}
}

export class Field {
  readonly fullName: string;
  readonly repeated: boolean;
  readonly map: boolean;
  readonly keyType: string | undefined;
  partOf: OneOf | null = null;
  /** The one-of the field is a member of, where it is a declared one (not proto3 optional's). */
  oneof: OneOf | null = null;
  /** The kind as a number, the key the field is written with, its size, and the key and size of it length-delimited. */
  readonly code: number;
  readonly key: number;
  readonly keySize: number;
  readonly delimitedKey: number;
  readonly delimitedSize: number;
  /** Whether it is written packed (a repeated number), and whether its name is one a plain object inherits. */
  readonly packed: boolean;
  readonly inherited: boolean;
  /** Whether the field says whether it was given; set as its type is made, with the one-ofs. */
  present = false;
  /** The message or enum the field names, once looked up; its default, once known. */
  sub: Type | Enum | null | undefined = undefined;
  def: number | string | boolean | bigint | null | Uint8Array | undefined = undefined;
  constructor(
    readonly parent: Type,
    readonly name: string,
    readonly id: number,
    readonly kind: string,
    readonly typeName: string | null,
    how: number,
  ) {
    this.fullName = `${parent.fullName}.${name}`;
    this.repeated = (how & REPEATED) !== 0;
    this.map = (how & MAP) !== 0;
    this.keyType = this.map ? "string" : undefined;
    const code = CODE[kind];
    if (code === undefined) throw new Error(`${this.fullName}: the codec does not write a field of kind ${kind}`);
    this.code = code;
    this.key = ((id << 3) | WIRE[code]!) >>> 0;
    this.keySize = varintSize(this.key);
    this.delimitedKey = ((id << 3) | 2) >>> 0;
    this.delimitedSize = varintSize(this.delimitedKey);
    this.packed = this.repeated && code !== STRING && code !== BYTES && code !== MESSAGE;
    this.inherited = name in Object.prototype;
  }

  /** The type the field is: a scalar's own name ("uint64"), or the full name of the message or enum it names. */
  get type(): string {
    return this.typeName ?? this.kind;
  }

  get resolvedType(): Type | Enum | null {
    const sub = this.sub;
    return sub !== undefined ? sub : (this.sub = this.typeName === null ? null : this.parent.root.resolve(this.typeName, this.kind));
  }

  resolve(): this {
    return this;
  }

  /** Whether the field says whether it was given (a message, one-of member or proto3 optional), not only its value. */
  get hasPresence(): boolean {
    return this.present;
  }

  get typeDefault(): number | string | boolean | bigint | null | Uint8Array {
    const def = this.def;
    return def !== undefined ? def : (this.def = this.#defaultOf());
  }

  #defaultOf(): number | string | boolean | bigint | null | Uint8Array {
    switch (this.kind) {
      case "message":
        return null;
      case "enum":
        return (this.resolvedType as Enum | null) === null ? 0 : firstValue(this.resolvedType as Enum);
      case "string":
        return "";
      case "bool":
        return false;
      case "bytes":
        return bytesOf([]);
      default:
        return 0;
    }
  }
}

function firstValue(kind: Enum): number {
  for (const name in kind.values) if (Object.hasOwn(kind.values, name)) return kind.values[name]!;
  return 0;
}

export class Type {
  readonly fullName: string;
  readonly fields: Record<string, Field> = {};
  readonly fieldsArray: Field[];
  readonly oneofs: Record<string, OneOf> = {};
  readonly oneofsArray: OneOf[];
  readonly #byId = new Map<number, Field>();
  readonly #byNumber: (Field | undefined)[] = [];
  readonly #sorted: Field[];
  /** The fields outside any one-of, as toObject gives their defaults: the repeated, the maps, the rest. */
  readonly arraysOutside: Field[];
  readonly mapsOutside: Field[];
  readonly singlesOutside: Field[];
  /** The defaults of singlesOutside, as toObject gives them with the SDK's options, once made. */
  convertedDefaults: unknown[] | undefined = undefined;
  constructor(
    readonly root: Root,
    readonly name: string,
    full: string,
    table: MessageTable,
  ) {
    this.fullName = `.${full}`;
    this.fieldsArray = table.fields.map(([field, id, kind, type, how]) => new Field(this, field, id, kind, type, how));
    for (const field of this.fieldsArray) {
      this.fields[field.name] = field;
      this.#byId.set(field.id, field);
      if (field.id < 256) this.#byNumber[field.id] = field;
    }
    this.oneofsArray = table.oneofs.map(([name, members, optional]) => new OneOf(name, members, optional));
    for (const oneof of this.oneofsArray) {
      this.oneofs[oneof.name] = oneof;
      for (const member of oneof.oneof) {
        const field = this.fields[member];
        if (field !== undefined) {
          field.partOf = oneof;
          if (!oneof.isProto3Optional) field.oneof = oneof;
          oneof.fieldsArray.push(field);
        }
      }
    }
    for (const field of this.fieldsArray) field.present = field.code === MESSAGE || field.partOf !== null;
    this.#sorted = this.fieldsArray.slice().sort((a, b) => a.id - b.id);
    const outside = this.#sorted.filter((field) => field.partOf === null);
    this.arraysOutside = outside.filter((field) => field.repeated);
    this.mapsOutside = outside.filter((field) => !field.repeated && field.map);
    this.singlesOutside = outside.filter((field) => !field.repeated && !field.map);
  }

  /** The field numbered ID, if there is one. */
  byId(id: number): Field | undefined {
    return id < 256 ? this.#byNumber[id] : this.#byId.get(id);
  }

  /** The fields in the order of their numbers, as they are written. */
  get sorted(): Field[] {
    return this.#sorted;
  }

  /** A plain object as a message, as protobufjs's fromObject makes one. */
  fromObject(object: unknown, depth = 0): Message {
    return fromObject(this, object, depth);
  }

  toObject(message: Message, options: ToObject = {}, depth = 0): Record<string, unknown> {
    return toObject(this, message, options, depth);
  }

  /** MESSAGE written, as protobufjs's encode gives it: a writer whose finish() is the bytes. */
  encode(message: Message): { finish(): Uint8Array } {
    const bytes = encode(this, message);
    return { finish: () => bytes };
  }

  decode(bytes: Uint8Array): Message {
    return decode(this, new Reader(bytes), undefined, 0, undefined);
  }
}

export class MethodOf {
  constructor(
    readonly name: string,
    readonly resolvedRequestType: Type,
    readonly resolvedResponseType: Type,
    readonly requestStream: boolean,
    readonly responseStream: boolean,
  ) {}
}

export class Service {
  readonly fullName: string;
  readonly methods: Record<string, MethodOf> = {};
  readonly methodsArray: MethodOf[];
  constructor(root: Root, full: string, table: ServiceTable) {
    this.fullName = `.${full}`;
    this.methodsArray = table.map(([name, request, response, requestStream, responseStream]) => new MethodOf(name, root.lookupType(request), root.lookupType(response), requestStream, responseStream));
    for (const one of this.methodsArray) this.methods[one.name] = one;
  }
}

/** One set of definitions (the control API's, a host service's, the guest's), its types made as they are looked up. */
export class Root {
  readonly #messages: Set<string>;
  readonly #enums: Set<string>;
  readonly #services: Set<string>;
  readonly #types = new Map<string, Type>();
  readonly #enumsMade = new Map<string, Enum>();
  readonly #servicesMade = new Map<string, Service>();
  constructor(set: string) {
    const names = protocol.sets[set];
    if (names === undefined) throw new Error(`no set of definitions ${set}`);
    this.#messages = new Set(names.messages);
    this.#enums = new Set(names.enums);
    this.#services = new Set(names.services);
  }

  lookupType(name: string): Type {
    const full = name.startsWith(".") ? name.slice(1) : name;
    let found = this.#types.get(full);
    if (found === undefined) {
      const table = this.#messages.has(full) ? protocol.messages[full] : undefined;
      if (table === undefined) throw new Error(`no such type: ${name}`);
      found = new Type(this, full.slice(full.lastIndexOf(".") + 1), full, table);
      this.#types.set(full, found);
    }
    return found;
  }

  lookupEnum(name: string): Enum {
    const full = name.startsWith(".") ? name.slice(1) : name;
    let found = this.#enumsMade.get(full);
    if (found === undefined) {
      const table = this.#enums.has(full) ? protocol.enums[full] : undefined;
      if (table === undefined) throw new Error(`no such Enum '${name}' in Root`);
      found = new Enum(full.slice(full.lastIndexOf(".") + 1), full, table);
      this.#enumsMade.set(full, found);
    }
    return found;
  }

  lookupService(name: string): Service {
    const full = name.startsWith(".") ? name.slice(1) : name;
    let found = this.#servicesMade.get(full);
    if (found === undefined) {
      const table = this.#services.has(full) ? protocol.services[full] : undefined;
      if (table === undefined) throw new Error(`no such Service '${name}' in Root`);
      found = new Service(this, full, table);
      this.#servicesMade.set(full, found);
    }
    return found;
  }

  resolve(name: string, kind: string): Type | Enum {
    return kind === "enum" ? this.lookupEnum(name) : this.lookupType(name);
  }

  /** Every message type of the set. */
  get typesArray(): Type[] {
    return [...this.#messages].map((name) => this.lookupType(name));
  }

  /** Every service of the set, by its full name. */
  get servicesArray(): Service[] {
    return [...this.#services].map((name) => this.lookupService(name));
  }
}

// ---- messages -------------------------------------------------------------------------------------------------------

/** A message as the codec holds it: only what was given or came, a 64-bit number as a number (a bigint past 2^53 in
 * size), an enum as its number. */
export type Message = Record<string, unknown>;

export interface ToObject {
  longs?: typeof Number | typeof String;
  enums?: typeof String;
  bytes?: typeof String | typeof Array;
  defaults?: boolean;
  arrays?: boolean;
  objects?: boolean;
  oneofs?: boolean;
  json?: boolean;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object";
}

function own(object: Record<string, unknown>, name: string, value: unknown): void {
  if (name === "__proto__") Object.defineProperty(object, name, { value, enumerable: true, writable: true, configurable: true });
  else object[name] = value;
}

const TWO_64 = 2n ** 64n;
const SAFE = BigInt(Number.MAX_SAFE_INTEGER);

/** A 64-bit number as the codec holds it: a number where it is at most 2^53 in size, else a bigint. */
function held(bits: bigint): number | bigint {
  return bits <= SAFE && bits >= -SAFE ? Number(bits) : bits;
}

/** A 64-bit number as long.js's Long.fromValue makes it from a number, a string or {low, high}. */
function longOf(value: unknown, unsigned: boolean): number | bigint {
  if (typeof value === "number" && Number.isSafeInteger(value)) return unsigned && value < 0 ? 0 : value === 0 ? 0 : value;
  if (typeof value === "bigint") return held(unsigned ? BigInt.asUintN(64, value) : BigInt.asIntN(64, value));
  let bits: bigint;
  if (typeof value === "number") bits = longFromNumber(value, unsigned);
  else if (typeof value === "string") bits = longFromString(value, unsigned);
  else {
    const parts = value as { low?: unknown; high?: unknown };
    bits = BigInt.asUintN(32, BigInt(Number(parts?.low ?? 0) | 0)) | (BigInt.asUintN(32, BigInt(Number(parts?.high ?? 0) | 0)) << 32n);
  }
  return held(unsigned ? BigInt.asUintN(64, bits) : BigInt.asIntN(64, bits));
}

function longFromNumber(value: number, unsigned: boolean): bigint {
  if (Number.isNaN(value)) return 0n;
  if (unsigned) {
    if (value < 0) return 0n;
    if (value >= 2 ** 64) return TWO_64 - 1n;
  } else {
    if (value <= -(2 ** 63)) return -(2n ** 63n);
    if (value + 1 >= 2 ** 63) return 2n ** 63n - 1n;
  }
  return BigInt(Math.trunc(value));
}

function longFromString(text: string, unsigned: boolean): bigint {
  if (text.length === 0) throw new Error("empty string");
  if (text === "NaN" || text === "Infinity" || text === "+Infinity" || text === "-Infinity") return 0n;
  const hyphen = text.indexOf("-");
  if (hyphen > 0) throw new Error("interior hyphen");
  if (hyphen === 0) return BigInt.asUintN(64, -longFromString(text.slice(1), unsigned));
  let result = 0n;
  for (let at = 0; at < text.length; at += 8) {
    const size = Math.min(8, text.length - at);
    const chunk = Number.parseInt(text.slice(at, at + size), 10);
    result = BigInt.asUintN(64, result * 10n ** BigInt(size) + (Number.isNaN(chunk) ? 0n : BigInt(chunk)));
  }
  return result;
}

/** A 64-bit number held by a message, as the codec holds it, whatever a caller of encode put there. */
function longHeld(value: unknown, unsigned: boolean): number | bigint {
  return typeof value === "number" && Number.isSafeInteger(value) ? value : longOf(value, unsigned);
}

const UNSET = Symbol("unset");

function enumValueOf(kind: Enum, given: unknown): number | typeof UNSET {
  if (typeof given === "string") return Object.hasOwn(kind.values, given) ? kind.values[given]! : UNSET;
  if (typeof given === "number" && (given | 0) === given) return given;
  return UNSET;
}

function scalarOf(field: Field, given: unknown): unknown {
  switch (field.code) {
    case DOUBLE:
      return Number(given);
    case UINT32:
      return (given as number) >>> 0;
    case INT32:
      return (given as number) | 0;
    case BYTES:
      if (typeof given === "string") return bytesOf(base64Decode(given));
      return (given as { length: number }).length >= 0 ? given : UNSET;
    case STRING:
      return String(given);
    case BOOL:
      return Boolean(given);
    case UINT64:
      return longOf(given, true);
    case INT64:
      return longOf(given, false);
    default:
      return given;
  }
}

/** Whether VALUE, as given to fromObject, is other than a field's default: a field without presence is left unset when it is not. */
function notDefault(field: Field, given: unknown): boolean {
  switch (field.code) {
    case ENUM: {
      const first = field.typeDefault as number;
      return given !== first && (typeof given !== "string" || (field.resolvedType as Enum).values[given] !== first);
    }
    case STRING:
      return typeof given !== "string" || given.length > 0;
    case BYTES:
      return (given as { length: number }).length > 0;
    case BOOL:
      return Boolean(given);
    case DOUBLE:
      return !Object.is(Number(given), 0);
    case UINT64:
    case INT64:
      return typeof given === "object" && given !== null ? Boolean((given as { low?: number; high?: number }).low || (given as { high?: number }).high) : Number(given) !== 0;
    default:
      return Number(given) !== 0;
  }
}

function valueFromObject(field: Field, given: unknown, depth: number): unknown {
  if (field.code === ENUM) return enumValueOf(field.resolvedType as Enum, given);
  if (field.code === MESSAGE) {
    if (!isObject(given)) throw new TypeError(`${field.fullName}: object expected`);
    return fromObject(field.resolvedType as Type, given, depth + 1);
  }
  return scalarOf(field, given);
}

function fromObject(type: Type, object: unknown, depth: number): Message {
  if (!isObject(object)) throw new TypeError(`${type.fullName}: object expected`);
  if (depth > deepest) throw new Error("max depth exceeded");
  const message: Message = {};
  const fields = type.fieldsArray;
  for (let f = 0; f < fields.length; ++f) {
    const field = fields[f]!;
    const given = object[field.name];
    if (field.map) {
      if (!given) continue;
      if (!isObject(given)) throw new TypeError(`${field.fullName}: object expected`);
      const into: Record<string, unknown> = {};
      message[field.name] = into;
      for (const key of Object.keys(given)) {
        const made = valueFromObject(field, given[key], depth);
        if (made !== UNSET) own(into, key, made);
        else if (key === "__proto__") own(into, key, undefined);
      }
    } else if (field.repeated) {
      if (!given) continue;
      if (!Array.isArray(given)) throw new TypeError(`${field.fullName}: array expected`);
      const into: unknown[] = field.code === ENUM ? [] : new Array(given.length);
      for (let at = 0; at < given.length; ++at) {
        const made = valueFromObject(field, given[at], depth);
        if (field.code === ENUM) {
          if (made !== UNSET) into[into.length] = made;
        } else into[at] = made === UNSET ? undefined : made;
      }
      message[field.name] = into;
    } else {
      if (field.code !== ENUM && given == null) continue;
      if (!field.present && !notDefault(field, given)) continue;
      const made = valueFromObject(field, given, depth);
      if (made !== UNSET) message[field.name] = made;
    }
  }
  return message;
}

/** Whether a field without presence holds other than its default, so that it is written. */
function written(field: Field, value: unknown): boolean {
  switch (field.code) {
    case ENUM:
      return value !== field.typeDefault;
    case BOOL:
      return value !== false;
    case STRING:
      return value !== "";
    case BYTES:
      return (value as { length: number }).length > 0;
    case DOUBLE:
      return !Object.is(value, 0);
    case UINT64:
    case INT64:
      return typeof value === "bigint" ? value !== 0n : typeof value === "object" ? Boolean((value as { low?: number; high?: number }).low || (value as { high?: number }).high) : value !== 0;
    default:
      return value !== 0;
  }
}

// A message is written in two passes: the first measures it and each length its fields need, in the order the second
// writes them, into a buffer of exactly its size. Nothing is copied but the bytes of a bytes field, once.

function bytesHeld(value: unknown): Uint8Array {
  return typeof value === "string" ? Uint8Array.from(base64Decode(value)) : (value as Uint8Array);
}

/** The size of a scalar of CODE on the wire, without its key; a string's length is noted in LENGTHS. */
function scalarSize(code: number, value: unknown, lengths: number[]): number {
  switch (code) {
    case DOUBLE:
      return 8;
    case UINT32:
      return varintSize((value as number) >>> 0);
    case INT32:
    case ENUM:
      return ((value as number) | 0) < 0 ? 10 : varintSize((value as number) | 0);
    case BOOL:
      return 1;
    case STRING: {
      const length = utf8Length(value as string);
      lengths.push(length);
      return varintSize(length) + length;
    }
    case BYTES: {
      const length = bytesHeld(value).length;
      return varintSize(length) + length;
    }
    case UINT64:
    case INT64:
      split(longHeld(value, code === UINT64));
      return longSize(LO, HI);
    default:
      throw new Error(`the codec does not write a field of kind ${code}`);
  }
}

function writeScalar(out: Out, code: number, value: unknown, lengths: Lengths): void {
  switch (code) {
    case DOUBLE:
      out.double(value as number);
      return;
    case UINT32:
      out.uint32((value as number) >>> 0);
      return;
    case INT32:
    case ENUM:
      out.int32((value as number) | 0);
      return;
    case BOOL:
      out.buf[out.pos++] = value ? 1 : 0;
      return;
    case STRING: {
      const length = lengths.next();
      out.uint32(length);
      out.string(value as string, length);
      return;
    }
    case BYTES: {
      const bytes = bytesHeld(value);
      out.uint32(bytes.length);
      out.raw(bytes);
      return;
    }
    case UINT64:
    case INT64:
      split(longHeld(value, code === UINT64));
      out.long(LO, HI);
      return;
  }
}

class Lengths {
  readonly all: number[] = [];
  at = 0;
  next(): number {
    return this.all[this.at++]!;
  }
}

function measure(type: Type, message: Message, depth: number, lengths: number[]): number {
  if (depth > deepest) throw new Error("max depth exceeded");
  let size = 0;
  const fields = type.sorted;
  for (let f = 0; f < fields.length; ++f) {
    const field = fields[f]!;
    const value = message[field.name];
    if (value == null || (field.inherited && !Object.hasOwn(message, field.name))) continue;
    const code = field.code;
    if (field.map) {
      for (const key of Object.keys(value as object)) {
        const slot = lengths.length;
        lengths.push(0);
        const keyLength = utf8Length(key);
        lengths.push(keyLength);
        let entry = 1 + varintSize(keyLength) + keyLength + 1;
        const one = (value as Record<string, unknown>)[key];
        if (code === MESSAGE) {
          const inner = lengths.length;
          lengths.push(0);
          const length = measure(field.resolvedType as Type, one as Message, depth + 1, lengths);
          lengths[inner] = length;
          entry += varintSize(length) + length;
        } else entry += scalarSize(code, one, lengths);
        lengths[slot] = entry;
        size += field.delimitedSize + varintSize(entry) + entry;
      }
    } else if (field.repeated) {
      const values = value as unknown[];
      if (values.length === 0) continue;
      if (field.packed) {
        let body = 0;
        for (const one of values) body += scalarSize(code, one, lengths);
        lengths.push(body);
        size += field.delimitedSize + varintSize(body) + body;
      } else if (code === MESSAGE) {
        for (const one of values) {
          const slot = lengths.length;
          lengths.push(0);
          const length = measure(field.resolvedType as Type, one as Message, depth + 1, lengths);
          lengths[slot] = length;
          size += field.keySize + varintSize(length) + length;
        }
      } else for (const one of values) size += field.keySize + scalarSize(code, one, lengths);
    } else if (code === MESSAGE) {
      const slot = lengths.length;
      lengths.push(0);
      const length = measure(field.resolvedType as Type, value as Message, depth + 1, lengths);
      lengths[slot] = length;
      size += field.keySize + varintSize(length) + length;
    } else {
      if (!field.present && !written(field, value)) continue;
      size += field.keySize + scalarSize(code, value, lengths);
    }
  }
  return size;
}

function write(type: Type, message: Message, out: Out, lengths: Lengths): void {
  const fields = type.sorted;
  for (let f = 0; f < fields.length; ++f) {
    const field = fields[f]!;
    const value = message[field.name];
    if (value == null || (field.inherited && !Object.hasOwn(message, field.name))) continue;
    const code = field.code;
    if (field.map) {
      for (const key of Object.keys(value as object)) {
        out.uint32(field.delimitedKey);
        out.uint32(lengths.next());
        out.buf[out.pos++] = 10;
        const keyLength = lengths.next();
        out.uint32(keyLength);
        out.string(key, keyLength);
        const one = (value as Record<string, unknown>)[key];
        if (code === MESSAGE) {
          out.buf[out.pos++] = 18;
          out.uint32(lengths.next());
          write(field.resolvedType as Type, one as Message, out, lengths);
        } else {
          out.buf[out.pos++] = 16 | WIRE[code]!;
          writeScalar(out, code, one, lengths);
        }
      }
    } else if (field.repeated) {
      const values = value as unknown[];
      if (values.length === 0) continue;
      if (field.packed) {
        out.uint32(field.delimitedKey);
        out.uint32(lengths.next());
        for (const one of values) writeScalar(out, code, one, lengths);
      } else if (code === MESSAGE) {
        for (const one of values) {
          out.uint32(field.key);
          out.uint32(lengths.next());
          write(field.resolvedType as Type, one as Message, out, lengths);
        }
      } else {
        for (const one of values) {
          out.uint32(field.key);
          writeScalar(out, code, one, lengths);
        }
      }
    } else if (code === MESSAGE) {
      out.uint32(field.key);
      out.uint32(lengths.next());
      write(field.resolvedType as Type, value as Message, out, lengths);
    } else {
      if (!field.present && !written(field, value)) continue;
      out.uint32(field.key);
      writeScalar(out, code, value, lengths);
    }
  }
}

function encode(type: Type, message: Message): Uint8Array {
  const lengths = new Lengths();
  const size = measure(type, message, 0, lengths.all);
  const out = new Out(size);
  write(type, message, out, lengths);
  if (out.pos !== size || lengths.at !== lengths.all.length) throw new Error(`${type.fullName}: measured ${size} bytes, wrote ${out.pos}`);
  return out.buf;
}

function readScalar(reader: Reader, code: number): unknown {
  switch (code) {
    case DOUBLE:
      return reader.double();
    case UINT32:
      return reader.uint32();
    case INT32:
    case ENUM:
      return reader.int32();
    case BOOL:
      return reader.bool();
    case STRING:
      return reader.string();
    case BYTES:
      return reader.bytes();
    case UINT64:
      return reader.long(false);
    case INT64:
      return reader.long(true);
    default:
      throw new Error(`the codec does not read a field of kind ${code}`);
  }
}

/** Whether a value read for a field without presence is other than its default, so that it is kept. */
function kept(field: Field, value: unknown): boolean {
  switch (field.code) {
    case ENUM:
      return value !== field.typeDefault;
    case STRING:
    case BYTES:
      return (value as { length: number }).length > 0;
    case DOUBLE:
      return !Object.is(value, 0);
    case BOOL:
      return value === true;
    default:
      return value !== 0;
  }
}

function setOneOf(message: Message, field: Field): void {
  const oneof = field.oneof;
  if (oneof === null) return;
  // As protobufjs's one-of setter: naming the member that came takes the others away.
  for (const member of oneof.oneof) if (member !== field.name) delete message[member];
}

function decode(type: Type, reader: Reader, length: number | undefined, depth: number, into: Message | undefined): Message {
  if (depth > deepest) throw new Error("max depth exceeded");
  let end: number;
  let outer = 0;
  if (length === undefined) end = reader.len;
  else {
    end = reader.pos + length;
    if (end > reader.len) throw new RangeError("index out of range");
    outer = reader.len;
    reader.len = end;
  }
  const message = into ?? {};
  while (reader.pos < end) {
    const tag = reader.tag();
    const wire = tag & 7;
    const field = type.byId(tag >>> 3);
    if (field !== undefined && readField(field, wire, reader, message, depth)) continue;
    reader.skipType(wire, depth, tag);
  }
  if (length !== undefined) {
    if (reader.pos !== end) throw new RangeError("index out of range");
    reader.len = outer;
  }
  return message;
}

/** The value a map's entry has when it does not say: the default of the map's kind. */
function entryDefault(code: number): unknown {
  switch (code) {
    case MESSAGE:
      return null;
    case STRING:
      return "";
    case BOOL:
      return false;
    case BYTES:
      return bytesOf([]);
    default:
      return 0;
  }
}

/** Reads FIELD's value of WIRE into MESSAGE; false when the wire type is not the field's, to pass it over as unknown. */
function readField(field: Field, wire: number, reader: Reader, message: Message, depth: number): boolean {
  const code = field.code;
  if (field.map) {
    if (wire !== 2) return false;
    let into = message[field.name] as Record<string, unknown> | undefined;
    if (into === undefined) message[field.name] = into = {};
    const length = reader.size();
    const end = reader.pos + length;
    if (end > reader.len) throw new RangeError("index out of range");
    const outer = reader.len;
    reader.len = end;
    let key = "";
    let value: unknown = entryDefault(code);
    while (reader.pos < end) {
      const inner = reader.tag();
      const innerWire = inner & 7;
      if (inner >>> 3 === 1 && innerWire === 2) {
        key = reader.string();
        continue;
      }
      if (inner >>> 3 === 2 && innerWire === WIRE[code]) {
        value = code === MESSAGE ? decode(field.resolvedType as Type, reader, reader.size(), depth + 1, (value as Message | null) ?? undefined) : readScalar(reader, code);
        continue;
      }
      reader.skipType(innerWire, depth, inner);
    }
    if (reader.pos !== end) throw new RangeError("index out of range");
    reader.len = outer;
    own(into, key, code === MESSAGE ? (value ?? {}) : value);
    return true;
  }
  if (field.repeated) {
    let into = message[field.name] as unknown[] | undefined;
    if (field.packed && wire === 2) {
      if (into === undefined || into.length === 0) message[field.name] = into = [];
      const length = reader.size();
      const end = reader.pos + length;
      if (end > reader.len) throw new RangeError("index out of range");
      while (reader.pos < end) into.push(readScalar(reader, code));
      if (reader.pos !== end) throw new RangeError("index out of range");
      return true;
    }
    if (wire !== WIRE[code]) return false;
    if (into === undefined || into.length === 0) message[field.name] = into = [];
    into.push(code === MESSAGE ? decode(field.resolvedType as Type, reader, reader.size(), depth + 1, undefined) : readScalar(reader, code));
    return true;
  }
  if (code === MESSAGE) {
    if (wire !== 2) return false;
    message[field.name] = decode(field.resolvedType as Type, reader, reader.size(), depth + 1, (message[field.name] as Message | undefined) ?? undefined);
    setOneOf(message, field);
    return true;
  }
  if (wire !== WIRE[code]) return false;
  const value = readScalar(reader, code);
  if (field.present) {
    message[field.name] = value;
    setOneOf(message, field);
  } else if (kept(field, value)) message[field.name] = value;
  else delete message[field.name];
  return true;
}

function valueToObject(field: Field, value: unknown, options: ToObject, depth: number): unknown {
  switch (field.code) {
    case ENUM: {
      if (options.enums !== String) return value;
      const name = (field.resolvedType as Enum).valuesById[value as number];
      return name === undefined ? value : name;
    }
    case MESSAGE:
      return toObject(field.resolvedType as Type, value as Message, options, depth + 1);
    case DOUBLE:
      return options.json && !Number.isFinite(value as number) ? String(value) : value;
    case BYTES:
      if (options.bytes === String) return base64Encode(value as Uint8Array);
      if (options.bytes === Array) return Array.from(value as Uint8Array);
      return value;
    case UINT64:
    case INT64: {
      const bits = longHeld(value, field.code === UINT64);
      return options.longs === String ? String(bits) : Number(bits);
    }
    default:
      return value;
  }
}

function defaultToObject(field: Field, options: ToObject): unknown {
  switch (field.code) {
    case ENUM: {
      const first = field.typeDefault as number;
      return options.enums === String ? (field.resolvedType as Enum).valuesById[first] : first;
    }
    case UINT64:
    case INT64:
      return options.longs === String ? "0" : 0;
    case BYTES:
      if (options.bytes === String) return "";
      return options.bytes === Array ? [] : bytesOf([]);
    default:
      return field.typeDefault;
  }
}

function toObject(type: Type, message: Message, options: ToObject, depth: number): Record<string, unknown> {
  if (depth > deepest) throw new Error("max depth exceeded");
  const sorted = type.sorted;
  const object: Record<string, unknown> = {};
  if (sorted.length === 0) return object;
  if (options.arrays || options.defaults) for (const field of type.arraysOutside) object[field.name] = [];
  if (options.objects || options.defaults) for (const field of type.mapsOutside) object[field.name] = {};
  if (options === conversion) {
    const singles = type.singlesOutside;
    const converted = type.convertedDefaults ?? (type.convertedDefaults = singles.map((field) => (field.code === BYTES ? undefined : defaultToObject(field, conversion))));
    for (let f = 0; f < singles.length; ++f) object[singles[f]!.name] = singles[f]!.code === BYTES ? bytesOf([]) : converted[f];
  } else if (options.defaults) for (const field of type.singlesOutside) object[field.name] = defaultToObject(field, options);
  for (let f = 0; f < sorted.length; ++f) {
    const field = sorted[f]!;
    const value = message[field.name];
    if (field.map) {
      const keys = value ? Object.keys(value as object) : [];
      if (keys.length === 0) continue;
      const into: Record<string, unknown> = {};
      object[field.name] = into;
      for (const key of keys) own(into, key, valueToObject(field, (value as Record<string, unknown>)[key], options, depth));
    } else if (field.repeated) {
      const values = value as unknown[] | undefined;
      if (!values || values.length === 0) continue;
      const into = new Array(values.length);
      for (let at = 0; at < values.length; ++at) into[at] = valueToObject(field, values[at], options, depth);
      object[field.name] = into;
    } else if (value != null && (!field.inherited || Object.hasOwn(message, field.name))) {
      object[field.name] = valueToObject(field, value, options, depth);
      if (field.oneof !== null && options.oneofs) object[field.oneof.name] = field.name;
    }
  }
  return object;
}

const BASE64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

function base64Decode(text: string): number[] {
  const bytes: number[] = [];
  let bits = 0;
  let count = 0;
  for (const char of text) {
    if (char === "=") break;
    const at = BASE64.indexOf(char === "-" ? "+" : char === "_" ? "/" : char);
    if (at < 0) throw new Error("invalid encoding");
    bits = (bits << 6) | at;
    count += 6;
    if (count >= 8) {
      count -= 8;
      bytes.push((bits >> count) & 255);
    }
  }
  return bytes;
}

function base64Encode(bytes: Uint8Array): string {
  let text = "";
  for (let at = 0; at < bytes.length; at += 3) {
    const [a = 0, b = 0, c = 0] = [bytes[at], bytes[at + 1], bytes[at + 2]];
    text += BASE64[a >> 2]! + BASE64[((a & 3) << 4) | (b >> 4)]!;
    text += at + 1 < bytes.length ? BASE64[((b & 15) << 2) | (c >> 6)]! : "=";
    text += at + 2 < bytes.length ? BASE64[c & 63]! : "=";
  }
  return text;
}

// ---- grpc-js's method definitions -----------------------------------------------------------------------------------

/** What a call is sent and answered with, as @grpc/proto-loader gave grpc-js: each side's bytes and objects. */
export interface MethodDefinition {
  readonly path: string;
  readonly requestStream: boolean;
  readonly responseStream: boolean;
  readonly originalName: string;
  readonly requestSerialize: (value: unknown) => Buffer;
  readonly requestDeserialize: (bytes: Buffer) => unknown;
  readonly responseSerialize: (value: unknown) => Buffer;
  readonly responseDeserialize: (bytes: Buffer) => unknown;
}

/** The SDK's way of giving a call's messages as objects: as proto-loader's options gave them. */
export const conversion = { longs: Number, enums: String, defaults: true, oneofs: true } as const;

function serializer(type: Type): (value: unknown) => Buffer {
  return (value) => {
    if (Array.isArray(value)) throw new Error(`Failed to serialize message: expected object with ${type.name} structure, got array instead`);
    const bytes = encode(type, type.fromObject(value));
    return (NodeBuffer === undefined || NodeBuffer.isBuffer(bytes) ? bytes : NodeBuffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)) as Buffer;
  };
}

function deserializer(type: Type): (bytes: Buffer) => unknown {
  return (bytes) => type.toObject(type.decode(bytes), conversion);
}

/** Each service of ROOT, by its full name, as proto-loader's package definition had it: each method's definition. */
export function definitionOf(root: Root): Record<string, Record<string, MethodDefinition>> {
  const definition: Record<string, Record<string, MethodDefinition>> = {};
  for (const service of root.servicesArray) {
    const methods: Record<string, MethodDefinition> = {};
    for (const one of service.methodsArray) {
      methods[one.name] = {
        path: `/${service.fullName.slice(1)}/${one.name}`,
        requestStream: one.requestStream,
        responseStream: one.responseStream,
        originalName: one.name.charAt(0).toLowerCase() + one.name.slice(1),
        requestSerialize: serializer(one.resolvedRequestType),
        requestDeserialize: deserializer(one.resolvedRequestType),
        responseSerialize: serializer(one.resolvedResponseType),
        responseDeserialize: deserializer(one.resolvedResponseType),
      };
    }
    definition[service.fullName.slice(1)] = methods;
  }
  return definition;
}
