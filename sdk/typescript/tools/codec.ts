// How the SDK writes and reads the protocol's messages, as tables in its own code (src/internal/protocol.ts), made
// from the repository's .proto files when the package is built: every message's fields, every enum's values and every
// service's methods. src/internal/codec.ts writes and reads by them, so that a program using the SDK reads no file of
// the protocol and makes nothing from its definitions as it starts, bundled into one file or not, and where no code
// may be made from text.
//
//   bun tools/codec.ts          writes src/internal/protocol.ts
import { existsSync, readdirSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import protobuf from "protobufjs";

const packageRoot = join(dirname(fileURLToPath(import.meta.url)), "..");
const repository = join(packageRoot, "..", "..");

/** The directories of the repository the .proto files are in, as ./protos copies them into the package. */
export const sources = ["control/api/proto", "machine/proto", "cluster/proto", "guest/init/proto"];

function resolve(target: string): string {
  const found = sources.map((source) => join(repository, source, target)).find((path) => existsSync(path));
  if (found === undefined) throw new Error(`no ${target} in ${sources.join(", ")}`);
  return found;
}

/** The files each set of definitions is loaded from, as the SDK loaded them before its codec was in its code. */
export function setFiles(): Record<"control" | "hosted" | "guest", string[]> {
  const control = readdirSync(resolve(join("virtax", "control")))
    .filter((file) => file.endsWith(".proto"))
    .sort()
    .map((file) => `virtax/control/${file}`);
  return {
    control: [...control, "virtax/not_given.proto"],
    hosted: ["virtax/cluster/hosted.proto"],
    guest: ["virtax/init/guest.proto"],
  };
}

/** A set of definitions as protobufjs loads it from the .proto files, its names kept as written. */
export function loaded(files: string[]): protobuf.Root {
  const root = new protobuf.Root();
  root.resolvePath = (_origin, target) => resolve(target);
  root.loadSync(files, { keepCase: true });
  root.resolveAll();
  return root;
}

const scalars = new Set(["double", "float", "int32", "uint32", "sint32", "fixed32", "sfixed32", "int64", "uint64", "sint64", "fixed64", "sfixed64", "bool", "string", "bytes"]);

/** The kinds of field src/internal/codec.ts writes and reads: those the protocol has. */
const carried = new Set(["double", "uint32", "int32", "uint64", "int64", "bool", "string", "bytes", "enum", "message"]);

/** One field: its name, number, kind (a scalar's own name, "enum" or "message"), the type it names, and how it is held. */
export type FieldTable = [name: string, id: number, kind: string, type: string | null, how: number];
/** How a field is held, as bits of FieldTable's last member. */
export const REPEATED = 1;
export const MAP = 2;
/** A field with presence of its own (proto3 `optional`), in a one-of named `_` and its name. */
export const OPTIONAL = 4;
/** One message: its fields in the order they are declared, and its one-ofs (the declared ones and proto3 optional's). */
export type MessageTable = { fields: FieldTable[]; oneofs: [name: string, members: string[], optional: boolean][] };
/** One enum: its values in the order they are declared. */
export type EnumTable = [name: string, value: number][];
/** One service: each method's name, request, answer, and whether each is a stream. */
export type ServiceTable = [name: string, request: string, response: string, requestStream: boolean, responseStream: boolean][];

function fullName(reflected: protobuf.ReflectionObject): string {
  return reflected.fullName.slice(1);
}

function tables(root: protobuf.Root) {
  const messages: Record<string, MessageTable> = {};
  const enums: Record<string, EnumTable> = {};
  const services: Record<string, ServiceTable> = {};
  const walk = (namespace: protobuf.NamespaceBase) => {
    for (const nested of namespace.nestedArray) {
      if (nested instanceof protobuf.Type) {
        messages[fullName(nested)] = {
          fields: nested.fieldsArray.map((field) => {
            field.resolve();
            const kind = scalars.has(field.type) ? field.type : field.resolvedType instanceof protobuf.Enum ? "enum" : "message";
            if (!carried.has(kind)) throw new Error(`${field.fullName}: a field of kind ${kind}, which the codec does not write`);
            if (field.map && (field as unknown as protobuf.MapField).keyType !== "string") throw new Error(`${field.fullName}: a map keyed by ${(field as unknown as protobuf.MapField).keyType}, which the codec does not write`);
            if (!scalars.has(field.type) && field.resolvedType === null) throw new Error(`${field.fullName}: ${field.type} is not resolved`);
            const how = (field.repeated ? REPEATED : 0) | (field.map ? MAP : 0) | (field.partOf?.isProto3Optional ? OPTIONAL : 0);
            return [field.name, field.id, kind, field.resolvedType === null ? null : fullName(field.resolvedType), how] as FieldTable;
          }),
          oneofs: nested.oneofsArray.map((oneof) => [oneof.name, oneof.oneof.slice(), Boolean(oneof.isProto3Optional)]),
        };
      } else if (nested instanceof protobuf.Enum) {
        const values = Object.entries(nested.values);
        if (new Set(values.map(([, value]) => value)).size !== values.length) throw new Error(`${nested.fullName} gives one value two names, which the codec does not carry`);
        enums[fullName(nested)] = values;
      } else if (nested instanceof protobuf.Service) {
        services[fullName(nested)] = nested.methodsArray.map((one) => {
          one.resolve();
          return [one.name, fullName(one.resolvedRequestType!), fullName(one.resolvedResponseType!), Boolean(one.requestStream), Boolean(one.responseStream)];
        });
      }
      if (nested instanceof protobuf.Namespace || nested instanceof protobuf.Type) walk(nested as protobuf.NamespaceBase);
    }
  };
  walk(root);
  return { messages, enums, services };
}

/** google.rpc.Status and its Any, which carry a failure's details and are in no .proto file of the repository. */
const status = protobuf.Root.fromJSON({
  nested: {
    google: {
      nested: {
        rpc: {
          nested: {
            Status: { fields: { code: { type: "int32", id: 1 }, message: { type: "string", id: 2 }, details: { rule: "repeated", type: "Any", id: 3 } } },
            Any: { fields: { type_url: { type: "string", id: 1 }, value: { type: "bytes", id: 2 } } },
          },
        },
      },
    },
  },
});

/** Every set's tables, the names that are one set's, and the whole of each kind once. */
export function generated() {
  const sets: Record<string, { messages: string[]; enums: string[]; services: string[] }> = {};
  const messages: Record<string, MessageTable> = {};
  const enums: Record<string, EnumTable> = {};
  const services: Record<string, ServiceTable> = {};
  const roots: [string, protobuf.Root][] = [...Object.entries(setFiles()).map(([name, files]) => [name, loaded(files)] as [string, protobuf.Root]), ["status", status]];
  for (const [name, root] of roots) {
    const made = tables(root);
    sets[name] = { messages: Object.keys(made.messages), enums: Object.keys(made.enums), services: Object.keys(made.services) };
    for (const [kind, into] of [
      [made.messages, messages],
      [made.enums, enums],
      [made.services, services],
    ] as const) {
      for (const [full, table] of Object.entries(kind)) {
        const before = (into as Record<string, unknown>)[full];
        if (before !== undefined && JSON.stringify(before) !== JSON.stringify(table)) throw new Error(`${full} is not the same in every set`);
        (into as Record<string, unknown>)[full] = table;
      }
    }
  }
  return { sets, messages, enums, services };
}

/** The text of src/internal/protocol.ts. */
export function written(): string {
  const made = generated();
  const lines = [
    "// The protocol's messages, enums and services, as tables: made by tools/codec.ts (bun tools/codec.ts) from the",
    "// repository's .proto files, not by hand. src/internal/codec.ts writes and reads by them.",
    'import type { EnumTable, MessageTable, ServiceTable } from "./codec.js";',
    "",
    `export const sets: Record<string, { messages: string[]; enums: string[]; services: string[] }> = ${JSON.stringify(made.sets)};`,
    "",
    "export const messages: Record<string, MessageTable> = {",
    ...Object.entries(made.messages).map(([name, table]) => `  ${JSON.stringify(name)}: ${JSON.stringify(table)},`),
    "};",
    "",
    "export const enums: Record<string, EnumTable> = {",
    ...Object.entries(made.enums).map(([name, table]) => `  ${JSON.stringify(name)}: ${JSON.stringify(table)},`),
    "};",
    "",
    "export const services: Record<string, ServiceTable> = {",
    ...Object.entries(made.services).map(([name, table]) => `  ${JSON.stringify(name)}: ${JSON.stringify(table)},`),
    "};",
    "",
  ];
  return lines.join("\n");
}

if (import.meta.main) writeFileSync(join(packageRoot, "src", "internal", "protocol.ts"), written());
