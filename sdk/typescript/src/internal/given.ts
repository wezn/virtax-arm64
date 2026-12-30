import { inspect } from "node:util";
/** As much of a message's definition as asGiven reads: its fields, each with its name, its kind and the type it names. */
interface Fielded {
  readonly fieldsArray: readonly { readonly name: string; readonly type: string; readonly map: boolean; readonly repeated: boolean; readonly resolvedType: unknown }[];
}

/** As much of a set of definitions as asGiven reads: a method's request, by its service and name. */
interface Methods {
  lookupService(name: string): { readonly methods: Record<string, { readonly resolvedRequestType: unknown } | undefined> };
}

function fielded(resolved: unknown): resolved is Fielded {
  return typeof resolved === "object" && resolved !== null && "fieldsArray" in resolved;
}

function enumerated(resolved: unknown): boolean {
  return typeof resolved === "object" && resolved !== null && "valuesById" in resolved;
}

const widths: Record<string, readonly [least: number, beyond: number]> = {
  uint32: [0, 2 ** 32],
  fixed32: [0, 2 ** 32],
  int32: [-(2 ** 31), 2 ** 31],
  sint32: [-(2 ** 31), 2 ** 31],
  sfixed32: [-(2 ** 31), 2 ** 31],
  uint64: [0, 2 ** 64],
  fixed64: [0, 2 ** 64],
  int64: [-(2 ** 63), 2 ** 63],
  sint64: [-(2 ** 63), 2 ** 63],
  sfixed64: [-(2 ** 63), 2 ** 63],
};

const largest: Record<string, string> = {
  uint32: "4294967295",
  fixed32: "4294967295",
  int32: "2147483647",
  sint32: "2147483647",
  sfixed32: "2147483647",
  uint64: "18446744073709551615",
  fixed64: "18446744073709551615",
  int64: "9223372036854775807",
  sint64: "9223372036854775807",
  sfixed64: "9223372036854775807",
};

const neverBelowNothing = new Set(["held_still_at_most"]);

function separated(digits: string): string {
  const start = digits.startsWith("-") ? 1 : 0;
  let out = "";
  let at = digits.length;
  for (; at >= start + 4; at -= 3) out = `_${digits.slice(at - 3, at)}${out}`;
  return `${digits.slice(0, at)}${out}`;
}

/** A value as Node writes it after "Received" when it refuses an argument. */
function received(value: unknown, kind: "type" | "range"): string {
  if (value === null || value === undefined) return String(value);
  if (typeof value === "bigint") {
    if (kind === "type") return `type bigint (${value}n)`;
    return `${value > 2n ** 32n || value < -(2n ** 32n) ? separated(String(value)) : String(value)}n`;
  }
  if (typeof value === "number") {
    const written = Number.isInteger(value) && Math.abs(value) > 2 ** 32 ? separated(String(value)) : String(value);
    return kind === "type" ? `type number (${written})` : written;
  }
  if (typeof value === "string") {
    const shown = value.length > 28 ? `${value.slice(0, 25)}...` : value;
    return `type string (${shown.includes("'") ? JSON.stringify(shown) : `'${shown}'`})`;
  }
  if (typeof value === "function") return `function ${value.name}`;
  if (typeof value === "object") {
    const made = (value as { constructor?: unknown }).constructor;
    return typeof made === "function" && "name" in made ? `an instance of ${made.name}` : inspect(value, { depth: -1 });
  }
  return `type ${typeof value} (${String(value)})`;
}

function refused(kind: "type" | "range", field: string, value: unknown, must: string): Error {
  const error =
    kind === "type"
      ? new TypeError(`The "${field}" argument must be of type number. Received ${received(value, "type")}`)
      : new RangeError(`The value of "${field}" is out of range. It must be ${must}. Received ${received(value, "range")}`);
  return Object.assign(error, { code: kind === "type" ? "ERR_INVALID_ARG_TYPE" : "ERR_OUT_OF_RANGE" });
}

/** The refusal of a number that must be given and is not one, as Node refuses an argument. */
export function notANumber(field: string, value: unknown): Error {
  return refused("type", field, value, "");
}

function number(field: string, name: string, type: string, value: unknown): void {
  const width = widths[type];
  if (width === undefined) return;
  if (typeof value !== "number") throw refused("type", field, value, "");
  if (!Number.isInteger(value)) throw refused("range", field, value, "an integer");
  const [least, beyond] = neverBelowNothing.has(name) ? [0, width[1]] : width;
  if (value < least || value >= beyond) throw refused("range", field, value, `>= ${least} && <= ${largest[type]}`);
}

function walk(type: Fielded, message: Record<string, unknown>, path: string): void {
  for (const field of type.fieldsArray) {
    const value = message[field.name];
    if (value === undefined || value === null) continue;
    const named = path === "" ? field.name : `${path}.${field.name}`;
    const each = (one: unknown, at: string) => {
      if (fielded(field.resolvedType)) {
        if (typeof one === "object" && one !== null && !(one instanceof Uint8Array)) walk(field.resolvedType, one as Record<string, unknown>, at);
      } else if (!enumerated(field.resolvedType)) {
        number(at, field.name, field.type, one);
      }
    };
    if (field.map && typeof value === "object") for (const [key, one] of Object.entries(value)) each(one, `${named}[${JSON.stringify(key)}]`);
    else if (field.repeated && Array.isArray(value)) value.forEach((one, at) => each(one, `${named}[${at}]`));
    else each(value, named);
  }
}

/** Refuses, before anything is sent, a request with a number its field cannot carry as it was given. */
export function asGiven(root: Methods, path: string, request: object): void {
  const [service, name] = path.slice(1).split("/") as [string, string];
  const type = root.lookupService(service).methods[name]?.resolvedRequestType;
  if (fielded(type)) walk(type, request as Record<string, unknown>, "");
}
