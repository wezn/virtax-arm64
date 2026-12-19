import type { Described, Matching } from "../common.js";
import type { Architecture, InterruptController, Needs } from "../machine.js";

type Wire = Record<string, any>;

export function described(wire: Wire): Described {
  const out: { name?: string; labels?: Record<string, string>; tags?: string[] } = {};
  if (typeof wire["name"] === "string" && wire["name"] !== "") out.name = wire["name"];
  if (wire["labels"] && Object.keys(wire["labels"]).length > 0) out.labels = { ...wire["labels"] };
  if (Array.isArray(wire["tags"]) && wire["tags"].length > 0) out.tags = [...wire["tags"]];
  return out;
}

export function describing(given: Described | undefined): Wire {
  const out: Wire = {};
  if (given === undefined) return { described: out };
  if (given.name !== undefined) out["name"] = given.name;
  if (given.labels !== undefined) out["labels"] = { labels: { ...given.labels } };
  if (given.tags !== undefined) out["tags"] = { tags: [...given.tags] };
  return { described: out };
}

export function matching(given: Matching | undefined): Wire {
  const out: Wire = {};
  if (given?.name !== undefined) out["name"] = given.name;
  if (given?.labels !== undefined) out["labels"] = { ...given.labels };
  if (given?.tags !== undefined) out["tags"] = [...given.tags];
  return { matching: out };
}

export function time(wire: unknown): Date {
  if (wire instanceof Date) return wire;
  if (wire === null || wire === undefined) return new Date(Number.NaN);
  if (typeof wire === "string") return new Date(wire);
  if (typeof wire === "number") return new Date(wire * 1000);
  if (wire && typeof wire === "object" && "seconds" in wire) {
    const { seconds, nanos } = wire as { seconds: number | string; nanos?: number };
    return new Date(Number(seconds) * 1000 + Math.floor((nanos ?? 0) / 1e6));
  }
  return new Date(Number.NaN);
}

export function timestamp(date: Date): { seconds: number; nanos: number } {
  const ms = date.getTime();
  const seconds = Math.floor(ms / 1000);
  return { seconds, nanos: (ms - seconds * 1000) * 1e6 };
}

export function word(value: unknown, prefix: string): string {
  if (typeof value !== "string") return String(value);
  const upper = prefix.toUpperCase() + "_";
  const bare = value.startsWith(upper) ? value.slice(upper.length) : value;
  return bare.toLowerCase().replaceAll("_", "-");
}

/** An architecture as the wire carries it, in the spec's words; none for one this SDK does not know. */
export function architectureOut(value: unknown): Architecture | undefined {
  const said = word(value, "architecture");
  return said === "x86-64" || said === "arm64" ? said : undefined;
}

/** What a machine or a point needs, as the wire carries it: x86-64 when it says nothing, as of everything made before the cluster knew architectures. */
/** An interrupt controller as the wire carries it, in the spec's words; none for one this SDK does not know. */
export function interruptControllerOut(value: unknown): InterruptController | undefined {
  const said = word(value, "interrupt_controller");
  return said === "gic-v3" || said === "gic-v2" ? said : undefined;
}

export function needsOut(wire: Wire | null | undefined): Needs {
  const controller = wire && present(wire, "interrupt_controller") ? interruptControllerOut(wire["interrupt_controller"]) : undefined;
  return { architecture: (wire ? architectureOut(wire["architecture"]) : undefined) ?? "x86-64", ...(controller ? { interruptController: controller } : {}) };
}

export function enumValue(value: string, prefix: string): string {
  return `${prefix.toUpperCase()}_${value.toUpperCase().replaceAll("-", "_")}`;
}

export function present(wire: Wire, field: string): boolean {
  return wire[field] !== undefined && wire[field] !== null;
}

export function bytes(value: string | Uint8Array): Uint8Array {
  return typeof value === "string" ? new TextEncoder().encode(value) : value;
}

export function concat(chunks: readonly Uint8Array[]): Uint8Array {
  const out = new Uint8Array(chunks.reduce((sum, chunk) => sum + chunk.byteLength, 0));
  let at = 0;
  for (const chunk of chunks) {
    out.set(chunk, at);
    at += chunk.byteLength;
  }
  return out;
}

export function ref<Id extends string>(thing: { id: Id } | Id): Id {
  return typeof thing === "string" ? thing : thing.id;
}
