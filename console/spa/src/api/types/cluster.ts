import type { Architecture, Bytes, MachineId, Phase } from "./machine";
import type { Described, Has, Inside, Made, Needs, Shape } from "./model";
import type { Conflict } from "./failures";

export type NodeName = string;
export type NodeAddress = string;

export const ports = { nodes: 7401, replica: 7402, workers: 7403 } as const;

export type Control = { kind: "control"; name: NodeName; at: NodeAddress; architecture?: Architecture };
export type Ingress = { kind: "ingress"; name: NodeName; at: NodeAddress; architecture?: Architecture };
export type Worker = { kind: "worker"; name: NodeName; at: NodeAddress };

export type EndpointSeen = { as: number; endpoint: string; links: { link: string; up: boolean }[] };

export type Learner = Ingress | Worker;

export type NodeNameTaken = Conflict<"a control node of the cluster has this name", { node: NodeName }>;
export type Node = Control | Learner;

export type Serving = { membership: "serving" };
export type Draining = { membership: "draining" };
export type Drained = { membership: "drained" };
export type Placement = { placement: "included" | "excluded" };
export type Health = { health: "alive" | "dead" };
export type Size = {
  cpus?: number;
  memoryTotal?: Bytes;
  memoryInUse?: Bytes;
  memoryReclaimable?: Bytes;
  memoryGiven?: Bytes;
  overcommit?: number | "disabled";
  pool?: Bytes;
  poolFree?: Bytes;
  disk?: Bytes;
  diskUsed?: Bytes;
  diskUnpushed?: Bytes;
  diskCached?: Bytes;
  memoryPutAway?: Bytes;
  putAwayRoom?: Bytes;
  endpoint?: EndpointSeen;
  has?: Has;
};

export type PoolVolumeSeen = {
  volume: string;
  size: Bytes;
  used: Bytes;
  handed: Bytes;
  by: { node: NodeName; handed: Bytes; used: Bytes }[];
};
export type Member<At extends Serving | Draining | Drained = Serving | Draining | Drained> =
  | (Worker & At & Placement & Health & Size)
  | (Ingress & Extract<At, Serving> & Health);

export type Position = number;

export type Seconds = number;

export type Placed = {
  id: MachineId;
  shape: Shape;
  inside?: Inside;
  ended?: { code: number } | { signal: string };
  on?: NodeName;
  phase: Phase;
  wanted: Phase;
  calledOff?: { doing: "move" | "hibernation" | "start"; why: string; at: string };
  waiting?: string;
  needs?: Needs;
} & Described & Made;

export type Wanted = { machine: MachineId; wanted: Phase };
export type Transition = { machine: MachineId; to: Phase };

export type ArchitectureTotals = { architecture: Architecture; workers: number; machines: number; cpus: number; memory: Bytes; memoryUsed: Bytes };

export type Totals = {
  workers: number;
  machines: number;
  cpus: number;
  memory: Bytes;
  memoryUsed: Bytes;
  pool: Bytes;
  poolUsed: Bytes;
  byArchitecture?: ArchitectureTotals[];
};
