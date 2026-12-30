import type { Cancel, Described, KeyId, Matching, NodeName, Ref, ServiceName } from "../common.js";
import type { Machine } from "../machine.js";
import type { Applies, Cluster, Health, Membership, Node, NodeKind, Nodes, Pool, Totals, Version } from "../node.js";
import type { ClusterEvent, Events } from "../events.js";
import type { Access, ApiKey, Person, Session } from "../access.js";
import type { GuestService, GuestServices, Hook, HostService, HostServices } from "../services.js";
import { VirtaxError } from "../errors.js";
import { architectureOut, describing, interruptControllerOut, described, matching, present, ref, time, timestamp, word } from "./convert.js";
import { inward, outward } from "./ids.js";
import { jsonOut, phaseOut, secretRefOut, type Machines$ } from "./machines.js";
import { beside, readAgain, untilCut, type Wire } from "./wire.js";

type W = Record<string, any>;

/** How often a drain's wait reads the worker beside the events, as a machine's wait reads the machine. */
const readEvery = 3_000;

function appliesOut(wire: W | undefined): Applies | undefined {
  return wire ? { from: wire["from"] ?? 0, to: wire["to"] ?? 0 } : undefined;
}

function controlOut(wire: W, leader: string | undefined): Node {
  const applies = appliesOut(wire["applies"]);
  const architecture = wire["has"] ? architectureOut(wire["has"]["architecture"]) : undefined;
  return {
    kind: "control",
    name: wire["name"],
    at: wire["at"],
    leading: wire["name"] === leader,
    ...(wire["build"] ? { build: wire["build"] } : {}),
    ...(applies ? { applies } : {}),
    ...(architecture ? { architecture } : {}),
  };
}

function memberOut(wire: W): Node {
  const learner: W = wire["node"] ?? {};
  const kind = (learner["kind"] ?? (learner["worker"] ? "worker" : "ingress")) as "worker" | "ingress";
  const inner: W = learner[kind] ?? {};
  const node: { -readonly [Field in keyof Node]?: Node[Field] } & { kind: NodeKind; name: NodeName; at: string } = {
    kind,
    name: inner["name"],
    at: inner["at"],
    membership: word(wire["membership"], "membership") as Membership,
    health: word(wire["health"], "health") as Health,
  };
  if (kind === "worker" && present(wire, "placement")) node.placement = word(wire["placement"], "placement") as "included" | "excluded";
  if (wire["build"]) node.build = wire["build"];
  const applies = appliesOut(wire["applies"]);
  if (applies) node.applies = applies;
  if (wire["held"]) node.held = wire["held"];
  const architecture = wire["has"] ? architectureOut(wire["has"]["architecture"]) : undefined;
  if (architecture && kind === "worker") {
    const given = (wire["has"]["interrupt_controllers"] ?? []).flatMap((one: unknown) => interruptControllerOut(one) ?? []);
    node.has = { architecture, ...(given.length > 0 ? { interruptControllers: given } : {}) };
  }
  if (architecture && kind === "ingress") node.architecture = architecture;
  if (kind === "worker") {
    for (const [field, from] of workerNumbers) if (present(wire, from)) node[field] = Number(wire[from]);
    const overcommit: W | null | undefined = wire["overcommit"];
    if (overcommit?.["most"] === "disabled" && overcommit["disabled"]) node.overcommit = "disabled";
    else if (overcommit?.["most"] === "times") node.overcommit = Number(overcommit["times"]);
    const endpoint: W | null | undefined = wire["endpoint"];
    if (endpoint) {
      node.endpoint = {
        as: endpoint["as"] ?? 0,
        endpoint: endpoint["endpoint"] ?? "",
        links: (endpoint["links"] ?? []).map((one: W) => ({ link: one["link"] ?? "", up: Boolean(one["up"]) })),
      };
    }
  }
  return node;
}

const workerNumbers = [
  ["cpus", "cpus"],
  ["memoryTotal", "memory_total"],
  ["memoryInUse", "memory_in_use"],
  ["memoryReclaimable", "memory_reclaimable"],
  ["memoryGiven", "memory_given"],
  ["pool", "pool"],
  ["poolFree", "pool_free"],
  ["disk", "disk"],
  ["diskUsed", "disk_used"],
  ["diskUnpushed", "disk_unpushed"],
  ["diskCached", "disk_cached"],
  ["memoryPutAway", "memory_put_away"],
  ["putAwayRoom", "put_away_room"],
] as const;

export class Nodes$ implements Nodes {
  constructor(
    private readonly wire: Wire,
    private readonly machineApi: Machines$,
  ) {}

  async #all(): Promise<Node[]> {
    const answer = await this.wire.unary("Cluster", "Nodes", {});
    const leader = present(answer, "leader") && answer["leader"] !== "" ? answer["leader"] : undefined;
    return [...(answer["controls"] ?? []).map((control: W) => controlOut(control, leader)), ...(answer["members"] ?? []).map(memberOut)];
  }

  async list(options: { kind?: NodeKind; membership?: Membership } = {}): Promise<Node[]> {
    return (await this.#all()).filter((node) => (options.kind === undefined || node.kind === options.kind) && (options.membership === undefined || node.membership === options.membership));
  }

  async get(node: NodeName): Promise<Node> {
    const answer = await this.wire.unary("Cluster", "Node", { node });
    if (answer["node"] === "member") return memberOut(answer["member"]);
    return controlOut(answer["control"], (await this.wire.unary("Cluster", "Nodes", {}))["leader"]);
  }

  machines(node: NodeName): Promise<Machine[]> {
    return this.machineApi.list({ on: node });
  }

  async join(node: { kind: Exclude<NodeKind, "control">; name: NodeName; at: string }): Promise<Node> {
    return memberOut(await this.wire.unary("Cluster", "Join", { node: { [node.kind]: { name: node.name, at: node.at } } }));
  }

  async drain(node: NodeName, options: { wait?: boolean } & Cancel = {}): Promise<Node> {
    const draining = memberOut(await this.wire.unary("Cluster", "Drain", { node }, options));
    if (options.wait === false || draining.membership === "drained") return draining;
    // Followed until the worker is drained, or serves again because someone has meanwhile undrained it: a wait given
    // up ends with the reason it was given up for, never as if the worker were drained, and events that end under the
    // wait are followed again a moment later. Beside the events the worker is read every few seconds, as a machine's
    // wait reads the machine. A read that shows it serving ends the wait only once one has shown it draining: before,
    // it may be answered by a control node that has not applied the drain yet.
    let seenDraining = false;
    const ended = (now: Node): boolean => {
      if (now.membership === "drained" || (now.membership === "serving" && seenDraining)) return true;
      seenDraining ||= now.membership === "draining";
      return false;
    };
    for (;;) {
      const stop = new AbortController();
      const signal = options.signal ? AbortSignal.any([options.signal, stop.signal]) : stop.signal;
      const events = this.wire.stream("Cluster", "Events", { node, follow: true }, { signal });
      try {
        let now = await this.get(node);
        if (ended(now)) return now;
        for await (const event of beside(untilCut(events, options.signal), readEvery, stop)) {
          if (event !== readAgain) {
            const out = eventOut(event);
            if (out?.what !== "node-membership" || out.node !== node) continue;
          }
          now = await this.get(node);
          if (ended(now)) return now;
        }
        if (options.signal?.aborted) throw options.signal.reason;
      } finally {
        stop.abort();
      }
      await new Promise((later) => setTimeout(later, 250));
      if (options.signal?.aborted) throw options.signal.reason;
    }
  }

  async undrain(node: NodeName): Promise<Node> {
    return memberOut(await this.wire.unary("Cluster", "Undrain", { node }));
  }

  async exclude(node: NodeName): Promise<Node> {
    return memberOut(await this.wire.unary("Cluster", "Exclude", { node }));
  }

  async include(node: NodeName): Promise<Node> {
    return memberOut(await this.wire.unary("Cluster", "Include", { node }));
  }

  async leave(node: NodeName): Promise<void> {
    await this.wire.unary("Cluster", "Leave", { node });
  }
}

export class Cluster$ implements Cluster {
  constructor(private readonly wire: Wire) {}

  async *leadership(options: Cancel = {}): AsyncIterable<Node> {
    for await (const answer of this.wire.stream("Cluster", "Leadership", {}, options)) {
      yield controlOut(answer["leader"], answer["leader"]["name"]);
    }
  }

  async leader(): Promise<Node> {
    const answer = await this.wire.unary("Cluster", "Nodes", {});
    const leader = (answer["controls"] ?? []).find((control: W) => control["name"] === answer["leader"]);
    if (!leader) throw new VirtaxError({ class: "unavailable", code: "no-leader", message: "no control node is leading right now" });
    return controlOut(leader, answer["leader"]);
  }


  async version(): Promise<Version> {
    const answer = await this.wire.unary("Cluster", "Version", {});
    const raise = answer["raise"];
    return {
      build: answer["build"] ?? "",
      differing: answer["differing"] ?? [],
      rules: Math.max(1, answer["rules"] ?? 0),
      ...(raise
        ? {
            raise: {
              to: raise["to"] ?? 0,
              waitsFor: (raise["waits_for"] ?? []).map((one: W) => {
                const applies = appliesOut(one["applies"]);
                return { node: one["node"], ...(applies ? { applies } : {}) };
              }),
              ...(present(raise, "due") ? { due: time(raise["due"]) } : {}),
            },
          }
        : {}),
    };
  }

  async totals(): Promise<Totals> {
    const answer = await this.wire.unary("Cluster", "Totals", {});
    return {
      workers: answer["workers"] ?? 0,
      machines: answer["machines"] ?? 0,
      cpus: Number(answer["cpus"] ?? 0),
      memory: Number(answer["memory"] ?? 0),
      memoryUsed: Number(answer["memory_used"] ?? 0),
      pool: Number(answer["pool"] ?? 0),
      poolUsed: Number(answer["pool_used"] ?? 0),
      byArchitecture: (answer["by_architecture"] ?? []).flatMap((one: W) => {
        const architecture = architectureOut(one["architecture"]);
        return architecture
          ? [{ architecture, workers: one["workers"] ?? 0, machines: one["machines"] ?? 0, cpus: Number(one["cpus"] ?? 0), memory: Number(one["memory"] ?? 0), memoryUsed: Number(one["memory_used"] ?? 0) }]
          : [];
      }),
    };
  }

  async pool(): Promise<Pool> {
    const answer = await this.wire.unary("Cluster", "Pool", {});
    return {
      volumes: (answer["volumes"] ?? []).map((volume: W) => ({
        volume: volume["volume"],
        size: Number(volume["size"] ?? 0),
        used: Number(volume["used"] ?? 0),
        handed: Number(volume["handed"] ?? 0),
        by: (volume["by"] ?? []).map((one: W) => ({ node: one["node"], handed: Number(one["handed"] ?? 0), used: Number(one["used"] ?? 0) })),
      })),
      reserve: Number(answer["reserve"] ?? 0),
    };
  }
}

export function eventOut(wire: W): ClusterEvent | undefined {
  const kind: string = wire["what"];
  const body: W = wire[kind] ?? {};
  const out: W = { at: wire["at"], time: time(wire["time"]), what: kind.replaceAll("_", "-") };
  switch (kind) {
    case "machine_created":
    case "machine_removed":
      out["machine"] = outward("machine", body["machine"]);
      break;
    case "machine_phase":
      Object.assign(out, { machine: outward("machine", body["machine"]), from: phaseOut(body["from"]), to: phaseOut(body["to"]) });
      break;
    case "machine_moved":
      Object.assign(out, { machine: outward("machine", body["machine"]), from: body["from"], to: body["to"] });
      break;
    case "machine_called_off":
      Object.assign(out, { machine: outward("machine", body["machine"]), doing: word(body["doing"], "doing"), why: body["why"] ?? "" });
      break;
    case "disk_created":
    case "disk_ready":
    case "disk_removed":
      out["disk"] = outward("disk", body["disk"]);
      break;
    case "point_captured":
    case "point_ready":
    case "point_removed":
      Object.assign(out, { point: outward("point", body["point"]), of: outward("machine", body["of"]) });
      break;
    case "point_failed":
      Object.assign(out, { point: outward("point", body["point"]), of: outward("machine", body["of"]), why: body["why"] ?? "" });
      break;
    case "network_created":
    case "network_removed":
      out["network"] = outward("network", body["network"]);
      break;
    case "node_joined":
    case "node_left":
    case "leader_elected":
      out["node"] = body["node"];
      break;
    case "node_membership":
      Object.assign(out, { node: body["node"], to: word(body["to"], "to") });
      break;
    case "node_health":
      Object.assign(out, { node: body["node"], health: word(body["to"], "to") });
      break;
    default:
      return undefined;
  }
  return out as ClusterEvent;
}

export class Events$ implements Events {
  constructor(private readonly wire: Wire) {}

  async *watch(options: { after?: number; about?: { machine?: Ref<Machine>; node?: NodeName } } & Cancel = {}): AsyncIterable<ClusterEvent> {
    const request: W = { follow: true };
    if (options.after !== undefined) request["after"] = options.after;
    if (options.about?.machine !== undefined) request["machine"] = inward("machine", ref(options.about.machine));
    if (options.about?.node !== undefined) request["node"] = options.about.node;
    for await (const event of this.wire.stream("Cluster", "Events", request, options)) {
      const out = eventOut(event);
      if (out !== undefined) yield out;
    }
  }
}

export function personOut(wire: W): Person {
  return { id: wire["id"], email: wire["email"], ...(present(wire, "name") && wire["name"] !== "" ? { name: wire["name"] } : {}) };
}

function withOut(wire: W): "session" | KeyId {
  return wire["with"] === "key" ? outward("key", wire["key"]) : "session";
}

function keyOut(wire: W): ApiKey {
  return {
    ...described(wire),
    id: outward("key", wire["id"]),
    of: wire["of"],
    made: time(wire["made"]),
    ...(present(wire, "expires") ? { expires: time(wire["expires"]) } : {}),
    ...(present(wire, "used") ? { used: time(wire["used"]) } : {}),
  };
}

export class Access$ implements Access {
  constructor(private readonly wire: Wire) {}

  async provider(): Promise<string> {
    return (await this.wire.unary("Access", "Provider", {}))["issuer"];
  }

  async begin(): Promise<{ attempt: string; at: string }> {
    const begun = await this.wire.unary("Access", "Begin", {});
    return { attempt: begun["attempt"], at: begun["at"] };
  }

  async finish(attempt: string, answer: string): Promise<Session> {
    const session = await this.wire.unary("Access", "Finish", { attempt, answer });
    return { token: session["token"], person: personOut(session["person"]), until: time(session["until"]) };
  }

  async pairing(code: string): Promise<{ what?: string; since: Date }> {
    const waiting = await this.wire.unary("Access", "Pairing", { code });
    return { ...(waiting["what"] ? { what: waiting["what"] } : {}), since: time(waiting["since"]) };
  }

  async getKey(key: Ref<ApiKey>): Promise<ApiKey> {
    return keyOut(await this.wire.unary("Access", "GetKey", { key: inward("key", ref(key)) }));
  }

  async me(): Promise<{ person: Person; with: "session" | KeyId }> {
    const answer = await this.wire.unary("Access", "Me", {});
    return { person: personOut(answer["person"]), with: withOut(answer) };
  }

  async signOut(): Promise<void> {
    await this.wire.unary("Access", "SignOut", {});
  }

  async createKey(options: { expires?: Date } & Described = {}): Promise<{ key: ApiKey; secret: string }> {
    const answer = await this.wire.unary("Access", "CreateKey", { ...describing(options), ...(options.expires !== undefined ? { expires: timestamp(options.expires) } : {}) });
    return { key: keyOut(answer["key"]), secret: answer["secret"] };
  }

  async listKeys(options: Matching = {}): Promise<ApiKey[]> {
    return ((await this.wire.unary("Access", "ListKeys", matching(options)))["keys"] ?? []).map(keyOut);
  }

  updateKey = async (key: Ref<ApiKey>, as: Described): Promise<ApiKey> =>
    keyOut(await this.wire.unary("Access", "UpdateKey", { key: inward("key", ref(key)), ...describing(as) }));

  async revokeKey(key: Ref<ApiKey>): Promise<void> {
    await this.wire.unary("Access", "RevokeKey", { key: inward("key", ref(key)) });
  }

  async approve(code: string): Promise<void> {
    await this.wire.unary("Access", "Approve", { code });
  }
}


function guestServiceOut(wire: W): GuestService {
  return {
    name: wire["name"],
    hooks: (wire["hooks"] ?? []).map((hook: string) => word(hook, "hook") as Hook),
    image: wire["image"],
    command: [...(wire["command"] ?? [])],
    ...(present(wire, "keeps") && wire["keeps"] !== "" ? { keeps: wire["keeps"] } : {}),
  };
}

function hostServiceOut(wire: W): HostService {
  const env: Record<string, string | { store: `sto_${string}`; name: string }> = {};
  for (const [name, value] of Object.entries((wire["variables"] ?? {}) as W)) {
    env[name] = present(value, "secret") ? secretRefOut(value["secret"]) : value["text"] ?? "";
  }
  return {
    name: wire["name"],
    address: wire["at"],
    image: wire["image"],
    ...(Array.isArray(wire["command"]) && wire["command"].length > 0 ? { command: [...wire["command"]] } : {}),
    ...(Array.isArray(wire["args"]) && wire["args"].length > 0 ? { args: [...wire["args"]] } : {}),
    ...(present(wire, "config") ? { config: jsonOut(wire["config"]) } : {}),
    ...(Object.keys(env).length > 0 ? { env } : {}),
  };
}

export class GuestServices$ implements GuestServices {
  constructor(private readonly wire: Wire) {}

  async get(name: ServiceName): Promise<GuestService> {
    return guestServiceOut(await this.wire.unary("GuestService", "Get", { service: name }));
  }

  async list(): Promise<GuestService[]> {
    return ((await this.wire.unary("GuestService", "List", {}))["guest_services"] ?? []).map(guestServiceOut);
  }
}

export class HostServices$ implements HostServices {
  constructor(private readonly wire: Wire) {}

  async get(name: ServiceName): Promise<HostService> {
    return hostServiceOut(await this.wire.unary("HostService", "Get", { service: name }));
  }

  async list(): Promise<HostService[]> {
    return ((await this.wire.unary("HostService", "List", {}))["host_services"] ?? []).map(hostServiceOut);
  }
}
