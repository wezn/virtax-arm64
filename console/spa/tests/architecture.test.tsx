import { afterEach, beforeAll, describe, expect, test } from "bun:test";
import type { Api } from "../src/api/api";
import type { Control, Member, Placed, Totals } from "../src/api/types/cluster";
import type { Disk, Point } from "../src/api/types/model";

type Kit = {
  React: typeof import("react");
  act: typeof import("react").act;
  createRoot: typeof import("react-dom/client").createRoot;
  Nodes: typeof import("../src/console/cluster/nodes").Nodes;
  NodeSheet: typeof import("../src/console/cluster/node-sheet").NodeSheet;
  DiskSheet: typeof import("../src/console/disks/sheet").DiskSheet;
  NewDisk: typeof import("../src/console/disks/new").NewDisk;
  PointSheet: typeof import("../src/console/points/sheet").PointSheet;
  Overview: typeof import("../src/console/machines/overview").Overview;
  StartFrom: typeof import("../src/console/machines/new-start").StartFrom;
  blank: typeof import("../src/console/machines/draft").blank;
  fakeApi: typeof import("../src/api/fake").fakeApi;
  api: Api;
};

let kit: Kit;

beforeAll(async () => {
  const React = await import("react");
  const { createRoot } = await import("react-dom/client");
  kit = {
    React,
    act: React.act,
    createRoot,
    Nodes: (await import("../src/console/cluster/nodes")).Nodes,
    NodeSheet: (await import("../src/console/cluster/node-sheet")).NodeSheet,
    DiskSheet: (await import("../src/console/disks/sheet")).DiskSheet,
    NewDisk: (await import("../src/console/disks/new")).NewDisk,
    PointSheet: (await import("../src/console/points/sheet")).PointSheet,
    Overview: (await import("../src/console/machines/overview")).Overview,
    StartFrom: (await import("../src/console/machines/new-start")).StartFrom,
    blank: (await import("../src/console/machines/draft")).blank,
    fakeApi: (await import("../src/api/fake")).fakeApi,
    api: (await import("../src/console/console")).api,
  };
});

const kept: Partial<Record<keyof Api, unknown>> = {};

function answering(area: keyof Api, calls: Record<string, (request: never) => Promise<unknown>>): void {
  kept[area] ??= { ...(kit.api[area] as object) };
  Object.assign(kit.api[area] as object, calls);
}

afterEach(() => {
  for (const [area, calls] of Object.entries(kept)) Object.assign(kit.api[area as keyof Api] as object, calls);
  document.body.innerHTML = "";
});

async function shown(element: import("react").ReactElement): Promise<{ done: () => Promise<void> }> {
  const { act, createRoot } = kit;
  const page = document.createElement("div");
  document.body.appendChild(page);
  const root = createRoot(page);
  await act(async () => root.render(element));
  await act(async () => new Promise((later) => setTimeout(later, 20)));
  return { done: async () => act(async () => root.unmount()) };
}

function words(): string {
  return (document.body.textContent ?? "").replace(/\s+/g, " ");
}

function field(name: string): string | undefined {
  const line = [...document.querySelectorAll("dt")].find((each) => each.textContent === name);
  return line?.nextElementSibling?.textContent ?? undefined;
}

function row(holding: string): string | undefined {
  return [...document.querySelectorAll("tr")].find((each) => each.textContent?.includes(holding))?.textContent ?? undefined;
}

const GiB = 1024 ** 3;
const controls: Control[] = [
  { kind: "control", name: "ctl-0", at: "10.0.0.10", architecture: "arm64" },
  { kind: "control", name: "ctl-1", at: "10.0.0.11" },
];
const members: Member[] = [
  { kind: "worker", name: "wrk-x", at: "10.0.1.10", membership: "serving", placement: "included", health: "alive", has: { architecture: "x86-64" } },
  { kind: "worker", name: "wrk-a", at: "10.0.1.11", membership: "serving", placement: "included", health: "alive", has: { architecture: "arm64" } },
  { kind: "worker", name: "wrk-old", at: "10.0.1.12", membership: "serving", placement: "included", health: "alive" },
  { kind: "ingress", name: "ing-a", at: "10.0.2.10", membership: "serving", health: "alive", architecture: "arm64" },
];
const totals: Totals = {
  workers: 3,
  machines: 4,
  cpus: 96,
  memory: 384 * GiB,
  memoryUsed: 100 * GiB,
  pool: 0,
  poolUsed: 0,
  byArchitecture: [
    { architecture: "x86-64", workers: 2, machines: 3, cpus: 32, memory: 128 * GiB, memoryUsed: 60 * GiB },
    { architecture: "arm64", workers: 1, machines: 1, cpus: 64, memory: 256 * GiB, memoryUsed: 40 * GiB },
  ],
};

describe("the nodes page", () => {
  test("names each node's architecture, and a node that has not said none", async () => {
    answering("cluster", { nodes: async () => ({ controls, members, leader: "ctl-0" }), totals: async () => totals });
    const { done } = await shown(kit.React.createElement(kit.Nodes, { place: { at: "nodes" } }));
    expect(row("ctl-0")).toContain("arm64");
    expect(row("ctl-1")).not.toMatch(/arm64|x86-64/);
    expect(row("wrk-x")).toContain("x86-64");
    expect(row("wrk-a")).toContain("arm64");
    expect(row("wrk-old")).not.toMatch(/arm64|x86-64/);
    expect(row("ing-a")).toContain("arm64");
    await done();
  });

  test("shows what each architecture has to place machines on, x86-64 first", async () => {
    answering("cluster", { nodes: async () => ({ controls, members, leader: "ctl-0" }), totals: async () => totals });
    const { done } = await shown(kit.React.createElement(kit.Nodes, { place: { at: "nodes" } }));
    expect(words()).toContain("By architecture");
    expect(words()).toContain("A machine runs only on workers of its own architecture: what each architecture has to place machines on.");
    for (const heading of ["Workers", "Machines", "Processors", "Memory in use"]) expect(words()).toContain(heading);
    const rows = [...document.querySelectorAll("tr")].map((each) => each.textContent ?? "");
    const x86 = rows.findIndex((each) => each.startsWith("x86-64"));
    const arm = rows.findIndex((each) => each.startsWith("arm64"));
    expect(x86).toBeGreaterThan(-1);
    expect(arm).toBeGreaterThan(x86);
    expect(rows[arm]).toContain("40 GiB of 256 GiB");
    await done();
  });

  test("a control of an older build that says nothing by architecture leaves the part out", async () => {
    const { byArchitecture: _, ...older } = totals;
    answering("cluster", { nodes: async () => ({ controls: [{ kind: "control", name: "ctl-0", at: "10.0.0.10" }], members, leader: "ctl-0" }), totals: async () => older });
    const { done } = await shown(kit.React.createElement(kit.Nodes, { place: { at: "nodes" } }));
    expect(words()).toContain("wrk-x");
    expect(words()).not.toContain("By architecture");
    expect(words()).not.toContain("No workers yet");
    await done();
  });

  test("an answer that carries the part empty shows the spec's empty words", async () => {
    answering("cluster", { nodes: async () => ({ controls, members: [], leader: "ctl-0" }), totals: async () => ({ ...totals, byArchitecture: [] }) });
    const { done } = await shown(kit.React.createElement(kit.Nodes, { place: { at: "nodes" } }));
    expect(words()).toContain("By architecture");
    expect(words()).toContain("No workers yet");
    expect(words()).toContain("Each architecture the cluster's workers are of shows here once a worker has joined.");
    await done();
  });

  test("a node's sheet names its architecture", async () => {
    answering("cluster", { node: async () => members[1] });
    const { done } = await shown(kit.React.createElement(kit.NodeSheet, { name: "wrk-a" }));
    expect(field("Architecture")).toBe("arm64");
    await done();
    answering("cluster", { node: async () => members[2] });
    const older = await shown(kit.React.createElement(kit.NodeSheet, { name: "wrk-old" }));
    expect(field("Architecture")).toBe("—");
    await older.done();
  });
});

const disk: Disk = { id: "dsk_a", size: 10 * GiB, ready: true, frozen: false, made: "2026-12-18T09:00:00Z" };

describe("a disk's architecture", () => {
  test("is the image's variant it holds, or not said", async () => {
    answering("disk", { get: async () => ({ ...disk, says: { image: "docker.io/library/nginx:1.27", command: [], args: [], env: {} }, architecture: "arm64" }) });
    answering("machine", { list: async () => ({ machines: [] }) });
    answering("point", { list: async () => ({ points: [] }) });
    let sheet = await shown(kit.React.createElement(kit.DiskSheet, { id: "dsk_a" }));
    expect(field("Architecture")).toBe("arm64");
    await sheet.done();
    answering("disk", { get: async () => disk });
    sheet = await shown(kit.React.createElement(kit.DiskSheet, { id: "dsk_a" }));
    expect(field("Architecture")).toBe("Not said: nothing tells what it holds");
    await sheet.done();
  });

  test("a new disk from an image is asked for as chosen, and as the cluster's choice when not", async () => {
    const asked: unknown[] = [];
    answering("disk", {
      fromImage: async (request: never) => {
        asked.push(request);
        return { ...disk, ready: false };
      },
    });
    for (const choose of [undefined, "arm64"]) {
      const { done } = await shown(kit.React.createElement(kit.NewDisk, { made: () => {}, close: () => {} }));
      const button = (named: string): HTMLElement => {
        const label = [...document.querySelectorAll("label")].find((each) => each.textContent?.trim().startsWith(named));
        const radio = label?.querySelector("[role=radio]");
        if (radio) return radio as HTMLElement;
        return [...document.querySelectorAll("button")].find((each) => each.textContent?.trim() === named) as HTMLElement;
      };
      await kit.act(async () => button("An OCI image").click());
      expect(words()).toContain("The cluster's choice");
      expect(words()).toContain("Which of the image's variants the disk holds.");
      expect(words()).not.toContain("runs only on workers");
      const image = document.querySelector("input[placeholder=\"docker.io/library/nginx:1.27\"]") as HTMLInputElement;
      const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!;
      await kit.act(async () => {
        setter.call(image, "nginx:1.27");
        image.dispatchEvent(new Event("input", { bubbles: true }));
      });
      if (choose) await kit.act(async () => button(choose).click());
      await kit.act(async () => button("Create disk").click());
      await kit.act(async () => new Promise((later) => setTimeout(later, 20)));
      await done();
    }
    expect((asked[0] as { architecture?: string }).architecture).toBeUndefined();
    expect((asked[1] as { architecture?: string }).architecture).toBe("arm64");
  });
});

describe("what a machine and a point need", () => {
  const point: Point = { id: "pnt_a", of: "mch_a", shape: { cpus: 1, memory: GiB, kind: "oci", devices: [] }, disks: [], ready: true, made: "2026-12-18T09:00:00Z" };

  test("a point names the architecture its machine needed, and x86-64 when an older control says none", async () => {
    answering("machine", { list: async () => ({ machines: [] }), get: async () => ({ failure: "missing", reason: "no such machine", machine: "mch_a" }) });
    answering("point", { get: async () => ({ ...point, needs: { architecture: "arm64" } }) });
    let sheet = await shown(kit.React.createElement(kit.PointSheet, { id: "pnt_a" }));
    expect(field("Architecture")).toBe("arm64");
    await sheet.done();
    answering("point", { get: async () => point });
    sheet = await shown(kit.React.createElement(kit.PointSheet, { id: "pnt_a" }));
    expect(field("Architecture")).toBe("x86-64");
    await sheet.done();
  });

  test("a machine's overview shows its architecture alone", async () => {
    const machine = { id: "mch_a", shape: { cpus: 1, memory: GiB, kind: "oci", devices: [] }, phase: "stopped", wanted: "stopped", made: "2026-12-18T09:00:00Z" } as unknown as Placed;
    answering("disk", { get: async () => disk });
    let view = await shown(kit.React.createElement(kit.Overview, { machine: { ...machine, needs: { architecture: "arm64" } } }));
    expect(field("Architecture")).toBe("arm64");
    await view.done();
    view = await shown(kit.React.createElement(kit.Overview, { machine }));
    expect(field("Architecture")).toBe("x86-64");
    await view.done();
  });
});

describe("making a machine", () => {
  test("asks for the architecture for an image and an efi machine only", async () => {
    const image = { ...kit.blank, origin: "oci" as const, boot: { by: "image" as const, image: "" } };
    let form = await shown(kit.React.createElement(kit.StartFrom, { draft: image, set: () => {} }));
    expect(words()).toContain("Which of the image's variants to use.");
    expect(words()).not.toContain("runs only on workers");
    await form.done();
    const efi = { ...kit.blank, origin: "efi" as const, boot: { by: "url" as const, url: "" } };
    form = await shown(kit.React.createElement(kit.StartFrom, { draft: efi, set: () => {} }));
    expect(words()).toContain("The architecture of the system on the disk.");
    expect(words()).not.toContain("runs only on workers");
    await form.done();
    const point = { ...kit.blank, origin: "point" as const, boot: { by: "copy" as const } };
    form = await shown(kit.React.createElement(kit.StartFrom, { draft: point, set: () => {} }));
    expect(words()).not.toContain("Which of the image's variants to use.");
    expect(words()).not.toContain("The architecture of the system on the disk.");
    await form.done();
  });
});

describe("the fake control plane", () => {
  test("refuses as control does: an efi machine of arm64, a boot disk of another architecture, a worker that lacks it", async () => {
    const fake = kit.fakeApi(() => "rows");
    const arm = (await fake.disk.fromImage({ image: "docker.io/library/nginx:1.27", architecture: "arm64" })) as Disk;
    expect(arm.architecture).toBe("arm64");
    await fake.disk.ready({ disk: arm.id });
    expect(await fake.machine.create({ from: { kind: "efi", disk: arm.id, architecture: "arm64" }, cpus: 1, memory: GiB })).toMatchObject({ failure: "unavailable", architecture: "arm64" });
    expect(await fake.machine.create({ from: { kind: "efi", disk: arm.id, architecture: "x86-64" }, cpus: 1, memory: GiB })).toMatchObject({ failure: "conflict", diskArchitecture: "arm64", machine: "x86-64" });
    expect(await fake.machine.create({ from: { kind: "oci", disk: arm.id }, cpus: 1, memory: GiB, command: ["true"], on: "wrk-0" })).toMatchObject({ failure: "exhausted", lacks: [{ key: "architecture", has: "x86-64", needs: "arm64" }] });
    const made = (await fake.machine.create({ from: { kind: "oci", disk: arm.id }, cpus: 1, memory: GiB, command: ["true"] })) as Placed;
    expect(made.needs).toEqual({ architecture: "arm64", interruptController: "gic-v3" });
    expect(made.on).toBe("wrk-4");
    const by = ((await fake.cluster.totals({})) as Totals).byArchitecture!;
    expect(by.map((one) => one.architecture)).toEqual(["x86-64", "arm64"]);
  }, 30000);
});

describe("an arm64 machine's interrupt controller", () => {
  const gic: Member[] = [
    { kind: "worker", name: "wrk-x", at: "10.0.1.10", membership: "serving", placement: "included", health: "alive", has: { architecture: "x86-64" } },
    { kind: "worker", name: "wrk-a", at: "10.0.1.11", membership: "serving", placement: "included", health: "alive", has: { architecture: "arm64", interruptControllers: ["gic-v3", "gic-v2"] } },
    { kind: "ingress", name: "ing-a", at: "10.0.2.10", membership: "serving", health: "alive", architecture: "arm64" },
  ];

  test("the nodes page and a node's sheet name a worker's features, joined", async () => {
    answering("cluster", { nodes: async () => ({ controls, members: gic, leader: "ctl-0" }), totals: async () => totals });
    const { done } = await shown(kit.React.createElement(kit.Nodes, { place: { at: "nodes" } }));
    const headings = [...document.querySelectorAll("th")].map((each) => each.textContent?.trim());
    expect(headings).toContain("Features");
    expect(words()).not.toContain("Interrupt controllers");
    expect(row("wrk-a")).toContain("gic-v3, gic-v2");
    expect(row("wrk-x")).not.toContain("gic");
    expect(row("ing-a")).not.toContain("gic");
    await done();
    answering("cluster", { node: async () => gic[1] });
    let sheet = await shown(kit.React.createElement(kit.NodeSheet, { name: "wrk-a" }));
    expect(field("Features")).toBe("gic-v3, gic-v2");
    await sheet.done();
    for (const other of [gic[0], gic[2]]) {
      answering("cluster", { node: async () => other });
      sheet = await shown(kit.React.createElement(kit.NodeSheet, { name: other.name }));
      expect(field("Architecture")).toBeDefined();
      expect(field("Features")).toBeUndefined();
      await sheet.done();
    }
  });

  test("a cluster whose workers are all of x86-64 shows no Features column and no Features line", async () => {
    const plain = gic.filter((one) => one.name !== "wrk-a");
    answering("cluster", { nodes: async () => ({ controls, members: plain, leader: "ctl-0" }), totals: async () => totals });
    const { done } = await shown(kit.React.createElement(kit.Nodes, { place: { at: "nodes" } }));
    const headings = [...document.querySelectorAll("th")].map((each) => each.textContent?.trim());
    expect(headings).toContain("Architecture");
    expect(headings).not.toContain("Features");
    await done();
    answering("cluster", { node: async () => plain[0] });
    const sheet = await shown(kit.React.createElement(kit.NodeSheet, { name: plain[0].name }));
    expect(field("Features")).toBeUndefined();
    await sheet.done();
  });

  test("the fake's own cluster, with its arm64 worker, shows them", async () => {
    const fake = kit.fakeApi(() => "rows");
    const { members } = (await fake.cluster.nodes({})) as { members: Member[] };
    const { anyFeatures, featuresOf } = await import("../src/console/cluster/node-sheet");
    expect(anyFeatures(members)).toBe(true);
    expect(members.filter((one) => featuresOf(one) !== undefined).map((one) => [one.name, featuresOf(one)])).toEqual([["wrk-4", "gic-v3, gic-v2"]]);
    expect(anyFeatures(members.filter((one) => one.kind !== "worker" || one.has?.architecture !== "arm64"))).toBe(false);
  });

  test("a point and a machine name it, and say nothing of one that has none", async () => {
    const point: Point = { id: "pnt_a", of: "mch_a", shape: { cpus: 1, memory: GiB, kind: "oci", devices: [] }, disks: [], ready: true, made: "2026-12-18T09:00:00Z" };
    answering("machine", { list: async () => ({ machines: [] }), get: async () => ({ failure: "missing", reason: "no such machine", machine: "mch_a" }) });
    answering("point", { get: async () => ({ ...point, needs: { architecture: "arm64", interruptController: "gic-v2" } }) });
    let sheet = await shown(kit.React.createElement(kit.PointSheet, { id: "pnt_a" }));
    expect(field("Interrupt controller")).toBe("gic-v2");
    await sheet.done();
    answering("point", { get: async () => ({ ...point, needs: { architecture: "x86-64" } }) });
    sheet = await shown(kit.React.createElement(kit.PointSheet, { id: "pnt_a" }));
    expect(field("Architecture")).toBe("x86-64");
    expect(field("Interrupt controller")).toBeUndefined();
    await sheet.done();
    const machine = { id: "mch_a", shape: { cpus: 1, memory: GiB, kind: "oci", devices: [] }, phase: "stopped", wanted: "stopped", made: "2026-12-18T09:00:00Z" } as unknown as Placed;
    answering("disk", { get: async () => disk });
    let view = await shown(kit.React.createElement(kit.Overview, { machine: { ...machine, needs: { architecture: "arm64", interruptController: "gic-v2" } } }));
    expect(field("Interrupt controller")).toBe("gic-v2");
    await view.done();
    view = await shown(kit.React.createElement(kit.Overview, { machine }));
    expect(field("Architecture")).toBe("x86-64");
    expect(field("Interrupt controller")).toBeUndefined();
    await view.done();
  });

  const armTotals: Totals = { ...totals, byArchitecture: [totals.byArchitecture![0], { architecture: "arm64", workers: 1, machines: 0, cpus: 64, memory: 256 * GiB, memoryUsed: 0 }] };
  const x86Totals: Totals = { ...totals, byArchitecture: [totals.byArchitecture![0]] };
  const icHint = "For a machine of arm64, for its life. A gic-v2 has at most 8 processors.";

  test("the new machine's form asks for it only where the machine may be of arm64", async () => {
    const image = { ...kit.blank, origin: "oci" as const, boot: { by: "image" as const, image: "" } };
    answering("cluster", { totals: async () => x86Totals });
    let form = await shown(kit.React.createElement(kit.StartFrom, { draft: image, set: () => {} }));
    expect(words()).toContain("Which of the image's variants to use.");
    expect(words()).not.toContain(icHint);
    await form.done();
    answering("cluster", { totals: async () => armTotals });
    for (const architecture of [undefined, "arm64" as const]) {
      form = await shown(kit.React.createElement(kit.StartFrom, { draft: { ...image, architecture }, set: () => {} }));
      expect(words()).toContain(icHint);
      await form.done();
    }
    let dropped: unknown = "not asked";
    form = await shown(kit.React.createElement(kit.StartFrom, { draft: { ...image, architecture: "x86-64" as const, interruptController: "gic-v2" as const }, set: (next) => (dropped = next) }));
    expect(words()).not.toContain(icHint);
    expect(dropped).toMatchObject({ architecture: "x86-64", interruptController: undefined });
    await form.done();
    const x86Disk: Disk = { ...disk, id: "dsk_x", architecture: "x86-64", says: { image: "docker.io/library/nginx:1.27", command: [], args: [], env: {} } };
    answering("disk", { list: async () => ({ disks: [x86Disk] }) });
    form = await shown(kit.React.createElement(kit.StartFrom, { draft: { ...kit.blank, origin: "oci" as const, boot: { by: "disk" as const, disk: "dsk_x" } }, set: () => {} }));
    expect(words()).not.toContain(icHint);
    await form.done();
  });

  test("the new machine's form asks for it for an oci machine only, the cluster's choice first", async () => {
    answering("cluster", { totals: async () => armTotals });
    const image = { ...kit.blank, origin: "oci" as const, boot: { by: "image" as const, image: "" } };
    let chosen: unknown;
    let form = await shown(kit.React.createElement(kit.StartFrom, { draft: image, set: (next) => (chosen = next.interruptController) }));
    const hint = "For a machine of arm64, for its life. A gic-v2 has at most 8 processors.";
    expect(words()).toContain(hint);
    const label = [...document.querySelectorAll("label")].find((each) => each.textContent?.trim().startsWith("Interrupt controller"));
    const radios = [...(label?.parentElement?.querySelectorAll("[role=radio]") ?? [])] as HTMLElement[];
    expect(radios.map((each) => each.textContent?.trim())).toEqual(["The cluster's choice", "gic-v3", "gic-v2"]);
    await kit.act(async () => radios[2].click());
    expect(chosen).toBe("gic-v2");
    await form.done();
    for (const draft of [
      { ...kit.blank, origin: "efi" as const, boot: { by: "url" as const, url: "" } },
      { ...kit.blank, origin: "point" as const, boot: { by: "copy" as const } },
    ]) {
      form = await shown(kit.React.createElement(kit.StartFrom, { draft, set: () => {} }));
      expect(words()).not.toContain(hint);
      await form.done();
    }
  });

  test("the fake refuses as control does, and places by what a worker gives", async () => {
    const fake = kit.fakeApi(() => "rows");
    const x86 = (await fake.disk.fromImage({ image: "docker.io/library/nginx:1.27" })) as Disk;
    const arm = (await fake.disk.fromImage({ image: "docker.io/library/nginx:1.27", architecture: "arm64" })) as Disk;
    await fake.disk.ready({ disk: x86.id });
    await fake.disk.ready({ disk: arm.id });
    expect(await fake.machine.create({ from: { kind: "oci", disk: x86.id, interruptController: "gic-v3" }, cpus: 1, memory: GiB, command: ["true"] })).toMatchObject({ failure: "invalid", architecture: "x86-64" });
    expect(await fake.machine.create({ from: { kind: "oci", disk: arm.id, interruptController: "gic-v2" }, cpus: 9, memory: GiB, command: ["true"] })).toMatchObject({ failure: "invalid", cpus: 9 });
    expect(await fake.machine.create({ from: { kind: "oci", disk: arm.id, interruptController: "gic-v2" }, cpus: 2, memory: GiB, most: { cpus: 16, memory: GiB }, command: ["true"] })).toMatchObject({ failure: "invalid", cpus: 16 });
    const made = (await fake.machine.create({ from: { kind: "oci", disk: arm.id, interruptController: "gic-v2" }, cpus: 2, memory: GiB, command: ["true"] })) as Placed;
    expect(made.needs).toEqual({ architecture: "arm64", interruptController: "gic-v2" });
    expect(made.on).toBe("wrk-4");
  }, 30000);
});

describe("plugging into an arm64 machine", () => {
  test("the fake plugs and unplugs a running arm64 machine as it does an x86-64 one", async () => {
    const fake = kit.fakeApi(() => "rows");
    const arm = (await fake.disk.fromImage({ image: "docker.io/library/nginx:1.27", architecture: "arm64" })) as Disk;
    const spare = (await fake.disk.fromImage({ image: "docker.io/library/nginx:1.27", architecture: "arm64" })) as Disk;
    await fake.disk.ready({ disk: arm.id });
    await fake.disk.ready({ disk: spare.id });
    const made = (await fake.machine.create({ from: { kind: "oci", disk: arm.id }, cpus: 1, memory: GiB, command: ["true"] })) as Placed;
    for (let tries = 0; tries < 50 && ((await fake.machine.get({ machine: made.id })) as Placed).phase !== "running"; tries++) await new Promise((later) => setTimeout(later, 100));
    expect(await fake.machine.plug({ machine: made.id, device: { kind: "block", name: "data", disk: spare.id } })).toMatchObject({ id: made.id });
    expect(await fake.machine.unplug({ machine: made.id, name: "data" })).toMatchObject({ id: made.id });
  }, 30000);
});

describe("joining a node", () => {
  test("the fake refuses a node under a control node's name", async () => {
    const fake = kit.fakeApi(() => "rows");
    const asked = await fake.cluster.join({ node: { kind: "worker", name: "ctl-0", at: "10.0.1.99" } as never });
    expect(asked).toEqual({ failure: "conflict", reason: "a control node of the cluster has this name", node: "ctl-0" });
    expect(((await fake.cluster.nodes({})) as { members: Member[] }).members.some((one) => one.name === "ctl-0")).toBe(false);
  });
});
