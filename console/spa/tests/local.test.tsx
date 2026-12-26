import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { act, type ReactElement } from "react";
import { createRoot, type Root } from "react-dom/client";
import type { Inventory, Kind, Machine, Network, Point } from "../src/local/api";
import { Editor, type Edit, type Mutation } from "../src/local/editor";
import { Details, Table } from "../src/local/resources";

const image = { reference: "alpine:3.22", digest: "sha256:abc", command: ["/bin/sh"] };
const compute: Network = {
  name: "compute", serial: "original", created: 1, cidr: "10.77.1.0/24", gateway: "10.77.1.1",
  vgpu: true, virgl: false, vgpu_memory_mib: 8192, gpu: false, internet: false, info: null,
};
const matrix = { ...compute, name: "matrix", serial: "second", vgpu: false, vgpu_memory_mib: null, gpu: true };
const machine: Machine = {
  name: "work", created: 2, phase: "paused", address: "10.77.1.2", gateway: compute.gateway,
  network: compute.name, vgpu: true, virgl: false, cpus: 2, memory_mib: 512, disk: "work", data: null,
  command: [], image, origin: null,
};
const point: Point = {
  name: "saved", created: 3, source: machine.name, image, memory_mib: 512, cpus: 2, allocated: 768 * 1024 ** 2,
  vgpu: true, virgl: false, vgpu_memory_mib: 8192, gpu_bytes: 128 * 1024 ** 2, virgl_bytes: 0, disk_mib: 1024, data_mib: null,
  network: compute.name, network_serial: compute.serial,
};
const inventory: Inventory = {
  networks: [compute, matrix], machines: [machine], points: [point], disks: [],
  node: {
    name: "local", arch: "aarch64", kernel: "6.17", cpus: 8, total_kib: 2 ** 24, available_kib: 2 ** 23,
    gpu_bridge: true, vgpu: true, virgl: true, egress: false,
  },
};

let root: Root;
let page: HTMLDivElement;
let sent: Mutation[];
beforeEach(() => {
  page = document.createElement("div");
  document.body.appendChild(page);
  root = createRoot(page);
  sent = [];
});
afterEach(async () => {
  await act(async () => root.unmount());
  page.remove();
});
const change = async (request: Mutation) => {
  sent.push(request);
  return true;
};
const show = (element: ReactElement) => act(async () => root.render(element));
const edit = (edit: Edit, data = inventory) =>
  show(<Editor edit={edit} data={data} close={() => {}} change={change} busy="" error="" />);
const details = (kind: Kind, data = inventory, status: "ready" | "refreshing" | "offline" = "ready") =>
  show(
    <Details
      kind={kind} item={data[kind][0]} data={data} visit={() => {}} edit={() => {}}
      change={change} busy="" status={status}
    />,
  );
const input = (name: string) => page.querySelector<HTMLInputElement>(`input[name=${name}]`)!;
const network = () => page.querySelector<HTMLSelectElement>("select[name=network]")!;
const submit = () => page.querySelector<HTMLButtonElement>("button[type=submit]")!;
const field = (name: string) =>
  [...page.querySelectorAll("dt")].find((dt) => dt.textContent === name)?.nextElementSibling?.textContent;

describe("Local GPU access", () => {
  test("the two GPU options start off and submit independently", async () => {
    await edit({ kind: "networks", action: "create" });
    expect(page.textContent).toContain("Only run trusted GPU workloads");
    input("name").value = "training";
    expect(input("gpu").checked).toBe(false);
    expect(input("vgpu").checked).toBe(false);
    for (const [vgpu, gpu] of [[true, false], [false, true], [true, true], [false, false]]) {
      input("vgpu").checked = vgpu;
      input("gpu").checked = gpu;
      await act(async () => submit().click());
      expect(sent.at(-1)).toMatchObject({ path: "networks", body: { name: "training", vgpu, gpu, internet: false } });
    }
  });

  test("VirGL starts off, requires vGPU and never outlives it", async () => {
    await edit({ kind: "networks", action: "create" });
    input("name").value = "desktop";
    const click = (name: string) => act(async () => input(name).click());
    const created = async () => {
      await act(async () => submit().click());
      return sent.at(-1)!.body;
    };
    expect(input("virgl").disabled).toBe(true);
    expect(await created()).toMatchObject({ vgpu: false, virgl: false });
    await click("vgpu");
    expect(input("virgl").disabled).toBe(false);
    expect(input("virgl").checked).toBe(false);
    expect(await created()).toMatchObject({ vgpu: true, virgl: false });
    await click("virgl");
    expect(await created()).toMatchObject({ vgpu: true, virgl: true, gpu: false, internet: false });
    await click("vgpu");
    expect(input("virgl").checked).toBe(false);
    expect(input("virgl").disabled).toBe(true);
    expect(await created()).toMatchObject({ vgpu: false, virgl: false });
  });

  test("the CUDA limit defaults to 8 GiB and is only sent with vGPU", async () => {
    await edit({ kind: "networks", action: "create" });
    input("name").value = "limited";
    const limit = input("vgpu_memory_mib");
    const created = async () => {
      await act(async () => submit().click());
      return sent.at(-1)!.body as { vgpu_memory_mib?: number };
    };
    expect(limit.disabled).toBe(true);
    expect((await created()).vgpu_memory_mib).toBeUndefined();
    await act(async () => input("vgpu").click());
    expect(limit.disabled).toBe(false);
    expect([limit.min, limit.max, limit.step]).toEqual(["2", "8192", "2"]);
    expect(page.textContent).toContain("VirGL graphics and other GPU memory are not included");
    expect((await created()).vgpu_memory_mib).toBe(8192);
    limit.value = "4096";
    expect((await created()).vgpu_memory_mib).toBe(4096);
    await act(async () => input("vgpu").click());
    expect((await created()).vgpu_memory_mib).toBeUndefined();
  });

  test("VirGL cannot be selected on a host without it", async () => {
    await edit({ kind: "networks", action: "create" }, {
      ...inventory, node: { ...inventory.node, virgl: false },
    });
    await act(async () => input("vgpu").click());
    expect(input("vgpu").checked).toBe(true);
    expect(input("virgl").disabled).toBe(true);
    expect(page.textContent).toContain("VirGL graphics is not installed");
  });

  test("each GPU option requires its own backend", async () => {
    for (const vgpu of [true, false]) {
      await edit({ kind: "networks", action: "create" }, {
        ...inventory, node: { ...inventory.node, vgpu, gpu_bridge: !vgpu },
      });
      expect(input("vgpu").disabled).toBe(!vgpu);
      expect(input("gpu").disabled).toBe(vgpu);
    }
  });

  test("a vGPU lab requires an explicit selection, even without internet or the matrix gateway", async () => {
    await edit({ kind: "machines", action: "create" }, { ...inventory, networks: [{ ...compute, name: "lab" }] });
    expect(network().value).toBe("");
    expect(submit().disabled).toBe(true);
    network().value = "lab";
    await act(async () => { network().dispatchEvent(new Event("change", { bubbles: true })); });
    expect(page.textContent).toContain("Only run trusted GPU workloads");
    expect(submit().disabled).toBe(false);
  });

  test("a missing matrix gateway report does not imply zero calls", async () => {
    await details("networks", { ...inventory, networks: [matrix] });
    expect(field("Matrix calls")).toBe("Unavailable");
    expect(field("vGPU compute")).toBe("Off");
  });
});

describe("Local vGPU snapshots", () => {
  const clone = { kind: "points", action: "clone", id: point.name } as const;

  test("the GPU checkpoint is part of the reported host allocation", async () => {
    await details("points");
    expect(field("Host space")).toBe("768 MiB");
    expect(field("vGPU state")).toBe("128 MiB included in host space");
  });

  test("a paused machine can be captured, and a stopped one cannot", async () => {
    const capture = { kind: "machines", action: "capture", id: machine.name } as const;
    await edit(capture);
    expect(page.textContent).toContain("vGPU state");
    input("name").value = "checkpoint";
    await act(async () => submit().click());
    expect(sent[0].path).toBe("machines/work/capture");
    expect(sent[0].body).toEqual({ name: "checkpoint" });
    await edit(capture, { ...inventory, machines: [{ ...machine, phase: "stopped" }] });
    expect(submit().disabled).toBe(true);
  });

  test("cloning checks vGPU support and network identity again after inventory refresh", async () => {
    await edit(clone);
    expect(network().value).toBe("compute");
    expect(network().textContent).not.toContain("matrix");
    await edit(clone, { ...inventory, networks: [{ ...compute, serial: "replacement" }, matrix] });
    expect(network().value).toBe("");
    expect(submit().disabled).toBe(true);
    network().value = "compute";
    await act(async () => { network().dispatchEvent(new Event("change", { bubbles: true })); });
    await act(async () => submit().click());
    expect(sent[0].path).toBe("points/saved/clone");
    expect(sent[0].body).toEqual({ name: "work-copy", network: "compute", network_serial: "replacement" });
    await edit(clone, { ...inventory, networks: [matrix] });
    expect(submit().disabled).toBe(true);
    expect(page.textContent).toContain("Create a vGPU network");
    await edit(clone, { ...inventory, node: { ...inventory.node, vgpu: false } });
    expect(submit().disabled).toBe(true);
    expect(page.textContent).toContain("backend is unavailable");
    await edit(clone, { ...inventory, points: [] });
    expect(submit().disabled).toBe(true);
  });

  test("zero checkpoint allocation does not make a vGPU snapshot compatible with the matrix gateway", async () => {
    await edit(clone, { ...inventory, networks: [matrix], points: [{ ...point, gpu_bytes: 0 }] });
    expect(submit().disabled).toBe(true);
    expect(network().options).toHaveLength(1);
  });

  test("a VirGL snapshot and a VirGL network only go together", async () => {
    const desktop = { ...compute, name: "desktop", serial: "third", virgl: true };
    const graphics = { ...point, virgl: true, virgl_bytes: 4096, network: desktop.name, network_serial: desktop.serial };
    const networks = [compute, matrix, desktop];
    const choices = () => [...network().options].map((o) => o.value).filter(Boolean);
    await edit(clone, { ...inventory, networks, points: [graphics] });
    expect(choices()).toEqual(["desktop"]);
    expect(network().value).toBe("desktop");
    expect(page.textContent).toContain("vGPU network with VirGL");
    await edit(clone, { ...inventory, networks: [compute, matrix], points: [graphics] });
    expect(submit().disabled).toBe(true);
    expect(page.textContent).toContain("Create a vGPU network with VirGL");
    await edit(clone, { ...inventory, networks, points: [graphics], node: { ...inventory.node, virgl: false } });
    expect(submit().disabled).toBe(true);
    expect(page.textContent).toContain("VirGL graphics is not installed");
    await edit(clone, { ...inventory, networks });
    expect(choices()).toEqual(["compute"]);
    await edit(clone, { ...inventory, networks: [desktop] });
    expect(submit().disabled).toBe(true);
    expect(page.textContent).toContain("Create a vGPU network without VirGL");
    await edit(clone, { ...inventory, networks, points: [{ ...point, vgpu: false, vgpu_memory_mib: null, gpu_bytes: 0 }] });
    expect(choices()).toEqual(["compute", "matrix"]);
  });

  test("a snapshot is never offered a network with a smaller CUDA limit", async () => {
    const small = { ...compute, name: "small", serial: "third", vgpu_memory_mib: 4096 };
    const choices = () => [...network().options].map((o) => o.value).filter(Boolean);
    await edit(clone, { ...inventory, networks: [small, compute, matrix] });
    expect(choices()).toEqual(["compute"]);
    expect(page.textContent).toContain("a CUDA limit of at least 8 GiB");
    await edit(clone, { ...inventory, networks: [small] });
    expect(submit().disabled).toBe(true);
    expect(page.textContent).toContain("Create a vGPU network (CUDA limit 8 GiB or more)");
    await edit(clone, { ...inventory, networks: [small, compute], points: [{ ...point, vgpu_memory_mib: 4096 }] });
    expect(choices()).toEqual(["small", "compute"]);
    await details("points");
    expect(field("CUDA limit")).toBe("8 GiB");
    await details("networks", { ...inventory, networks: [small] });
    expect(field("CUDA limit per machine")).toBe("4 GiB");
    await details("networks", { ...inventory, networks: [matrix] });
    expect(field("CUDA limit per machine")).toBe("—");
  });

  test("VirGL access and state are reported separately from CUDA", async () => {
    await details("points", { ...inventory, points: [{ ...point, virgl: true, virgl_bytes: 2 * 1024 ** 2 }] });
    expect(field("vGPU state")).toBe("128 MiB included in host space");
    expect(field("VirGL state")).toBe("2 MiB included in host space");
    await details("points");
    expect(field("VirGL state")).toBe("None");
    await details("networks", { ...inventory, networks: [{ ...compute, virgl: true }] });
    expect(field("VirGL graphics")).toBe("Enabled");
    await details("networks");
    expect(field("VirGL graphics")).toBe("Off");
  });

  test("an ordinary snapshot can still use its original network with an empty serial", async () => {
    await edit(clone, {
      ...inventory,
      networks: [{ ...matrix, serial: "" }],
      points: [{ ...point, vgpu: false, gpu_bytes: 0, network: matrix.name, network_serial: "" }],
    });
    await act(async () => submit().click());
    expect(sent[0].body).toEqual({ name: "work-copy", network: "matrix", network_serial: "" });
  });
});

describe("Local vGPU device readings", () => {
  const device = {
    ok: true, name: "Device one", allocated_bytes: 11 * 1024 ** 2, mapped_bytes: 12 * 1024 ** 2,
    limit_bytes: 4 * 1024 ** 3, shared_bytes: 4096, cow_bytes: 512, imported_bytes: 0, launches: 42, sessions: 2,
  };
  const paused = { ...machine, device };
  const button = (name: string) => [...page.querySelectorAll("button")].find((b) => b.textContent === name);
  const openGpu = () => act(async () => button("GPU")!.click());

  test("the list reports each VM's allocation in bytes, independent of host RAM and other counters", async () => {
    const machines = [
      paused,
      { ...paused, name: "idle", phase: "running", device: { ...device, allocated_bytes: 0 } },
      { ...paused, name: "busy", device: null },
      { ...machine, name: "ordinary", network: matrix.name, vgpu: false },
    ];
    await show(<Table kind="machines" rows={machines} data={{ ...inventory, machines }} visit={() => {}} status="ready" />);
    const cells = [...page.querySelectorAll("td.gpu-allocation")];
    expect(cells.map((cell) => cell.textContent)).toEqual(["11 MiB", "0 B", "Unavailable", "—"]);
  });

  test("paused vGPU machines show all device counters without exposing a matrix test", async () => {
    await details("machines", { ...inventory, machines: [paused] });
    expect(button("Shell")?.disabled).toBe(true);
    await openGpu();
    expect(field("Name")).toBe(device.name);
    expect(field("Allocated")).toBe("11 MiB");
    expect(field("Mapped")).toBe("12 MiB");
    expect(field("Limit")).toBe("4 GiB");
    expect(field("Shared")).toBe("4 KiB");
    expect(field("Copy-on-write")).toBe("512 B");
    expect(field("Imported")).toBe("0 B");
    expect(field("Launches")).toBe("42");
    expect(field("Sessions")).toBe("2");
    expect(page.textContent).not.toContain("matmul");
  });

  test("a refresh, failure or missing report never leaves old numbers on screen", async () => {
    const data = { ...inventory, machines: [paused] };
    await details("machines", data);
    await openGpu();
    await details("machines", data, "refreshing");
    expect(page.textContent).toContain("Refreshing vGPU statistics");
    expect(field("Allocated")).toBeUndefined();
    await details("machines", data, "offline");
    expect(page.textContent).toContain("offline");
    expect(field("Allocated")).toBeUndefined();
    for (const report of [undefined, null, { ...device, ok: false }]) {
      await details("machines", { ...inventory, machines: [{ ...paused, device: report }] });
      expect(page.textContent).toContain("statistics are unavailable");
      expect(field("Allocated")).toBeUndefined();
    }
    await details("machines", { ...inventory, machines: [{ ...paused, phase: "stopped" }] });
    expect(page.textContent).toContain("Start the machine");
    expect(field("Allocated")).toBeUndefined();
    await details("machines", data);
    expect(field("Allocated")).toBe("11 MiB");
  });

  test("the matrix gateway stays distinct when enabled alongside vGPU", async () => {
    const data = { ...inventory, networks: [{ ...compute, gpu: true }], machines: [paused] };
    await details("machines", data);
    await openGpu();
    expect(field("Name")).toBe(device.name);
    expect(button("Test matrix")?.disabled).toBe(true);
    await details("machines", { ...data, machines: [{ ...paused, phase: "running" }] });
    expect(button("Test matrix")?.disabled).toBe(false);
    await details("machines", {
      ...inventory, networks: [matrix], machines: [{ ...machine, phase: "running", network: matrix.name, vgpu: false }],
    });
    expect(button("Test GPU")?.disabled).toBe(false);
    expect(field("Name")).toBeUndefined();
  });

  test("invalid counters do not produce invented values or hide genuine zeros", async () => {
    const report = { ...device, allocated_bytes: -1, limit_bytes: 0, launches: 0, sessions: NaN };
    await details("machines", { ...inventory, machines: [{ ...machine, device: report }] });
    await openGpu();
    expect(field("Allocated")).toBe("Unavailable");
    expect(field("Limit")).toBe("0 B");
    expect(field("Launches")).toBe("0");
    expect(field("Sessions")).toBe("Unavailable");
  });
});

describe("Virtual display", () => {
  const node = { ...inventory.node, display: true };
  const desktop = { ...compute, virgl: true, display: true };
  const running = { ...machine, phase: "running", virgl: true, display: true };
  const data = { ...inventory, node, networks: [desktop], machines: [running] };
  const click = (name: string) => act(async () => input(name).click());
  const tab = (name: string) => [...page.querySelectorAll<HTMLButtonElement>("button")]
    .find((button) => button.textContent?.trim() === name)!;

  test("display requires an explicit opt-in with both GPU devices", async () => {
    await edit({ kind: "networks", action: "create" }, data);
    input("name").value = "desktop";
    expect(input("display").disabled).toBe(true);
    await click("vgpu");
    expect(input("display").disabled).toBe(true);
    await click("virgl");
    expect(input("display").checked).toBe(false);
    await click("display");
    await act(async () => submit().click());
    expect(sent.at(-1)?.body).toMatchObject({ display: true, virgl: true, vgpu: true });
    await click("virgl");
    await act(async () => submit().click());
    expect(sent.at(-1)?.body).toMatchObject({ display: false, virgl: false });
    await edit({ kind: "networks", action: "create" });
    expect(input("display")).toBeNull();
  });

  test("clone matches display in both directions and rechecks host support", async () => {
    const clone = { kind: "points", action: "clone", id: point.name } as const;
    const networks = [desktop, { ...desktop, name: "headless", display: false }];
    for (const display of [true, undefined]) {
      await edit(clone, { ...data, networks, points: [{ ...point, virgl: true, display }] });
      expect([...network().options].map(o => o.value)).toEqual(["", display ? "compute" : "headless"]);
    }
    await edit(clone, { ...data, node: inventory.node, points: [{ ...point, virgl: true, display: true }] });
    expect(submit().disabled).toBe(true);
  });

  test("graphics health and capture failure are visible", async () => {
    const graphics = {
      ok: true as const, renderer: "Mesa", version: "4.5", contexts: 1, resources: 2, resource_bytes: 1024,
      commands: 3, submissions: 4, fences: 5, errors: 6, journal_bytes: 2048, journal_limit: 2048,
      journal_records: 7, checkpointable: false, reason: "Journal full",
      display: { enabled: true, width: 800, height: 600, flushes: 8 },
    };
    const full = { ...data, machines: [{ ...running, graphics }] };
    await details("machines", full);
    expect(page.textContent).toContain("Snapshot will fail. Journal full");
    await act(async () => tab("GPU").click());
    expect(field("Renderer")).toBe("Mesa");
    expect(field("Display")).toBe("800 × 600");
    expect(field("Errors")).toBe("6");
    await edit({ kind: "machines", action: "capture", id: machine.name }, full);
    expect(page.textContent).toContain("Journal full");
  });

  test("only a visible active view reads frames and leaving aborts the request", async () => {
    const original = globalThis.fetch;
    const calls: RequestInit[] = [];
    globalThis.fetch = ((url: string, init: RequestInit) => {
      expect(url).toBe("/api/v1/machines/work/display");
      calls.push(init);
      return new Promise<Response>(() => {});
    }) as typeof fetch;
    try {
      sessionStorage.setItem("virtax-local-token", "test-token");
      await details("machines", data);
      expect(calls).toHaveLength(0);
      await act(async () => tab("Display").click());
      expect(calls).toHaveLength(1);
      Object.defineProperty(document, "visibilityState", { configurable: true, value: "hidden" });
      await act(async () => { document.dispatchEvent(new Event("visibilitychange")); });
      expect(calls[0].signal?.aborted).toBe(true);
      expect(calls).toHaveLength(1);
      Reflect.deleteProperty(document, "visibilityState");
      await act(async () => { document.dispatchEvent(new Event("visibilitychange")); });
      expect(new Headers(calls[0].headers).get("Authorization")).toBe("Bearer test-token");
      await act(async () => tab("Pause view").click());
      expect(calls[1].signal?.aborted).toBe(true);
      await act(async () => tab("Resume view").click());
      await act(async () => tab("Overview").click());
      expect(calls[2].signal?.aborted).toBe(true);
      await act(async () => tab("Display").click());
      await details("machines", { ...data, machines: [{ ...running, phase: "stopped" }] });
      expect(calls[3].signal?.aborted).toBe(true);
      expect(tab("Display").disabled).toBe(true);
    } finally {
      Reflect.deleteProperty(document, "visibilityState");
      sessionStorage.removeItem("virtax-local-token");
      globalThis.fetch = original;
    }
  });
});

test("a failed read keeps the last decoded PNG available until exit", async () => {
  const original = globalThis.fetch;
  const bitmap = globalThis.createImageBitmap;
  const context = HTMLCanvasElement.prototype.getContext;
  const create = URL.createObjectURL;
  const revoke = URL.revokeObjectURL;
  const revoked: string[] = [];
  let draws = 0;
  let reads = 0;
  const press = (label: string) => act(async () => {
    [...page.querySelectorAll("button")].find(b => b.textContent?.trim() === label)!.click();
  });
  try {
    URL.createObjectURL = () => "blob:frame";
    URL.revokeObjectURL = url => { revoked.push(url); };
    HTMLCanvasElement.prototype.getContext = (() => ({ drawImage() { draws++; } })) as unknown as typeof context;
    globalThis.createImageBitmap = async () => ({ width: 800, height: 600, close() {} });
    globalThis.fetch = (async () => ++reads === 1
      ? new Response("png", { headers: { "Content-Type": "image/png" } })
      : Response.json({ error: "No active display" }, { status: 409 })) as typeof fetch;
    await details("machines", { ...inventory, machines: [{ ...machine, display: true, virgl: true, phase: "running" }] });
    await press("Display");
    expect(draws).toBe(1);
    expect(page.querySelector("canvas")?.width).toBe(800);
    await press("Pause view");
    await press("Resume view");
    expect(page.textContent).toContain("Last frame · No active display");
    expect(page.querySelector("a[download]")?.getAttribute("href")).toBe("blob:frame");
    await press("Overview");
    expect(revoked).toEqual(["blob:frame"]);
  } finally {
    globalThis.fetch = original;
    globalThis.createImageBitmap = bitmap;
    HTMLCanvasElement.prototype.getContext = context;
    URL.createObjectURL = create;
    URL.revokeObjectURL = revoke;
  }
});
