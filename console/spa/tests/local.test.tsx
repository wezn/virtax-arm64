import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { act, type ReactElement } from "react";
import { createRoot, type Root } from "react-dom/client";
import type { Inventory, Kind, Machine, Network, Point } from "../src/local/api";
import { Editor, type Edit, type Mutation } from "../src/local/editor";
import { Details } from "../src/local/resources";

const image = { reference: "alpine:3.22", digest: "sha256:abc", command: ["/bin/sh"] };
const compute: Network = {
  name: "compute", serial: "original", created: 1, cidr: "10.77.1.0/24", gateway: "10.77.1.1",
  vgpu: true, gpu: false, internet: false, info: null,
};
const matrix = { ...compute, name: "matrix", serial: "second", vgpu: false, gpu: true };
const machine: Machine = {
  name: "work", created: 2, phase: "paused", address: "10.77.1.2", gateway: compute.gateway,
  network: compute.name, vgpu: true, cpus: 2, memory_mib: 512, disk: "work", data: null,
  command: [], image, origin: null,
};
const point: Point = {
  name: "saved", created: 3, source: machine.name, image, memory_mib: 512, cpus: 2, allocated: 768 * 1024 ** 2,
  vgpu: true, gpu_bytes: 128 * 1024 ** 2, disk_mib: 1024, data_mib: null,
  network: compute.name, network_serial: compute.serial,
};
const inventory: Inventory = {
  networks: [compute, matrix], machines: [machine], points: [point], disks: [],
  node: {
    name: "local", arch: "aarch64", kernel: "6.17", cpus: 8, total_kib: 2 ** 24, available_kib: 2 ** 23,
    gpu_bridge: true, vgpu: true, egress: false,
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
const details = (kind: Kind, data = inventory) =>
  show(<Details kind={kind} item={data[kind][0]} data={data} visit={() => {}} edit={() => {}} change={change} busy="" />);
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
