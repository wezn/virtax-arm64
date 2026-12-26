import { LoaderCircle, TriangleAlert, X } from "lucide-react";
import { useEffect, useRef, useState, type FormEvent, type ReactNode } from "react";
import { alive, memory, single, type Inventory, type Kind, type Network, type Point } from "./api";

export type Edit = {
  kind: Kind;
  action: "create" | "capture" | "clone" | "delete" | "stop" | "force-stop";
  id?: string;
};
export type Mutation = { path: string; body?: object; method?: string; next?: [Kind, string]; title: string };
export type Change = (request: Mutation) => Promise<boolean>;

function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <label className="vx-field">
      <span>{label}</span>
      {children}
    </label>
  );
}
function Storage() {
  return (
    <Field label="Size in MiB">
      <input type="number" required defaultValue={1024} min={64} max={65536} name="size" />
    </Field>
  );
}
function Image() {
  return (
    <Field label="Public OCI image">
      <input required name="image" maxLength={512} defaultValue="docker.io/library/alpine:3.22" spellCheck={false} />
    </Field>
  );
}
export function GpuWarning({ network }: { network?: Network }) {
  const access = [
    network?.vgpu && (network.virgl ? "vGPU with VirGL graphics" : "vGPU"),
    network?.gpu && "the matrix gateway",
  ]
    .filter(Boolean)
    .join(" and ");
  return (
    <p className="gpu-warning" role="note">
      <TriangleAlert />
      <span>
        <strong>Only run trusted GPU workloads.</strong>{" "}
        {network
          ? `Every machine on this network can use ${access}.`
          : "These permissions apply to every machine on this network."}
      </span>
    </p>
  );
}

function useNetwork(data: Inventory, point?: Point) {
  // A snapshot fits only a machine with the same PCI devices, so it needs a
  // VirGL network exactly if it has VirGL state. The vGPU backend refuses a
  // checkpoint saved with a larger CUDA limit than that of the network.
  const needed = (point?.vgpu && point.vgpu_memory_mib) || 0;
  const networks = data.networks.filter(
    (n) =>
      (!point?.vgpu || (n.vgpu && (n.vgpu_memory_mib ?? 0) >= needed)) &&
      (!point || (n.virgl === point.virgl && !!n.display === !!point.display)) &&
      (!n.vgpu || data.node.vgpu) &&
      (!n.virgl || data.node.virgl) &&
      (!n.display || data.node.display),
  );
  const missing = !point ? "" : point.virgl ? " with VirGL" : data.networks.some((n) => n.virgl) ? " without VirGL" : "";
  const limit = needed ? ` (CUDA limit ${memory(needed)} or more)` : "";
  const display = point?.display ? " and a virtual display" :
    point?.virgl && data.networks.some((n) => n.display) ? " without a virtual display" : "";
  const compatible = `${point?.vgpu ? "a vGPU network" : "a network"}${missing}${display}${limit}`;
  const [chosen, choose] = useState(() =>
    networks.find((n) =>
      point
        ? n.name === point.network && n.serial === point.network_serial
        : n.name === "lab" && !n.internet && !n.gpu && !n.vgpu,
    ),
  );
  // An inventory refresh can remove the selected option while this form is open.
  // Never let the browser fall back to the first network in the list.
  const selected = networks.find((n) => n.name === chosen?.name && n.serial === chosen.serial);
  const field = (
    <>
      <Field label="Private network">
        <select
          name="network"
          value={selected?.name ?? ""}
          onChange={(event) => choose(networks.find((n) => n.name === event.target.value))}
          required
        >
          <option value="" disabled>
            {networks.length ? "Choose a network" : "No compatible networks"}
          </option>
          {networks.map((n) => (
            <option key={n.name} value={n.name}>
              {n.name} · {n.cidr}
              {n.vgpu ? " · vGPU" : ""}
              {n.vgpu_memory_mib ? ` ${memory(n.vgpu_memory_mib)}` : ""}
              {n.display ? " · Display" : ""}
              {n.virgl ? " · VirGL" : ""}
              {n.gpu ? " · Matrix gateway" : ""}
              {n.internet ? " · Internet" : ""}
            </option>
          ))}
        </select>
        {point?.vgpu && !data.node.vgpu ? (
          <span className="hint">The vGPU backend is unavailable on this host.</span>
        ) : point?.virgl && !data.node.virgl ? (
          <span className="hint">VirGL graphics is not installed on this host.</span>
        ) : point?.display && !data.node.display ? (
          <span className="hint">Virtual displays are unavailable on this host.</span>
        ) : !networks.length ? (
          <span className="hint">Create {compatible} to continue.</span>
        ) : !selected && (chosen || point) ? (
          <span className="hint">The original network is no longer available. Choose a network to continue.</span>
        ) : null}
      </Field>
      {(selected?.vgpu || selected?.gpu) && <GpuWarning network={selected} />}
    </>
  );
  return { selected, field };
}
function NewMachine({ data, network }: { data: Inventory; network: ReactNode }) {
  const [disk, setDisk] = useState("");
  const [mode, setMode] = useState("idle");
  const disks = data.disks.filter((d) => !d.machine);
  return (
    <>
      <Field label="Boot source">
        <select value={disk} name="disk" onChange={(e) => setDisk(e.target.value)}>
          <option value="">New disk from an OCI image</option>
          {disks
            .filter((d) => d.image)
            .map((d) => (
              <option key={d.name} value={d.name}>
                {d.name} · {d.image?.reference}
              </option>
            ))}
        </select>
      </Field>
      {!disk && (
        <>
          <Image />
          <Storage />
        </>
      )}
      <div className="form-pair">
        <Field label="vCPUs">
          <input type="number" min={1} max={8} required name="cpus" defaultValue={1} />
        </Field>
        <Field label="RAM in MiB">
          <input type="number" min={256} max={16384} required name="memory" defaultValue={512} />
        </Field>
      </div>
      {network}
      <Field label="Data disk">
        <select name="data">
          <option value="">No data disk</option>
          {disks
            .filter((d) => !d.image)
            .map((d) => (
              <option key={d.name} value={d.name}>
                {d.name} · /data
              </option>
            ))}
        </select>
      </Field>
      <Field label="Startup">
        <select name="mode" value={mode} onChange={(e) => setMode(e.target.value)}>
          <option value="idle">Keep running for shell access</option>
          <option value="image">Use the image entrypoint and command</option>
          <option value="custom">Run a shell command</option>
        </select>
      </Field>
      {mode === "custom" && (
        <Field label="Command for /bin/sh">
          <input name="command" required spellCheck={false} />
        </Field>
      )}
      <p className="hint">
        {mode === "image"
          ? "The machine stops when its main process exits."
          : "Requires /bin/sh in the guest image. The machine starts as soon as the disk is ready."}
      </p>
    </>
  );
}

function NewDisk() {
  const [boot, setBoot] = useState(false);
  return (
    <>
      <Field label="Disk type">
        <select name="type" onChange={(e) => setBoot(e.target.value === "boot")}>
          <option value="data">Data · empty ext4 filesystem</option>
          <option value="boot">Boot · public OCI image</option>
        </select>
      </Field>
      {boot && <Image />}
      <Storage />
      <p className="hint">
        A disk stays on this host when you delete its machine. You can attach it to a new machine later.
      </p>
    </>
  );
}
function NewNetwork({ node }: { node: Inventory["node"] }) {
  const [vgpu, setVgpu] = useState(false);
  const [virgl, setVirgl] = useState(false);
  return (
    <>
      <label className="vx-check">
        <input type="checkbox" name="vgpu" disabled={!node.vgpu} onChange={(e) => setVgpu(e.target.checked)} />{" "}
        Enable vGPU compute
      </label>
      <p className="hint">
        {node.vgpu
          ? "Guests can run CUDA kernels on the host GPU."
          : "The vGPU backend is unavailable on this host."}
      </p>
      <Field label="CUDA memory limit per machine in MiB">
        <input
          type="number"
          name="vgpu_memory_mib"
          disabled={!node.vgpu || !vgpu}
          required
          min={2}
          max={8192}
          step={2}
          defaultValue={8192}
        />
      </Field>
      <p className="hint">
        Bounds the mapped CUDA allocations of each machine. VirGL graphics and other GPU memory are not included.
        It cannot be changed later.
      </p>
      <label className="vx-check">
        <input
          type="checkbox"
          name="virgl"
          disabled={!node.virgl || !vgpu}
          checked={virgl && vgpu}
          onChange={(e) => setVirgl(e.target.checked)}
        />{" "}
        Add a VirGL graphics device
      </label>
      <p className="hint">
        {node.virgl
          ? "Requires vGPU compute. Mesa applications in the guest render on the host GPU."
          : "VirGL graphics is not installed on this host."}
      </p>
      {node.display && (
        <label className="vx-check">
          <input type="checkbox" name="display" disabled={!node.virgl || !vgpu || !virgl}
            key={String(vgpu && virgl)} /> Add a virtual display (requires VirGL)
        </label>
      )}
      <label className="vx-check">
        <input type="checkbox" name="gpu" disabled={!node.gpu_bridge} /> Allow CUDA matrix multiplication
      </label>
      <p className="hint">
        {node.gpu_bridge
          ? "The fixed matrix gateway works independently of vGPU."
          : "The CUDA matrix gateway is unavailable on this host."}
      </p>
      {(node.vgpu || node.gpu_bridge) && <GpuWarning />}
      <label className="vx-check">
        <input type="checkbox" name="internet" disabled={!node.egress} /> Allow outbound internet access
      </label>
      <p className="hint">
        Machines on this network can reach each other and the gateway. Enable internet access only for guests
        you trust.
      </p>
      {!node.egress && (
        <p className="hint">
          Run <code>worker/local/prepare-egress</code> on the host to install outbound networking.
        </p>
      )}
    </>
  );
}
export function Editor({
  edit,
  data,
  close,
  change,
  busy,
  error,
}: {
  edit: Edit;
  data: Inventory;
  close: () => void;
  change: Change;
  busy: string;
  error: string;
}) {
  const { kind, action, id } = edit;
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const node = ref.current!;
    node.showModal();
    return () => node.close();
  }, []);
  const title = {
    create: `Create ${single[kind]}`,
    capture: "Take snapshot",
    clone: "Clone snapshot",
    delete: `Delete ${single[kind]}`,
    stop: "Stop machine",
    "force-stop": "Force stop machine",
  }[action];
  const destructive = action === "delete" || action === "force-stop";
  const naming = ["create", "capture", "clone"].includes(action);
  const point = action === "clone" ? data.points.find((p) => p.name === id) : undefined;
  const source = action === "capture" ? data.machines.find((m) => m.name === id) : undefined;
  const { selected, field } = useNetwork(data, point);
  const newMachine = action === "create" && kind === "machines";
  const missingPoint = action === "clone" && !point;
  const cannotCapture = action === "capture" && source?.phase !== "running" && source?.phase !== "paused";
  const disabled = !!busy || missingPoint || cannotCapture || ((newMachine || action === "clone") && !selected);
  const max = action === "clone" && point?.data_mib ? 27 : 32;
  const defaultName =
    action === "capture"
      ? `${id?.slice(0, 20)}-${Math.floor(Date.now() / 1000)}`
      : action === "clone"
        ? point && `${point.source.slice(0, 21)}-copy`
        : "";
  const submit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (disabled) return;
    const f = new FormData(event.currentTarget);
    const value = (k: string) => String(f.get(k) ?? "").trim();
    const name = value("name");
    const attachment = selected && { network: selected.name, network_serial: selected.serial };
    const image = value("image") || undefined;
    const newBody = {
      networks: {
        name,
        gpu: f.has("gpu"),
        vgpu: f.has("vgpu"),
        display: data.node.display && f.has("vgpu") && f.has("virgl") && f.has("display"),
        virgl: f.has("vgpu") && f.has("virgl"),
        vgpu_memory_mib: f.has("vgpu") && value("vgpu_memory_mib") ? +value("vgpu_memory_mib") : undefined,
        internet: f.has("internet"),
      },
      disks: { name, size_mib: +value("size"), image },
      machines: {
        name,
        ...attachment,
        image,
        disk: value("disk") || undefined,
        data: value("data") || undefined,
        disk_mib: image ? +value("size") : undefined,
        cpus: +value("cpus"),
        memory_mib: +value("memory"),
        command:
          value("mode") === "image" ? [] : ["/bin/sh", "-c", value("mode") === "idle" ? alive : value("command")],
      },
      points: { name },
    }[kind];
    let mutation: Mutation;
    switch (action) {
      case "create":
        mutation = { path: kind, title, body: newBody, next: [kind, name] };
        break;
      case "delete":
        mutation = { path: `${kind}/${id}`, method: "DELETE", title };
        break;
      case "capture":
        mutation = { path: `machines/${id}/capture`, body: { name }, title, next: ["points", name] };
        break;
      case "clone":
        mutation = { path: `points/${id}/clone`, body: { name, ...attachment }, title, next: ["machines", name] };
        break;
      default:
        mutation = { path: `machines/${id}/${action}`, body: {}, title };
    }
    await change(mutation);
  };
  return (
    <dialog
      ref={ref}
      aria-label={title}
      className="vx-dialog"
      onCancel={(e) => {
        e.preventDefault();
        if (!busy) close();
      }}
    >
      <form onSubmit={submit}>
        <header>
          <h2>{title}</h2>
          <button className="vx-btn subtle icon-btn" aria-label="Close" type="button" onClick={close} disabled={!!busy}>
            <X />
          </button>
        </header>
        <div className="form-body">
          {action === "delete" && (
            <p>
              Delete <b>{id}</b> permanently?{" "}
              {kind === "machines"
                ? "Its disks and snapshots will be kept."
                : kind === "points"
                  ? "Existing machines and clones will be kept."
                  : "This cannot be undone."}
            </p>
          )}
          {action === "stop" && (
            <p>
              Shut down <b>{id}</b>? Its disks will be kept. Running processes and unsaved changes in memory will be
              lost.
            </p>
          )}
          {action === "force-stop" && (
            <p>
              Power off <b>{id}</b> immediately? Open files may be damaged. Use this only if normal shutdown fails.
            </p>
          )}
          {action === "capture" && (
            <p>
              Save memory, CPU state{source?.vgpu && ", vGPU state"}
              {source?.virgl && ", VirGL state"} and a copy of each disk for <b>{id}</b>.
              A running machine pauses during the copy.
              {source?.graphics?.checkpointable === false && (
                <strong role="alert"> Snapshot will fail. {source.graphics.reason || "VirGL state cannot be saved."}</strong>
              )}
            </p>
          )}
          {action === "clone" && (
            <p>
              Start an independent copy of <b>{id}</b> with its own disks and IP address. Saved processes, files and
              credentials are copied too.
              {point?.display && " Choose a network with a virtual display."}
              {point?.vgpu &&
                ` Restoring the saved vGPU state requires a vGPU network${point.virgl ? " with VirGL" : ""}${
                  point.vgpu_memory_mib ? ` and a CUDA limit of at least ${memory(point.vgpu_memory_mib)}` : ""
                }.`}
            </p>
          )}
          {naming && (
            <Field label={action === "clone" ? "New machine name" : "Name"}>
              <input
                autoFocus
                required
                name="name"
                autoComplete="off"
                maxLength={max}
                defaultValue={defaultName}
                pattern="[a-z]([a-z0-9\-]*[a-z0-9])?"
                title="Use lowercase letters, digits and hyphens. Start with a letter and end with a letter or digit."
              />
            </Field>
          )}
          {missingPoint && (
            <p role="alert" className="problem">This snapshot is no longer available.</p>
          )}
          {cannotCapture && (
            <p role="alert" className="problem">Capture requires a running or paused machine.</p>
          )}
          {point && field}
          {newMachine && <NewMachine data={data} network={field} />}
          {action === "create" && kind === "disks" && <NewDisk />}
          {action === "create" && kind === "networks" && <NewNetwork node={data.node} />}
          {error && (
            <p role="alert" className="problem">
              {error}
            </p>
          )}
        </div>
        <footer>
          <button type="button" className="vx-btn" disabled={!!busy} onClick={close}>
            Cancel
          </button>
          <button type="submit" className={`vx-btn ${destructive ? "critical" : "primary"}`} disabled={disabled}>
            {busy && <LoaderCircle className="animate-spin" />}
            {title}
          </button>
        </footer>
      </form>
    </dialog>
  );
}
