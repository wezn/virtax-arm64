import { Display } from "./display";
import { lazy, Suspense, useEffect, useState, type ReactNode } from "react";
import {
  ArrowUpRight,
  Camera,
  Check,
  ChevronRight,
  Copy,
  Cpu,
  FileText,
  GitFork,
  HardDrive,
  Layers3,
  LoaderCircle,
  MemoryStick,
  Monitor,
  Network as NetIcon,
  Pause,
  Play,
  Power,
  RefreshCw,
  Server,
  SquareTerminal,
  Trash2,
} from "lucide-react";
import {
  api,
  bytes,
  gpuTest,
  imageName,
  memory,
  single,
  when,
  type Exited,
  type Inventory,
  type Item,
  type Kind,
  type Logs,
  type Machine,
  type Network,
} from "./api";
import { GpuWarning, type Change, type Edit } from "./editor";

const Shell = lazy(() => import("./shell"));
export const icons = { machines: Server, disks: HardDrive, networks: NetIcon, points: Camera };
type Visit = (kind: Kind, name?: string) => void;
type InventoryStatus = "ready" | "refreshing" | "offline";

function Phase({ phase }: { phase: string }) {
  return <span className={`phase ${phase}`}>{phase}</span>;
}

function internetStatus(network: Network | undefined) {
  if (!network?.internet) return "Isolated";
  return network.info?.internet === false ? "Unavailable" : "Outbound IPv4";
}

function gpuAccess(network: Network) {
  if (network.vgpu) {
    return ["vGPU", network.virgl && "VirGL", network.display && "display", network.gpu && "matrix"].filter(Boolean).join(" + ");
  }
  return network.gpu ? "Matrix gateway" : "Off";
}

function deviceReading(machine: Machine, status: InventoryStatus) {
  if (status === "offline") return { label: "Offline", message: "The worker is offline. Refresh to retry." };
  if (status === "refreshing") return { label: "Refreshing…", message: "Refreshing vGPU statistics…" };
  if (machine.phase === "starting") return { label: "Starting…", message: "Waiting for the machine to start…" };
  if (machine.phase === "stopped") return { label: "Stopped", message: "Start the machine to see vGPU statistics." };
  if ((machine.phase === "running" || machine.phase === "paused") && machine.device?.ok === true) {
    return { device: machine.device };
  }
  return { label: "Unavailable", message: "vGPU statistics are unavailable. The next inventory refresh will retry." };
}

const validCounter = (value: number) => Number.isSafeInteger(value) && value >= 0;
const gpuCount = (value: number) => validCounter(value) ? value.toLocaleString() : "Unavailable";
function gpuBytes(value: number, suffix = "") {
  if (!validCounter(value)) return "Unavailable";
  return (
    <span title={`${value.toLocaleString()} bytes`}>
      {bytes(value)}{suffix}
    </span>
  );
}

function Allocation({ machine, status }: { machine: Machine; status: InventoryStatus }) {
  if (!machine.vgpu) return "—";
  const reading = deviceReading(machine, status);
  return reading.device ? gpuBytes(reading.device.allocated_bytes) : reading.label;
}

function Row({ item, data }: { item: Item; data: Inventory }) {
  if ("phase" in item)
    return (
      <>
        <td>
          <Phase phase={item.phase} />
        </td>
        <td>{imageName(item.image.reference)}</td>
        <td>
          {item.cpus} vCPU{item.cpus > 1 && "s"} · {memory(item.memory_mib)}
        </td>
        <td>
          <code>{item.address}</code>
        </td>
      </>
    );
  if ("size_mib" in item)
    return (
      <>
        <td>{item.image ? "Boot" : "Data"}</td>
        <td>{item.machine ?? "Unattached"}</td>
        <td>{memory(item.size_mib)}</td>
        <td>{bytes(item.allocated)}</td>
      </>
    );
  if ("cidr" in item)
    return (
      <>
        <td>
          <code>{item.cidr}</code>
        </td>
        <td>
          <code>{item.gateway}</code>
        </td>
        <td>{data.machines.filter((m) => m.network === item.name).length} / 16</td>
        <td>{internetStatus(item)}</td>
        <td>{gpuAccess(item)}</td>
      </>
    );
  return (
    <>
      <td>{item.source}</td>
      <td>{when(item.created)}</td>
      <td>{memory(item.memory_mib)}</td>
      <td>{bytes(item.allocated)}</td>
    </>
  );
}

export function Table({
  kind,
  rows,
  data,
  active,
  visit,
  status,
}: {
  kind: Kind;
  rows: Item[];
  data: Inventory;
  active?: string;
  visit: Visit;
  status: InventoryStatus;
}) {
  const Icon = icons[kind];
  const showAllocation = kind === "machines" && data.machines.some((m) => m.vgpu);
  const columns = {
    machines: ["State", "Image", "Resources", "Private IP"],
    disks: ["Type", "Machine", "Capacity", "Allocated"],
    networks: ["Subnet", "Gateway", "Machines", "Internet", "GPU access"],
    points: ["Source", "Created", "RAM", "Allocated"],
  }[kind];
  return (
    <div className={`vx-table ${kind}`}>
      <table aria-label={single[kind] + " list"}>
        <thead>
          <tr>
            <th>Name</th>
            {columns.map((c) => (
              <th key={c}>{c}</th>
            ))}
            {showAllocation && <th className="gpu-allocation">vGPU allocated</th>}
            <th aria-label="Details" />
          </tr>
        </thead>
        <tbody>
          {rows.map((item) => (
            <tr
              key={item.name}
              className={item.name === active ? "current" : ""}
              onClick={() => visit(kind, item.name)}
            >
              <td>
                <button type="button" aria-label={item.name} aria-current={active === item.name}>
                  <Icon />
                  {item.name}
                  {"vgpu" in item && item.vgpu && kind !== "networks" && <span className="vgpu-tag">vGPU</span>}
                </button>
              </td>
              <Row item={item} data={data} />
              {showAllocation && "phase" in item && (
                <td className="gpu-allocation">
                  <Allocation machine={item} status={status} />
                </td>
              )}
              <td>
                <ChevronRight size={14} />
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Facts({ entries }: { entries: [string, ReactNode][] }) {
  return (
    <dl className="vx-facts">
      {entries.map(([name, value]) => (
        <div key={name}>
          <dt>{name}</dt>
          <dd>{value ?? "—"}</dd>
        </div>
      ))}
    </dl>
  );
}
function Link({ kind, name, visit }: { kind: Kind; name: string; visit: Visit }) {
  return (
    <button className="vx-link" onClick={() => visit(kind, name)}>
      {name}
      <ArrowUpRight size={13} />
    </button>
  );
}
function CopyValue({ value }: { value: string }) {
  const [ok, set] = useState(false);
  return (
    <span className="copy-value">
      <code>{value}</code>
      <button
        type="button"
        className="vx-btn icon-btn subtle"
        title="Copy to clipboard"
        aria-label={`Copy ${value}`}
        onClick={() => {
          void navigator.clipboard.writeText(value).then(() => {
            set(true);
            setTimeout(() => set(false), 1500);
          });
        }}
      >
        {ok ? <Check /> : <Copy />}
      </button>
    </span>
  );
}
function LogsView({ machine }: { machine: string }) {
  const [attempt, refresh] = useState(0);
  const [output, write] = useState("Loading logs…");
  useEffect(() => {
    let keep = true;
    api<Logs>(`machines/${machine}/logs`)
      .then(({ lines }) => {
        if (keep)
          write(
            lines
              .map(
                (line) =>
                  `${new Date(line.at * 1000).toLocaleTimeString()}  ${line.stream ? "stderr" : "stdout"}  ${line.text}`,
              )
              .join("\n") || "The main process has not written any logs.",
          );
      })
      .catch((e) => {
        if (keep) write(e.message);
      });
    return () => {
      keep = false;
    };
  }, [attempt, machine]);
  return (
    <div className="pane">
      <div className="vx-between">
        <h3>Latest 100 lines</h3>
        <button className="vx-btn" onClick={() => refresh((a) => a + 1)}>
          <RefreshCw />
          Refresh
        </button>
      </div>
      <pre className="vx-output">{output}</pre>
    </div>
  );
}
function DeviceStats({ machine, status }: { machine: Machine; status: InventoryStatus }) {
  const { device, message } = deviceReading(machine, status);
  if (!device)
    return (
      <div className="pane">
        <h3>vGPU device</h3>
        <p role="status" className="hint">
          {message}
        </p>
      </div>
    );
  return (
    <div className="facts-grid">
      <section>
        <h3>
          <Cpu />
          vGPU device
        </h3>
        <Facts
          entries={[
            ["Name", device.name || "Unavailable"],
            ["Sessions", gpuCount(device.sessions)],
            ["Launches", gpuCount(device.launches)],
          ]}
        />
      </section>
      <section>
        <h3>
          <MemoryStick />
          GPU memory
        </h3>
        <Facts
          entries={[
            ["Allocated", gpuBytes(device.allocated_bytes)],
            ["Mapped", gpuBytes(device.mapped_bytes)],
            ["Limit", gpuBytes(device.limit_bytes)],
          ]}
        />
      </section>
      <section>
        <h3>
          <Layers3 />
          Memory sharing
        </h3>
        <Facts
          entries={[
            ["Shared", gpuBytes(device.shared_bytes)],
            ["Copy-on-write", gpuBytes(device.cow_bytes)],
            ["Imported", gpuBytes(device.imported_bytes)],
          ]}
        />
      </section>
    </div>
  );
}

function MatrixGateway({ machine, disabled }: { machine: Machine; disabled: boolean }) {
  const [answer, write] = useState("");
  const [pending, set] = useState(false);
  async function test() {
    set(true);
    try {
      const out = await api<Exited>(`machines/${machine.name}/exec`, { command: ["/bin/sh", "-c", gpuTest] });
      if (out.code !== 0) throw new Error(out.stderr || "The test needs /bin/sh and wget in the guest.");
      const result = JSON.parse(out.stdout);
      if (JSON.stringify(result.result) !== "[[19,22],[43,50]]") throw new Error("The result did not match.");
      write(`${result.device} · ${result.backend}\n[[1, 2], [3, 4]] × [[5, 6], [7, 8]] = [[19, 22], [43, 50]]`);
    } catch (e) {
      write((e as Error).message);
    } finally {
      set(false);
    }
  }
  return (
    <div className="pane matrix-gateway">
      <div className="vx-between">
        <h3>CUDA matrix gateway</h3>
        <button className="vx-btn primary" disabled={pending || disabled} onClick={test}>
          {pending ? <LoaderCircle className="animate-spin" /> : <Play />}
          {machine.vgpu ? "Test matrix" : "Test GPU"}
        </button>
      </div>
      <p className="hint">
        This test asks the fixed gateway to multiply two matrices using cuBLAS on the host GPU.
        It requires /bin/sh and wget in the guest.
      </p>
      <pre className="vx-output">{gpuTest}</pre>
      {answer && (
        <pre aria-live="polite" className="vx-output">
          {answer}
        </pre>
      )}
    </div>
  );
}

function GraphicsStats({ machine, status }: { machine: Machine; status: InventoryStatus }) {
  const g = machine.graphics;
  if (status !== "ready" || !g?.ok || !["running", "paused"].includes(machine.phase)) {
    return <p className="pane hint" role="status">VirGL statistics unavailable.</p>;
  }
  return (
    <div className="facts-grid">
      <section>
        <h3><Monitor /> VirGL graphics</h3>
        <Facts entries={[
          ["Renderer", g.renderer],
          ["Version", g.version],
          ["Contexts", gpuCount(g.contexts)],
          ["Resources", gpuCount(g.resources)],
          ["Memory", gpuBytes(g.resource_bytes)],
        ]} />
      </section>
      <section>
        <h3>Rendering</h3>
        <Facts entries={[
          ["Commands", gpuCount(g.commands)],
          ["Submissions", gpuCount(g.submissions)],
          ["Fences", gpuCount(g.fences)],
          ["Errors", gpuCount(g.errors)],
          ["Display", g.display.enabled ? `${g.display.width} × ${g.display.height}` : "Inactive"],
          ["Flushes", gpuCount(g.display.flushes)],
        ]} />
      </section>
      <section>
        <h3>Snapshot journal</h3>
        <Facts entries={[
          ["Capture", g.checkpointable ? "Ready" : "Blocked"],
          ["Used", gpuBytes(g.journal_bytes)],
          ["Limit", gpuBytes(g.journal_limit)],
          ["Records", gpuCount(g.journal_records)],
        ]} />
      </section>
    </div>
  );
}

function MachineInfo({
  item: m,
  data,
  visit,
  status,
}: {
  item: Machine;
  data: Inventory;
  visit: Visit;
  status: InventoryStatus;
}) {
  const [tab, select] = useState("Overview");
  const network = data.networks.find((n) => n.name === m.network);
  const running = m.phase === "running";
  const tabs = [
    { name: "Overview", Icon: Layers3, disabled: false },
    { name: "Shell", Icon: SquareTerminal, disabled: !running },
    { name: "Logs", Icon: FileText, disabled: !running },
    ...(m.display ? [{ name: "Display", Icon: Monitor, disabled: !running }] : []),
    ...(m.vgpu || network?.gpu ? [{ name: "GPU", Icon: Cpu, disabled: !running && !m.vgpu }] : []),
  ];
  const active = tabs.find((t) => t.name === tab && !t.disabled)?.name ?? "Overview";
  const snapshots = data.points.filter((p) => p.source === m.name);
  return (
    <>
      <div className="vx-tabs">
        {tabs.map(({ name, Icon, disabled }) => (
          <button
            key={name}
            disabled={disabled}
            aria-pressed={name === active}
            onClick={() => select(name)}
          >
            <Icon />
            {name}
          </button>
        ))}
      </div>
      {active === "Overview" && (
        <>
          <div className="facts-grid">
            <section>
              <h3>
                <Cpu />
                Compute
              </h3>
              <Facts
                entries={[
                  ["Architecture", "ARM64 · KVM"],
                  ["vCPUs", m.cpus],
                  ["Memory", memory(m.memory_mib)],
                  ["Resident", m.rss_kib ? bytes(m.rss_kib * 1024) : null],
                  ["VMM process", m.pid],
                ]}
              />
            </section>
            <section>
              <h3>
                <HardDrive />
                Storage
              </h3>
              <Facts
                entries={[
                  ["Image", imageName(m.image.reference)],
                  ["Boot", <Link kind="disks" name={m.disk} visit={visit} />],
                  ["/data", m.data && <Link kind="disks" name={m.data} visit={visit} />],
                  [
                    "Snapshots",
                    snapshots.length ? <Link kind="points" name={snapshots[0].name} visit={visit} /> : "None",
                  ],
                  ["Cloned from", m.origin ?? "Original image"],
                ]}
              />
            </section>
            <section>
              <h3>
                <NetIcon />
                Network
              </h3>
              <Facts
                entries={[
                  ["Network", <Link kind="networks" name={m.network} visit={visit} />],
                  ["Address", <CopyValue value={m.address} />],
                  ["Gateway", <code>{m.gateway}</code>],
                  ["Internet", internetStatus(network)],
                  ["GPU access", network && gpuAccess(network)],
                ]}
              />
            </section>
          </div>
          <div className="detail-footer">
            Created {when(m.created)}
            <span>
              {snapshots.length} snapshot{snapshots.length === 1 ? "" : "s"}
            </span>
          </div>
        </>
      )}
      {active === "Shell" && (
        <Suspense fallback={<p className="pane">Loading terminal…</p>}>
          <Shell machine={m.name} />
        </Suspense>
      )}
      {active === "Logs" && <LogsView machine={m.name} />}
      {active === "Display" && <Display key={m.name} name={m.name} offline={status === "offline"} />}
      {active === "GPU" && m.virgl && <GraphicsStats machine={m} status={status} />}
      {active === "GPU" && m.vgpu && <DeviceStats machine={m} status={status} />}
      {active === "GPU" && network?.gpu && <MatrixGateway machine={m} disabled={!running || status === "offline"} />}
    </>
  );
}

function OtherInfo({ item, data, visit }: { item: Exclude<Item, Machine>; data: Inventory; visit: Visit }) {
  if ("size_mib" in item)
    return (
      <Facts
        entries={[
          ["Filesystem", "ext4"],
          ["Capacity", memory(item.size_mib)],
          ["Host space", bytes(item.allocated)],
          ["Attached to", item.machine ? <Link kind="machines" name={item.machine} visit={visit} /> : "Unattached"],
          ["Image", item.image?.reference ?? "Data disk"],
          ["Digest", item.image && <CopyValue value={item.image.digest} />],
          ["Created", when(item.created)],
        ]}
      />
    );
  if ("cidr" in item) {
    const attached = data.machines.filter((m) => m.network === item.name);
    return (
      <>
        <Facts
          entries={[
            ["Subnet", item.cidr],
            ["Gateway", <CopyValue value={item.gateway} />],
            ["Internet", internetStatus(item)],
            [
              "Machines",
              attached.length
                ? attached.map((m) => <Link key={m.name} kind="machines" name={m.name} visit={visit} />)
                : "None",
            ],
            ["vGPU compute", item.vgpu ? "Enabled" : "Off"],
            ["CUDA limit per machine", item.vgpu_memory_mib ? memory(item.vgpu_memory_mib) : null],
            ["Virtual display", item.display ? "Enabled" : "Off"],
            ["VirGL graphics", item.virgl ? "Enabled" : "Off"],
            ["Matrix gateway", item.gpu ? (item.info?.device ?? "Enabled") : "Off"],
            ["Matrix calls", item.gpu ? (item.info?.jobs ?? "Unavailable") : null],
            ["Created", when(item.created)],
          ]}
        />
        {(item.vgpu || item.gpu) && <GpuWarning network={item} />}
      </>
    );
  }
  const network = data.networks.find((n) => n.name === item.network && n.serial === item.network_serial);
  return (
    <Facts
      entries={[
        ["Captured", when(item.created)],
        ["Source", item.source],
        ["Image", item.image.reference],
        ["vCPUs", item.cpus],
        ["Memory", memory(item.memory_mib)],
        ["Boot disk", memory(item.disk_mib)],
        ["/data", item.data_mib ? memory(item.data_mib) : "None"],
        ["Host space", bytes(item.allocated)],
        ["vGPU state", item.vgpu ? gpuBytes(item.gpu_bytes, " included in host space") : "None"],
        ["CUDA limit", item.vgpu_memory_mib ? memory(item.vgpu_memory_mib) : null],
        ["Virtual display", item.display ? "Enabled" : "Off"],
        ["VirGL state", item.virgl ? gpuBytes(item.virgl_bytes, " included in host space") : "None"],
        [
          "Network",
          network ? <Link kind="networks" name={network.name} visit={visit} /> : `${item.network} (removed)`,
        ],
      ]}
    />
  );
}

export function Details({
  kind,
  item,
  data,
  visit,
  edit,
  change,
  busy,
  status,
}: {
  kind: Kind;
  item: Item;
  data: Inventory;
  visit: Visit;
  edit: (e: Edit) => void;
  change: Change;
  busy: string;
  status: InventoryStatus;
}) {
  const id = item.name;
  const ask = (action: Edit["action"]) => edit({ kind, id, action });
  const perform = (action: string) => void change({ title: action, path: `machines/${id}/${action}`, body: {} });
  const phase = "phase" in item ? item.phase : null;
  const attached =
    ("machine" in item && !!item.machine) || ("cidr" in item && data.machines.some((m) => m.network === id));
  return (
    <article className="vx-detail">
      <div className="detail-header">
        <h2>
          {item.name}
          {phase && <Phase phase={phase} />}
        </h2>
        <div className="vx-actions">
          {phase === "stopped" && (
            <button disabled={!!busy} className="vx-btn primary" onClick={() => perform("start")}>
              <Play />
              Start
            </button>
          )}
          {phase === "running" && (
            <button disabled={!!busy} className="vx-btn" onClick={() => perform("pause")}>
              <Pause />
              Pause
            </button>
          )}
          {phase === "paused" && (
            <button disabled={!!busy} className="vx-btn primary" onClick={() => perform("resume")}>
              <Play />
              Resume
            </button>
          )}
          {(phase === "running" || phase === "paused") && (
            <>
              <button disabled={!!busy} className="vx-btn" onClick={() => ask("capture")}>
                <Camera />
                Take snapshot
              </button>
              <button disabled={!!busy} className="vx-btn" onClick={() => ask("stop")}>
                <Power />
                Stop
              </button>
            </>
          )}
          {kind === "points" && (
            <button disabled={!!busy} className="vx-btn primary" onClick={() => ask("clone")}>
              <GitFork />
              Clone
            </button>
          )}
          {(!phase || phase === "stopped") && (
            <button
              className="vx-btn subtle danger"
              disabled={attached || !!busy}
              title={attached ? "Remove the attached machine first" : undefined}
              onClick={() => ask("delete")}
            >
              <Trash2 />
              Delete
            </button>
          )}
        </div>
      </div>
      {"phase" in item && (phase === "running" || phase === "paused") && item.graphics?.checkpointable === false && (
        <p className="gpu-warning" role="status">
          Snapshot will fail. {item.graphics.reason || "VirGL state cannot be saved."}
        </p>
      )}
      {"phase" in item ? (
        <MachineInfo item={item} data={data} visit={visit} status={status} />
      ) : (
        <div className="pane">
          <OtherInfo item={item} data={data} visit={visit} />
        </div>
      )}
      {phase && phase !== "stopped" && (
        <details className="vx-extra">
          <summary>Advanced</summary>
          <div className="vx-between">
            <span>Immediately power off an unresponsive machine.</span>
            <button disabled={!!busy} className="vx-btn danger" onClick={() => ask("force-stop")}>
              Force stop
            </button>
          </div>
        </details>
      )}
    </article>
  );
}
