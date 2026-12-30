// The nightly's sdk stage, TypeScript: every operation of virtax, as installed from the tarball `npm pack` made
// of sdk/typescript at the commit under test, called against the cluster VIRTAX_API names, each answer checked.
//
//   node all.ts OUT.json
//
// It reads VIRTAX_API and VIRTAX_API_KEY as the SDK does, NIGHTLY_LABEL (key=value, on everything it makes),
// NIGHTLY_RUN, NIGHTLY_ZONE,
// NIGHTLY_ISSUER, NIGHTLY_RANGE, NIGHTLY_IMAGE, NIGHTLY_URL (a small raw image an EFI machine boots),
// NIGHTLY_CERT and NIGHTLY_KEY (a self-signed certificate and its key for a name of no one's, as PEM files), and
// NIGHTLY_LICENSE_FILE (a file that holds a license's text, which boxd signed: a secret, kept on the control host
// beside the API key and set by ~/virtax-env; the program sends it and never prints it).
//
// It writes OUT.json: { called: [...], checks: [{ name, ok, detail, seconds }] }. The calls are every function of
// the connected client that was called, seen by a Proxy around it, by its path (machine.fs.read); the stage
// compares them with what the package's own declarations offer. Nothing is printed of a secret: only names, ids
// and the checks' words.
import { readFileSync, writeFileSync } from "node:fs";
import { GiB, MiB, VirtaxError, connect, type Client, type LicenseSeen, type Machine, type OciMachine } from "virtax";

type Check = { name: string; ok: boolean; detail: string; seconds: number };

const out = process.argv[2] ?? "sdk-ts.json";
const env = (name: string, otherwise?: string): string => {
  const value = process.env[name] ?? otherwise;
  if (value === undefined) throw new Error(`${name} is not set`);
  return value;
};
const [labelKey, labelValue] = env("NIGHTLY_LABEL").split("=", 2) as [string, string];
const run = env("NIGHTLY_RUN");
const slug = run.toLowerCase().replace(/[^a-z0-9-]/g, "-").slice(-20);
const labels = { [labelKey]: labelValue, "virtax.test.sdk": "typescript" };
const named = (what: string) => ({ name: `nightly-sdk-ts-${what}`, labels, tags: ["nightly"] });
const zoneName = env("NIGHTLY_ZONE", "staging.virtax.dev");
const issuerName = env("NIGHTLY_ISSUER", "try");
const rangeName = env("NIGHTLY_RANGE", "public");
const imageRef = env("NIGHTLY_IMAGE", "docker.io/library/python:3.12-alpine");
const rawUrl = env("NIGHTLY_URL");
const SSH_KEY = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJ2dCbz9eKxW7G1Eo6UVt0wQ0nUu8Hk3cYQGv1Xz2r6P nightly-sdk";

const checks: Check[] = [];
const called = new Set<string>();
const began = Date.now();

function say(line: string) {
  process.stderr.write(`${new Date().toISOString()} ts ${line}\n`);
}

/** A check: OK and its words, timed from START. */
function check(name: string, ok: boolean, detail = "", start = Date.now()) {
  checks.push({ name, ok, detail: detail.slice(0, 400), seconds: (Date.now() - start) / 1000 });
  say(`${ok ? "ok" : "FAILED"} ${name}${detail ? `: ${detail.slice(0, 200)}` : ""}`);
}

/** WORK within SECONDS: a call that does not return fails with NAME, and the run goes on. */
async function within<T>(name: string, seconds: number, work: () => Promise<T>): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${name} did not return within ${seconds} s`)), seconds * 1000);
  });
  try {
    return await Promise.race([work(), late]);
  } finally {
    clearTimeout(timer);
  }
}

/** One call and its check: CHECKED says what is wrong with the answer, or nothing. */
async function step<T>(name: string, work: () => Promise<T>, checked: (answer: T) => string | undefined = () => undefined, seconds = 60): Promise<T | undefined> {
  const start = Date.now();
  try {
    const answer = await within(name, seconds, work);
    const wrong = checked(answer);
    check(name, wrong === undefined, wrong ?? "", start);
    return answer;
  } catch (error) {
    check(name, false, describe(error), start);
    return undefined;
  }
}

/** WORK asked again, once a second for at most SECONDS, while it is refused because a worker has not let a disk go
 * yet: an unplugged disk is held by its worker until it says it let it go, and the same call then goes through. */
async function letGo<T>(work: () => Promise<T>, seconds = 110): Promise<T> {
  const until = Date.now() + seconds * 1000;
  for (;;) {
    try {
      return await work();
    } catch (error) {
      const held = error instanceof VirtaxError && (error.failure as { code?: string }).code === "disk-not-let-go";
      if (!held || Date.now() > until) throw error;
      await new Promise((done) => setTimeout(done, 1000));
    }
  }
}

/** A call that must be refused: CODES are the failure codes that are right (any refusal of the API when empty). */
async function refused(name: string, work: () => Promise<unknown>, codes: readonly string[] = [], seconds = 60) {
  const start = Date.now();
  try {
    const answer = await within(name, seconds, work);
    check(name, false, `answered where a refusal was wanted: ${JSON.stringify(answer)?.slice(0, 200)}`, start);
  } catch (error) {
    const code = error instanceof VirtaxError ? (error.failure as { code?: string }).code ?? error.failure.class : undefined;
    const right = code !== undefined && (codes.length === 0 || codes.includes(code));
    check(name, right, right ? `refused: ${code}` : `not the refusal wanted (${codes.join(", ") || "any"}): ${describe(error)}`, start);
  }
}

function describe(error: unknown): string {
  if (error instanceof VirtaxError) return `${error.failure.class}/${(error.failure as { code?: string }).code ?? ""}: ${error.message}`;
  return error instanceof Error ? error.message : String(error);
}

/** A section: its own failures do not stop the others. */
async function section(name: string, work: () => Promise<void>) {
  say(`section ${name}`);
  try {
    await work();
  } catch (error) {
    check(`${name}: the section ended early`, false, describe(error));
  }
}

/** The first item of STREAM within SECONDS, the stream then ended. */
async function first<T>(stream: AsyncIterable<T>, seconds: number, wanted: (item: T) => boolean = () => true): Promise<T> {
  return within("the first item", seconds, async () => {
    for await (const item of stream) if (wanted(item)) return item;
    throw new Error("the stream ended with nothing wanted");
  });
}

/** Every byte of STREAM until it ends, or what came within SECONDS. */
async function drain(stream: AsyncIterable<Uint8Array>, seconds: number, enough: (text: string) => boolean = () => false): Promise<string> {
  let text = "";
  const reading = (async () => {
    for await (const chunk of stream) {
      text += Buffer.from(chunk).toString();
      if (enough(text)) return;
    }
  })();
  await Promise.race([reading, new Promise((done) => setTimeout(done, seconds * 1000))]);
  return text;
}

/** The client, every function on it seen when called: namespaces and their nested namespaces (fs, device). */
function seen<T extends object>(target: T, path: string): T {
  return new Proxy(target, {
    get(object, property, receiver) {
      const value = Reflect.get(object, property, receiver);
      if (typeof property !== "string") return value;
      const where = path ? `${path}.${property}` : property;
      if (typeof value === "function") {
        return (...args: unknown[]) => {
          called.add(where);
          return value.apply(object, args);
        };
      }
      if (value !== null && typeof value === "object" && !(value instanceof Promise) && !Array.isArray(value)) return seen(value, where);
      return value;
    },
  });
}

const raw = await within("connect", 60, () => connect());
called.add("connect");
const c = seen(raw as Client, "");
const nightly = { [labelKey]: labelValue };

let network: Awaited<ReturnType<Client["network"]["create"]>> | undefined;
let boot: Awaited<ReturnType<Client["disk"]["create"]>> | undefined;
let data: Awaited<ReturnType<Client["disk"]["create"]>> | undefined;
let machine: OciMachine | undefined;

await section("the cluster", async () => {
  // The cluster's build id (cluster/build.rs: 16 hex digits of what the cluster's code is), not a commit.
  await step("cluster.version", () => c.cluster.version(), (v) => (/^[0-9a-f]{16}$/.test(v.build) && v.rules >= 1 ? undefined : `build ${v.build}, rules ${v.rules}`));
  await step("cluster.leader", () => c.cluster.leader(), (n) => (n.kind === "control" && n.name ? undefined : `not a control node: ${JSON.stringify(n)}`));
  await step("cluster.leadership", () => first(c.cluster.leadership(), 30), (n) => (n.name ? undefined : "no leader named"));
  await step("cluster.pool", () => c.cluster.pool(), (p) => (p.volumes.length > 0 ? undefined : "no volume"));
  await step("cluster.totals", () => c.cluster.totals(), (t) => (t.workers > 0 && t.cpus > 0 ? undefined : JSON.stringify(t)));
  const nodes = await step("node.list", () => c.node.list(), (n) => (n.some((one) => one.kind === "worker") ? undefined : "no worker"));
  const worker = nodes?.find((one) => one.kind === "worker" && one.placement !== "excluded");
  if (worker) {
    await step("node.get", () => c.node.get(worker.name), (n) => (n.name === worker.name ? undefined : n.name));
    await step("node.machines", () => c.node.machines(worker.name), (m) => (Array.isArray(m) ? undefined : "not a list"));
    // Included already: a change that changes nothing, as the hosts' round trips do every night.
    await step("node.include", () => c.node.include(worker.name), (n) => (n.placement !== "excluded" ? undefined : "excluded"));
  }
  // Nothing of the cluster's nodes is changed: each is asked of a node that does not exist, and must be refused.
  const nobody = `nightly-sdk-${slug}-nonode`;
  await refused("node.drain", () => c.node.drain(nobody), ["no-such-node"]);
  await refused("node.undrain", () => c.node.undrain(nobody), ["no-such-node"]);
  await refused("node.exclude", () => c.node.exclude(nobody), ["no-such-node", "not-a-worker"]);
  await refused("node.leave", () => c.node.leave(nobody), ["no-such-node"]);
  // A join with no name is refused at control's door, before anything is proposed: no node is ever added.
  await refused("node.join", () => c.node.join({ kind: "worker", name: "", at: "" }));
  await step("range.list", () => c.range.list(), (r) => (r.some((one) => one.name === rangeName) ? undefined : `no range ${rangeName}`));
  await step("range.get", () => c.range.get(rangeName), (r) => (r.name === rangeName ? undefined : r.name));
  await step("issuer.list", () => c.issuer.list(), (i) => (i.issuers.some((one) => one.name === issuerName) ? undefined : `no issuer ${issuerName}`));
  await step("issuer.get", () => c.issuer.get(issuerName), (i) => (i.name === issuerName ? undefined : i.name));
  const guests = await step("guestService.list", () => c.guestService.list(), (s) => (Array.isArray(s) ? undefined : "not a list"));
  if (guests?.[0]) await step("guestService.get", () => c.guestService.get(guests[0]!.name), (s) => (s.name === guests[0]!.name ? undefined : s.name));
  else await refused("guestService.get", () => c.guestService.get("nightly-no-such-service"));
  const hosted = await step("hostService.list", () => c.hostService.list(), (s) => (Array.isArray(s) ? undefined : "not a list"));
  if (hosted?.[0]) await step("hostService.get", () => c.hostService.get(hosted[0]!.name), (s) => (s.name === hosted[0]!.name ? undefined : s.name));
  else await refused("hostService.get", () => c.hostService.get("nightly-no-such-service"));
});

// The license and the usage reports. Which checks are right is told by what license.get answers first:
// - No cluster id (a cluster at rules 5, before clusters are given one): no license; a text that is not a license
//   is not taken (not-a-license); a license boxd signed is refused rules-not-agreed, as control proposes no license
//   yet; there is none to remove; and no report is sent, for want of an id, with no next report.
// - A cluster id (rules 6): the license NIGHTLY_LICENSE_FILE holds is installed and answered with the cluster's id.
//   It is removed and, when the cluster had it before, installed again, only when that can be undone: when the
//   cluster held no license, or held that very license (the same license id). The cluster is left as it was found,
//   in a finally, whatever fails between. A cluster that held another license (or one its build does not take) is
//   not removed and the check says so. usageReports.get names the next report, of the cluster's id; whether the
//   last report reached boxd is not asked, as a lost report is a right state.
await section("the license and the usage reports", async () => {
  const before = await step("license.get", () => c.license.get(), (seen) =>
    seen.cluster !== undefined || seen.state === "none" ? undefined : `not none and no id: ${JSON.stringify(seen)}`,
  );
  const asked = Date.now();
  const notTaken = await within("license.install (not a license)", 60, () => c.license.install({ text: "this is not a license" })).then(
    (answer) => ({ answer }),
    (error: unknown) => ({ error }),
  );
  const why = "error" in notTaken && notTaken.error instanceof VirtaxError ? (notTaken.error.failure as { why?: string }).why : undefined;
  check(
    "license.install (not a license)",
    "error" in notTaken && notTaken.error instanceof VirtaxError && notTaken.error.failure.code === "not-taken" && why === "not-a-license",
    "error" in notTaken ? `refused: ${describe(notTaken.error)}${why ? ` (${why})` : ""}` : `answered where not-taken was wanted: ${JSON.stringify(notTaken.answer)}`,
    asked,
  );
  const file = process.env["NIGHTLY_LICENSE_FILE"];
  let text: string | undefined;
  try {
    text = file ? readFileSync(file, "utf8").trim() : undefined;
  } catch {
    text = undefined;
  }
  const noText = file ? `the license's file cannot be read: ${file}` : "no license to install: NIGHTLY_LICENSE_FILE is not set";
  if (before === undefined) {
    check("license.install (a license)", false, "license.get did not answer, so the cluster's license is not touched");
    check("license.remove", false, "license.get did not answer, so the cluster's license is not touched");
    await step("usageReports.get", () => c.usageReports.get());
  } else if (before.cluster === undefined) {
    if (text) await refused("license.install (a license)", () => c.license.install({ text: text! }), ["rules-not-agreed"]);
    else check("license.install (a license)", false, noText);
    await refused("license.remove", () => c.license.remove(), ["no-license"]);
    await step("usageReports.get", () => c.usageReports.get(), (r) =>
      r.sent === false && r.because === "no-cluster-id" && r.next === undefined ? undefined : `not unsent for want of an id: ${JSON.stringify({ sent: r.sent, because: r.because, last: r.last, next: r.next !== undefined })}`,
    );
  } else {
    await withId(before.cluster, before, text, noText);
    const id = before.cluster;
    await step("usageReports.get", () => c.usageReports.get(), (r) => {
      const sent = r.because === "not-turned-off" || r.because === "no-opt-out";
      return r.because !== "no-cluster-id" && r.sent === sent && r.next !== undefined && r.next.cluster === id && r.next.format === 1
        ? undefined
        : `not a report of cluster ${id}: ${JSON.stringify({ sent: r.sent, because: r.because, next: r.next && { cluster: r.next.cluster, format: r.next.format } })}`;
    });
  }
});

/** The license's checks of a cluster that has an id, BEFORE being what license.get answered first. */
async function withId(id: string, before: LicenseSeen, text: string | undefined, noText: string) {
  const heldBefore = "license" in before ? before.license.id : undefined;
  const seenAs = (seen: LicenseSeen) => JSON.stringify({ cluster: seen.cluster, state: seen.state, license: "license" in seen ? seen.license.id : undefined });
  let fileId: string | undefined;
  // What the cluster is to be left with: none, or the file's license by its id; undefined while that is not known
  // to be undoable, and then nothing more is changed.
  let wanted: { none: true } | { license: string } | undefined = before.state === "none" ? { none: true } : undefined;
  try {
    if (text) {
      const taken = await step("license.install (a license)", () => c.license.install({ text: text! }), (seen) =>
        "license" in seen && seen.cluster === id ? undefined : `not taken, with the cluster's id ${id}: ${seenAs(seen)}`,
      );
      if (taken && "license" in taken) fileId = taken.license.id;
    } else check("license.install (a license)", false, noText);
    if (wanted === undefined && fileId !== undefined && heldBefore === fileId) wanted = { license: fileId };
    if (wanted === undefined) {
      check(
        "license.remove",
        false,
        before.state === "rejected"
          ? "the cluster held a license its build does not take; not removed"
          : fileId === undefined
            ? `the cluster held license ${heldBefore}, and the file's was not taken; not removed`
            : "the cluster held another license; not removed",
      );
      return;
    }
    if (fileId === undefined) await refused("license.remove", () => c.license.remove(), ["no-license"]);
    else {
      await step("license.remove", () => c.license.remove(), (seen) => (seen.state === "none" && seen.cluster === id ? undefined : `not none: ${seenAs(seen)}`));
      await step("license.get (removed)", () => c.license.get(), (seen) => (seen.state === "none" && seen.cluster === id ? undefined : `not none: ${seenAs(seen)}`));
    }
    if ("license" in wanted) {
      const back = wanted.license;
      await step("license.install (put back)", () => c.license.install({ text: text! }), (seen) => ("license" in seen && seen.license.id === back ? undefined : `not back: ${seenAs(seen)}`));
      await step("license.get (put back)", () => c.license.get(), (seen) => ("license" in seen && seen.license.id === back && seen.cluster === id ? undefined : `not back: ${seenAs(seen)}`));
    }
  } finally {
    if (wanted !== undefined) await leaveAsFound(wanted, text);
  }
}

/** Puts the cluster's license back to WANTED when a check between left it otherwise, and says how it was left. */
async function leaveAsFound(wanted: { none: true } | { license: string }, text: string | undefined) {
  const start = Date.now();
  try {
    let now = await within("license.get (as found)", 60, () => c.license.get());
    if ("none" in wanted && now.state !== "none") now = await within("license.remove (as found)", 60, () => c.license.remove());
    if ("license" in wanted && !("license" in now && now.license.id === wanted.license) && text) {
      now = await within("license.install (as found)", 60, () => c.license.install({ text }));
    }
    const right = "none" in wanted ? now.state === "none" : "license" in now && now.license.id === wanted.license;
    check("the license is left as it was found", right, `${"none" in wanted ? "none" : `license ${wanted.license}`} wanted, ${now.state} left`, start);
  } catch (error) {
    check("the license is left as it was found", false, describe(error), start);
  }
}

let me: Awaited<ReturnType<Client["access"]["me"]>> | undefined;
await section("access", async () => {
  me = await step("access.me", () => c.access.me(), (answer) => (answer.person.id ? undefined : "no person"));
  await step("access.provider", () => c.access.provider(), (p) => (p.startsWith("https://") ? undefined : p));
  const begun = await step("access.begin", () => c.access.begin(), (b) => (b.attempt && b.at.startsWith("https://") ? undefined : JSON.stringify(b)));
  await refused("access.finish", () => c.access.finish(begun?.attempt ?? "nightly-no-attempt", "https://example.invalid/?code=not-a-code"));
  await refused("access.pairing", () => c.access.pairing("NIGHTLY0"));
  await refused("access.approve", () => c.access.approve("NIGHTLY0"));
  // The nightly calls as an API key: it reads keys, and every change of one is refused to it (NeedsPerson). The
  // operator's own key is only ever read; a change is asked of a key that does not exist.
  const own = me && me.with !== "session" ? me.with : undefined;
  if (own) await step("access.getKey", () => c.access.getKey(own), (k) => (k.id === own ? undefined : k.id));
  await step("access.listKeys", () => c.access.listKeys(), (k) => (Array.isArray(k) && (!own || k.some((one) => one.id === own)) ? undefined : "the caller's key is not listed"));
  const made = await within("access.createKey", 60, () => c.access.createKey({ ...named("key"), expires: new Date(Date.now() + 3600_000) })).catch((error: unknown) => error);
  if (made instanceof Error || made === undefined) {
    const code = made instanceof VirtaxError ? (made.failure as { code?: string }).code : undefined;
    check("access.createKey", own !== undefined && code === "needs-person", own ? `refused to an API key: ${code}` : describe(made));
    await refused("access.updateKey", () => c.access.updateKey("key_nightlynosuchkey" as never, { name: "nightly" }), ["needs-person", "no-such-key"]);
    await refused("access.revokeKey", () => c.access.revokeKey("key_nightlynosuchkey" as never), ["needs-person", "no-such-key"]);
    if (!own) await step("access.getKey", () => c.access.getKey("key_nightlynosuchkey" as never));
  } else {
    const key = (made as { key: { id: string }; secret: string }).key.id as never;
    check("access.createKey", Boolean(key), "made");
    await step("access.getKey", () => c.access.getKey(key), (k) => (k.id === key ? undefined : k.id));
    await step("access.updateKey", () => c.access.updateKey(key, { ...named("key-2") }), (k) => (k.name === "nightly-sdk-ts-key-2" ? undefined : k.name));
    await step("access.revokeKey", () => c.access.revokeKey(key));
  }
});

let store: Awaited<ReturnType<Client["secret"]["createStore"]>> | undefined;
await section("secrets and registry credentials", async () => {
  store = await step("secret.createStore", () => c.secret.createStore({ ...named("store"), secrets: { FOURTH: "four" } }), (s) => (s.secrets.includes("FOURTH") ? undefined : s.secrets.join(",")));
  if (!store) return;
  const id = store.id;
  await step("secret.getStore", () => c.secret.getStore(id), (s) => (s.id === id ? undefined : s.id));
  await step("secret.listStores", () => c.secret.listStores({ labels: nightly }), (s) => (s.some((one) => one.id === id) ? undefined : "not listed"));
  await step("secret.updateStore", () => c.secret.updateStore(id, { ...named("store-2") }), (s) => (s.name === "nightly-sdk-ts-store-2" ? undefined : s.name));
  await step("secret.setAll", () => c.secret.setAll(id, { FIRST: "one", THIRD: "three", FOURTH: "four" }), (s) => (["FIRST", "THIRD", "FOURTH"].every((name) => s.secrets.includes(name)) ? undefined : s.secrets.join(",")));
  await step("secret.set", () => c.secret.set(id, "SECOND", "two"), (s) => (s.secrets.includes("SECOND") && s.secrets.includes("FIRST") ? undefined : s.secrets.join(",")));
  const ref = c.secret.ref(id, "THIRD");
  check("secret.ref", ref.store === id && ref.name === "THIRD", JSON.stringify(ref));
  await step("secret.get", () => c.secret.get(ref), (s) => (s.name === "THIRD" && s.set !== undefined ? undefined : JSON.stringify(s)));
  await step("secret.list", () => c.secret.list(id), (s) => (s.length === 4 ? undefined : `${s.length} secrets`));
  await step("secret.remove", () => c.secret.remove(c.secret.ref(id, "FOURTH")));
  const cred = await step("registryCredential.create", () => c.registryCredential.create({ ...named("registry"), registry: "registry.nightly.invalid", username: "nightly", password: c.secret.ref(id, "SECOND") }), (r) => (r.username === "nightly" ? undefined : r.username));
  if (cred) {
    await step("registryCredential.get", () => c.registryCredential.get(cred.id), (r) => (r.id === cred.id ? undefined : r.id));
    await step("registryCredential.list", () => c.registryCredential.list({ labels: nightly }), (r) => (r.some((one) => one.id === cred.id) ? undefined : "not listed"));
    await step("registryCredential.update", () => c.registryCredential.update(cred.id, { username: "nightly-2" }), (r) => (r.username === "nightly-2" ? undefined : r.username));
    await step("registryCredential.remove", () => c.registryCredential.remove(cred.id));
  }
});

await section("networks and disks", async () => {
  network = await step("network.create", () => c.network.create(named("net")), (n) => (n.id ? undefined : "no id"));
  if (network) {
    const id = network.id;
    await step("network.get", () => c.network.get(id), (n) => (n.id === id ? undefined : n.id));
    await step("network.list", () => c.network.list({ labels: nightly }), (n) => (n.some((one) => one.id === id) ? undefined : "not listed"));
    await step("network.update", () => c.network.update(id, { ...named("net"), tags: ["nightly", "updated"] }), (n) => (n.tags?.includes("updated") ? undefined : JSON.stringify(n.tags)));
  }
  const image = await step("image.oci", () => c.image.oci(imageRef, named("boot")), (i) => (i.kind === "oci" && i.disk ? undefined : JSON.stringify(i)), 300);
  if (image) boot = await step("disk.get", () => c.disk.get(image.disk), (d) => (d.ready ? undefined : "not ready"));
  const fromImage = await step("disk.fromImage", () => c.disk.fromImage(imageRef, named("from-image"), { wait: true }), (d) => (d.ready ? undefined : "not ready"), 300);
  data = await step("disk.create", () => c.disk.create({ ...named("data"), size: GiB(1) }, { wait: true }), (d) => (d.ready && d.size === GiB(1) ? undefined : JSON.stringify(d)), 120);
  if (data) {
    const id = data.id;
    await step("disk.list", () => c.disk.list({ labels: nightly }), (d) => (d.some((one) => one.id === id) ? undefined : "not listed"));
    await step("disk.update", () => c.disk.update(id, { ...named("data"), tags: ["nightly", "updated"] }), (d) => (d.tags?.includes("updated") ? undefined : JSON.stringify(d.tags)));
    await step("disk.grow", () => c.disk.grow(id, { size: GiB(2) }), (d) => (d.size === GiB(2) ? undefined : `${d.size}`));
    const copy = await step("disk.copy", () => c.disk.copy(id, named("copy"), { wait: true }), (d) => (d.ready && d.size === GiB(2) ? undefined : JSON.stringify(d)), 180);
    if (copy) await step("disk.remove (a copy)", () => c.disk.remove(copy.id));
  }
  if (fromImage) await step("disk.remove (from an image)", () => c.disk.remove(fromImage.id));
});

// Pinning: a small disk of its own and a point of a small machine of its own, each pinned to every worker (and
// waited for until `pinned` says it is on all of them), then to one worker named, then unpinned; and the refusals of
// a pin to a node that is no worker and to one that does not exist. Beside the rest, as the EFI path is; whatever
// fails, what it made is unpinned and removed at its end.
type PinnedSeen = { readonly pinned?: { readonly on: readonly string[]; readonly to?: readonly string[]; readonly workers: number; readonly waiting?: string } };
const pinnedSaid = (thing: PinnedSeen) => JSON.stringify(thing.pinned ?? null);

/** GET until its `pinned` says it is on every worker it is to be on (or THERE says so), within SECONDS: the last answer. */
async function whole<T extends PinnedSeen>(get: () => Promise<T>, seconds: number, there = (p: NonNullable<PinnedSeen["pinned"]>) => p.workers > 0 && p.on.length >= p.workers): Promise<T> {
  const until = Date.now() + seconds * 1000;
  for (;;) {
    const now = await get();
    const pinned = now.pinned;
    if (pinned && there(pinned)) return now;
    if (Date.now() > until) throw new Error(`not on every worker within ${seconds} s: ${pinnedSaid(now)}`);
    await new Promise((done) => setTimeout(done, 3000));
  }
}

/** The pins of one disk or point: to every worker, to WORKERS[0] alone, the refusals, and the unpin. */
async function pins<T extends PinnedSeen>(
  what: "disk" | "point",
  calls: { pin: (on?: string[]) => Promise<T>; unpin: () => Promise<T>; get: () => Promise<T> },
  workers: readonly string[],
  ingress: string | undefined,
  control: string | undefined,
) {
  const known = (pinned: NonNullable<PinnedSeen["pinned"]>) => pinned.on.every((one) => workers.includes(one));
  await step(`${what}.pin (every worker)`, () => calls.pin(), (t) =>
    t.pinned && t.pinned.to === undefined && t.pinned.workers >= 1 && t.pinned.workers <= workers.length && known(t.pinned) ? undefined : pinnedSaid(t));
  await step(`${what}.pin: on every worker it is to be on`, () => whole(calls.get, 240), (t) =>
    t.pinned && t.pinned.on.length === t.pinned.workers && known(t.pinned) ? undefined : pinnedSaid(t), 270);
  const one = workers[0]!;
  await step(`${what}.pin (one worker named)`, () => calls.pin([one]), (t) =>
    t.pinned && t.pinned.workers === 1 && t.pinned.to?.length === 1 && t.pinned.to[0] === one ? undefined : pinnedSaid(t));
  await step(`${what}.pin: on the worker named`, () => whole(calls.get, 120, (p) => p.workers === 1 && p.on.includes(one)), (t) =>
    t.pinned && t.pinned.workers === 1 && t.pinned.to?.[0] === one && t.pinned.on.includes(one) ? undefined : pinnedSaid(t), 150);
  // A member that is no worker (an ingress node) is refused not-a-worker; a control node, which is no member, is no
  // node at all to a worker's operations, as `vx node drain` of one says too: no-such-node.
  if (ingress) await refused(`${what}.pin (to an ingress member, no worker)`, () => calls.pin([ingress]), ["not-a-worker"]);
  else say(`${what}.pin to a member that is no worker is left out: the cluster has no ingress member`);
  if (control) await refused(`${what}.pin (to a control node)`, () => calls.pin([control]), ["no-such-node"]);
  await refused(`${what}.pin (to a node that does not exist)`, () => calls.pin([`nightly-sdk-${slug}-nonode`]), ["no-such-node"]);
  await step(`${what}.unpin`, () => calls.unpin(), (t) => (t.pinned === undefined ? undefined : pinnedSaid(t)));
}

const pinWork = (async () => {
  await section("pinning", async () => {
    const nodes = await c.node.list();
    const workers = nodes.filter((one) => one.kind === "worker").map((one) => one.name);
    const ingress = nodes.find((one) => one.kind === "ingress")?.name;
    const leader = await c.cluster.leader().catch(() => undefined);
    const control = leader?.kind === "control" ? leader.name : nodes.find((one) => one.kind === "control")?.name;
    if (workers.length === 0) throw new Error("the cluster has no worker");
    let disk: Awaited<ReturnType<Client["disk"]["create"]>> | undefined;
    let pinMachine: Machine | undefined;
    let point: Awaited<ReturnType<Client["point"]["get"]>> | undefined;
    try {
      disk = await step("disk.fromImage (to pin)", () => c.disk.fromImage(imageRef, named("pin"), { wait: true }), (d) => (d.ready ? undefined : "not ready"), 300);
      if (disk) {
        const id = disk.id;
        await pins("disk", { pin: (on) => c.disk.pin(id, on ? { on } : undefined), unpin: () => c.disk.unpin(id), get: () => c.disk.get(id) }, workers, ingress, control);
      }
      const image = await step("image.oci (a machine to pin a point of)", () => c.image.oci(imageRef, named("pin-boot")), (i) => (i.kind === "oci" ? undefined : i.kind), 300);
      if (!image) return;
      pinMachine = await step("machine.create (a point to pin)", () => c.machine.create({ ...named("pin-machine"), from: image, cpus: 1, memory: MiB(512), command: ["sh", "-c", "exec sleep 1000000"] }), (m) => (m.kind === "oci" ? undefined : m.kind), 120);
      if (!pinMachine) return;
      const machineId = pinMachine.id;
      await step("machine.until (a point to pin)", () => c.machine.until(machineId, "running"), (m) => (m.phase === "running" ? undefined : m.phase), 180);
      point = await step("machine.capture (a point to pin)", () => c.machine.capture(machineId, named("pin-point"), { wait: true }), (p) => (p.ready ? undefined : "not ready"), 240);
      if (point) {
        const id = point.id;
        await pins("point", { pin: (on) => c.point.pin(id, on ? { on } : undefined), unpin: () => c.point.unpin(id), get: () => c.point.get(id) }, workers, ingress, control);
      }
    } finally {
      if (point) {
        const id = point.id;
        await c.point.unpin(id).catch(() => undefined);
        await step("point.remove (pinned)", () => c.point.remove(id), undefined, 120);
      }
      if (pinMachine) {
        const id = pinMachine.id;
        await step("machine.remove (a point to pin, with its disks)", () => c.machine.stop(id, { force: true, wait: true }).then(() => c.machine.remove(id, { disks: "all" })), (r) => (r.removed === id ? undefined : r.removed), 120);
      }
      if (disk) {
        const id = disk.id;
        await c.disk.unpin(id).catch(() => undefined);
        await step("disk.remove (pinned)", () => c.disk.remove(id), undefined, 120);
      }
    }
  });
})();

let efiMachine: Machine | undefined;
const efiWork = (async () => {
  // The EFI path: a disk from a URL, an EFI image, a machine the firmware boots, its serial console.
  await section("efi", async () => {
    const fromUrl = await step("disk.fromUrl", () => c.disk.fromUrl(rawUrl, named("from-url"), { wait: true }), (d) => (d.ready && d.size > 0 ? undefined : JSON.stringify(d)), 300);
    const efi = await step("image.efi", () => (fromUrl ? c.image.efi(fromUrl.id) : c.image.efi({ url: rawUrl }, named("efi"))), (i) => (i.kind === "efi" ? undefined : JSON.stringify(i)), 300);
    if (!efi) return;
    efiMachine = await step("machine.create (efi)", () => c.machine.create({ ...named("efi"), from: efi, memory: GiB(1) }), (m) => (m.kind === "efi" ? undefined : m.kind), 120);
    if (!efiMachine) return;
    const id = efiMachine.id;
    await step("machine.until (efi)", () => c.machine.until(id, "running"), (m) => (m.phase === "running" ? undefined : m.phase), 180);
    const console_ = await step("machine.console", () => c.machine.console(id), (d) => (d.output ? undefined : "no output"));
    if (console_) {
      await console_.write("\r\n");
      const seen_ = await drain(console_.output, 45, (text) => text.length > 0);
      check("machine.console says something", seen_.length > 0, `${seen_.length} bytes`);
      await console_.close();
    }
    await step("machine.stop (efi)", () => c.machine.stop(id, { force: true, wait: true }), (a) => ("arrived" in a ? undefined : JSON.stringify(a)), 120);
    await step("machine.remove (efi, with its disks)", () => c.machine.remove(id, { disks: "all" }), (r) => (r.removed === id ? undefined : r.removed), 120);
  });
})();

await section("a machine and everything inside it", async () => {
  if (!network || !boot || !data || !store) throw new Error("its network, disks or secrets were not made");
  const image = await step("image.oci (of a disk)", () => c.image.oci(boot!.id), (i) => (i.kind === "oci" ? undefined : i.kind));
  if (!image) return;
  const guests = await c.guestService.list().catch(() => []);
  const made = await step(
    "machine.create",
    () =>
      c.machine.create({
        ...named("oci"),
        from: image,
        cpus: 1,
        memory: GiB(1),
        most: { cpus: 2, memory: GiB(2) },
        command: ["sh", "-c", "echo nightly-log-line; mkdir -p /www && echo nightly-tunnel > /www/index.html && exec python3 -m http.server 8080 -d /www"],
        env: { FROM_CREATE: "yes", FROM_SECRET: c.secret.ref(store!.id, "FIRST") },
        envFrom: [store!.id],
        files: [{ path: "/run/nightly-secret", secret: c.secret.ref(store!.id, "SECOND"), mode: 0o400 }],
        services: guests[0] ? [{ service: guests[0].name }] : [],
        devices: [c.machine.device.net({ name: "eth0", network: network!.id }), c.machine.device.block({ name: "data", disk: data!.id, mountAt: "/data" })],
      }),
    (m) => (m.kind === "oci" ? undefined : m.kind),
    120,
  );
  if (!made) return;
  machine = made;
  const id = made.id;
  // A machine runs once it is made.
  const arrival = await step("machine.until", () => c.machine.until(id, "running"), (m) => (m.phase === "running" ? undefined : m.phase), 180);
  if (!arrival) return;
  await step("machine.get", () => c.machine.get(id), (m) => (m.id === id && m.phase === "running" ? undefined : m.phase));
  await step("machine.list", () => c.machine.list({ labels: nightly }), (m) => (m.some((one) => one.id === id) ? undefined : "not listed"));
  await step("machine.watch", () => first(c.machine.watch(id), 30), (m) => (m.id === id ? undefined : m.id));
  await step("machine.update", () => c.machine.update(id, { ...named("oci"), tags: ["nightly", "updated"] }), (m) => (m.tags?.includes("updated") ? undefined : JSON.stringify(m.tags)));
  await step("machine.net", () => c.machine.net(id, "eth0"), (n) => (n.network === network!.id && n.ip ? undefined : JSON.stringify(n)));
  await step("machine.block", () => c.machine.block(id, "data"), (b) => (b.disk === data!.id ? undefined : JSON.stringify(b)));
  await step("network.members", () => c.network.members(network!.id), (m) => (m.some((one) => one.machine === id) ? undefined : "the machine is not a member"));
  await step("events.watch", () => first(c.events.watch({ after: 0, about: { machine: id } }), 30), (e) => (e.what ? undefined : "no event"));

  // Inside: exec, spawn, kept and joined, taken by another caller, a shell, a tunnel, logs, files.
  await step("machine.exec", () => c.machine.exec(id, ["sh", "-c", "cat; echo to-errors >&2; echo $FROM_CREATE $FROM_SECRET $SECOND; exit 3"], { input: "from-input\n" }), (r) => {
    const said = Buffer.from(r.output).toString();
    return r.code === 3 && said.includes("from-input") && said.includes("yes one two") && Buffer.from(r.errors).toString().includes("to-errors") ? undefined : `code ${r.code}, said ${JSON.stringify(said)}`;
  });
  const spawned = await step("machine.spawn", () => c.machine.spawn(id, ["sh", "-c", "read line; echo out:$line; echo err:$line >&2; exit 4"]), (p) => (p.output ? undefined : "no output"));
  if (spawned) {
    await spawned.write("given\n");
    await spawned.end();
    const [said, errors, exit] = await within("the spawned command's end", 30, () => Promise.all([drain(spawned.output, 30), drain(spawned.errors, 30), spawned.exit]));
    check("machine.spawn: input, both outputs and the exit code", said.includes("out:given") && errors.includes("err:given") && "code" in exit && exit.code === 4, `${JSON.stringify(said)} ${JSON.stringify(errors)} ${JSON.stringify(exit)}`);
  }
  try {
  const kept = await step("machine.spawn (kept)", () => c.machine.spawn(id, ["sh", "-c", "while read line; do echo kept:$line; done"], { keep: true, as: "nightly-kept" }));
  if (kept) {
    const joined = await step("machine.join", () => c.machine.join(id, "nightly-kept"), (p) => (p.output ? undefined : "no output"));
    const taken = await within("the first caller is told it was taken", 30, () => kept.exit).catch((error) => ({ error: describe(error) }));
    check("machine.join takes the command from its first caller", "taken" in taken, JSON.stringify(taken));
    if (joined) {
      await joined.write("again\n");
      const said = await drain(joined.output, 20, (text) => text.includes("kept:again"));
      check("machine.join: the joined command answers its new caller", said.includes("kept:again"), JSON.stringify(said));
      await joined.signal("TERM").catch(() => undefined);
      await joined.close();
    }
  }
  } catch (error) {
    check("machine.spawn (kept) and machine.join", false, describe(error));
  }
  try {
  const shell = await step("machine.connect", () => c.machine.connect(id, { shell: "/bin/sh" }), (p) => (p.output ? undefined : "no output"));
  if (shell) {
    await shell.write("echo nightly-$((6*7))\nexit\n");
    const said = await drain(shell.output, 20, (text) => text.includes("nightly-42"));
    check("machine.connect runs a shell", said.includes("nightly-42"), JSON.stringify(said.slice(-200)));
    await shell.close();
  }
  // The tunnel goes to what listens inside: the machine's web server, once it answers there.
  await step("the machine's port 8080 answers inside it", async () => {
    for (let tries = 0; ; tries += 1) {
      const r = await c.machine.exec(id, ["sh", "-c", "wget -q -O - http://127.0.0.1:8080/"]);
      if (r.code === 0 || tries >= 60) return r;
      await new Promise((done) => setTimeout(done, 1000));
    }
  }, (r) => (Buffer.from(r.output).toString().includes("nightly-tunnel") ? undefined : `code ${r.code}`), 90);
  const tunnel = await step("machine.tunnel", () => c.machine.tunnel(id, 8080), (d) => (d.output ? undefined : "no output"));
  if (tunnel) {
    await tunnel.write("GET / HTTP/1.0\r\nHost: nightly\r\n\r\n");
    const said = await drain(tunnel.output, 20, (text) => text.includes("nightly-tunnel"));
    check("machine.tunnel reaches the machine's port", said.includes("nightly-tunnel"), JSON.stringify(said.slice(0, 120)));
    await tunnel.close();
  }
  } catch (error) {
    check("machine.connect and machine.tunnel", false, describe(error));
  }
  await step("machine.logs", () => first(c.machine.logs(id, { tail: 50 }), 30, (line) => line.line.includes("nightly-log-line")), (l) => (l.stream === "output" ? undefined : l.stream));
  const fs = c.machine.fs;
  await step("machine.fs.mkdir", () => fs.mkdir(id, "/tmp/nightly"));
  await step("machine.fs.write", () => fs.write(id, "/tmp/nightly/a.txt", "written by the sdk\n"), (e) => (e.size === 19 ? undefined : `${e.size}`));
  await step("machine.fs.read", () => fs.read(id, "/tmp/nightly/a.txt", { offset: 11 }), (b) => (Buffer.from(b).toString() === "the sdk\n" ? undefined : JSON.stringify(Buffer.from(b).toString())));
  await step("machine.fs.readText", () => fs.readText(id, "/tmp/nightly/a.txt"), (t) => (t === "written by the sdk\n" ? undefined : JSON.stringify(t)));
  await step("machine.fs.readStream", async () => drain(fs.readStream(id, "/tmp/nightly/a.txt"), 20), (t) => (t === "written by the sdk\n" ? undefined : JSON.stringify(t)));
  await step("machine.fs.stat", () => fs.stat(id, "/tmp/nightly/a.txt"), (e) => (e.isFile && e.size === 19 ? undefined : JSON.stringify(e)));
  await step("machine.fs.exists", () => fs.exists(id, "/tmp/nightly/a.txt"), (yes) => (yes ? undefined : "not there"));
  await step("machine.fs.rename", () => fs.rename(id, "/tmp/nightly/a.txt", "/tmp/nightly/b.txt"), (e) => (e.name === "b.txt" ? undefined : e.name));
  await step("machine.fs.list", () => fs.list(id, "/tmp/nightly"), (e) => (e.map((one) => one.name).join() === "b.txt" ? undefined : e.map((one) => one.name).join()));
  await step("machine.fs.realpath", () => fs.realpath(id, "/tmp/nightly/../nightly/b.txt"), (p) => (p === "/tmp/nightly/b.txt" ? undefined : p));
  // Bytes given in pieces, one larger than a message may be, arrive whole: the SDK cuts them.
  const big = Buffer.concat([Buffer.alloc(1 << 20, "a"), Buffer.alloc(4 << 20, "b"), Buffer.alloc(1 << 20, "c")]);
  await step(
    "machine.fs.write of 6 MiB given as pieces of 1, 4 and 1 MiB",
    () =>
      fs.write(
        id,
        "/tmp/nightly/big",
        (async function* () {
          yield big.subarray(0, 1 << 20);
          yield big.subarray(1 << 20, 5 << 20);
          yield big.subarray(5 << 20);
        })(),
      ),
    (e) => (e.size === big.length ? undefined : `${e.size}`),
  );
  await step("machine.fs.read of those 6 MiB, whole", () => fs.read(id, "/tmp/nightly/big"), (b) => (Buffer.from(b).equals(big) ? undefined : `${b.byteLength} bytes`));
  // A write whose input fails is never taken for the file's end: the call is cut, and the machine's file is as it was,
  // or not there if it was not; the write fails with the input's own failure.
  const broke = new Error("the input broke");
  async function* failing(): AsyncIterable<Uint8Array> {
    yield Buffer.from("half of it");
    throw broke;
  }
  const failsWith = async (name: string, work: () => Promise<unknown>) => {
    const start = Date.now();
    const given = await within(name, 60, work).then(() => "answered", (error: unknown) => error);
    check(name, given === broke, given === broke ? "" : describe(given), start);
  };
  await step(
    "machine.fs.write from pieces that all come",
    () =>
      fs.write(
        id,
        "/tmp/nightly/tried",
        (async function* () {
          yield Buffer.from("tried ");
          yield Buffer.from("whole\n");
        })(),
      ),
    (e) => (e.size === 12 ? undefined : `${e.size}`),
  );
  await failsWith("machine.fs.write whose input fails fails with the input's failure", () => fs.write(id, "/tmp/nightly/tried", failing()));
  await step("machine.fs.write whose input fails leaves the file as it was", () => fs.readText(id, "/tmp/nightly/tried"), (t) => (t === "tried whole\n" ? undefined : JSON.stringify(t)));
  await failsWith("machine.fs.write whose input fails, where there was no file, fails with the input's failure", () => fs.write(id, "/tmp/nightly/never", failing()));
  await step("machine.fs.write whose input fails leaves no file where there was none", () => fs.exists(id, "/tmp/nightly/never"), (yes) => (yes ? "a file is there" : undefined));
  await step("machine.fs.remove", () => fs.remove(id, "/tmp/nightly", { recursive: true }));
  await step("machine.fs.read of a secret's file", () => fs.readText(id, "/run/nightly-secret"), (t) => (t === "two" ? undefined : `${t.length} bytes`));

  // What it carries: environment, services, names, egress, devices, size.
  await step("machine.setEnv", () => c.machine.setEnv(id, "SET_ONE", "1"), (m) => (m.env?.["SET_ONE"] === "1" ? undefined : JSON.stringify(m.env)));
  await step("machine.setEnvironment", () => c.machine.setEnvironment(id, { env: { SET_ALL: "2", FROM_CREATE: "yes" }, envFrom: [store!.id] }), (m) => (m.env?.["SET_ALL"] === "2" ? undefined : JSON.stringify(m.env)));
  const service = guests[0]?.name;
  if (service) {
    await step("machine.configureService", () => c.machine.configureService(id, service, {}), (m) => (m.services?.some((one) => one.service === service) ? undefined : "not used"));
    const channel = c.machine.service(id, service);
    check("machine.service", channel.machine === id && channel.service === service, `${channel.machine} ${channel.service}`);
    await step("machine.removeService", () => c.machine.removeService(id, service), (m) => (m.services?.some((one) => one.service === service) ? "still used" : undefined));
    await step("machine.addService", () => c.machine.addService(id, { service }), (m) => (m.services?.some((one) => one.service === service) ? undefined : "not used"));
  } else {
    await refused("machine.addService", () => c.machine.addService(id, { service: "nightly-no-such-service" }));
    await refused("machine.configureService", () => c.machine.configureService(id, "nightly-no-such-service", {}));
    // Neither the SDK nor control refuses a service the machine does not have: the machine's services are as they were.
    await step("machine.removeService", () => c.machine.removeService(id, "nightly-no-such-service"), (m) => (m.services?.some((one) => one.service === "nightly-no-such-service") ? "used" : undefined));
    const channel = c.machine.service(id, "nightly-no-such-service");
    check("machine.service", channel.machine === id, channel.machine);
  }
  // A call of a guest service the machine does not have, by a method of the right form: NoSuchService.
  await refused("a call of a guest service the machine does not have", () => c.machine.service(id, "nightly-no-such-service").unary("/nightly.NoSuch/Method", new Uint8Array()), ["no-such-service"]);
  await step("machine.setNames", () => c.machine.setNames(id, "eth0", [`nightly-sdk-${slug}`]), (m) => (JSON.stringify(m).includes(`nightly-sdk-${slug}`) ? undefined : "the name is not kept"));
  await step("machine.setEgress", () => c.machine.setEgress(id, "eth0", true), (m) => (m.id === id ? undefined : m.id));
  const spare = await c.disk.create({ ...named("spare"), size: GiB(1) }, { wait: true });
  await step("machine.addBlock", () => c.machine.addBlock(id, { disk: spare.id }), (m) => (m.devices.some((one) => one.kind === "block" && one.disk === spare.id) ? undefined : "not plugged"), 120);
  const plugged = (await c.machine.get(id)).devices.find((one) => one.kind === "block" && one.disk === spare.id)?.name;
  if (plugged) await step("machine.removeDevice", () => c.machine.removeDevice(id, plugged), (m) => (m.devices.some((one) => one.kind === "block" && one.disk === spare.id) ? "still plugged" : undefined), 120);
  await step("machine.addDevice", () => letGo(() => c.machine.addDevice(id, c.machine.device.block({ disk: spare.id, name: "spare" }))), (m) => (m.devices.some((one) => one.name === "spare") ? undefined : "not plugged"), 120);
  await step("machine.removeDevice (spare)", () => c.machine.removeDevice(id, "spare"), undefined, 120);
  const second = await c.network.create(named("net-2"));
  await step("machine.addNet", () => c.machine.addNet(id, { network: second.id }), (m) => (m.devices.some((one) => one.kind === "net" && one.network === second.id) ? undefined : "not plugged"), 120);
  const net2 = (await c.machine.get(id)).devices.find((one) => one.kind === "net" && one.network === second.id)?.name;
  if (net2) await c.machine.removeDevice(id, net2).catch(() => undefined);
  await c.disk.remove(spare.id).catch(() => undefined);
  await c.network.remove(second.id).catch(() => undefined);
  await step("machine.resize", () => c.machine.resize(id, { cpus: 2, memory: GiB(2) }), (m) => (m.cpus === 2 && m.memory === GiB(2) ? undefined : `${m.cpus} ${m.memory}`), 120);
  await step("machine.removeCpu", () => c.machine.removeCpu(id, 1), (m) => (m.cpus === 1 ? undefined : `${m.cpus}`), 120);
  await step("machine.addCpu", () => c.machine.addCpu(id, 1), (m) => (m.cpus === 2 ? undefined : `${m.cpus}`), 120);
  await step("machine.removeMemory", () => c.machine.removeMemory(id, GiB(1)), (m) => (m.memory === GiB(1) ? undefined : `${m.memory}`), 120);
  await step("machine.addMemory", () => c.machine.addMemory(id, GiB(1)), (m) => (m.memory === GiB(2) ? undefined : `${m.memory}`), 120);

  // Its life: pause, resume, restart, stop, start, hibernate, wake, a move and back.
  await step("machine.pause", () => c.machine.pause(id, { wait: true }), (a) => ("arrived" in a && a.arrived.phase === "paused" ? undefined : JSON.stringify(a)), 120);
  await step("machine.resume", () => c.machine.resume(id, { wait: true }), (a) => ("arrived" in a && a.arrived.phase === "running" ? undefined : JSON.stringify(a)), 120);
  await step("machine.restart", () => c.machine.restart(id, { wait: true }), (a) => ("arrived" in a && a.arrived.phase === "running" ? undefined : JSON.stringify(a)), 180);
  await step("machine.stop", () => c.machine.stop(id, { wait: true }), (a) => ("arrived" in a && a.arrived.phase === "stopped" ? undefined : JSON.stringify(a)), 180);
  await step("machine.start", () => c.machine.start(id, { wait: true }), (a) => ("arrived" in a && a.arrived.phase === "running" ? undefined : JSON.stringify(a)), 180);
  await step("machine.hibernate", () => c.machine.hibernate(id, { wait: true }), (a) => ("arrived" in a && a.arrived.phase === "hibernated" ? undefined : JSON.stringify(a)), 240);
  await step("machine.wake", () => c.machine.wake(id, { wait: true }), (a) => ("arrived" in a && a.arrived.phase === "running" ? undefined : JSON.stringify(a)), 240);
  const before = (await c.machine.get(id)).on;
  const moved = step("machine.move", () => c.machine.move(id, { wait: true }), (a) => ("arrived" in a && a.arrived.on !== before ? undefined : JSON.stringify(a)), 240);
  // Followed once the move has begun: until then, and once it has ended, moving answers not-moving.
  let followed: string;
  for (let tries = 0; ; tries += 1) {
    try {
      const last = await first(c.machine.moving(id), 240, (p) => p.step === "done" || p.step === "failed");
      followed = last.step;
      break;
    } catch (error) {
      const notMoving = error instanceof VirtaxError && (error.failure as { code?: string }).code === "not-moving";
      if (!notMoving || tries >= 50) {
        followed = describe(error);
        break;
      }
      const ended = await Promise.race([moved.then(() => true), new Promise((done) => setTimeout(() => done(false), 100))]);
      if (ended) {
        followed = "ended before it could be followed (not-moving)";
        break;
      }
    }
  }
  await moved;
  check("machine.moving follows the move to its end", followed === "done" || followed.startsWith("ended before"), followed);
  await within("machine.back", 240, () => c.machine.back(id)).then(
    (m) => check("machine.back", m.id === id, `on ${m.on}`),
    (error) => check("machine.back", error instanceof VirtaxError, `refused: ${describe(error)}`),
  );

  // A point of it, and a machine carried on from the point.
  const point = await step("machine.capture", () => c.machine.capture(made, named("point"), { wait: true }), (p) => (p.ready ? undefined : "not ready"), 240);
  if (point) {
    await step("waitForReady (a point)", () => c.waitForReady(point), (p) => (p.ready ? undefined : "not ready"), 120);
    await step("point.get", () => c.point.get(point.id), (p) => (p.id === point.id && p.of === id ? undefined : JSON.stringify(p)));
    await step("point.list", () => c.point.list({ of: id }), (p) => (p.some((one) => one.id === point.id) ? undefined : "not listed"));
    await step("point.update", () => c.point.update(point.id, { ...named("point"), tags: ["nightly", "updated"] }), (p) => (p.tags?.includes("updated") ? undefined : JSON.stringify(p.tags)));
    const resume = await step("image.point", () => c.image.point(point as never), (r) => (r.disk ? undefined : "no disk"), 240);
    // A machine carried on from a point has the point's devices: its net, and a copy of the point's data disk.
    const pointData = point.disks["data"];
    const dataCopy = pointData ? await step("disk.copy (the point's data disk)", () => c.disk.copy(pointData, named("point-data"), { wait: true }), (d) => (d.ready ? undefined : "not ready"), 180) : undefined;
    if (resume && dataCopy) {
      const carried = await step("machine.create (from a point)", () => c.machine.create({ ...named("from-point"), from: resume, devices: [c.machine.device.net({ name: "eth0", network: network!.id }), c.machine.device.block({ name: "data", disk: dataCopy.id, mountAt: "/data" })] }, { wait: true }), (a) => ("arrived" in a && a.arrived.phase === "running" ? undefined : JSON.stringify(a)), 240);
      const from = carried && "arrived" in carried ? carried.arrived.id : undefined;
      if (from) {
        await step("a machine from a point holds the point's files", () => c.machine.exec(from, ["cat", "/www/index.html"]), (r) => (Buffer.from(r.output).toString().includes("nightly-tunnel") ? undefined : Buffer.from(r.output).toString()));
        await step("machine.remove (from a point)", () => c.machine.stop(from, { force: true, wait: true }).then(() => c.machine.remove(from, { disks: "all" })), (r) => (r.removed === from ? undefined : r.removed), 120);
      }
    }
    await step("point.remove", () => c.point.remove(point.id), undefined, 120);
  }
});

await section("ingress: ports, gateways, zones, certificates, hosts", async () => {
  if (!machine) throw new Error("no machine to point at");
  const id = machine.id;
  const port = await step("port.allocate", () => c.port.allocate({ ...named("port"), range: rangeName, protocol: "tcp", to: { machine: id, net: "eth0", port: 8080 } }), (p) => (p.port > 0 && p.to?.machine === id ? undefined : JSON.stringify(p)));
  if (port) {
    await step("port.get", () => c.port.get(port.id), (p) => (p.id === port.id ? undefined : p.id));
    await step("port.list", () => c.port.list({ labels: nightly }), (p) => (p.some((one) => one.id === port.id) ? undefined : "not listed"));
    await step("port.update", () => c.port.update(port.id, { ...named("port"), tags: ["nightly", "updated"] }), (p) => (p.tags?.includes("updated") ? undefined : JSON.stringify(p.tags)));
    await step("port.allow", () => c.port.allow(port.id, ["192.0.2.0/24"]), (p) => (p.from?.includes("192.0.2.0/24") ? undefined : JSON.stringify(p.from)));
    await step("port.point", () => c.port.point(port.id, undefined), (p) => (p.to === undefined ? undefined : JSON.stringify(p.to)));
    await step("port.release", () => c.port.release(port.id));
  }
  const gateway = await step("gateway.create", () => c.gateway.create({ ...named("gateway"), range: rangeName, to: id }), (g) => (g.port > 0 && g.hostKey.key ? undefined : JSON.stringify(g)));
  if (gateway) {
    await step("gateway.get", () => c.gateway.get(gateway.id), (g) => (g.id === gateway.id ? undefined : g.id));
    await step("gateway.list", () => c.gateway.list({ labels: nightly }), (g) => (g.some((one) => one.id === gateway.id) ? undefined : "not listed"));
    await step("gateway.update", () => c.gateway.update(gateway.id, { ...named("gateway"), tags: ["nightly", "updated"] }), (g) => (g.tags?.includes("updated") ? undefined : JSON.stringify(g.tags)));
    const key = await step("gateway.authorize", () => c.gateway.authorize(gateway.id, SSH_KEY, { users: ["root"], ...named("ssh-key") }), (k) => (k.fingerprint ? undefined : "no fingerprint"));
    if (key) await step("gateway.revoke", () => c.gateway.revoke(gateway.id, key.id));
    await step("gateway.allow", () => c.gateway.allow(gateway.id, ["192.0.2.0/24"]), (g) => (g.from?.includes("192.0.2.0/24") ? undefined : JSON.stringify(g.from)));
    await step("gateway.point", () => c.gateway.point(gateway.id, undefined), (g) => (g.to === undefined ? undefined : g.to));
    await step("gateway.remove", () => c.gateway.remove(gateway.id));
  }
  const domain = `nightly-${slug}-ts.sdk.invalid`;
  const zone = await step("zone.create", () => c.zone.create({ ...named("zone"), domain }), (z) => (z.domain.replace(/\.$/, "") === domain ? undefined : z.domain));
  if (zone) {
    await step("zone.get", () => c.zone.get(zone.id), (z) => (z.id === zone.id ? undefined : z.id));
    await step("zone.list", () => c.zone.list({ labels: nightly }), (z) => (z.some((one) => one.id === zone.id) ? undefined : "not listed"));
    await step("zone.update", () => c.zone.update(zone.id, { ...named("zone"), tags: ["nightly", "updated"] }), (z) => (z.tags?.includes("updated") ? undefined : JSON.stringify(z.tags)));
    // A record's name is the whole name in DNS, in the zone: www.<the zone's domain>.
    const www = `www.${domain}`;
    const same = (name: string) => name.replace(/\.$/, "") === www;
    await step("zone.set", () => c.zone.set(zone.id, { name: www, kind: "a", values: ["192.0.2.7"] }), (z) => (z.records.some((r) => same(r.name) && r.values.includes("192.0.2.7")) ? undefined : JSON.stringify(z.records)));
    await step("zone.unset", () => c.zone.unset(zone.id, www, "a"), (z) => (z.records.some((r) => same(r.name) && r.kind === "a") ? "still set" : undefined));
    await step("zone.remove", () => c.zone.remove(zone.id));
  }
  const hostname = `nightly-${slug}-ts.${zoneName}`;
  const issued = await step("certificate.issue", () => c.certificate.issue({ ...named("cert"), hostnames: [hostname], issuer: issuerName }), (cert) => (cert.hostnames.includes(hostname) ? undefined : JSON.stringify(cert.hostnames)));
  if (issued) {
    await step("certificate.ready", () => c.certificate.ready(issued.id), (cert) => (cert.state === "issued" ? undefined : cert.state), 180);
    await step("certificate.get", () => c.certificate.get(issued.id), (cert) => (cert.id === issued.id ? undefined : cert.id));
    await step("certificate.list", () => c.certificate.list({ labels: nightly }), (l) => (l.some((one) => one.id === issued.id) ? undefined : "not listed"));
    await step("certificate.update", () => c.certificate.update(issued.id, { ...named("cert"), tags: ["nightly", "updated"] }), (cert) => (cert.tags?.includes("updated") ? undefined : JSON.stringify(cert.tags)));
    await step("certificate.renew", () => c.certificate.renew(issued.id), (cert) => (cert.id === issued.id ? undefined : cert.id), 180);
  }
  let given: Awaited<ReturnType<Client["certificate"]["given"]>> | undefined;
  if (store) {
    await c.secret.set(store.id, "CERT", readFileSync(env("NIGHTLY_CERT"), "utf8"));
    await c.secret.set(store.id, "KEY", readFileSync(env("NIGHTLY_KEY"), "utf8"));
    given = await step("certificate.given", () => c.certificate.given({ ...named("given"), certificate: c.secret.ref(store!.id, "CERT"), key: c.secret.ref(store!.id, "KEY") }), (cert) => (cert.source.kind === "secrets" && cert.hostnames.length > 0 ? undefined : JSON.stringify(cert)));
  }
  const host = await step("host.create", () => c.host.create({ ...named("host"), hostname, to: { machine: id, port: 8080 }, certificate: issued?.id ?? { issuer: issuerName } }), (h) => (h.hostname === hostname ? undefined : h.hostname));
  if (host) {
    await step("host.ready", () => c.host.ready(host.id), (h) => (h.id === host.id ? undefined : h.id), 180);
    await step("host.get", () => c.host.get(host.id), (h) => (h.id === host.id ? undefined : h.id));
    await step("host.list", () => c.host.list({ labels: nightly }), (l) => (l.some((one) => one.id === host.id) ? undefined : "not listed"));
    await step("host.update", () => c.host.update(host.id, { ...named("host"), tags: ["nightly", "updated"] }), (h) => (h.tags?.includes("updated") ? undefined : JSON.stringify(h.tags)));
    await step("host.allow", () => c.host.allow(host.id, ["192.0.2.0/24"]), (h) => (h.from?.includes("192.0.2.0/24") ? undefined : JSON.stringify(h.from)));
    await step("host.proxyProtocol", () => c.host.proxyProtocol(host.id, true), (h) => (h.proxyProtocol === true ? undefined : `${h.proxyProtocol}`));
    await step("host.certify", () => c.host.certify(host.id, { issuer: issuerName }), (h) => (h.id === host.id ? undefined : h.id));
    await step("host.point", () => c.host.point(host.id, undefined), (h) => (h.to === undefined ? undefined : JSON.stringify(h.to)));
    await step("host.remove", () => c.host.remove(host.id));
  }
  if (issued) await step("certificate.remove", () => c.certificate.remove(issued.id));
  if (given) await step("certificate.remove (given)", () => c.certificate.remove(given!.id));
});

await efiWork;
await pinWork;

await section("removal", async () => {
  if (machine) {
    const id = machine.id;
    await step("machine.stop", () => c.machine.stop(id, { force: true, wait: true }), (a) => ("arrived" in a && a.arrived.phase === "stopped" ? undefined : JSON.stringify(a)), 120);
    await step("machine.remove", () => c.machine.remove(id, { disks: "boot" }), (r) => (r.removed === id ? undefined : r.removed), 120);
  }
  if (data) await step("disk.remove", () => c.disk.remove(data!.id), undefined, 120);
  if (network) await step("network.remove", () => c.network.remove(network!.id), undefined, 120);
  if (store) {
    await step("secret.removeStore", () => c.secret.removeStore(store!.id));
  }
});

// Last of all: to an API key it is refused (NeedsPerson); a session it would end, so nothing comes after it.
if (me?.with === "session") await step("access.signOut", () => c.access.signOut());
else await refused("access.signOut", () => c.access.signOut(), ["needs-person"]);
await step("close", () => c.close());
const done = [...called].sort();
writeFileSync(out, JSON.stringify({ sdk: "typescript", run, seconds: (Date.now() - began) / 1000, called: done, checks }, null, 2));
say(`done: ${checks.filter((one) => !one.ok).length} of ${checks.length} checks failed`);
process.exit(0);
