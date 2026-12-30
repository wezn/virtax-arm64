import { expect, test } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

// The SDK carries in its code how the control API's messages are written and read (rules/sdk.ts, carried): a program
// bundled into one file makes its calls with no file of the package beside it, opens no file to do so, and runs where
// no code may be made from text.

const src = join(import.meta.dir, "..", "src");

/** Records every file the program's code opens or reads, from before the SDK is imported. */
const hook = `
import fs from "node:fs";
import { syncBuiltinESMExports } from "node:module";
const opened = [];
// Node reading the program itself, to load it, is not the program opening a file.
const record = (name, path) => { if (!String(path).endsWith("/program.mjs")) opened.push(name + " " + String(path)); };
for (const name of ["openSync", "open", "readFileSync", "readFile", "readdirSync", "readdir", "statSync", "existsSync", "createReadStream"]) {
  const real = fs[name];
  fs[name] = function (path, ...rest) { record(name, path); return real.call(this, path, ...rest); };
}
for (const name of ["open", "readFile", "readdir", "stat"]) {
  const real = fs.promises[name];
  fs.promises[name] = function (path, ...rest) { record("promises." + name, path); return real.call(this, path, ...rest); };
}
syncBuiltinESMExports();
globalThis.opened = opened;
`;

const program = [
  `import { connect, VirtaxError } from ${JSON.stringify(join(src, "index.ts"))};`,
  `import { control } from ${JSON.stringify(join(src, "testing", "control.ts"))};`,
  "const cluster = await control();",
  'const client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });',
  'const made = await client.network.create({ name: "office", labels: { "é": "漢" } });',
  "const listed = await client.network.list();",
  "const got = await client.network.get(made.id);",
  "const missing = await client.network.get(\"net_none\").then(() => undefined, (error) => (error instanceof VirtaxError ? error.failure : String(error)));",
  "const license = await client.license.get();",
  "await client.close();",
  "await cluster.close();",
  "console.log(JSON.stringify({ made: made.name, listed: listed.length, labels: got.labels, missing, license, opened: globalThis.opened ?? null }));",
  "process.exit(0);",
].join("\n");

const expected = {
  made: "office",
  listed: 1,
  labels: { é: "漢" },
  missing: { class: "missing", code: "no-such-network", network: "net_none", message: "no such network" },
  license: { state: "none" },
};

test("a program bundled with the SDK makes its calls with no file of the package beside it, opens no file, and makes no code from text (node --disallow-code-generation-from-strings), on Node and on Bun", () => {
  const away = mkdtempSync(join(tmpdir(), "virtax-carried-"));
  const entry = join(away, "entry.ts");
  writeFileSync(entry, program);
  writeFileSync(join(away, "hook.mjs"), hook);
  try {
    const built = Bun.spawnSync(["bun", "build", entry, "--target=node", "--outfile", join(away, "program.mjs")], { stderr: "pipe" });
    expect([built.exitCode, built.stderr.toString()]).toEqual([0, ""]);
    rmSync(entry);
    const node = Bun.spawnSync(["node", "--disallow-code-generation-from-strings", "--import", "./hook.mjs", "program.mjs"], { cwd: away, stdout: "pipe", stderr: "pipe", timeout: 30_000 });
    expect([node.exitCode, node.stderr.toString()]).toEqual([0, ""]);
    expect(JSON.parse(node.stdout.toString())).toEqual({ ...expected, opened: [] });
    const bun = Bun.spawnSync(["bun", "program.mjs"], { cwd: away, stdout: "pipe", stderr: "pipe", timeout: 30_000 });
    expect([bun.exitCode, bun.stderr.toString()]).toEqual([0, ""]);
    expect(JSON.parse(bun.stdout.toString())).toEqual({ ...expected, opened: null });
  } finally {
    rmSync(away, { recursive: true, force: true });
  }
}, 60_000);
