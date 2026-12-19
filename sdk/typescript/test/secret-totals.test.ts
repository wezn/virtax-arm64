import { afterEach, expect, test } from "bun:test";
import { connect, failed, type Client } from "virtax";
import { control, type Control } from "../src/testing/control.js";

let cluster: Control | undefined;
let client: Client | undefined;

afterEach(async () => {
  await client?.close();
  await cluster?.close();
});

test("a secret says what refers to it and never its value, and a store lists its secrets", async () => {
  cluster = await control();
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  const store = await client.secret.createStore({ name: "api", secrets: { STRIPE_KEY: "sk_live_x", DATABASE_URL: "postgres://x" } });
  const network = await client.network.create({});
  const machine = await client.machine.create({
    cpus: 1,
    memory: 1024 ** 3,
    from: await client.image.oci("docker.io/library/alpine:3"),
    env: { PAYMENTS_KEY: client.secret.ref(store, "STRIPE_KEY") },
    devices: [client.machine.device.net({ network })],
  });

  const stripe = await client.secret.get(client.secret.ref(store, "STRIPE_KEY"));
  expect(stripe).toEqual({ store: store.id, name: "STRIPE_KEY", set: expect.any(Date), usedBy: [machine.id] });
  expect(JSON.stringify(stripe)).not.toContain("sk_live_x");

  const listed = await client.secret.list(store);
  expect(listed.map((one) => [one.name, one.usedBy.length])).toEqual([
    ["STRIPE_KEY", 1],
    ["DATABASE_URL", 0],
  ]);
  expect(cluster.server.calls.filter((call) => call.method === "Secret.List")).toHaveLength(1);

  const missing = await client.secret.get(client.secret.ref(store, "NOPE")).catch((error: unknown) => error);
  expect(failed(missing, "missing")).toBe(true);
});

test("the cluster's totals are one call", async () => {
  cluster = await control();
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  const before = cluster.server.calls.length;
  const totals = await client.cluster.totals();
  expect(totals).toEqual({
    workers: 2,
    machines: 0,
    cpus: 8,
    memory: 32 * 1024 ** 3,
    memoryUsed: 10 * 1024 ** 3,
    pool: 64 * 1024 ** 3,
    poolUsed: 16 * 1024 ** 3,
    byArchitecture: [{ architecture: "x86-64", workers: 2, machines: 0, cpus: 8, memory: 32 * 1024 ** 3, memoryUsed: 10 * 1024 ** 3 }],
  });
  expect(cluster.server.calls.slice(before).map((call) => call.method)).toEqual(["Cluster.Totals"]);
});
