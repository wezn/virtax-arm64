import { afterEach, expect, test } from "bun:test";
import { createServer, connect as dial, type Server, type Socket } from "node:net";
import { connect, type Client } from "virtax";
import { fake, type Fake } from "../src/testing/fake.js";
import { dialWith } from "../src/internal/wire.js";

const open: { close(): Promise<void> | void }[] = [];

afterEach(async () => {
  for (const one of open.splice(0).reverse()) await one.close();
  dialWith(undefined);
});

/** A node in front of `to` that can go silent: its connections stay open, and nothing more is read or written. */
function silenced(address: string, port: number, to: number): Promise<{ server: Server; silent: () => void }> {
  const sockets: Socket[] = [];
  let quiet = false;
  const server = createServer((caller) => {
    const node = dial(to, "127.0.0.1");
    sockets.push(caller, node);
    caller.on("data", (bytes) => quiet || node.write(bytes));
    node.on("data", (bytes) => quiet || caller.write(bytes));
    caller.on("error", () => {});
    node.on("error", () => {});
  });
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, address, () => {
      open.push({ close: () => new Promise<void>((done) => { for (const socket of sockets) socket.destroy(); server.close(() => done()); }) });
      resolve({
        server,
        silent: () => {
          quiet = true;
          for (const socket of sockets) socket.pause();
        },
      });
    });
  });
}

const answering = (name: string) => ({
  "Cluster.Nodes": () => ({ controls: [{ name, at: "127.0.0.1" }], members: [] }),
});

test("a control node gone silent is called no more, and another node answers", async () => {
  const one: Fake = await fake(answering("one"), { address: "127.0.0.1", dial: false });
  const two: Fake = await fake(answering("two"), { address: "127.0.0.1", dial: false });
  open.push(one, two);
  const first = await silenced("127.0.0.11", 0, one.port);
  const port = (first.server.address() as { port: number }).port;
  await silenced("127.0.0.12", port, two.port);
  dialWith({ resolve: async () => ["127.0.0.11", "127.0.0.12"], port });
  const client: Client = await connect({ endpoint: "api.virtax.example" });
  open.push({ close: () => client.close() });
  expect((await client.node.list())[0]?.name).toBe("one");

  first.silent();
  const started = Date.now();
  for (;;) {
    expect(Date.now() - started).toBeLessThan(10_000);
    const asked = await Promise.race([
      client.node.list().then((answer) => answer[0]?.name, () => "refused"),
      new Promise<string>((resolve) => setTimeout(() => resolve("held"), 10_000)),
    ]);
    expect(asked).not.toBe("held");
    if (asked === "two") break;
  }
  for (let n = 0; n < 6; n += 1) {
    const asked = await Promise.race([client.node.list().then((answer) => answer[0]?.name), new Promise<string>((resolve) => setTimeout(() => resolve("held"), 3_000))]);
    expect(asked).toBe("two");
  }
}, 30_000);
