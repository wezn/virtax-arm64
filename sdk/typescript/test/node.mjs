import assert from "node:assert/strict";
import * as grpc from "@grpc/grpc-js";
import protobuf from "protobufjs";
import { connect, failed } from "../dist/index.js";
import { dialWith, protos } from "../dist/internal/wire.js";

const { definition } = protos();
const server = new grpc.Server();
server.addService(definition["virtax.control.network.Network"], {
  Get(call, callback) {
    assert.equal(call.metadata.get("authorization")[0], "Bearer key-1");
    callback(null, { id: call.request.network, name: "office", labels: {}, tags: [], made: { seconds: 1_798_761_600, nanos: 0 } });
  },
  Remove(_call, callback) {
    const metadata = new grpc.Metadata();
    const { root } = protos();
    const detail = root.lookupType("virtax.machine.NetworkInUse");
    const status = protobuf.Root.fromJSON({
      nested: {
        Status: { fields: { code: { type: "int32", id: 1 }, message: { type: "string", id: 2 }, details: { rule: "repeated", type: "Any", id: 3 } } },
        Any: { fields: { type_url: { type: "string", id: 1 }, value: { type: "bytes", id: 2 } } },
      },
    }).lookupType("Status");
    const value = detail.encode(detail.fromObject({ network: "net_n1" })).finish();
    const bytes = status.encode(status.fromObject({ code: 9, message: "machines still have nets on the network", details: [{ type_url: "type.googleapis.com/virtax.machine.NetworkInUse", value }] })).finish();
    metadata.set("grpc-status-details-bin", Buffer.from(bytes));
    callback({ code: grpc.status.FAILED_PRECONDITION, details: "machines still have nets on the network", metadata });
  },
});
// An Exec that ends the call the moment the command is over, as control does, whatever the caller still sends:
// what the caller says after it is let fall, and what the command wrote is read whole (as in said-after-the-end.test.ts).
const sent = new Uint8Array(1 << 20).map((_, at) => at % 251);
server.addService(definition["virtax.control.inside.Inside"], {
  Exec(call) {
    call.once("data", (request) => {
      const big = request.start.exec.command[0] === "big";
      const output = big ? sent : new TextEncoder().encode("over\n");
      for (let at = 0; at < output.length; at += 1 << 16) call.write({ output: output.subarray(at, at + (1 << 16)) });
      call.write({ exited: { code: 0 } });
      call.end();
    });
  },
});
const port = await new Promise((resolve, reject) =>
  server.bindAsync("127.0.0.1:0", grpc.ServerCredentials.createInsecure(), (error, bound) => (error ? reject(error) : resolve(bound))),
);
dialWith({ resolve: async () => ["127.0.0.1"], port });

const client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
assert.deepEqual(await client.network.get("net_n1"), { id: "net_n1", name: "office", made: new Date(1_798_761_600_000) });
const error = await client.network.remove("net_n1").catch((caught) => caught);
assert.ok(failed(error, "conflict"));
assert.deepEqual(error.failure, { class: "conflict", code: "network-in-use", network: "net_n1", message: "machines still have nets on the network" });
const whole = async (output) => {
  const parts = [];
  for await (const part of output) parts.push(part);
  return Buffer.concat(parts);
};
for (const said of ["write", "signal", "resize", "end"]) {
  const process = await client.machine.spawn("mch_m1", ["uname"]);
  await new Promise((resolve) => setTimeout(resolve, 200));
  if (said === "write") await process.write("more");
  if (said === "signal") await process.signal("TERM");
  if (said === "resize") await process.resize({ columns: 80, rows: 24 });
  await process.end();
  await process.end();
  assert.deepEqual(await process.exit, { code: 0 }, said);
  assert.equal((await whole(process.output)).toString(), "over\n", said);
}
for (let tries = 0; tries < 10; tries += 1) {
  const process = await client.machine.spawn("mch_m1", ["big"]);
  const typing = (async () => {
    for (let one = 0; one < 200; one += 1) await process.write("y\n");
    await process.end();
  })();
  const got = await whole(process.output);
  await typing;
  assert.deepEqual(await process.exit, { code: 0 });
  assert.ok(Buffer.from(got).equals(Buffer.from(sent)), `${got.length} of ${sent.length} bytes`);
}
await client.close();
server.forceShutdown();
console.log("node: ok");
