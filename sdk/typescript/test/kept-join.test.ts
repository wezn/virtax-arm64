import { afterEach, expect, test } from "bun:test";
import * as grpc from "@grpc/grpc-js";
import { connect, VirtaxError, type Client } from "virtax";
import { control, type Control } from "../src/testing/control.js";
import { Failed } from "../src/testing/fake.js";

let cluster: Control | undefined;
let client: Client | undefined;

afterEach(async () => {
  await client?.close();
  await cluster?.close();
  cluster = undefined;
  client = undefined;
});

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/** Control as it is: an exec's answer opens only once init has started the command and kept it under its name, some time after the start was sent; a join takes it from its first caller, who is told taken; a join of a name not kept is refused. */
async function kepts(): Promise<void> {
  const kept = new Map<string, grpc.ServerDuplexStream<any, any>>();
  const lines = (call: grpc.ServerDuplexStream<any, any>) =>
    call.on("data", (request: any) => {
      const bytes = request["typed"]?.["bytes"];
      if (bytes) for (const line of decoder.decode(bytes).split("\n").filter(Boolean)) call.write({ output: encoder.encode(`kept:${line}\n`) });
    });
  cluster = await control({
    handlers: {
      "Inside.Exec": (call: grpc.ServerDuplexStream<any, any>) =>
        new Promise<void>((resolve) => {
          call.once("data", (request: any) => {
            setTimeout(() => {
              kept.set(request["start"]["exec"]["as"], call);
              call.sendMetadata(new grpc.Metadata());
              lines(call);
            }, 100);
          });
          call.on("cancelled", () => resolve());
          call.on("finish", () => resolve());
        }),
      "Inside.Join": (call: grpc.ServerDuplexStream<any, any>) =>
        new Promise<void>((resolve, reject) => {
          call.once("data", (request: any) => {
            const had = kept.get(request["start"]["exec"]);
            if (!had) return reject(new Failed("missing", "no command of that name is kept in the machine", { exec: request["start"]["exec"] }, "virtax.init.NoSuchExec"));
            had.write({ taken: {} });
            had.end();
            kept.set(request["start"]["exec"], call);
            call.sendMetadata(new grpc.Metadata());
            lines(call);
          });
          call.on("cancelled", () => resolve());
          call.on("finish", () => resolve());
        }),
    },
  });
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
}

function within<T>(promise: Promise<T>, ms: number): Promise<T> {
  return Promise.race([promise, new Promise<T>((_, reject) => setTimeout(() => reject(new Error(`no answer within ${ms} ms`)), ms))]);
}

test("a kept spawn returns once the command is kept, so a join right after it takes the command: the first caller is told taken and the joined one answers", async () => {
  await kepts();
  const kept = await client!.machine.spawn("mch_m1", ["sh", "-c", "while read line; do echo kept:$line; done"], { keep: true, as: "nightly-kept" });
  const joined = await client!.machine.join("mch_m1", "nightly-kept");
  expect(await within(kept.exit, 3_000)).toEqual({ taken: true });
  await joined.write("again\n");
  const said: string[] = [];
  for await (const chunk of joined.output) {
    said.push(decoder.decode(chunk));
    if (said.join("").includes("kept:again")) break;
  }
  expect(said.join("")).toContain("kept:again");
  await joined.close();
});

test("a join of a name nothing keeps is refused by the join itself", async () => {
  await kepts();
  const refused = await client!.machine.join("mch_m1", "gone").catch((error: unknown) => error);
  expect(refused).toBeInstanceOf(VirtaxError);
  expect((refused as VirtaxError).message).toContain("no command of that name is kept");
});

test("joinAgain goes on after what the caller had and writes again, once, what the command had not read", async () => {
  let exec: grpc.ServerDuplexStream<any, any> | undefined;
  let askedHad: number | undefined;
  const typedToJoin: string[] = [];
  cluster = await control({
    handlers: {
      "Inside.Exec": (call: grpc.ServerDuplexStream<any, any>) =>
        new Promise<void>((resolve) => {
          exec = call;
          let lines = 0;
          call.once("data", () => {
            call.sendMetadata(new grpc.Metadata());
            // The command reads the first line and no more before its call breaks.
            call.on("data", (request: any) => {
              const bytes = request["typed"]?.["bytes"];
              if (bytes && lines++ === 0) call.write({ output: encoder.encode(`kept:${decoder.decode(bytes).trim()}\n`) });
            });
          });
          call.on("cancelled", () => resolve());
          call.on("finish", () => resolve());
        }),
      "Inside.Join": (call: grpc.ServerDuplexStream<any, any>) =>
        new Promise<void>((resolve) => {
          call.once("data", (request: any) => {
            askedHad = Number(request["start"]["had"]);
            exec?.write({ taken: {} });
            exec?.end();
            call.sendMetadata(new grpc.Metadata());
            call.write({ joined: { read: "one\n".length } });
            call.write({ missed: 3 });
            call.on("data", (more: any) => {
              const bytes = more["typed"]?.["bytes"];
              if (!bytes) return;
              typedToJoin.push(decoder.decode(bytes));
              call.write({ output: encoder.encode(`kept:${decoder.decode(bytes).trim()}\n`) });
            });
          });
          call.on("cancelled", () => resolve());
          call.on("finish", () => resolve());
        }),
    },
  });
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  const first = await client.machine.spawn("mch_m1", ["sh"], { keep: true, as: "again" });
  await first.write("one\n");
  for await (const chunk of first.output) if (decoder.decode(chunk).includes("kept:one")) break;
  await first.write("two\n");
  const had = first.had();
  expect(had).toBe("kept:one\n".length);
  const joined = await within(first.joinAgain(), 3_000);
  expect(askedHad).toBe(had);
  const said: string[] = [];
  for await (const chunk of joined.output) {
    said.push(decoder.decode(chunk));
    if (said.join("").includes("kept:two")) break;
  }
  expect(typedToJoin.join("")).toBe("two\n");
  expect(joined.had()).toBe(had + 3 + "kept:two\n".length);
  expect(joined.missed()).toBe(3);
  await joined.close();
});

/** The exec takes nothing of what is typed, as if the end were lost with the call; the join says READ and records what is typed to it. */
async function joinedAfterAnEnd(read: number): Promise<{ typed: string[] }> {
  let exec: grpc.ServerDuplexStream<any, any> | undefined;
  const typed: string[] = [];
  cluster = await control({
    handlers: {
      "Inside.Exec": (call: grpc.ServerDuplexStream<any, any>) =>
        new Promise<void>((resolve) => {
          exec = call;
          call.once("data", () => call.sendMetadata(new grpc.Metadata()));
          call.on("cancelled", () => resolve());
          call.on("finish", () => resolve());
        }),
      "Inside.Join": (call: grpc.ServerDuplexStream<any, any>) =>
        new Promise<void>((resolve) => {
          call.once("data", () => {
            exec?.write({ taken: {} });
            exec?.end();
            call.sendMetadata(new grpc.Metadata());
            call.write({ joined: { read } });
            call.on("data", (more: any) => {
              if (more["typed"]?.["bytes"]) typed.push(decoder.decode(more["typed"]["bytes"]));
              if (more["typed"]?.["end"]) typed.push("<end>");
            });
          });
          call.on("cancelled", () => resolve());
          call.on("finish", () => resolve());
        }),
    },
  });
  return { typed };
}

test("joinAgain writes the end of the command's input again when it was written: on its own input always", async () => {
  const { typed } = await joinedAfterAnEnd(8);
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  const first = await client.machine.spawn("mch_m1", ["wc", "-c"], { keep: true, as: "count" });
  await first.write("12345678");
  await first.end();
  const joined = await within(first.joinAgain(), 3_000);
  await Bun.sleep(200);
  expect(typed).toEqual(["<end>"]);
  await joined.close();
});

test("on a terminal, joinAgain writes the end again only when the command had not read all that was written", async () => {
  const unread = await joinedAfterAnEnd(1);
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  let first = await client.machine.spawn("mch_m1", ["sh"], { keep: true, as: "shell", terminal: { columns: 80, rows: 24 } });
  await first.write("ls\n");
  await first.end();
  let joined = await within(first.joinAgain(), 3_000);
  await Bun.sleep(200);
  expect(unread.typed).toEqual(["s\n", "<end>"]);
  await joined.close();
  await client.close();
  await cluster?.close();

  const all = await joinedAfterAnEnd(3);
  client = await connect({ endpoint: "api.virtax.example", apiKey: "key-1" });
  first = await client.machine.spawn("mch_m1", ["sh"], { keep: true, as: "shell", terminal: { columns: 80, rows: 24 } });
  await first.write("ls\n");
  await first.end();
  joined = await within(first.joinAgain(), 3_000);
  await Bun.sleep(200);
  expect(all.typed).toEqual([]);
  await joined.close();
});
