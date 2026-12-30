import { expect, test } from "bun:test";
import type { Client, Disk, OciResume } from "virtax";

function made(client: Client, from: OciResume) {
  // @ts-expect-error a machine from a point takes no size
  void client.machine.create({ from, cpus: 2 });
  // @ts-expect-error a machine from a point takes no variables
  void client.machine.create({ from, env: { PASSWORD: "x" } });
  // @ts-expect-error a machine from a point takes no services
  void client.machine.create({ from, services: [{ service: "metrics" }] });
  return client.machine.create({ from, name: "branch" });
}

test("a machine from a point is refused a size, variables and services by the types", () => {
  expect(typeof made).toBe("function");
});

/** A disk says only what the API says of it: no field is typed that nothing ever sets (public 3067). */
function read(disk: Disk) {
  // @ts-expect-error a disk does not say what it was made from
  void disk.from;
  // @ts-expect-error a disk does not say how much of it is its own
  void disk.own;
  return disk.size;
}

test("a disk is typed with what the API says of it, and nothing more", () => {
  expect(typeof read).toBe("function");
});
