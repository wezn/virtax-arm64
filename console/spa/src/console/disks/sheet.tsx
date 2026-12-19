import { useEffect, useState } from "react";
import type { Placed } from "@/api/types/cluster";
import { bootBlock, type Disk, type DiskId, type ImageSays, type Point } from "@/api/types/model";
import { Button } from "@/ui/button";
import { ByteCount } from "@/ui/byte-count";
import { Callout } from "@/ui/callout";
import { CopyText } from "@/ui/copy";
import { Details } from "@/ui/details";
import { Labels } from "@/ui/labels";
import { ActionMenu } from "@/ui/menu";
import { Problem } from "@/ui/problem";
import { Section } from "@/ui/section";
import { Sheet } from "@/ui/sheet";
import { DataTable, type Order } from "@/ui/table";
import { api } from "../console";
import { Behind, settled, useKept } from "../current";
import { about } from "../about";
import { Describe } from "../describe";
import { DiskMark, PhaseMark, PointMark } from "../marks";
import { close, go } from "../places";
import { called } from "../words";
import { diskActions, type DiskForm } from "./actions";
import { Grow } from "./grow";

let asked: { id: DiskId; form: DiskForm } | undefined;

export function openWith(id: DiskId, form: DiskForm): void {
  asked = { id, form };
}

function taken(id: DiskId): DiskForm | undefined {
  const form = asked?.id === id ? asked.form : undefined;
  asked = undefined;
  return form;
}

function blocksOn(machine: Placed, id: DiskId): string {
  return machine.shape.devices
    .flatMap((device) => (device.kind === "block" && device.disk === id ? [device.name === bootBlock ? `${device.name}, boots from it` : device.name] : []))
    .join("; ");
}

export function DiskSheet({ id }: { id: DiskId }) {
  const disk = useKept(() => api.disk.get({ disk: id }), about.disk, [id]);
  const [doing, setDoing] = useState<DiskForm | undefined>(() => taken(id));
  const machines = useKept(() => api.machine.list({ disk: id }), about.machine, [id]);
  const points = useKept(() => api.point.list({}), about.point, []);
  const holding: Point[] = points.state === "ready" ? points.value.points.filter((point) => point.disks.some((one) => one.disk === id)) : [];
  const [machineOrder, setMachineOrder] = useState<Order>({ by: "Name", going: "up" });
  const [pointOrder, setPointOrder] = useState<Order>({ by: "Name", going: "up" });

  const shown: Disk | undefined = disk.state === "ready" ? disk.value : undefined;
  const making = shown !== undefined && !shown.ready && shown.failed === undefined;
  useEffect(() => {
    if (making) settled(() => api.disk.ready({ disk: id }));
  }, [making, id]);

  if (disk.state === "failed") {
    return (
      <Sheet title="Disk" id={<CopyText value={id} />} close={close}>
        <Callout tone="problem" title="This disk could not be loaded">
          <Problem of={disk.failure} />
        </Callout>
      </Sheet>
    );
  }

  return (
    <Sheet
      title={shown ? called(shown, id) : "Disk"}
      id={<CopyText value={id} />}
      mark={shown && <DiskMark disk={shown} />}
      labels={shown && <Labels labels={shown.labels} tags={shown.tags} fit="all" />}
      actions={
        shown && (
          <>
            <Button
              does={() => go({ at: "machines", open: { new: { disk: id } } })}
              off={!shown.ready ? "The disk is not ready yet" : shown.frozen ? "A frozen disk can only be copied. Make a machine from a copy of it instead" : false}
            >
              New machine
            </Button>
            <ActionMenu actions={diskActions(shown, setDoing)} />
          </>
        )
      }
      close={close}
    >
      <div className="flex flex-col gap-xl">
        <Behind since={disk.behind} />
        {shown?.failed !== undefined && (
          <Callout tone="problem" title="This disk could not be made">
            <p>{shown.failed}</p>
            <p>It will never become ready. Remove it, and make it again once its source can be read.</p>
          </Callout>
        )}
        {making && (
          <Callout tone="note" title="Being made">
            The disk is being filled from its source and can be used once it is ready. This sheet updates automatically.
          </Callout>
        )}
        <div className="flex flex-col gap-xl">
          <Section title="Disk">
            <Details<Disk>
              of={shown}
              fields={{
                Size: (one) => <ByteCount of={one.size} />,
                State: (one) => <DiskMark disk={one} />,
                Frozen: (one) => (one.frozen ? "Yes: it never changes. It can be copied, but no machine can use it" : "No"),
                "Made from image": (one) => one.says && <CopyText value={one.says.image} />,
                Architecture: (one) => one.architecture ?? "Not said: nothing tells what it holds",
              }}
            />
          </Section>
          {shown?.says && (
            <Section title="What its image says to run" says="A machine that boots from this disk runs this, unless it is told to run something else.">
              <Details<ImageSays>
                of={shown.says}
                fields={{
                  Command: (says) => says.command.join(" "),
                  Arguments: (says) => says.args.join(" "),
                  Variables: (says) => Object.entries(says.env).map(([name, value]) => <div key={name}>{`${name}=${value}`}</div>),
                  "Working directory": (says) => says.workdir,
                  User: (says) => says.user,
                }}
              />
            </Section>
          )}
          <Section
            title="Machines that have it"
            actions={
              <Button emphasis="quiet" size="small" does={() => go({ at: "machines", disk: id })}>
                Show in Machines
              </Button>
            }
          >
            <DataTable<Placed>
              rows={machines.state === "ready" ? { ...machines, value: machines.value.machines } : machines}
              noun={["machine", "machines"]}
              id={(machine) => machine.id}
              columns={[
                { heading: "Name", shows: (machine) => called(machine, machine.id), sorts: (machine) => called(machine, machine.id), waits: "word" },
                { heading: "Phase", shows: (machine) => <PhaseMark machine={machine} />, waits: "mark" },
                { heading: "As block", shows: (machine) => blocksOn(machine, id), waits: "word", mono: true },
              ]}
              order={machineOrder}
              sort={setMachineOrder}
              open={(machine) => go({ at: "machines", open: machine.id, tab: "devices" })}
              empty={{ title: "No machine has this disk", says: "Give it to a machine as its boot disk or an extra block, or remove it." }}
              again={machines.again}
            />
          </Section>
          <Section title="Points that hold it" says="A point holds its own frozen disks. While a point holds this disk, it cannot be removed.">
            <DataTable<Point>
              rows={points.state === "ready" ? { ...points, value: holding } : points}
              noun={["point", "points"]}
              id={(point) => point.id}
              columns={[
                { heading: "Name", shows: (point) => called(point, point.id), sorts: (point) => called(point, point.id), waits: "word" },
                { heading: "State", shows: (point) => <PointMark point={point} />, waits: "mark" },
                { heading: "As block", shows: (point) => point.disks.filter((one) => one.disk === id).map((one) => one.name).join("; "), waits: "word", mono: true },
              ]}
              order={pointOrder}
              sort={setPointOrder}
              open={(point) => go({ at: "points", open: point.id })}
              empty={{ title: "No point holds this disk", says: "When a point of a machine is captured, it holds a frozen disk for each of the machine's blocks." }}
              again={points.again}
            />
          </Section>
        </div>
      </div>
      {shown && doing === "grow" && <Grow disk={shown} close={() => setDoing(undefined)} />}
      {shown && doing === "describe" && (
        <Describe thing={shown} title={`Name, labels and tags of ${called(shown, id)}`} update={(as) => api.disk.update({ disk: id, ...as })} close={() => setDoing(undefined)} />
      )}
    </Sheet>
  );
}
