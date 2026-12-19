import { useEffect, useState } from "react";
import type { BlockName } from "@/api/types/machine";
import { needed, type DiskId, type NetDevice, type Point, type PointId } from "@/api/types/model";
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
import { PointMark } from "../marks";
import { close, go } from "../places";
import { called, shortened } from "../words";
import { pointActions, startsMachines } from "./actions";

type Frozen = { name: BlockName; disk: DiskId; mountAt?: string };

let asked: PointId | undefined;

export function describeOn(id: PointId): void {
  asked = id;
}

function taken(id: PointId): boolean {
  const it = asked === id;
  asked = undefined;
  return it;
}

const never = <T,>(): Promise<T> => new Promise<T>(() => {});

export function stillComing(point: Point): boolean {
  return !point.ready && point.failed === undefined;
}

export function PointSheet({ id }: { id: PointId }) {
  const point = useKept(() => api.point.get({ point: id }), about.point, [id]);
  const [describing, setDescribing] = useState<boolean>(() => taken(id));
  const [diskOrder, setDiskOrder] = useState<Order>({ by: "Block", going: "up" });
  const [netOrder, setNetOrder] = useState<Order>({ by: "Net", going: "up" });

  const shown: Point | undefined = point.state === "ready" ? point.value : undefined;
  const of = shown?.of;
  const owner = useKept(() => (of === undefined ? never<Awaited<ReturnType<typeof api.machine.get>>>() : api.machine.get({ machine: of })), about.machine, [of]);
  const networks = useKept(() => api.network.list({}), about.network, []);
  const waiting = shown !== undefined && stillComing(shown);
  useEffect(() => {
    if (waiting) settled(() => api.point.ready({ point: id }));
  }, [waiting, id]);

  if (point.state === "failed") {
    return (
      <Sheet title="Point" id={<CopyText value={id} />} close={close}>
        <Callout tone="problem" title="This point could not be loaded">
          <Problem of={point.failure} />
        </Callout>
      </Sheet>
    );
  }

  const machine: string | undefined =
    of === undefined
      ? undefined
      : owner.state === "ready"
        ? called(owner.value, of)
        : owner.state === "failed" && owner.failure.failure === "missing"
          ? `${shortened(of)} removed`
          : shortened(of);
  const disks: Frozen[] = shown
    ? shown.disks.map((one) => ({
        ...one,
        mountAt: shown.shape.devices.flatMap((device) => (device.kind === "block" && device.name === one.name ? [device.mountAt] : []))[0],
      }))
    : [];
  const nets: NetDevice[] = shown ? shown.shape.devices.flatMap((device) => (device.kind === "net" ? [device] : [])) : [];
  const network = (net: NetDevice): string => {
    const found = networks.state === "ready" ? networks.value.networks.find((one) => one.id === net.network) : undefined;
    return found ? called(found, found.id) : shortened(net.network);
  };

  return (
    <Sheet
      title={shown ? called(shown, id) : "Point"}
      id={<CopyText value={id} />}
      mark={shown && <PointMark point={shown} />}
      labels={shown && <Labels labels={shown.labels} tags={shown.tags} fit="all" />}
      actions={
        shown && (
          <>
            {startsMachines(shown) && (
              <Button emphasis="primary" does={() => go({ at: "machines", open: { new: { point: id } } })}>
                New machine from this point
              </Button>
            )}
            <ActionMenu actions={pointActions(shown, () => setDescribing(true))} />
          </>
        )
      }
      close={close}
    >
      <div className="flex flex-col gap-xl">
        <Behind since={point.behind} />
        {shown?.failed !== undefined && (
          <Callout tone="problem" title="This point could not be kept">
            <div className="flex flex-col gap-xs">
              <p>{shown.failed}</p>
              <p>It will never become ready. Remove it, and capture the machine again.</p>
            </div>
          </Callout>
        )}
        {waiting && (
          <Callout tone="note" title="On its worker only, for now">
            For now it can only be used on its own worker. Once it is in the pool, any worker can.
          </Callout>
        )}
        <div className="flex flex-col gap-xl">
          <Section title="Point">
            <Details<Point>
              of={shown}
              fields={{
                "Of machine": (one) => (
                  <Button emphasis="quiet" size="small" does={() => go({ at: "machines", open: one.of, tab: "points" })}>
                    {machine ?? one.of}
                  </Button>
                ),
                Kind: (one) => one.shape.kind,
                Architecture: (one) => needed(one),
                "Interrupt controller": (one) => one.needs?.interruptController,
                Processors: (one) => one.shape.cpus,
                Memory: (one) => <ByteCount of={one.shape.memory} />,
                "Can grow to": (one) =>
                  one.shape.most && (
                    <>
                      {`${one.shape.most.cpus} processors, `}
                      <ByteCount of={one.shape.most.memory} />
                    </>
                  ),
              }}
            />
          </Section>
          <Section
            title="Disks"
            says="The machine's disks at that moment, frozen. A machine made from the point gets a copy of each."
          >
            <DataTable<Frozen>
              rows={point.state === "ready" ? { ...point, value: disks } : point}
              noun={["disk", "disks"]}
              id={(row) => row.disk}
              columns={[
                { heading: "Block", shows: (row) => row.name, sorts: (row) => row.name, waits: "word", mono: true },
                { heading: "Disk", shows: (row) => <CopyText value={row.disk} shorten />, waits: "id", mono: true },
                { heading: "Mounted at", shows: (row) => row.mountAt, waits: "word", mono: true },
              ]}
              order={diskOrder}
              sort={setDiskOrder}
              open={(row) => go({ at: "disks", open: row.disk })}
              actions={(row) => [{ label: "Copy this disk", does: async () => go({ at: "disks", open: { new: { copy: row.disk } } }) }]}
              empty={{ title: "No disks", says: "This point holds no disk." }}
              again={point.again}
            />
          </Section>
          <Section
            title="Nets"
            says="The machine's nets at that moment. A machine made from the point gets one for each, with a new address."
          >
            <DataTable<NetDevice>
              rows={point.state === "ready" ? { ...point, value: nets } : point}
              noun={["net", "nets"]}
              id={(net) => net.name}
              columns={[
                { heading: "Net", shows: (net) => net.name, sorts: (net) => net.name, waits: "word", mono: true },
                { heading: "Network", shows: network, waits: "word" },
                { heading: "Address", shows: (net) => net.address && <CopyText value={net.address} />, waits: "id", mono: true },
              ]}
              order={netOrder}
              sort={setNetOrder}
              open={(net) => go({ at: "networks", open: net.network })}
              empty={{ title: "No nets", says: "The machine had no nets at that moment." }}
              again={point.again}
            />
          </Section>
        </div>
      </div>
      {shown && describing && (
        <Describe thing={shown} title={`Name, labels and tags of ${called(shown, id)}`} update={(as) => api.point.update({ point: id, ...as })} close={() => setDescribing(false)} />
      )}
    </Sheet>
  );
}
