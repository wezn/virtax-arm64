import type { Placed } from "@/api/types/cluster";
import { needed, bootBlock, type BlockDevice, type Disk } from "@/api/types/model";
import { Button } from "@/ui/button";
import { ByteCount } from "@/ui/byte-count";
import { Callout } from "@/ui/callout";
import { CopyText } from "@/ui/copy";
import { Details } from "@/ui/details";
import { Moment } from "@/ui/moment";
import { Section } from "@/ui/section";
import { api } from "../console";
import { useKept } from "../current";
import { about } from "../about";
import { PhaseMark } from "../marks";
import { go } from "../places";
import { called } from "../words";
import { doing } from "./actions";

export function Overview({ machine }: { machine: Placed }) {
  const boot = machine.shape.devices.find((device): device is BlockDevice => device.kind === "block" && device.name === bootBlock);
  const disk = useKept(async () => (boot ? api.disk.get({ disk: boot.disk }) : undefined), about.disk, [boot?.disk]);
  const efi = machine.shape.kind === "efi";
  const running = machine.phase === "running";
  return (
    <div className="flex flex-col">
      {efi && (
        <div className="mb-xl">
        <Callout tone="note" title="An efi machine">
          It boots its own system through firmware. It is reached only through its serial console and its nets.
        </Callout>
        </div>
      )}
      <Section title="Machine">
        <Details<Placed>
          of={machine}
          fields={{
            Id: (it) => <CopyText value={it.id} />,
            Phase: (it) => <PhaseMark machine={it} />,
            Kind: (it) => it.shape.kind,
            Architecture: (it) => `${needed(it)}: it runs only on workers of it`,
            "Interrupt controller": (it) => it.needs?.interruptController && `${it.needs.interruptController}: it runs only on workers that give it`,
            Made: (it) => <Moment at={new Date(it.made)} form="date" />,
            "Waiting for": (it) => it.waiting,
            "Called off": (it) =>
              it.calledOff && (
                <span className="inline-flex flex-wrap items-baseline gap-x-xs">
                  <span>{`Its ${it.calledOff.doing} was called off`}</span>
                  <Moment at={new Date(it.calledOff.at)} form="ago" />
                  <span>{it.calledOff.why}</span>
                </span>
              ),
            Worker: (it) => (it.on ? <CopyText value={it.on} /> : "None"),
            "Last ended": (it) => it.ended && ("code" in it.ended ? `Its command exited with code ${it.ended.code}` : `Its command was ended by signal ${it.ended.signal}`),
          }}
        />
      </Section>
      <Section
        title="Size"
        actions={
          <>
            <Button size="small" does={() => doing(machine.id, "resize", "overview")} off={!running && "Only a running machine can be resized"}>
              Resize
            </Button>
            <Button size="small" does={() => doing(machine.id, "move", "overview")} off={!running && "Only a running machine can be moved"}>
              Move
            </Button>
          </>
        }
      >
        <Details<Placed>
          of={machine}
          fields={{
            Processors: (it) => (it.shape.most ? `${it.shape.cpus} of at most ${it.shape.most.cpus}` : `${it.shape.cpus}`),
            Memory: (it) => (
              <span className="inline-flex items-baseline gap-xs">
                <ByteCount of={it.shape.memory} />
                {it.shape.most && (
                  <>
                    <span>of at most</span>
                    <ByteCount of={it.shape.most.memory} />
                  </>
                )}
              </span>
            ),
          }}
        />
      </Section>
      <Section title="Boot disk">
        <Details<Disk>
          of={disk.state === "ready" ? disk.value : undefined}
          fields={{
            Disk: (it) => (
              <span className="-ml-m inline-flex">
                <Button emphasis="quiet" size="small" does={() => go({ at: "disks", open: it.id })}>
                  {called(it, it.id)}
                </Button>
              </span>
            ),
            Size: (it) => <ByteCount of={it.size} />,
            Image: (it) => it.says && <CopyText value={it.says.image} />,
          }}
        />
      </Section>
    </div>
  );
}
