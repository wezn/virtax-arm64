import { useEffect, useState } from "react";
import type { Architecture } from "@/api/types/machine";
import type { Disk, DiskId, InterruptController, Point, PointId } from "@/api/types/model";
import { SelectField } from "@/ui/select-field";
import { TextField } from "@/ui/text-field";
import { api } from "../console";
import { useKept } from "../current";
import { about } from "../about";
import { CredentialField } from "../credential-field";
import { NewDisk } from "../disks/new";
import { called } from "../words";
import { linedUpFor, startOf, useFreeDisks, type Boot, type Draft, type Starting } from "./draft";

export function StartFrom({ draft, set }: { draft: Draft; set: (next: Draft) => void }) {
  const listed = useKept(() => api.point.list({}), about.point, []);
  const points: Point[] = listed.state === "ready" ? listed.value.points : [];
  const disks = useFreeDisks();
  const [makingDisk, setMakingDisk] = useState(false);
  const point = points.find((one) => one.id === draft.point);
  const start = startOf(draft);
  const boot = draft.boot;
  const totals = useKept(() => api.cluster.totals({}), about.node, []);
  const bootDisk = boot.by === "disk" ? disks.find((one) => one.id === boot.disk) : undefined;
  const mayBeArm64 =
    totals.state === "ready" &&
    (totals.value.byArchitecture ?? []).some((one) => one.architecture === "arm64" && one.workers > 0) &&
    draft.architecture !== "x86-64" &&
    bootDisk?.architecture !== "x86-64";
  useEffect(() => {
    if (totals.state === "ready" && !mayBeArm64 && draft.interruptController !== undefined) set({ ...draft, interruptController: undefined });
  }, [totals.state, mayBeArm64, draft, set]);
  const by = (next: Boot) => set({ ...draft, boot: next });
  const chooseDisk = (disk: DiskId | undefined, known: Disk[] = disks) => {
    const found = known.find((one) => one.id === disk);
    set({ ...draft, boot: { by: "disk", disk }, origin: found && !found.says ? "efi" : "oci" });
  };

  return (
    <div className="flex flex-col gap-l">
      <SelectField<Starting>
        label="Start from"
        shape="segments"
        options={[
          { value: "image", label: "Image" },
          { value: "disk", label: "Disk" },
          { value: "point", label: "Point" },
          { value: "efi", label: "EFI image" },
        ]}
        chosen={start}
        choose={(next) =>
          next &&
          next !== start &&
          set(
            next === "image"
              ? { ...draft, origin: "oci", boot: { by: "image", image: "" } }
              : next === "efi"
                ? { ...draft, origin: "efi", boot: { by: "url", url: "" } }
                : next === "disk"
                  ? { ...draft, origin: draft.origin === "efi" ? "efi" : "oci", boot: { by: "disk" } }
                  : { ...draft, origin: "point", boot: { by: "copy" } },
          )
        }
      />
      {boot.by === "image" && (
        <div className="flex flex-col gap-s">
          <TextField label="Image" holds={boot.image} set={(image) => by({ ...boot, image })} example="nginx:1.27" hint="A container image. The machine runs its command." mono />
          <CredentialField image={boot.image} shown={boot.signIn ?? false} show={(signIn) => by({ ...boot, signIn })} chosen={boot.credential} choose={(credential) => by({ ...boot, credential })} />
        </div>
      )}
      {(boot.by === "image" || draft.origin === "efi") && (
        <SelectField<Architecture>
          label="Architecture"
          shape="segments"
          none="The cluster's choice"
          options={[
            { value: "x86-64", label: "x86-64" },
            { value: "arm64", label: "arm64" },
          ]}
          chosen={draft.architecture}
          choose={(architecture) => set({ ...draft, architecture })}
          hint={boot.by === "image" ? "Which of the image's variants to use." : "The architecture of the system on the disk."}
        />
      )}
      {draft.origin === "oci" && mayBeArm64 && (
        <SelectField<InterruptController>
          label="Interrupt controller"
          shape="segments"
          none="The cluster's choice"
          options={[
            { value: "gic-v3", label: "gic-v3" },
            { value: "gic-v2", label: "gic-v2" },
          ]}
          chosen={draft.interruptController}
          choose={(interruptController) => set({ ...draft, interruptController })}
          hint="For a machine of arm64, for its life. A gic-v2 has at most 8 processors."
        />
      )}
      {boot.by === "url" && (
        <TextField
          label="Address of a raw disk image"
          holds={boot.url}
          set={(url) => by({ by: "url", url })}
          example="https://example.com/images/debian-13.raw"
          hint="The machine boots the system on it through firmware, like a physical computer."
          mono
        />
      )}
      {boot.by === "disk" && (
        <div className="flex flex-col gap-l">
          <SelectField<DiskId>
            label="Disk"
            shape="menu"
            options={disks.map((disk) => ({ value: disk.id, label: called(disk, disk.id), says: disk.says ? `From the image ${disk.says.image}` : undefined }))}
            chosen={boot.disk}
            choose={(disk) => chooseDisk(disk)}
            make={{ label: "New disk", does: () => setMakingDisk(true) }}
            hint="Ready disks that no machine uses. The disk outlives the machine."
          />
          {boot.disk !== undefined && (
            <SelectField<"oci" | "efi">
              label="It boots"
              shape="segments"
              options={[
                { value: "oci", label: "A command from its files" },
                { value: "efi", label: "Its own system" },
              ]}
              chosen={draft.origin === "efi" ? "efi" : "oci"}
              choose={(origin) => origin && set({ ...draft, origin })}
            />
          )}
          {makingDisk && (
            <NewDisk
              made={(disk) => {
                setMakingDisk(false);
                chooseDisk(disk.id, [...disks, disk]);
              }}
              close={() => setMakingDisk(false)}
            />
          )}
        </div>
      )}
      {start === "point" && (
        <SelectField<PointId>
          label="Point"
          shape="menu"
          options={points.map((one) => ({ value: one.id, label: called(one, one.id), says: `Of the machine ${one.of}, ${one.shape.kind}` }))}
          chosen={draft.point}
          choose={(next) => {
            const chosen = points.find((one) => one.id === next);
            set({ ...draft, point: next, linedUp: chosen ? linedUpFor(chosen) : [] });
          }}
          hint={point ? `It carries on where that machine was: ${point.shape.kind}, ${point.shape.cpus} processors, the point's memory.` : "The machine carries on where another was when the point was captured."}
        />
      )}
    </div>
  );
}
