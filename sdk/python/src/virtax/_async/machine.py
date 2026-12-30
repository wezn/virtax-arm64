"""The machines of the cluster: client.machine."""

from __future__ import annotations

import builtins
import dataclasses
from collections.abc import Mapping, Sequence
from datetime import timedelta
from typing import Literal, cast, overload

from virtax import _given
from virtax._common import GiB, describe, matching, ref
from virtax._convert import decode, given
from virtax._failures import raised
from virtax._ids import DiskId, MachineId, NetworkId, NodeName, ServiceName
from virtax._proto.virtax.cluster import cluster_pb2
from virtax._proto.virtax.control import disk_pb2, machine_pb2, point_pb2
from virtax._proto.virtax.machine import model_pb2
from virtax._types.arrival import Arrival, Arrived, CalledOff, Doing, Overtaken
from virtax._types.disk import Architecture, Disk
from virtax._types.inside import Chunk
from virtax._types.machine import (
    BlockDevice,
    Device,
    DisksNotSaid,
    Egress,
    FromEfi,
    FromOci,
    FromPoint,
    InterruptController,
    Kind,
    MostGiven,
    MoveProgress,
    NetDevice,
    Phase,
    Placed,
    RemovedMachine,
    RemovedWithDisks,
    SecretFile,
    Start,
    UsesService,
    Wanted,
    device_into,
    egress_into,
    inside_into,
    placed_of,
)
from virtax._types.point import Point, point_of
from virtax._types.secret import SecretRef

from . import _waits
from . import disk as _disk
from . import point as _point
from ._wire import AsyncStream, AsyncWire, Method
from .inside import AsyncChunks, AsyncInside

_MACHINE = "virtax.control.machine.Machine"
CREATE = Method(_MACHINE, "Create", machine_pb2.CreateRequest, cluster_pb2.Placed)
GET = Method(_MACHINE, "Get", machine_pb2.GetRequest, cluster_pb2.Placed)
LIST = Method(_MACHINE, "List", machine_pb2.ListRequest, machine_pb2.ListAnswer)
UPDATE = Method(_MACHINE, "Update", machine_pb2.UpdateRequest, cluster_pb2.Placed)
REMOVE = Method(_MACHINE, "Remove", machine_pb2.RemoveRequest, machine_pb2.RemoveAnswer)
START = Method(_MACHINE, "Start", machine_pb2.StartRequest, cluster_pb2.Wanted)
STOP = Method(_MACHINE, "Stop", machine_pb2.StopRequest, cluster_pb2.Wanted)
PAUSE = Method(_MACHINE, "Pause", machine_pb2.PauseRequest, cluster_pb2.Wanted)
RESUME = Method(_MACHINE, "Resume", machine_pb2.ResumeRequest, cluster_pb2.Wanted)
HIBERNATE = Method(_MACHINE, "Hibernate", machine_pb2.HibernateRequest, cluster_pb2.Wanted)
WAKE = Method(_MACHINE, "Wake", machine_pb2.WakeRequest, cluster_pb2.Wanted)
CAPTURE = Method(_MACHINE, "Capture", machine_pb2.CaptureRequest, model_pb2.Point)
MOVE = Method(_MACHINE, "Move", machine_pb2.MoveRequest, cluster_pb2.Placed)
BACK = Method(_MACHINE, "Back", machine_pb2.BackRequest, cluster_pb2.Placed)
RESIZE = Method(_MACHINE, "Resize", machine_pb2.ResizeRequest, cluster_pb2.Placed)
PLUG = Method(_MACHINE, "Plug", machine_pb2.PlugRequest, cluster_pb2.Placed)
UNPLUG = Method(_MACHINE, "Unplug", machine_pb2.UnplugRequest, cluster_pb2.Placed)
EGRESS = Method(_MACHINE, "Egress", machine_pb2.EgressRequest, cluster_pb2.Placed)
NAMES = Method(_MACHINE, "Names", machine_pb2.NamesRequest, cluster_pb2.Placed)
CONSOLE = Method(_MACHINE, "Console", machine_pb2.ConsoleRequest, machine_pb2.Chunk)
MOVING = Method(_MACHINE, "Moving", machine_pb2.MovingRequest, machine_pb2.MoveProgress)

MachineRef = Placed | str
"""A machine, as the SDK gave it or by its id."""


class AsyncMachines:
    """The machines of the cluster."""

    def __init__(self, wire: AsyncWire) -> None:
        self._wire = wire

    @overload
    async def create(
        self,
        start: Start,
        *,
        cpus: int | None = None,
        memory: int | None = None,
        most: MostGiven | None = None,
        command: Sequence[str] | None = None,
        args: Sequence[str] | None = None,
        workdir: str | None = None,
        user: str | None = None,
        stop_signal: str | None = None,
        when_it_ends: Literal["stop", "restart", "restart-on-failure"] | None = None,
        env: Mapping[str, str | SecretRef] | None = None,
        env_from: Sequence[str] | None = None,
        files: Sequence[SecretFile] | None = None,
        services: Sequence[UsesService] | None = None,
        devices: Sequence[Device] | None = None,
        on: NodeName | str | None = None,
        name: str | None = None,
        labels: Mapping[str, str] | None = None,
        tags: Sequence[str] | None = None,
        wait: Literal[False] = False,
    ) -> Placed: ...

    @overload
    async def create(
        self,
        start: Start,
        *,
        cpus: int | None = None,
        memory: int | None = None,
        most: MostGiven | None = None,
        command: Sequence[str] | None = None,
        args: Sequence[str] | None = None,
        workdir: str | None = None,
        user: str | None = None,
        stop_signal: str | None = None,
        when_it_ends: Literal["stop", "restart", "restart-on-failure"] | None = None,
        env: Mapping[str, str | SecretRef] | None = None,
        env_from: Sequence[str] | None = None,
        files: Sequence[SecretFile] | None = None,
        services: Sequence[UsesService] | None = None,
        devices: Sequence[Device] | None = None,
        on: NodeName | str | None = None,
        name: str | None = None,
        labels: Mapping[str, str] | None = None,
        tags: Sequence[str] | None = None,
        wait: Literal[True],
    ) -> Arrival: ...

    async def create(
        self,
        start: Start,
        *,
        cpus: int | None = None,
        memory: int | None = None,
        most: MostGiven | None = None,
        command: Sequence[str] | None = None,
        args: Sequence[str] | None = None,
        workdir: str | None = None,
        user: str | None = None,
        stop_signal: str | None = None,
        when_it_ends: Literal["stop", "restart", "restart-on-failure"] | None = None,
        env: Mapping[str, str | SecretRef] | None = None,
        env_from: Sequence[str] | None = None,
        files: Sequence[SecretFile] | None = None,
        services: Sequence[UsesService] | None = None,
        devices: Sequence[Device] | None = None,
        on: NodeName | str | None = None,
        name: str | None = None,
        labels: Mapping[str, str] | None = None,
        tags: Sequence[str] | None = None,
        wait: bool = False,
    ) -> Placed | Arrival:
        """A new machine with an id of its own, on the worker `on` names or else on the worker placement picks, and
        started: booted from its boot disk as the kind START says, or, from a point, carrying on where the machine the
        point was taken of left off. It answers when the cluster has taken it, before the machine runs.

        An oci or efi machine has `cpus` processors and `memory` bytes: 1 and 1 GiB unless given, either without the
        other. An oci machine runs what `command` and the rest say, over what its image says. `devices` are every
        device but the boot disk, each with a name of its own. A machine from a point is of the point's kind and size
        and runs what the point's machine ran: it takes none of these but `devices`, `on` and how it is described."""
        if not wait:
            return await self._create(
                start,
                cpus=cpus,
                memory=memory,
                most=most,
                command=command,
                args=args,
                workdir=workdir,
                user=user,
                stop_signal=stop_signal,
                when_it_ends=when_it_ends,
                env=env,
                env_from=env_from,
                files=files,
                services=services,
                devices=devices,
                on=on,
                name=name,
                labels=labels,
                tags=tags,
            )

        async def ask() -> str:
            return (
                await self._create(
                    start,
                    cpus=cpus,
                    memory=memory,
                    most=most,
                    command=command,
                    args=args,
                    workdir=workdir,
                    user=user,
                    stop_signal=stop_signal,
                    when_it_ends=when_it_ends,
                    env=env,
                    env_from=env_from,
                    files=files,
                    services=services,
                    devices=devices,
                    on=on,
                    name=name,
                    labels=labels,
                    tags=tags,
                )
            ).id

        return arrival(await _waits.arrive(self._wire, None, "running", "start", ask))

    @overload
    async def start(
        self,
        machine: MachineRef,
        *,
        wait: Literal[False] = False,
    ) -> Wanted: ...

    @overload
    async def start(
        self,
        machine: MachineRef,
        *,
        wait: Literal[True],
    ) -> Arrival: ...

    async def start(
        self,
        machine: MachineRef,
        *,
        wait: bool = False,
    ) -> Wanted | Arrival:
        """Wants a stopped machine running: it boots again from its boot disk, on whichever worker placement picks.
        It answers with what is wanted at once, before the machine runs."""
        if not wait:
            return await self._start(machine)

        async def ask() -> str:
            await self._start(machine)
            return ref(machine, "machine")

        return arrival(await _waits.arrive(self._wire, ref(machine, "machine"), "running", "start", ask))

    @overload
    async def stop(
        self,
        machine: MachineRef,
        *,
        force: bool | None = None,
        grace: timedelta | None = None,
        wait: Literal[False] = False,
    ) -> Wanted: ...

    @overload
    async def stop(
        self,
        machine: MachineRef,
        *,
        force: bool | None = None,
        grace: timedelta | None = None,
        wait: Literal[True],
    ) -> Arrival: ...

    async def stop(
        self,
        machine: MachineRef,
        *,
        force: bool | None = None,
        grace: timedelta | None = None,
        wait: bool = False,
    ) -> Wanted | Arrival:
        """Wants the machine stopped: it loses its memory, a hibernated one the memory that was put away, and keeps its
        disks. Unless forced, a running machine is first asked to shut down, an oci machine through init and an efi
        machine through its power button, and is ended when `grace` has passed: 10 seconds unless said. So is a paused
        one, which runs again for its shutdown and no longer, and one held still for its hibernation or a move, which
        is let go first."""
        if not wait:
            return await self._stop(machine, force=force, grace=grace)

        async def ask() -> str:
            await self._stop(machine, force=force, grace=grace)
            return ref(machine, "machine")

        return arrival(await _waits.arrive(self._wire, ref(machine, "machine"), "stopped", None, ask))

    @overload
    async def pause(
        self,
        machine: MachineRef,
        *,
        wait: Literal[False] = False,
    ) -> Wanted: ...

    @overload
    async def pause(
        self,
        machine: MachineRef,
        *,
        wait: Literal[True],
    ) -> Arrival: ...

    async def pause(
        self,
        machine: MachineRef,
        *,
        wait: bool = False,
    ) -> Wanted | Arrival:
        """Wants a running machine paused: it keeps its memory where it is and does nothing, until it is resumed."""
        if not wait:
            return await self._pause(machine)

        async def ask() -> str:
            await self._pause(machine)
            return ref(machine, "machine")

        return arrival(await _waits.arrive(self._wire, ref(machine, "machine"), "paused", None, ask))

    @overload
    async def resume(
        self,
        machine: MachineRef,
        *,
        wait: Literal[False] = False,
    ) -> Wanted: ...

    @overload
    async def resume(
        self,
        machine: MachineRef,
        *,
        wait: Literal[True],
    ) -> Arrival: ...

    async def resume(
        self,
        machine: MachineRef,
        *,
        wait: bool = False,
    ) -> Wanted | Arrival:
        """Wants a paused machine running again."""
        if not wait:
            return await self._resume(machine)

        async def ask() -> str:
            await self._resume(machine)
            return ref(machine, "machine")

        return arrival(await _waits.arrive(self._wire, ref(machine, "machine"), "running", None, ask))

    @overload
    async def hibernate(
        self,
        machine: MachineRef,
        *,
        wait: Literal[False] = False,
    ) -> Wanted: ...

    @overload
    async def hibernate(
        self,
        machine: MachineRef,
        *,
        wait: Literal[True],
    ) -> Arrival: ...

    async def hibernate(
        self,
        machine: MachineRef,
        *,
        wait: bool = False,
    ) -> Wanted | Arrival:
        """Wants a running or a paused machine hibernated: its memory is put away in the pool and it stops using a
        worker. It stays the same machine, with its id, its name, labels and tags, its devices, its disks and its
        addresses. A hibernation that cannot be finished is called off: the machine runs on, or stays paused, where it
        is, and the cluster's events say why."""
        if not wait:
            return await self._hibernate(machine)

        async def ask() -> str:
            await self._hibernate(machine)
            return ref(machine, "machine")

        return arrival(await _waits.arrive(self._wire, ref(machine, "machine"), "hibernated", "hibernation", ask))

    @overload
    async def wake(
        self,
        machine: MachineRef,
        *,
        wait: Literal[False] = False,
    ) -> Wanted: ...

    @overload
    async def wake(
        self,
        machine: MachineRef,
        *,
        wait: Literal[True],
    ) -> Arrival: ...

    async def wake(
        self,
        machine: MachineRef,
        *,
        wait: bool = False,
    ) -> Wanted | Arrival:
        """Wants a hibernated machine running again: it carries on where it left off, on whichever worker placement
        picks."""
        if not wait:
            return await self._wake(machine)

        async def ask() -> str:
            await self._wake(machine)
            return ref(machine, "machine")

        return arrival(await _waits.arrive(self._wire, ref(machine, "machine"), "running", "start", ask))

    @overload
    async def move(
        self,
        machine: MachineRef,
        *,
        to: NodeName | str | None = None,
        held_still_at_most: timedelta | None = None,
        wait: Literal[False] = False,
    ) -> Placed: ...

    @overload
    async def move(
        self,
        machine: MachineRef,
        *,
        to: NodeName | str | None = None,
        held_still_at_most: timedelta | None = None,
        wait: Literal[True],
    ) -> Arrival: ...

    async def move(
        self,
        machine: MachineRef,
        *,
        to: NodeName | str | None = None,
        held_still_at_most: timedelta | None = None,
        wait: bool = False,
    ) -> Placed | Arrival:
        """Moves a running or a paused machine to the worker `to` names, or to the worker placement picks, without
        stopping it. With `held_still_at_most` (whole milliseconds) the rounds of the move aim at that span, or at the
        configuration's aim when that is shorter, and its switch is called off when it cannot be done within it: the
        machine runs on where it was. The answer comes at once, with where it is going beside where it is."""
        if not wait:
            return await self._move(machine, to=to, held_still_at_most=held_still_at_most)

        async def ask() -> tuple[str | None, str | None]:
            placed = await self._move(machine, to=to, held_still_at_most=held_still_at_most)
            return (placed.on, placed.moving) if placed.moving is not None else (None, None)

        return arrival(await _waits.move(self._wire, ref(machine, "machine"), ask))

    async def set_env(self, machine: MachineRef, name: str, value: str | SecretRef | None) -> Placed:
        """The machine's environment with one variable more, or set anew, or, given None for VALUE, without it; the
        rest as it is. It reads the machine (get) and then asks for the result (client.inside.environment): two calls,
        so two callers changing the same machine at the same moment can undo one another."""
        return await AsyncInside(self._wire)._set_env(machine, name, value)

    async def add_service(self, machine: MachineRef, service: UsesService) -> Placed:
        """The machine's guest services with one more, or with that one's config given anew; the rest as they are. It
        reads the machine (get) and then asks for the result (client.inside.services): two calls, so two callers
        changing the same machine at the same moment can undo one another."""
        return await AsyncInside(self._wire)._add_service(machine, service)

    async def remove_service(self, machine: MachineRef, service: ServiceName | str) -> Placed:
        """The machine's guest services without SERVICE; the rest as they are. It reads the machine (get) and then asks
        for the result (client.inside.services): two calls, so two callers changing the same machine at the same
        moment can undo one another."""
        return await AsyncInside(self._wire)._remove_service(machine, service)

    async def watch(self, machine: MachineRef) -> _waits.AsyncWatch[Placed]:
        """MACHINE as it changes: the machine as it is now, then again each time something of it has changed, until it
        is removed; an event that changes nothing a caller can see gives nothing. It follows the cluster's events from
        before it reads the machine, and is given once they have started."""
        return await _waits.watch(self._wire, ref(machine, "machine"), placed_of)

    async def until(self, machine: MachineRef, phase: Phase) -> Placed:
        """MACHINE waited for until it is in PHASE, without asking anything of it: with the machine as it is then, or,
        when it is removed, with the failure get gives. So a machine whose command ends by itself is waited for until
        it has stopped, and a machine someone else starts, wakes or stops is waited for without asking for it again.
        A phase the machine was in and had left again before the wait read it is not seen, and the wait goes on until
        the machine is in it once more. It has no time limit of its own: giving it up gives up only the wait."""
        return placed_of(await _waits.until(self._wire, ref(machine, "machine"), phase))

    async def _create(
        self,
        start: Start,
        *,
        cpus: int | None = None,
        memory: int | None = None,
        most: MostGiven | None = None,
        command: Sequence[str] | None = None,
        args: Sequence[str] | None = None,
        workdir: str | None = None,
        user: str | None = None,
        stop_signal: str | None = None,
        when_it_ends: Literal["stop", "restart", "restart-on-failure"] | None = None,
        env: Mapping[str, str | SecretRef] | None = None,
        env_from: Sequence[str] | None = None,
        files: Sequence[SecretFile] | None = None,
        services: Sequence[UsesService] | None = None,
        devices: Sequence[Device] | None = None,
        on: NodeName | str | None = None,
        name: str | None = None,
        labels: Mapping[str, str] | None = None,
        tags: Sequence[str] | None = None,
    ) -> Placed:
        request = machine_pb2.CreateRequest()
        inside: dict[str, object] = {
            "command": command,
            "args": args,
            "workdir": workdir,
            "user": user,
            "stop_signal": stop_signal,
            "when_it_ends": when_it_ends,
            "env": env,
            "env_from": env_from,
            "files": files,
            "services": services,
        }
        if isinstance(start, FromPoint):
            for field, value in {"cpus": cpus, "memory": memory, "most": most, **inside}.items():
                if value is not None:
                    raise TypeError(f"a machine from a point takes no {field}: it is of the point's kind and size")
            request.start.point.point = ref(start.point, "start.point")
            request.start.point.disk = ref(start.disk, "start.disk")
        elif isinstance(start, (FromOci, FromEfi)):
            made = request.start.oci if isinstance(start, FromOci) else request.start.efi
            made.disk = ref(start.disk, "start.disk")
            made.size.cpus = _given.uint32("cpus", 1 if cpus is None else cpus)
            made.size.memory = _given.uint64("memory", GiB if memory is None else memory)
            if most is not None:
                if not isinstance(most, MostGiven):
                    raise TypeError(f"most must be a MostGiven, not {most!r}")
                made.size.most.SetInParent()
                if most.cpus is not None:
                    made.size.most.cpus = _given.uint32("most.cpus", most.cpus)
                if most.memory is not None:
                    made.size.most.memory = _given.uint64("most.memory", most.memory)
            if isinstance(start, FromOci):
                controller = start.interrupt_controller
                given(made, "start.interrupt_controller", "interrupt_controller", InterruptController, controller)
                inside_into(
                    request.start.oci.inside,
                    command=command,
                    args=args,
                    workdir=workdir,
                    user=user,
                    stop_signal=stop_signal,
                    when_it_ends=when_it_ends,
                    env=env,
                    env_from=env_from,
                    files=files,
                    services=services,
                )
            else:
                for field, value in inside.items():
                    if value is not None:
                        raise TypeError(f"an efi machine takes no {field}: nothing of virtax runs inside it")
                given(made, "start.architecture", "architecture", Architecture, start.architecture)
        else:
            raise TypeError(f"start must be a FromOci, a FromEfi or a FromPoint, not {start!r}")
        if devices is not None:
            if isinstance(devices, str) or not isinstance(devices, Sequence):
                raise TypeError(f"devices must be a list of BlockDevice and NetDevice, not {devices!r}")
            for index, device in enumerate(_named(devices)):
                device_into(request.devices.add(), device, f"devices[{index}]")
        if on is not None:
            request.on = _given.text("on", on)
        describe(request.described, name, labels, tags)
        return placed_of(await self._wire.unary(CREATE, request))

    async def get(self, machine: MachineRef) -> Placed:
        """One machine, as this node's repository has it."""
        return placed_of(await self._wire.unary(GET, machine_pb2.GetRequest(machine=ref(machine, "machine"))))

    async def list(
        self,
        *,
        on: NodeName | str | None = None,
        phase: Phase | None = None,
        kind: Kind | None = None,
        network: NetworkId | str | None = None,
        disk: Disk | DiskId | str | None = None,
        name: str | None = None,
        labels: Mapping[str, str] | None = None,
        tags: Sequence[str] | None = None,
    ) -> builtins.list[Placed]:
        """Every machine, or those on one worker, in one phase, of one kind, with a net on one network or with one
        disk; fewer when the request narrows the list to those of this very name, every one of these labels and every
        one of these tags."""
        request = machine_pb2.ListRequest()
        if on is not None:
            request.on = _given.text("on", on)
        given(request, "phase", "phase", Phase, phase)
        given(request, "kind", "kind", Kind, kind)
        if network is not None:
            request.network = _given.text("network", network)
        if disk is not None:
            request.disk = ref(disk, "disk")
        matching(request.matching, name, labels, tags)
        answer = await self._wire.unary(LIST, request)
        return [placed_of(one) for one in answer.machines]

    async def update(
        self,
        machine: MachineRef,
        *,
        name: str | None = None,
        labels: Mapping[str, str] | None = None,
        tags: Sequence[str] | None = None,
    ) -> Placed:
        """MACHINE's name, labels or tags, each as given, whatever it is doing; what is not given stays as it is."""
        request = machine_pb2.UpdateRequest(machine=ref(machine, "machine"))
        describe(request.described, name, labels, tags)
        return placed_of(await self._wire.unary(UPDATE, request))

    @overload
    async def remove(self, machine: MachineRef) -> RemovedMachine: ...

    @overload
    async def remove(self, machine: MachineRef, *, disks: Literal["boot", "all"]) -> RemovedWithDisks: ...

    async def remove(
        self, machine: MachineRef, *, disks: Literal["boot", "all"] | None = None
    ) -> RemovedMachine | RemovedWithDisks:
        """Removes a stopped or a hibernated machine. Its disks stay, the boot disk too: they are things of their own,
        and the answer names them, its boot disk first.

        Given `disks`, it then removes its boot disk alone ("boot") or every disk it leaves ("all"), one disk.remove
        after another, and answers the machine, the disks removed and those still left. The first disk that cannot be
        removed ends it with that disk's failure; the machine and the disks before that one are removed by then. An
        answer that names no disk at all ends it with DisksNotSaid: no disk is removed, and the machine is."""
        if disks is not None and disks not in ("boot", "all"):
            raise ValueError(f"disks must be 'boot' or 'all', not {disks!r}")
        answer = await self._wire.unary(REMOVE, machine_pb2.RemoveRequest(machine=ref(machine, "machine")))
        removed = RemovedMachine(removed=MachineId(answer.removed), left=tuple(DiskId(one) for one in answer.left))
        if disks is None:
            return removed
        if not removed.left:
            raise raised(
                DisksNotSaid(machine=removed.removed),
                "the control node did not say which disks the machine had, so none of them was removed",
            )
        going = removed.left if disks == "all" else removed.left[:1]
        gone: builtins.list[DiskId] = []
        for one in going:
            await self._wire.unary(_disk.REMOVE, disk_pb2.RemoveRequest(disk=one))
            gone.append(one)
        return RemovedWithDisks(
            removed=removed.removed, disks=tuple(gone), left=tuple(one for one in removed.left if one not in gone)
        )

    async def _start(self, machine: MachineRef) -> Wanted:
        return decode(Wanted, await self._wire.unary(START, machine_pb2.StartRequest(machine=ref(machine, "machine"))))

    async def _stop(self, machine: MachineRef, *, force: bool | None = None, grace: timedelta | None = None) -> Wanted:
        request = machine_pb2.StopRequest(machine=ref(machine, "machine"))
        if force is not None:
            request.force = _given.flag("force", force)
        if grace is not None:
            request.grace = _given.seconds("grace", grace)
        return decode(Wanted, await self._wire.unary(STOP, request))

    async def _pause(self, machine: MachineRef) -> Wanted:
        return decode(Wanted, await self._wire.unary(PAUSE, machine_pb2.PauseRequest(machine=ref(machine, "machine"))))

    async def _resume(self, machine: MachineRef) -> Wanted:
        request = machine_pb2.ResumeRequest(machine=ref(machine, "machine"))
        return decode(Wanted, await self._wire.unary(RESUME, request))

    async def _hibernate(self, machine: MachineRef) -> Wanted:
        request = machine_pb2.HibernateRequest(machine=ref(machine, "machine"))
        return decode(Wanted, await self._wire.unary(HIBERNATE, request))

    async def _wake(self, machine: MachineRef) -> Wanted:
        return decode(Wanted, await self._wire.unary(WAKE, machine_pb2.WakeRequest(machine=ref(machine, "machine"))))

    async def capture(
        self,
        machine: MachineRef,
        *,
        name: str | None = None,
        labels: Mapping[str, str] | None = None,
        tags: Sequence[str] | None = None,
        wait: bool = False,
    ) -> Point:
        """A new point of a machine that is running, paused or hibernated. A running machine is held still for an
        instant, in which its memory and every one of its disks are marked together, and then runs on; nothing is
        copied. A hibernated machine is not woken for it: its point is ready at once.

        It answers at once with a point that is not ready yet; given `wait=True` it answers once the point is ready, or
        could not be kept (its `failed` says why), through client.point.ready: two calls."""
        request = machine_pb2.CaptureRequest(machine=ref(machine, "machine"))
        describe(request.described, name, labels, tags)
        taken = point_of(await self._wire.unary(CAPTURE, request))
        if not wait:
            return taken
        return point_of(await self._wire.unary(_point.READY, point_pb2.ReadyRequest(point=taken.id)))

    async def _move(
        self,
        machine: MachineRef,
        *,
        to: NodeName | str | None = None,
        held_still_at_most: timedelta | None = None,
    ) -> Placed:
        request = machine_pb2.MoveRequest(machine=ref(machine, "machine"))
        if to is not None:
            request.to = _given.text("to", to)
        if held_still_at_most is not None:
            request.held_still_at_most = _given.millis("held_still_at_most", held_still_at_most, _given.INT64)
        return placed_of(await self._wire.unary(MOVE, request))

    async def back(self, machine: MachineRef, *, silent: bool | None = None) -> Placed:
        """Brings a machine which the cluster moved, and which the worker it moved to has not run, back onto the worker
        it came from, which lets it run on, or leaves it paused, as it was held still. When the worker it moved to is
        silent, this answers NotHeard unless `silent` says the caller has made sure that worker does not run it: a
        machine brought back while it runs elsewhere runs twice."""
        request = machine_pb2.BackRequest(machine=ref(machine, "machine"))
        if silent is not None:
            request.silent = _given.flag("silent", silent)
        return placed_of(await self._wire.unary(BACK, request))

    async def moving(self, machine: MachineRef) -> AsyncStream[MoveProgress]:
        """How the move of a machine goes, as the worker it is leaving tells it: where it stands now, then again at each
        step and after each round of its memory, and at the end whether it is done or failed, after which nothing more
        comes."""
        request = machine_pb2.MovingRequest(machine=ref(machine, "machine"))
        return await self._wire.stream(MOVING, request, lambda message: decode(MoveProgress, message))

    async def resize(self, machine: MachineRef, *, cpus: int | None = None, memory: int | None = None) -> Placed:
        """Gives a running machine this many processors and this much memory from now on, more or fewer than before,
        and never more than the limit it was given (OverMost). More memory is given only when its worker could take
        that much more; otherwise NoRoom."""
        request = machine_pb2.ResizeRequest(machine=ref(machine, "machine"))
        if cpus is not None:
            request.cpus = _given.uint32("cpus", cpus)
        if memory is not None:
            request.memory = _given.uint64("memory", memory)
        return placed_of(await self._wire.unary(RESIZE, request))

    async def plug(self, machine: MachineRef, device: Device) -> Placed:
        """Gives the machine one more block or net, under the name the device has; a running machine sees it appear."""
        request = machine_pb2.PlugRequest(machine=ref(machine, "machine"))
        device_into(request.device, device, "device")
        return placed_of(await self._wire.unary(PLUG, request))

    async def unplug(self, machine: MachineRef, name: str) -> Placed:
        """Takes the block or the net of this name from the machine; a running machine sees it go. The disk stays, and
        the net's address is free again."""
        request = machine_pb2.UnplugRequest(machine=ref(machine, "machine"), name=_given.text("name", name))
        return placed_of(await self._wire.unary(UNPLUG, request))

    async def egress(self, machine: MachineRef, net: str, egress: Egress | Sequence[object]) -> Placed:
        """What the machine may send to the outside through the net from now on; a connection it no longer allows is
        cut."""
        request = machine_pb2.EgressRequest(machine=ref(machine, "machine"), net=_given.text("net", net))
        egress_into(request.egress, egress, "egress")
        return placed_of(await self._wire.unary(EGRESS, request))

    async def names(self, machine: MachineRef, net: str, names: Sequence[str]) -> Placed:
        """The names the net is found by on its network from now on, in place of the ones it had; none takes them all
        away. Machines on the network are answered the new way within seconds."""
        request = machine_pb2.NamesRequest(machine=ref(machine, "machine"), net=_given.text("net", net))
        if isinstance(names, str) or not isinstance(names, Sequence):
            raise TypeError(f"names must be a list of str, not {names!r}")
        request.names.extend(_given.text(f"names[{index}]", one) for index, one in enumerate(names))
        return placed_of(await self._wire.unary(NAMES, request))

    async def console(self, machine: MachineRef) -> AsyncChunks:
        """The serial port of a running machine: what it writes, as it writes it, and what is `send` as a Chunk typed
        into it. It works whatever runs inside, and for an efi machine it is the only way in beside its nets. It ends
        when the machine's end does, whatever the caller does with its own side."""
        first = machine_pb2.ConsoleRequest(machine=ref(machine, "machine"))
        call = await self._wire.duplex(CONSOLE, first, lambda chunk: decode(Chunk, chunk))
        return AsyncChunks(
            call, lambda chunk: machine_pb2.ConsoleRequest(typed=machine_pb2.Chunk(bytes=chunk.bytes)), cut=True
        )

    async def _resized(self, machine: MachineRef, cpus: int | None = None, memory: int | None = None) -> Placed:
        now = await self.get(machine)
        request = machine_pb2.ResizeRequest(machine=now.id)
        if cpus is not None:
            request.cpus = _given.uint32("cpus", now.shape.cpus + cpus)
        if memory is not None:
            request.memory = _given.uint64("memory", now.shape.memory + memory)
        return placed_of(await self._wire.unary(RESIZE, request))

    async def add_cpu(self, machine: MachineRef, count: int = 1) -> Placed:
        """Gives a running machine COUNT more processors: reads the machine, then resizes it to what it has and COUNT.
        Two callers changing the same machine at the same moment can undo one another."""
        return await self._resized(machine, cpus=_given.whole("count", count))

    async def remove_cpu(self, machine: MachineRef, count: int = 1) -> Placed:
        """Takes COUNT processors from a running machine: reads the machine, then resizes it to what it has less COUNT.
        Two callers changing the same machine at the same moment can undo one another."""
        return await self._resized(machine, cpus=-_given.whole("count", count))

    async def add_memory(self, machine: MachineRef, amount: int) -> Placed:
        """Gives a running machine AMOUNT bytes more memory: reads the machine, then resizes it to what it has and
        AMOUNT. Two callers changing the same machine at the same moment can undo one another."""
        return await self._resized(machine, memory=_given.uint64("amount", amount))

    async def remove_memory(self, machine: MachineRef, amount: int) -> Placed:
        """Takes AMOUNT bytes of memory from a running machine: reads the machine, then resizes it to what it has less
        AMOUNT. Two callers changing the same machine at the same moment can undo one another."""
        return await self._resized(machine, memory=-_given.uint64("amount", amount))

    async def _next_name(self, machine: MachineRef, kind: Literal["block", "net"]) -> str:
        taken = {device.name for device in (await self.get(machine)).shape.devices}
        index = 0
        while f"{kind}{index}" in taken:
            index += 1
        return f"{kind}{index}"

    async def add_device(self, machine: MachineRef, device: Device) -> Placed:
        """Gives the machine one more block or net, under the name it has: one call, plug. A device without a name is
        given the next free name of its kind, block0 or net0 and so on: it reads the machine, then plugs the device.
        Two callers changing the same machine at the same moment can undo one another: two unnamed devices added at
        once can be given the same name, and the second is refused (NameInUse)."""
        if isinstance(device, (BlockDevice, NetDevice)) and device.name is None:
            kind: Literal["block", "net"] = "block" if isinstance(device, BlockDevice) else "net"
            device = dataclasses.replace(device, name=await self._next_name(machine, kind))
        return await self.plug(machine, device)

    async def add_block(self, machine: MachineRef, *, disk: Disk | DiskId | str, mount_at: str | None = None) -> Placed:
        """Gives the machine the disk as one more block under the next free name, block0, block1 and so on: it reads
        the machine, then plugs the block. Two callers changing the same machine at the same moment can undo one
        another: the second can be refused (NameInUse)."""
        return await self.add_device(machine, BlockDevice(disk=ref(disk, "disk"), mount_at=mount_at))

    async def add_net(
        self,
        machine: MachineRef,
        *,
        network: NetworkId | str,
        address: str | None = None,
        egress: Egress | None = None,
        names: Sequence[str] = (),
    ) -> Placed:
        """Gives the machine one more net on the network under the next free name, net0, net1 and so on: it reads the
        machine, then plugs the net. Two callers changing the same machine at the same moment can undo one another:
        the second can be refused (NameInUse)."""
        if isinstance(names, str):
            raise TypeError(f"names must be a list of str, not {names!r}")
        device = NetDevice(network=network, address=address, egress=egress, names=tuple(names))
        return await self.add_device(machine, device)


def arrival(ended: _waits.Ended) -> Arrival:
    """How a wait ended, with the machine as the SDK gives it."""
    machine = placed_of(ended.machine)
    if ended.how == "arrived":
        return Arrived(machine=machine)
    if ended.how == "called-off":
        return CalledOff(machine=machine, doing=cast(Doing, ended.doing), why=ended.why)
    return Overtaken(machine=machine)


def _named(devices: Sequence[Device]) -> builtins.list[Device]:
    """DEVICES of a machine being made, each given no name given the next free name of its kind: free of every name
    the caller gave in the list and of the names given before it, as add_device names one."""
    used = {device.name for device in devices if isinstance(device, (BlockDevice, NetDevice)) and device.name}
    out: builtins.list[Device] = []
    for device in devices:
        if isinstance(device, (BlockDevice, NetDevice)) and device.name is None:
            kind = "block" if isinstance(device, BlockDevice) else "net"
            index = 0
            while f"{kind}{index}" in used:
                index += 1
            used.add(f"{kind}{index}")
            device = dataclasses.replace(device, name=f"{kind}{index}")
        out.append(device)
    return out
