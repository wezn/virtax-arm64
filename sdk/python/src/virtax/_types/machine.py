"""What client.machine takes and answers."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, ClassVar, Literal

from google.protobuf.message import Message

from .. import _given
from .._common import ref, refs
from .._convert import decode
from .._failures import UnavailableFailure
from .._ids import (
    AddressBlock,
    DiskId,
    MachineAddress,
    MachineId,
    NetworkId,
    NodeName,
    PointId,
    ServiceName,
    StoreId,
)
from .._proto.virtax.cluster import cluster_pb2
from .._proto.virtax.machine import model_pb2
from .._words import number, word
from .disk import Architecture, Disk, ImageSays
from .port import PortRange
from .secret import SecretRef
from .services import Json

__all__ = [
    "ArchitectureLacking",
    "Arriving",
    "BlockDevice",
    "Device",
    "DisksNotSaid",
    "Egress",
    "Ended",
    "EndedCode",
    "EndedSignal",
    "FromEfi",
    "FromOci",
    "FromPoint",
    "Has",
    "InterruptController",
    "InterruptControllerLacking",
    "Kind",
    "Lacking",
    "LastCalledOff",
    "MachineInside",
    "Most",
    "MostGiven",
    "MoveProgress",
    "Needs",
    "NetDevice",
    "Phase",
    "Placed",
    "RemovedMachine",
    "RemovedWithDisks",
    "Rule",
    "SecretFile",
    "Shape",
    "Start",
    "UsesService",
    "Wanted",
]

Phase = Literal["stopped", "running", "paused", "hibernated"]

Kind = Literal["oci", "efi"]
"""oci: it runs virtax's kernel and virtax's init, which starts a command much like a container: its boot disk holds an
OCI image's files. efi: it starts through firmware like any computer, from a boot disk that brings its own system, and
nothing of virtax runs inside."""

InterruptController = Literal["gic-v3", "gic-v2"]
"""An arm64 machine's interrupt controller: gic-v3, a GICv3 with its ITS; gic-v2, a GICv2 with no ITS, for a machine of
at most 8 processors."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Most:
    """The most a machine may be grown to while it runs."""

    cpus: int
    memory: int
    """In bytes."""


@dataclass(frozen=True, slots=True, kw_only=True)
class MostGiven:
    """A limit the caller sets on how far the machine can be grown while it runs, for its processors, its memory or
    both. Without it, or for whichever of the two it leaves out, the machine cannot be grown past what it starts with:
    the room to grow is set aside when the machine's guest first boots, and a machine made from a point carries the
    room of the machine the point was taken of. So the limit is given when a machine is first made from a disk or an
    image, and not later. Memory is added to a running machine in steps of 128 MiB from what it started with, so a
    limit on memory is kept as the largest size of whole steps that is not more than what was asked."""

    cpus: int | None = None
    memory: int | None = None
    """In bytes."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Rule:
    """Judges what a machine sends to the outside, by where it goes.

    A word of the API this SDK does not know, as a newer cluster may send, is given as the number it is sent as,
    in text ("7"); the wire's first value, where the wire names it so, as "unspecified".
    """

    action: Literal["allow", "deny"] | str
    to: AddressBlock | str
    protocol: Literal["tcp", "udp", "icmp"] | str | None = None
    ports: tuple[int | PortRange, ...] = ()
    """Every port unless given."""


Egress = bool | tuple[Rule, ...]
"""What the machine may send to the outside through a net: everything (True), nothing (False), or what the rules say.
Rules are tried in order and the first that matches decides; what none matches may leave. A net that may send nothing
finds no name of the outside either."""


@dataclass(frozen=True, slots=True, kw_only=True)
class BlockDevice:
    """A disk the machine has as a block, under a name of its own."""

    disk: DiskId | str
    name: str | None = None
    """None gives it the next free name of its kind: in add_device, and where a machine is made."""
    mount_at: str | None = None
    """Where the disk's file system is mounted inside the machine; only for an oci machine."""


@dataclass(frozen=True, slots=True, kw_only=True)
class NetDevice:
    """A net of the machine on a network, under a name of its own."""

    network: NetworkId | str
    name: str | None = None
    """None gives it the next free name of its kind: in add_device, and where a machine is made."""
    address: MachineAddress | str | None = None
    """The address the net has; one that no other net of the network's scope has is picked when none is given. A given
    one is an address of the network's range, or of the range every net's address is picked from when the network has
    none, and not that range's own address, its gateway's or its last one; any other is refused (NotOfTheNetwork)."""
    egress: Egress | None = None
    """Everything, unless said."""
    names: tuple[str, ...] = ()
    """The names other machines on the same network find this net by; none, unless given."""


Device = BlockDevice | NetDevice


@dataclass(frozen=True, slots=True, kw_only=True)
class Shape:
    """What a machine is made of.

    A word of the API this SDK does not know, as a newer cluster may send, is given as the number it is sent as,
    in text ("7"); the wire's first value, where the wire names it so, as "unspecified".
    """

    cpus: int
    memory: int
    """In bytes."""
    most: Most | None
    """The most it may be grown to while it runs."""
    kind: Kind | str
    devices: tuple[Device, ...]
    """Every device, each with a name of its own, the boot disk among them."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Needs:
    """What a machine needs of the worker it runs on, key by key.

    A word of the API this SDK does not know, as a newer cluster may send, is given as the number it is sent as,
    in text ("7"); the wire's first value, where the wire names it so, as "unspecified".
    """

    architecture: Architecture | str
    """The architecture of what the machine is made from: an oci machine's is its boot disk's, an efi machine's is said
    outright when it is made; a machine made from a point needs what the point's machine needed. Fixed when the machine
    is made, never changed."""
    interrupt_controller: InterruptController | str | None
    """For an arm64 machine, the interrupt controller it has, fixed when it is made; not there for an x86-64 machine,
    which needs none."""


@dataclass(frozen=True, slots=True, kw_only=True)
class ArchitectureLacking:
    """A worker of another architecture than the machine needs.

    A word of the API this SDK does not know, as a newer cluster may send, is given as the number it is sent as,
    in text ("7"); the wire's first value, where the wire names it so, as "unspecified".
    """

    wire: ClassVar[str] = "architecture"
    has: Architecture | str
    needs: Architecture | str


@dataclass(frozen=True, slots=True, kw_only=True)
class Has:
    """What a worker has of what a machine can need, key by key, in the shape of Needs: what the worker says of itself
    with its usage.

    A word of the API this SDK does not know, as a newer cluster may send, is given as the number it is sent as,
    in text ("7"); the wire's first value, where the wire names it so, as "unspecified".
    """

    architecture: Architecture | str
    """The architecture of the worker's host, as the worker's program was built for and runs on."""
    interrupt_controllers: tuple[InterruptController | str, ...]
    """For an arm64 worker, every interrupt controller its host's KVM gives a machine, as the worker finds it when it
    starts: gic-v3 when it gives a GICv3 with its ITS, gic-v2 when it gives a GICv2, and both when it gives both. None
    for an x86-64 worker, which says nothing of it."""


@dataclass(frozen=True, slots=True, kw_only=True)
class InterruptControllerLacking:
    """A worker that gives none of the interrupt controller the machine needs.

    A word of the API this SDK does not know, as a newer cluster may send, is given as the number it is sent as,
    in text ("7"); the wire's first value, where the wire names it so, as "unspecified".
    """

    wire: ClassVar[str] = "interrupt_controller"
    has: tuple[InterruptController | str, ...]
    needs: InterruptController | str


@dataclass(frozen=True, slots=True, kw_only=True)
class Lacking:
    """One key that a worker does not cover, with what the worker has and what the machine needs of it."""

    key: ArchitectureLacking | InterruptControllerLacking = field(metadata={"oneof": "key"})


@dataclass(frozen=True, slots=True, kw_only=True)
class SecretFile:
    """A secret as a file inside the machine. Unlike a variable, a file follows its secret: when the secret is set to a
    new value, the file is written again, whole, in the running machine."""

    path: str
    secret: SecretRef
    mode: int | None = None
    """The file's permission bits, such as 0o400; 0o644 unless said, which every user inside the machine can read."""
    user: str | None = None
    """The user the file belongs to, by name or number; root unless said."""


@dataclass(frozen=True, slots=True, kw_only=True)
class UsesService:
    """A guest service a machine has, with the config it is given: init starts the service and hands it the config,
    and hands it again whenever the config changes."""

    service: str
    config: Json | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class MachineInside:
    """What an oci machine runs and is given; whatever was left out comes from its boot disk's image. A secret shows as
    the reference to it, never as its value.

    A word of the API this SDK does not know, as a newer cluster may send, is given as the number it is sent as,
    in text ("7"); the wire's first value, where the wire names it so, as "unspecified".
    """

    command: tuple[str, ...]
    """In place of what the image says to run first."""
    args: tuple[str, ...]
    """In place of the image's own arguments."""
    workdir: str | None
    user: str | None
    """The user the command runs as, by name or number; else the user the image names, and root when neither does."""
    stop_signal: str | None
    """The signal that asks the command to end when the machine is stopped, by its name, such as TERM or RTMIN+3."""
    when_it_ends: Literal["stop", "restart", "restart-on-failure"] | str | None
    """What happens when the command ends: the machine stops, unless said; or init starts the command again in the
    same machine, always or only when it failed."""
    env: dict[str, str | SecretRef]
    """Variables for the command and for everything started inside later, over the image's own. One that names a
    secret gets the secret's value."""
    env_from: tuple[StoreId, ...]
    """Every secret of each store as a variable of the secret's name."""
    files: tuple[SecretFile, ...]
    services: tuple[UsesService, ...]


@dataclass(frozen=True, slots=True, kw_only=True)
class EndedCode:
    """The command exited with this code."""

    wire: ClassVar[str] = "code"
    code: int


@dataclass(frozen=True, slots=True, kw_only=True)
class EndedSignal:
    """The command was ended by this signal."""

    wire: ClassVar[str] = "signal"
    signal: str


Ended = EndedCode | EndedSignal


@dataclass(frozen=True, slots=True, kw_only=True)
class Arriving:
    """A machine the cluster moved, which the worker it came from still holds still, whole."""

    from_: NodeName


@dataclass(frozen=True, slots=True, kw_only=True)
class LastCalledOff:
    """The last move, hibernation or start of a machine that was called off, why, and when.

    A word of the API this SDK does not know, as a newer cluster may send, is given as the number it is sent as,
    in text ("7"); the wire's first value, where the wire names it so, as "unspecified".
    """

    doing: Literal["move", "hibernation", "start", "run"] | str
    why: str
    at: datetime


@dataclass(frozen=True, slots=True, kw_only=True)
class Placed:
    """A machine as the cluster knows it: what it is made of, the worker it is on, what it is doing, and what it has
    been asked to be doing.

    A word of the API this SDK does not know, as a newer cluster may send, is given as the number it is sent as,
    in text ("7"); the wire's first value, where the wire names it so, as "unspecified".
    """

    id: MachineId
    needs: Needs
    """What the machine needs of a worker, fixed when it was made: only a worker that covers it is picked or named for
    it. x86-64 for every machine made before rules 8."""
    shape: Shape
    """What the machine is made of now: each net with the address it has, and whatever was added, taken away or grown
    since it was made."""
    inside: MachineInside | None
    """For an oci machine: what it runs and is given, with what its image says filled in."""
    ended: Ended | None
    """How an oci machine's command last ended, if it has."""
    on: NodeName | None
    """The worker it is on; none while it is stopped or hibernated, when it uses nothing of any worker."""
    gently: timedelta | None
    """While a running machine is wanted stopped and the stop was not forced: how long it is given to shut down by
    itself before it is ended."""
    waiting: str | None
    """Why the machine is not yet as it is wanted, in plain words, when that is known; gone once it is as wanted."""
    moving: NodeName | None
    """The worker it is being moved to, from the moment a move is asked for until it runs there or the move is called
    off."""
    held_still_at_most: timedelta | None
    """The longest the machine may be held still for the switch of the move under way, when the move asked for a span
    of its own."""
    arriving: Arriving | None
    """There from the change that moved the machine to the worker it is on until that worker says it runs, or is
    paused, there: until then it may still be brought back (back)."""
    called_off: LastCalledOff | None
    """The last move, hibernation or start of the machine that was called off, why, and when. It goes as soon as a
    later move, hibernation or start of the machine is asked for."""
    from_: PointId | None
    """The point the machine carries on from when it next starts: the one it was made from until it has started once,
    and its own while it is hibernated."""
    phase: Phase | str
    wanted: Phase | str
    name: str | None
    """What a person calls the thing. Any number of things can have the same name: only the id tells them apart."""
    labels: dict[str, str]
    tags: tuple[str, ...]
    made: datetime


@dataclass(frozen=True, slots=True, kw_only=True)
class Wanted:
    """What is wanted of a machine from now on: a call such as start changes it at once, and the machine's worker then
    brings its phase to it.

    A word of the API this SDK does not know, as a newer cluster may send, is given as the number it is sent as,
    in text ("7"); the wire's first value, where the wire names it so, as "unspecified".
    """

    machine: MachineId
    wanted: Phase | str
    gently: timedelta | None = field(metadata={"unit": "seconds"})
    """With a stop that is not forced: how long a running machine is given to shut down by itself before it is
    ended."""


@dataclass(frozen=True, slots=True, kw_only=True)
class MoveProgress:
    """How a move is going, as the worker the machine is leaving tells it.

    A word of the API this SDK does not know, as a newer cluster may send, is given as the number it is sent as,
    in text ("7"); the wire's first value, where the wire names it so, as "unspecified".
    """

    machine: MachineId
    from_: NodeName
    to: NodeName
    step: Literal["preparing", "copying-memory", "switching-over", "done", "failed"] | str
    round: int | None
    """Which round of its memory has just been sent, from 0."""
    remaining: int | None
    """Bytes of memory still to send. It falls as rounds go by, and rises when the machine writes faster than it is
    copied."""
    held_still: timedelta | None = field(metadata={"unit": "millis"})
    """How long the machine was held still for the switch, once it has been."""
    why: str | None
    """In plain words, why it failed: the words the cluster's events give for a move that is called off."""


@dataclass(frozen=True, slots=True, kw_only=True)
class FromOci:
    """An oci machine, booted from its boot disk, which holds an OCI image's files; the machine is of its boot disk's
    architecture.

    A word of the API this SDK does not know, as a newer cluster may send, is given as the number it is sent as,
    in text ("7"); the wire's first value, where the wire names it so, as "unspecified".
    """

    disk: Disk | DiskId | str
    """The boot disk."""
    interrupt_controller: InterruptController | str | None = None
    """For an arm64 machine: its interrupt controller, for life; when not said, what the cluster chooses. Refused for an
    x86-64 machine (NoInterruptControllerThere), and a gic-v2 for more than 8 processors (GicV2Processors)."""
    says: ImageSays | None = None
    """What the image says to run, as client.image.oci found it; not sent."""


@dataclass(frozen=True, slots=True, kw_only=True)
class FromEfi:
    """An efi machine, started through firmware from a boot disk that brings its own system.

    A word of the API this SDK does not know, as a newer cluster may send, is given as the number it is sent as,
    in text ("7"); the wire's first value, where the wire names it so, as "unspecified".
    """

    disk: Disk | DiskId | str
    """The boot disk."""
    architecture: Architecture | str | None = None
    """The architecture of the system on the disk, said outright, since a disk that brings its own system does not say
    it; when not given, the cluster's default."""


@dataclass(frozen=True, slots=True, kw_only=True)
class FromPoint:
    """Carry on from the point, as the same kind and at the same size, with this disk as the boot disk: a copy of the
    point's boot disk, or the very disk the point was taken of when nothing has written to it since."""

    point: PointId | str
    disk: Disk | DiskId | str


Start = FromOci | FromEfi | FromPoint
"""What a machine is made from: client.image.oci, client.image.efi and client.image.point make each."""


@dataclass(frozen=True, slots=True, kw_only=True)
class RemovedMachine:
    """A machine removed: its disks stay, as things of their own."""

    removed: MachineId
    left: tuple[DiskId, ...]
    """The disks the machine had as blocks at the change that removed it, its boot disk first. Empty only when the
    control node cannot tell."""


@dataclass(frozen=True, slots=True, kw_only=True)
class RemovedWithDisks:
    """A machine removed with its disks."""

    removed: MachineId
    disks: tuple[DiskId, ...]
    """The disks removed after it, in order."""
    left: tuple[DiskId, ...]
    """The disks it had that are still there."""


@dataclass(frozen=True, slots=True)
class DisksNotSaid(UnavailableFailure):
    """The control node did not say which disks the machine had, so none of them was removed; the machine is."""

    machine: MachineId


def _enum(message: Message, name: str) -> Any:
    return message.DESCRIPTOR.fields_by_name[name].enum_type


def _said(message: Message, name: str) -> str | None:
    """A string field with presence, None when it is not set or says nothing."""
    if not message.HasField(name):
        return None
    value: str = getattr(message, name)
    return value or None


def _stamp(message: Any) -> datetime:
    return datetime.fromtimestamp(message.seconds, timezone.utc) + timedelta(microseconds=message.nanos // 1000)


def egress_of(message: model_pb2.Egress) -> Egress:
    """A net's egress as the cluster keeps it; one that says nothing, which an older build could keep, is nothing."""
    which = message.WhichOneof("egress")
    if which == "rules":
        return tuple(_rule_of(rule) for rule in message.rules.rules)
    if which == "everything":
        return message.everything
    return False


def _rule_of(message: model_pb2.Rule) -> Rule:
    ports: list[int | PortRange] = []
    for port in message.ports:
        if port.WhichOneof("port_or_range") == "ports":
            ports.append(decode(PortRange, port.ports))
        else:
            ports.append(port.port)
    return Rule(
        action=word(_enum(message, "action"), message.action),
        to=AddressBlock(message.to),
        protocol=word(_enum(message, "protocol"), message.protocol) if message.HasField("protocol") else None,
        ports=tuple(ports),
    )


def device_of(message: model_pb2.Device) -> Device:
    if message.WhichOneof("kind") == "block":
        block = message.block
        return BlockDevice(name=block.name, disk=DiskId(block.disk), mount_at=_said(block, "mount_at"))
    net = message.net
    return NetDevice(
        name=net.name,
        network=NetworkId(net.network),
        address=MachineAddress(net.address) if net.HasField("address") and net.address else None,
        egress=egress_of(net.egress) if net.HasField("egress") else None,
        names=tuple(net.names),
    )


def shape_of(message: model_pb2.Shape) -> Shape:
    return Shape(
        cpus=message.cpus,
        memory=message.memory,
        most=decode(Most, message.most) if message.HasField("most") else None,
        kind=word(_enum(message, "kind"), message.kind),
        devices=tuple(device_of(device) for device in message.devices),
    )


def needs_of(message: Message) -> Needs:
    """What a machine or a point needs, x86-64 when the answer does not say, as for one made before rules 8."""
    if not message.HasField("needs"):
        return Needs(architecture="x86-64", interrupt_controller=None)
    return decode(Needs, getattr(message, "needs"))  # noqa: B009


def _secret_of(message: model_pb2.SecretRef) -> SecretRef:
    return SecretRef(store=StoreId(message.store), name=message.name)


def inside_of(message: model_pb2.Inside) -> MachineInside:
    run = message.run
    environment = message.environment
    env: dict[str, str | SecretRef] = {}
    for key, value in environment.env.items():
        env[key] = _secret_of(value.secret) if value.WhichOneof("env_value") == "secret" else value.value
    return MachineInside(
        command=tuple(run.command),
        args=tuple(run.args),
        workdir=_said(run, "workdir"),
        user=_said(run, "user"),
        stop_signal=_said(run, "stop_signal"),
        when_it_ends=word(_enum(run, "when_it_ends"), run.when_it_ends) if run.HasField("when_it_ends") else None,
        env=env,
        env_from=tuple(StoreId(store) for store in environment.env_from),
        files=tuple(
            SecretFile(
                path=file.path,
                secret=_secret_of(file.secret),
                mode=file.mode if file.HasField("mode") else None,
                user=_said(file, "user"),
            )
            for file in environment.files
        ),
        services=tuple(
            UsesService(
                service=ServiceName(used.service),
                config=json.loads(used.config) if used.HasField("config") and used.config else None,
            )
            for used in message.services
        ),
    )


def placed_of(message: cluster_pb2.Placed) -> Placed:
    ended = message.WhichOneof("ended")
    return Placed(
        id=MachineId(message.id),
        needs=needs_of(message),
        shape=shape_of(message.shape),
        inside=inside_of(message.inside) if message.HasField("inside") else None,
        ended=EndedCode(code=message.code)
        if ended == "code"
        else EndedSignal(signal=message.signal)
        if ended == "signal"
        else None,
        on=NodeName(message.on) if message.HasField("on") and message.on else None,
        gently=timedelta(seconds=message.gently) if message.HasField("gently") else None,
        waiting=_said(message, "waiting"),
        moving=NodeName(message.moving) if message.HasField("moving") and message.moving else None,
        held_still_at_most=timedelta(milliseconds=message.held_still_at_most)
        if message.HasField("held_still_at_most")
        else None,
        arriving=decode(Arriving, message.arriving) if message.HasField("arriving") else None,
        called_off=decode(LastCalledOff, message.called_off) if message.HasField("called_off") else None,
        from_=PointId(getattr(message, "from")) if message.HasField("from") else None,
        phase=word(_enum(message, "phase"), message.phase),
        wanted=word(_enum(message, "wanted"), message.wanted),
        name=message.name or None,
        labels=dict(message.labels),
        tags=tuple(message.tags),
        made=_stamp(message.made),
    )


def _texts(at: str, values: Sequence[str]) -> list[str]:
    if isinstance(values, str) or not isinstance(values, Sequence):
        raise TypeError(f"{at} must be a list of str, not {values!r}")
    return [_given.text(f"{at}[{index}]", one) for index, one in enumerate(values)]


def _secret_into(message: model_pb2.SecretRef, secret: object, at: str) -> None:
    if not isinstance(secret, SecretRef):
        raise TypeError(f"{at} must be a SecretRef, not {secret!r}")
    message.store = _given.text(f"{at}.store", secret.store)
    message.name = _given.text(f"{at}.name", secret.name)


def egress_into(message: model_pb2.Egress, egress: object, at: str) -> None:
    """EGRESS, as a caller gives it, written into MESSAGE."""
    if isinstance(egress, bool):
        message.everything = egress
        return
    if not isinstance(egress, (list, tuple)):
        raise TypeError(f"{at} must be True, False or a list of Rule, not {egress!r}")
    message.rules.SetInParent()
    for index, rule in enumerate(egress):
        _rule_into(message.rules.rules.add(), rule, f"{at}[{index}]")


def _rule_into(message: model_pb2.Rule, rule: object, at: str) -> None:
    if not isinstance(rule, Rule):
        raise TypeError(f"{at} must be a Rule, not {rule!r}")
    action = number(_enum(message, "action"), _given.text(f"{at}.action", rule.action), f"{at}.action")
    setattr(message, "action", action)  # noqa: B010
    message.to = _given.text(f"{at}.to", rule.to)
    if rule.protocol is not None:
        protocol = number(_enum(message, "protocol"), _given.text(f"{at}.protocol", rule.protocol), f"{at}.protocol")
        setattr(message, "protocol", protocol)  # noqa: B010
    if isinstance(rule.ports, (str, bytes)) or not isinstance(rule.ports, (list, tuple)):
        raise TypeError(f"{at}.ports must be a list, not {rule.ports!r}")
    for index, port in enumerate(rule.ports):
        given = message.ports.add()
        if isinstance(port, PortRange):
            setattr(given.ports, "from", _given.uint32(f"{at}.ports[{index}].from_", port.from_))
            given.ports.to = _given.uint32(f"{at}.ports[{index}].to", port.to)
        else:
            given.port = _given.uint32(f"{at}.ports[{index}]", port)


def device_into(message: model_pb2.Device, device: object, at: str) -> None:
    """DEVICE, as a caller gives it, written into MESSAGE; it has to have its name by then."""
    if not isinstance(device, (BlockDevice, NetDevice)):
        raise TypeError(f"{at} must be a BlockDevice or a NetDevice, not {device!r}")
    if device.name is None:
        raise TypeError(f"{at}.name must be given: add_device gives a device without one the next free name")
    if isinstance(device, BlockDevice):
        block = message.block
        block.name = _given.text(f"{at}.name", device.name)
        block.disk = ref(device.disk, f"{at}.disk")
        if device.mount_at is not None:
            block.mount_at = _given.text(f"{at}.mount_at", device.mount_at)
        return
    net = message.net
    net.name = _given.text(f"{at}.name", device.name)
    net.network = _given.text(f"{at}.network", device.network)
    if device.address is not None:
        net.address = _given.text(f"{at}.address", device.address)
    if device.egress is not None:
        egress_into(net.egress, device.egress, f"{at}.egress")
    net.names.extend(_texts(f"{at}.names", device.names))


def inside_into(
    message: model_pb2.Inside,
    *,
    command: Sequence[str] | None,
    args: Sequence[str] | None,
    workdir: str | None,
    user: str | None,
    stop_signal: str | None,
    when_it_ends: str | None,
    env: Mapping[str, str | SecretRef] | None,
    env_from: Sequence[str] | None,
    files: Sequence[SecretFile] | None,
    services: Sequence[UsesService] | None,
) -> None:
    """What an oci machine runs and is given, as a caller gives it, written into MESSAGE; what is not given is left
    out."""
    run = message.run
    if command is not None:
        run.command.extend(_texts("command", command))
    if args is not None:
        run.args.extend(_texts("args", args))
    if workdir is not None:
        run.workdir = _given.text("workdir", workdir)
    if user is not None:
        run.user = _given.text("user", user)
    if stop_signal is not None:
        run.stop_signal = _given.text("stop_signal", stop_signal)
    if when_it_ends is not None:
        ends = number(_enum(run, "when_it_ends"), _given.text("when_it_ends", when_it_ends), "when_it_ends")
        setattr(run, "when_it_ends", ends)  # noqa: B010
    environment = message.environment
    if env is not None:
        if not isinstance(env, Mapping):
            raise TypeError(f"env must be a mapping of str to str or SecretRef, not {env!r}")
        for key, value in env.items():
            _given.text("env key", key)
            if isinstance(value, SecretRef):
                _secret_into(environment.env[key].secret, value, f"env[{key!r}]")
            else:
                environment.env[key].value = _given.text(f"env[{key!r}]", value)
    if env_from is not None:
        environment.env_from.extend(refs(env_from, "env_from"))
    if files is not None:
        if isinstance(files, str) or not isinstance(files, Sequence):
            raise TypeError(f"files must be a list of SecretFile, not {files!r}")
        for index, file in enumerate(files):
            at = f"files[{index}]"
            if not isinstance(file, SecretFile):
                raise TypeError(f"{at} must be a SecretFile, not {file!r}")
            given = environment.files.add(path=_given.text(f"{at}.path", file.path))
            _secret_into(given.secret, file.secret, f"{at}.secret")
            if file.mode is not None:
                given.mode = _given.uint32(f"{at}.mode", file.mode)
            if file.user is not None:
                given.user = _given.text(f"{at}.user", file.user)
    if services is not None:
        if isinstance(services, str) or not isinstance(services, Sequence):
            raise TypeError(f"services must be a list of UsesService, not {services!r}")
        for index, used in enumerate(services):
            at = f"services[{index}]"
            if not isinstance(used, UsesService):
                raise TypeError(f"{at} must be a UsesService, not {used!r}")
            service = message.services.add(service=_given.text(f"{at}.service", used.service))
            if used.config is not None:
                service.config = json.dumps(used.config)
