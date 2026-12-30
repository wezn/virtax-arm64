"""The failures of the control API: one of six classes, each holding the API's own failure with its fields.

A failure is raised as the exception of its class (Invalid, Forbidden, Missing, Conflict, Exhausted, Unavailable),
all of them a VirtaxError. Its `failure` is the API's own failure, read from the detail the API sent and never from its
words, so that a match on it gives that failure's fields:

    try:
        client.disk.get("dsk_1")
    except virtax.Missing as error:
        match error.failure:
            case virtax.NoSuchDisk(disk=disk):
                ...

str() of the exception is the API's own sentence, for a person; repr() is all of it, for someone looking for a fault.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping
from dataclasses import dataclass
from typing import ClassVar, Literal

from ._ids import (
    CertificateId,
    CredentialId,
    DiskId,
    GatewayId,
    HostId,
    KeyId,
    MachineId,
    NetworkId,
    NodeName,
    PointId,
    StoreId,
    ZoneId,
)

__all__ = [
    "AddressTaken",
    "ApiUnreachable",
    "BadPath",
    "BootBlockStays",
    "Busy",
    "CannotFollow",
    "CannotProveWildcard",
    "CertificateInUse",
    "CertificateRefused",
    "Closed",
    "Conflict",
    "ConflictFailure",
    "ConnectionLost",
    "CrossDevice",
    "Denied",
    "DiskFrozen",
    "DiskHeld",
    "DiskInDoubt",
    "DiskInUse",
    "DiskLost",
    "DiskNotLetGo",
    "DiskNotWhole",
    "ExecNameTaken",
    "Exhausted",
    "ExhaustedFailure",
    "Exists",
    "Forbidden",
    "ForbiddenFailure",
    "GicV2Processors",
    "HostNameTaken",
    "InOwnAddresses",
    "Invalid",
    "InvalidFailure",
    "IoError",
    "IsDirectory",
    "IssuerNotHttps",
    "KeyTwice",
    "Loop",
    "MadeByCluster",
    "Mismatch",
    "Missing",
    "MissingFailure",
    "NameInUse",
    "NameTwice",
    "NeedsPerson",
    "NetConnected",
    "NetworkInUse",
    "NeverReady",
    "NoAddress",
    "NoAddressFree",
    "NoApi",
    "NoEndpointThere",
    "NoFirmwareThere",
    "NoFreePort",
    "NoInit",
    "NoInterruptControllerThere",
    "NoIssuer",
    "NoLeader",
    "NoLicense",
    "NoProvider",
    "NoRangeGiven",
    "NoRoom",
    "NoRoomToPin",
    "NoSpace",
    "NoSuchAttempt",
    "NoSuchCertificate",
    "NoSuchCredential",
    "NoSuchDevice",
    "NoSuchDisk",
    "NoSuchExec",
    "NoSuchGateway",
    "NoSuchGuestService",
    "NoSuchHost",
    "NoSuchHostService",
    "NoSuchIssuer",
    "NoSuchKey",
    "NoSuchMachine",
    "NoSuchNetwork",
    "NoSuchNode",
    "NoSuchPairing",
    "NoSuchPoint",
    "NoSuchPort",
    "NoSuchRange",
    "NoSuchRecord",
    "NoSuchSecret",
    "NoSuchService",
    "NoSuchSshKey",
    "NoSuchStore",
    "NoSuchUser",
    "NoSuchZone",
    "NoTargets",
    "NoTargetsMissing",
    "NodeNameTaken",
    "NodeNameTooLong",
    "NotABlock",
    "NotACertificate",
    "NotAKey",
    "NotAName",
    "NotAPort",
    "NotASignal",
    "NotASpan",
    "NotAStep",
    "NotATarget",
    "NotAVni",
    "NotAdmitted",
    "NotAnApi",
    "NotArriving",
    "NotBuilt",
    "NotConnected",
    "NotCovered",
    "NotDirectory",
    "NotDrained",
    "NotEmpty",
    "NotForPorts",
    "NotFound",
    "NotGiven",
    "NotHeard",
    "NotInAddresses",
    "NotInApi",
    "NotInRange",
    "NotInZone",
    "NotIssued",
    "NotMoving",
    "NotOfTheNetwork",
    "NotReady",
    "NotRegular",
    "NotSettled",
    "NotSmaller",
    "NotTaken",
    "NotWorker",
    "NothingListens",
    "NothingToRun",
    "OtherArchitecture",
    "OtherRegistry",
    "OutcomeUnknown",
    "OutsideZones",
    "OverLimit",
    "OverLimitWhat",
    "OverMost",
    "PointFailed",
    "PoolFull",
    "PortNotGiven",
    "PortTaken",
    "RangeTaken",
    "ReadOnly",
    "Refused",
    "ReservedInTheFabric",
    "RuleNotRead",
    "RuleNotReadWhat",
    "RulesNotAgreed",
    "RunsThere",
    "SecretInUse",
    "SizeMismatch",
    "StoreInUse",
    "TimedOut",
    "TooLong",
    "TooManyProcessors",
    "TooManyWaiting",
    "Unavailable",
    "UnavailableFailure",
    "Unneeded",
    "Unproven",
    "Unreachable",
    "Unrecognized",
    "VirtaxError",
    "WorkerNotAtAnIpv4Address",
    "WorkerOtherArchitecture",
    "WrongPhase",
    "ZoneInUse",
    "ZoneTaken",
]

OverLimitWhat = Literal["name", "labels", "key", "value", "tags", "tag", "rules", "from", "names", "targets", "what"]
RuleNotReadWhat = Literal["action", "to", "protocol", "ports"]
NoTargetsMissing = Literal["unspecified", "import", "export"]


class Failure:
    """What the control API, or the SDK where the API could not be asked, says went wrong."""

    __slots__ = ()
    names: ClassVar[tuple[str, ...]] = ()


class InvalidFailure(Failure):
    """A failure of the class invalid."""

    __slots__ = ()


class ForbiddenFailure(Failure):
    """A failure of the class forbidden."""

    __slots__ = ()


class MissingFailure(Failure):
    """A failure of the class missing."""

    __slots__ = ()


class ConflictFailure(Failure):
    """A failure of the class conflict."""

    __slots__ = ()


class ExhaustedFailure(Failure):
    """A failure of the class exhausted."""

    __slots__ = ()


class UnavailableFailure(Failure):
    """A failure of the class unavailable."""

    __slots__ = ()


@dataclass(frozen=True, slots=True)
class AddressTaken(ConflictFailure):
    """Another net in the cluster has the address."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.AddressTaken",)
    address: str


@dataclass(frozen=True, slots=True)
class BootBlockStays(ConflictFailure):
    """A machine cannot lose the block it starts from."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.BootBlockStays",)
    block: str


@dataclass(frozen=True, slots=True)
class Busy(ConflictFailure):
    """The path is in use, as a mount point is."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.Busy",)
    path: bytes


@dataclass(frozen=True, slots=True)
class CannotFollow(ConflictFailure):
    """The node's build cannot apply the rules the cluster has agreed to."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.CannotFollow",)
    applies: Applies | None
    agreed: int


@dataclass(frozen=True, slots=True)
class CertificateInUse(ConflictFailure):
    """Hosts still show the certificate."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.CertificateInUse",)
    certificate: CertificateId


@dataclass(frozen=True, slots=True)
class CrossDevice(ConflictFailure):
    """The two paths are on different file systems."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.CrossDevice",)
    path: bytes


@dataclass(frozen=True, slots=True)
class DiskFrozen(ConflictFailure):
    """A frozen disk can be copied, and no machine can have it as a block: copy it and give the copy."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.DiskFrozen",)
    disk: DiskId


@dataclass(frozen=True, slots=True)
class DiskHeld(ConflictFailure):
    """A point still has the disk."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.DiskHeld",)
    disk: DiskId
    point: PointId


@dataclass(frozen=True, slots=True)
class DiskInDoubt(ConflictFailure):
    """What the disk holds cannot be vouched for: a layer it shares names a place in the pool that another layer
    holds."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.DiskInDoubt",)
    disk: DiskId


@dataclass(frozen=True, slots=True)
class DiskInUse(ConflictFailure):
    """A machine has the disk as a block."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.DiskInUse",)
    disk: DiskId
    machine: MachineId


@dataclass(frozen=True, slots=True)
class DiskLost(ConflictFailure):
    """The disk's newest writes were on a worker whose local store does not have them: it can be removed, and is not
    used unless that worker's store comes back with them."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.DiskLost",)
    disk: DiskId
    worker: NodeName


@dataclass(frozen=True, slots=True)
class DiskNotLetGo(ConflictFailure):
    """A worker has not let the disk go yet."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.DiskNotLetGo",)
    disk: DiskId
    worker: NodeName


@dataclass(frozen=True, slots=True)
class DiskNotWhole(ConflictFailure):
    """The disk was let go by a move that did not finish, and its newest writes were never made whole in the pool."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.DiskNotWhole",)
    disk: DiskId
    worker: NodeName | None


@dataclass(frozen=True, slots=True)
class ExecNameTaken(ConflictFailure):
    """A command of that name runs in the machine already."""

    names: ClassVar[tuple[str, ...]] = ("virtax.init.ExecNameTaken",)
    exec: str


@dataclass(frozen=True, slots=True)
class Exists(ConflictFailure):
    """Something is at this path already."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.Exists",)
    path: bytes


@dataclass(frozen=True, slots=True)
class HostNameTaken(ConflictFailure):
    """Another host has this name in DNS."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.HostNameTaken",)
    hostname: str


@dataclass(frozen=True, slots=True)
class IsDirectory(ConflictFailure):
    """This is a directory."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.IsDirectory",)
    path: bytes


@dataclass(frozen=True, slots=True)
class KeyTwice(ConflictFailure):
    """The gateway has this key already."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.KeyTwice",)
    key: KeyId


@dataclass(frozen=True, slots=True)
class MadeByCluster(ConflictFailure):
    """The cluster made this record, and only the cluster changes it."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.MadeByCluster",)
    name: str
    kind: RecordKind


@dataclass(frozen=True, slots=True)
class Mismatch(ConflictFailure):
    """The devices do not line up with the point the machine is to start from."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.Mismatch",)
    device: str


@dataclass(frozen=True, slots=True)
class NameInUse(ConflictFailure):
    """The machine has a block or a net of this name already."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NameInUse",)
    name: str


@dataclass(frozen=True, slots=True)
class NetConnected(ConflictFailure):
    """The net is on a connected network, which the outside reaches through the fabric it is connected to."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NetConnected",)
    machine: MachineId
    net: str


@dataclass(frozen=True, slots=True)
class NetworkInUse(ConflictFailure):
    """Machines still have nets on the network."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NetworkInUse",)
    network: NetworkId


@dataclass(frozen=True, slots=True)
class NeverReady(ConflictFailure):
    """The disk could not be made."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NeverReady",)
    disk: DiskId
    why: str


@dataclass(frozen=True, slots=True)
class NoEndpointThere(ConflictFailure):
    """The worker the machine is on has no endpoint in the fabric with a session up."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoEndpointThere",)
    node: NodeName


@dataclass(frozen=True, slots=True)
class NoInit(ConflictFailure):
    """Nothing of virtax runs inside an efi machine."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoInit",)
    machine: MachineId


@dataclass(frozen=True, slots=True)
class NotArriving(ConflictFailure):
    """The machine is not between two workers."""

    names: ClassVar[tuple[str, ...]] = (
        "virtax.cluster.NotArriving",
        "virtax.control.machine.NotArriving",
    )
    machine: MachineId


@dataclass(frozen=True, slots=True)
class NotConnected(ConflictFailure):
    """The network is not connected to anything outside the cluster."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NotConnected",)
    network: NetworkId


@dataclass(frozen=True, slots=True)
class NotDirectory(ConflictFailure):
    """A part of the path is not a directory."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.NotDirectory",)
    path: bytes


@dataclass(frozen=True, slots=True)
class NotDrained(ConflictFailure):
    """The worker still has machines on it."""

    names: ClassVar[tuple[str, ...]] = (
        "virtax.cluster.NotDrained",
        "virtax.control.cluster.NotDrained",
    )
    node: NodeName


@dataclass(frozen=True, slots=True)
class NotEmpty(ConflictFailure):
    """The directory is not empty."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.NotEmpty",)
    path: bytes


@dataclass(frozen=True, slots=True)
class NotHeard(ConflictFailure):
    """The worker the machine moved to has not said whether it runs the machine."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.machine.NotHeard",)
    machine: MachineId
    on: str


@dataclass(frozen=True, slots=True)
class NotMoving(ConflictFailure):
    """The machine is not moving."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NotMoving",)
    machine: MachineId


@dataclass(frozen=True, slots=True)
class NotReady(ConflictFailure):
    """It is still being made."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NotReady",)
    disk: DiskId | None
    point: PointId | None


@dataclass(frozen=True, slots=True)
class NotRegular(ConflictFailure):
    """Only a regular file can be read or written this way."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.NotRegular",)
    path: bytes


@dataclass(frozen=True, slots=True)
class OtherArchitecture(ConflictFailure):
    """The boot disk is of another architecture than the machine."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.OtherArchitecture",)
    disk: DiskId
    disk_architecture: Architecture
    machine: Architecture


@dataclass(frozen=True, slots=True)
class PointFailed(ConflictFailure):
    """The point could not be kept, and never becomes ready."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.PointFailed",)
    point: PointId
    why: str


@dataclass(frozen=True, slots=True)
class PortTaken(ConflictFailure):
    """The port is taken."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.PortTaken",)
    port: int
    address: str | None


@dataclass(frozen=True, slots=True)
class RangeTaken(ConflictFailure):
    """The range shares addresses with another network's range, or holds an address a net already has."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.RangeTaken",)
    range: str
    network: NetworkId | None
    address: str | None


@dataclass(frozen=True, slots=True)
class ReadOnly(ConflictFailure):
    """The file system cannot be written."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.ReadOnly",)
    path: bytes


@dataclass(frozen=True, slots=True)
class RunsThere(ConflictFailure):
    """The worker the machine moved to runs it."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.RunsThere",)
    machine: MachineId
    on: str


@dataclass(frozen=True, slots=True)
class SecretInUse(ConflictFailure):
    """Something still refers to the secret."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.SecretInUse",)
    secret: SecretRef | None


@dataclass(frozen=True, slots=True)
class StoreInUse(ConflictFailure):
    """Something still refers to a secret in the store."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.StoreInUse",)
    store: StoreId


@dataclass(frozen=True, slots=True)
class WorkerOtherArchitecture(ConflictFailure):
    """The worker is of another architecture than what is pinned."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.WorkerOtherArchitecture",)
    worker: NodeName
    architecture: Architecture
    pinned: Architecture


@dataclass(frozen=True, slots=True)
class WrongPhase(ConflictFailure):
    """The machine cannot do this in the phase it is in."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.WrongPhase",)
    phase: Phase
    toward: Phase | None


@dataclass(frozen=True, slots=True)
class ZoneInUse(ConflictFailure):
    """Hosts or certificates still use names in the zone."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.ZoneInUse",)
    zone: ZoneId


@dataclass(frozen=True, slots=True)
class ZoneTaken(ConflictFailure):
    """Another zone already covers this name, or a name under it."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.ZoneTaken",)
    zone: ZoneId


@dataclass(frozen=True, slots=True)
class NoAddressFree(ExhaustedFailure):
    """No address of the machines' block is free."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoAddressFree",)
    block: str


@dataclass(frozen=True, slots=True)
class TooManyWaiting(ExhaustedFailure):
    """Too many sign-ins or pairings are waiting; ask again later."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.access.TooManyWaiting",)


@dataclass(frozen=True, slots=True)
class NoFreePort(ExhaustedFailure):
    """No port is free."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoFreePort",)
    address: str | None


@dataclass(frozen=True, slots=True)
class NoRoom(ExhaustedFailure):
    """No worker has room for the machine."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoRoom",)
    why: str | None
    lacks: tuple[Lacking, ...]


@dataclass(frozen=True, slots=True)
class NoRoomToPin(ExhaustedFailure):
    """A worker's own disk has no room to keep all of it."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoRoomToPin",)
    worker: NodeName
    lacks: int


@dataclass(frozen=True, slots=True)
class NoSpace(ExhaustedFailure):
    """The file system is full."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.NoSpace",)
    path: bytes


@dataclass(frozen=True, slots=True)
class PoolFull(ExhaustedFailure):
    """The pool has no room left to hand out."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.PoolFull",)


@dataclass(frozen=True, slots=True)
class Denied(ForbiddenFailure):
    """The machine's user may not do this here."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.Denied",)
    path: bytes


@dataclass(frozen=True, slots=True)
class NeedsPerson(ForbiddenFailure):
    """Only a person who is signed in can do this, not an API key."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.access.NeedsPerson",)


@dataclass(frozen=True, slots=True)
class NotAdmitted(ForbiddenFailure):
    """The provider vouches for this person, and the configuration does not let them in."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.access.NotAdmitted",)
    email: str


@dataclass(frozen=True, slots=True)
class ReservedInTheFabric(ForbiddenFailure):
    """The routed network or one of the route targets is reserved in the cluster's configuration, and no network may
    name it."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.ReservedInTheFabric",)
    vni: int | None
    targets: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Unproven(ForbiddenFailure):
    """The call does not prove who is calling."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.access.Unproven",)


@dataclass(frozen=True, slots=True)
class BadPath(InvalidFailure):
    """This is not a path: it is empty or has a zero byte in it."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.BadPath",)


@dataclass(frozen=True, slots=True)
class CannotProveWildcard(InvalidFailure):
    """An ACME issuer proving over HTTP cannot get a certificate for a wildcard."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.CannotProveWildcard",)
    hostname: str


@dataclass(frozen=True, slots=True)
class GicV2Processors(InvalidFailure):
    """A machine with a gic-v2 has at most 8 processors."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.GicV2Processors",)
    cpus: int


@dataclass(frozen=True, slots=True)
class TooManyProcessors(InvalidFailure):
    """A machine has at most 64 processors: it was asked for more, to start with or as the most it may be grown to."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.TooManyProcessors",)
    cpus: int


@dataclass(frozen=True, slots=True)
class InOwnAddresses(InvalidFailure):
    """The range of a connected network shares addresses with the addresses the cluster gives its own machines."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.InOwnAddresses",)
    range: str
    addresses: str


@dataclass(frozen=True, slots=True)
class Loop(InvalidFailure):
    """Symlinks on the path lead in a circle."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.Loop",)
    path: bytes


@dataclass(frozen=True, slots=True)
class NodeNameTooLong(InvalidFailure):
    """A node's name is longer than a name in DNS may be: a join under it is refused before anything is proposed."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NodeNameTooLong",)
    length: int
    most: int


@dataclass(frozen=True, slots=True)
class WorkerNotAtAnIpv4Address(InvalidFailure):
    """A worker joins at an IPv4 address, as the packet path to its machines is IPv4: a join of a worker at a host
    name or an IPv6 address is refused before anything is proposed."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.WorkerNotAtAnIpv4Address",)
    at: str


@dataclass(frozen=True, slots=True)
class NameTwice(InvalidFailure):
    """Two devices of a machine have the same name."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NameTwice",)
    name: str


@dataclass(frozen=True, slots=True)
class NoInterruptControllerThere(InvalidFailure):
    """Only an arm64 machine has an interrupt controller to choose."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoInterruptControllerThere",)
    architecture: Architecture


@dataclass(frozen=True, slots=True)
class NoIssuer(InvalidFailure):
    """No certificate and no issuer were given, and the configuration names no default issuer."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoIssuer",)


@dataclass(frozen=True, slots=True)
class NoRangeGiven(InvalidFailure):
    """A connected network needs a range of its own."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoRangeGiven",)


@dataclass(frozen=True, slots=True)
class NoSuchUser(InvalidFailure):
    """The machine has no such user."""

    names: ClassVar[tuple[str, ...]] = (
        "virtax.control.fs.NoSuchUser",
        "virtax.init.NoSuchUser",
    )
    user: str


@dataclass(frozen=True, slots=True)
class NoTargets(InvalidFailure):
    """A connected network imports at least one route target and exports at least one."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoTargets",)
    missing: NoTargetsMissing


@dataclass(frozen=True, slots=True)
class NotABlock(InvalidFailure):
    """This is not a block of addresses."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NotABlock",)
    block: str


@dataclass(frozen=True, slots=True)
class NotACertificate(InvalidFailure):
    """The secrets do not hold a certificate and the key that goes with it."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NotACertificate",)
    certificate: SecretRef | None
    key: SecretRef | None


@dataclass(frozen=True, slots=True)
class NotAKey(InvalidFailure):
    """This is not a public key in OpenSSH's form."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NotAKey",)


@dataclass(frozen=True, slots=True)
class NotAName(InvalidFailure):
    """This is not a name DNS allows."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NotAName",)
    name: str


@dataclass(frozen=True, slots=True)
class NotAPort(InvalidFailure):
    """This is not a port, or not a span of ports."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.port.NotAPort",)
    port: int | None
    ports: PortRange | None


@dataclass(frozen=True, slots=True)
class NotASignal(InvalidFailure):
    """This is not the name of a signal."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NotASignal",)
    signal: str


@dataclass(frozen=True, slots=True)
class NotASpan(InvalidFailure):
    """The longest a machine may be held still is more than nothing."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.machine.NotASpan",)
    held_still_at_most: int


@dataclass(frozen=True, slots=True)
class NotAStep(InvalidFailure):
    """A running machine's memory changes in steps of 128 MiB from what it started with."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NotAStep",)
    below: int
    above: int | None


@dataclass(frozen=True, slots=True)
class NotATarget(InvalidFailure):
    """This is not a route target."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NotATarget",)
    target: str


@dataclass(frozen=True, slots=True)
class NotAVni(InvalidFailure):
    """This is not a number a fabric knows a routed network by."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NotAVni",)
    vni: int


@dataclass(frozen=True, slots=True)
class NotCovered(InvalidFailure):
    """The certificate does not cover the host's name in DNS."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NotCovered",)
    certificate: CertificateId
    hostname: str


@dataclass(frozen=True, slots=True)
class NotForPorts(InvalidFailure):
    """The range's addresses are for hosts, and none of their ports is given out."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NotForPorts",)
    range: str


@dataclass(frozen=True, slots=True)
class NotGiven(InvalidFailure):
    """The request leaves out a field the operation needs."""

    names: ClassVar[tuple[str, ...]] = ("virtax.NotGiven",)
    field: str


@dataclass(frozen=True, slots=True)
class NotInAddresses(InvalidFailure):
    """The range is not within the addresses the cluster gives machines, or holds the gateway's address."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NotInAddresses",)
    range: str
    addresses: str


@dataclass(frozen=True, slots=True)
class NotInRange(InvalidFailure):
    """The address is not one of the range's."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NotInRange",)
    address: str


@dataclass(frozen=True, slots=True)
class NotInZone(InvalidFailure):
    """The name is not in the zone."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NotInZone",)
    name: str
    zone: ZoneId


@dataclass(frozen=True, slots=True)
class NotIssued(InvalidFailure):
    """Only a certificate from an issuer can be got anew."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NotIssued",)
    certificate: CertificateId


@dataclass(frozen=True, slots=True)
class NotOfTheNetwork(InvalidFailure):
    """The address is not one of the network's range."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NotOfTheNetwork",)
    address: str
    range: str


@dataclass(frozen=True, slots=True)
class NotSmaller(InvalidFailure):
    """A disk can be made larger, never smaller."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NotSmaller",)
    size: int


@dataclass(frozen=True, slots=True)
class NotTaken(InvalidFailure):
    """The text is not a license this cluster takes."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.license.NotTaken",)
    why: Rejection


@dataclass(frozen=True, slots=True)
class NotWorker(InvalidFailure):
    """The node is not a worker."""

    names: ClassVar[tuple[str, ...]] = (
        "virtax.cluster.NotWorker",
        "virtax.control.cluster.NotWorker",
    )
    node: NodeName


@dataclass(frozen=True, slots=True)
class NothingToRun(InvalidFailure):
    """No command was given, and the boot disk was not made from an image that says what to run."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NothingToRun",)
    disk: DiskId


@dataclass(frozen=True, slots=True)
class OtherRegistry(InvalidFailure):
    """The credential is for another registry than the image's."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.OtherRegistry",)
    credential: CredentialId
    registry: str
    image: str


@dataclass(frozen=True, slots=True)
class OutsideZones(InvalidFailure):
    """An issuer that proves over DNS can only get names in the cluster's zones."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.OutsideZones",)
    hostname: str


@dataclass(frozen=True, slots=True)
class OverLimit(InvalidFailure):
    """A name, a label or a tag is longer than it may be, or there are too many of something."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.OverLimit",)
    what: OverLimitWhat


@dataclass(frozen=True, slots=True)
class OverMost(InvalidFailure):
    """More than the machine can be grown to."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.OverMost",)
    most: Most | None


@dataclass(frozen=True, slots=True)
class PortNotGiven(InvalidFailure):
    """The range never gives out this port."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.PortNotGiven",)
    range: str
    port: int


@dataclass(frozen=True, slots=True)
class Refused(InvalidFailure):
    """The provider's answer does not vouch for anyone."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.access.Refused",)


@dataclass(frozen=True, slots=True)
class RuleNotRead(InvalidFailure):
    """A part of a rule cannot be read."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.RuleNotRead",)
    rule: int
    what: RuleNotReadWhat


@dataclass(frozen=True, slots=True)
class SizeMismatch(InvalidFailure):
    """Fewer or more bytes arrived than the write said it would send."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.SizeMismatch",)
    said: int
    arrived: int


@dataclass(frozen=True, slots=True)
class TooLong(InvalidFailure):
    """A name on the path is too long."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.TooLong",)
    path: bytes


@dataclass(frozen=True, slots=True)
class Unneeded(InvalidFailure):
    """A host that passes TLS through has no certificate."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.Unneeded",)
    host: HostId | None


@dataclass(frozen=True, slots=True)
class NoLicense(MissingFailure):
    """The cluster has no license."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.license.NoLicense",)


@dataclass(frozen=True, slots=True)
class NoSuchAttempt(MissingFailure):
    """No such sign-in is under way; it may have taken too long."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.access.NoSuchAttempt",)


@dataclass(frozen=True, slots=True)
class NoSuchCertificate(MissingFailure):
    """No such certificate."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoSuchCertificate",)
    certificate: CertificateId


@dataclass(frozen=True, slots=True)
class NoSuchCredential(MissingFailure):
    """No such registry credential."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoSuchCredential",)
    credential: CredentialId


@dataclass(frozen=True, slots=True)
class NoSuchDevice(MissingFailure):
    """The machine has no block or net of this name."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoSuchDevice",)
    name: str


@dataclass(frozen=True, slots=True)
class NoSuchDisk(MissingFailure):
    """No such disk."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoSuchDisk",)
    disk: DiskId


@dataclass(frozen=True, slots=True)
class NoSuchExec(MissingFailure):
    """No command of that name is kept in the machine."""

    names: ClassVar[tuple[str, ...]] = ("virtax.init.NoSuchExec",)
    exec: str


@dataclass(frozen=True, slots=True)
class NoSuchGateway(MissingFailure):
    """No such gateway."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoSuchGateway",)
    gateway: GatewayId


@dataclass(frozen=True, slots=True)
class NoSuchGuestService(MissingFailure):
    """The configuration has no such guest service."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoSuchGuestService",)
    service: str


@dataclass(frozen=True, slots=True)
class NoSuchHost(MissingFailure):
    """No such host."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoSuchHost",)
    host: HostId


@dataclass(frozen=True, slots=True)
class NoSuchHostService(MissingFailure):
    """The configuration has no such host service."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoSuchHostService",)
    service: str


@dataclass(frozen=True, slots=True)
class NoSuchIssuer(MissingFailure):
    """The configuration has no such issuer."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoSuchIssuer",)
    issuer: str


@dataclass(frozen=True, slots=True)
class NoSuchKey(MissingFailure):
    """No such API key."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.access.NoSuchKey",)
    key: KeyId


@dataclass(frozen=True, slots=True)
class NoSuchMachine(MissingFailure):
    """No such machine."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoSuchMachine",)
    machine: MachineId


@dataclass(frozen=True, slots=True)
class NoSuchNetwork(MissingFailure):
    """No such network."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoSuchNetwork",)
    network: NetworkId


@dataclass(frozen=True, slots=True)
class NoSuchNode(MissingFailure):
    """No such node."""

    names: ClassVar[tuple[str, ...]] = (
        "virtax.cluster.NoSuchNode",
        "virtax.control.cluster.NoSuchNode",
    )
    node: NodeName


@dataclass(frozen=True, slots=True)
class NoSuchPairing(MissingFailure):
    """No program is waiting with this code; it may have taken too long."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.access.NoSuchPairing",)


@dataclass(frozen=True, slots=True)
class NoSuchPoint(MissingFailure):
    """No such point."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoSuchPoint",)
    point: PointId


@dataclass(frozen=True, slots=True)
class NoSuchPort(MissingFailure):
    """No such public port."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoSuchPort",)
    port: str


@dataclass(frozen=True, slots=True)
class NoSuchRange(MissingFailure):
    """No such range."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoSuchRange",)
    range: str


@dataclass(frozen=True, slots=True)
class NoSuchRecord(MissingFailure):
    """The zone has no such record."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoSuchRecord",)
    name: str
    kind: RecordKind


@dataclass(frozen=True, slots=True)
class NoSuchSecret(MissingFailure):
    """No such secret."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoSuchSecret",)
    secret: SecretRef | None


@dataclass(frozen=True, slots=True)
class NoSuchService(MissingFailure):
    """The machine has no such guest service."""

    names: ClassVar[tuple[str, ...]] = ("virtax.init.NoSuchService",)
    service: str


@dataclass(frozen=True, slots=True)
class NoSuchSshKey(MissingFailure):
    """The gateway has no such key."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoSuchSshKey",)
    key: KeyId


@dataclass(frozen=True, slots=True)
class NoSuchStore(MissingFailure):
    """No such secret store."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoSuchStore",)
    store: StoreId


@dataclass(frozen=True, slots=True)
class NoSuchZone(MissingFailure):
    """No such zone."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoSuchZone",)
    zone: ZoneId


@dataclass(frozen=True, slots=True)
class NotFound(MissingFailure):
    """Nothing is at this path."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.NotFound",)
    path: bytes


@dataclass(frozen=True, slots=True)
class NothingListens(MissingFailure):
    """Nothing listens there inside the machine."""

    names: ClassVar[tuple[str, ...]] = ("virtax.init.NothingListens",)


@dataclass(frozen=True, slots=True)
class IoError(UnavailableFailure):
    """The disk under the file system failed."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.fs.IoError",)
    path: bytes


@dataclass(frozen=True, slots=True)
class NoFirmwareThere(UnavailableFailure):
    """Efi machines of arm64 are not there yet: the firmware for them is not part of virtax."""

    names: ClassVar[tuple[str, ...]] = ("virtax.machine.NoFirmwareThere",)
    architecture: Architecture


@dataclass(frozen=True, slots=True)
class NoLeader(UnavailableFailure):
    """No control node is leading right now."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NoLeader",)


@dataclass(frozen=True, slots=True)
class NoProvider(UnavailableFailure):
    """The configuration names no provider to sign in with."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.access.NoProvider",)


@dataclass(frozen=True, slots=True)
class IssuerNotHttps(UnavailableFailure):
    """The configured issuer is not reached over https: sign-in through it is refused."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.access.IssuerNotHttps",)


@dataclass(frozen=True, slots=True)
class NotBuilt(UnavailableFailure):
    """This build of the cluster does not have what this needs."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.machine.NotBuilt",)
    what: str


@dataclass(frozen=True, slots=True)
class NotSettled(UnavailableFailure):
    """The worker the machine moved to answers and cannot say yet whether it runs the machine."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.machine.NotSettled",)
    machine: MachineId
    on: str


@dataclass(frozen=True, slots=True)
class OutcomeUnknown(UnavailableFailure):
    """Whether the change was made is not known."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.OutcomeUnknown",)
    why: str


@dataclass(frozen=True, slots=True)
class RulesNotAgreed(UnavailableFailure):
    """The cluster's nodes do not all run a build that can do this yet."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.machine.RulesNotAgreed",)
    needs: int
    agreed: int
    waits_for: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Unreachable(UnavailableFailure):
    """The machine's worker, or init in the machine, does not answer."""

    names: ClassVar[tuple[str, ...]] = ("virtax.control.inside.Unreachable",)
    machine: MachineId


@dataclass(frozen=True, slots=True)
class NodeNameTaken(ConflictFailure):
    """A control node of the cluster has this name."""

    names: ClassVar[tuple[str, ...]] = ("virtax.cluster.NodeNameTaken",)
    node: NodeName


# What the SDK says itself, where the control API could not be asked or did not answer: under the words the
# TypeScript SDK gives the same failures.


@dataclass(frozen=True, slots=True)
class NoApi(InvalidFailure):
    """No API was given, and VIRTAX_API is not set."""


@dataclass(frozen=True, slots=True)
class NotAnApi(InvalidFailure):
    """What was given as the API is not https:// and a name in DNS, written without a port or a path."""

    api: str


@dataclass(frozen=True, slots=True)
class NoAddress(UnavailableFailure):
    """The API's name has no address in DNS."""

    api: str


@dataclass(frozen=True, slots=True)
class ApiUnreachable(UnavailableFailure):
    """No control node of the API answers."""


@dataclass(frozen=True, slots=True)
class ConnectionLost(UnavailableFailure):
    """The connection broke before the answer came: whether the call was carried out is not known."""


@dataclass(frozen=True, slots=True)
class CertificateRefused(UnavailableFailure):
    """The API shows a certificate that is not trusted here, or one for another name."""

    misnamed: bool


@dataclass(frozen=True, slots=True)
class TimedOut(UnavailableFailure):
    """The call took longer than it was given; a wait whose events did not start in time has asked for nothing."""


@dataclass(frozen=True, slots=True)
class NotInApi(UnavailableFailure):
    """The API does not do this yet."""


@dataclass(frozen=True, slots=True)
class Closed(UnavailableFailure):
    """The client is closed."""


@dataclass(frozen=True, slots=True)
class Unrecognized(Failure):
    """A failure this SDK does not know: one a newer cluster has, by the name of its detail and the detail's fields."""

    name: str | None
    fields: Mapping[str, object] = dataclasses.field(default_factory=dict)


class VirtaxError(Exception):
    """A call that failed: the class of the failure is the exception's class, the failure itself is `failure`."""

    failure: Failure
    reason: str

    def __init__(self, failure: Failure, reason: str) -> None:
        super().__init__(reason)
        self.failure = failure
        self.reason = reason

    def __str__(self) -> str:
        return self.reason

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.failure!r}, reason={self.reason!r})"


class Invalid(VirtaxError):
    """The request cannot be carried out as it is: something in it is wrong."""

    failure: InvalidFailure | Unrecognized


class Forbidden(VirtaxError):
    """The caller may not do this."""

    failure: ForbiddenFailure | Unrecognized


class Missing(VirtaxError):
    """What the request names does not exist."""

    failure: MissingFailure | Unrecognized


class Conflict(VirtaxError):
    """What the request asks for conflicts with how things are now."""

    failure: ConflictFailure | Unrecognized


class Exhausted(VirtaxError):
    """Something the request needs has run out."""

    failure: ExhaustedFailure | Unrecognized


class Unavailable(VirtaxError):
    """The cluster cannot do this now."""

    failure: UnavailableFailure | Unrecognized


CLASSES: dict[str, type[VirtaxError]] = {
    "invalid": Invalid,
    "forbidden": Forbidden,
    "missing": Missing,
    "conflict": Conflict,
    "exhausted": Exhausted,
    "unavailable": Unavailable,
}

FAMILIES: dict[type[Failure], type[VirtaxError]] = {
    InvalidFailure: Invalid,
    ForbiddenFailure: Forbidden,
    MissingFailure: Missing,
    ConflictFailure: Conflict,
    ExhaustedFailure: Exhausted,
    UnavailableFailure: Unavailable,
}


def raised(failure: Failure, reason: str) -> VirtaxError:
    """The exception of FAILURE's class, holding it; an unrecognized failure is unavailable."""
    for family, error in FAMILIES.items():
        if isinstance(failure, family):
            return error(failure, reason)
    return Unavailable(failure, reason)


def by_name() -> dict[str, type[Failure]]:
    """Every failure of the control API by the name of its detail."""
    found: dict[str, type[Failure]] = {}
    for one in list(globals().values()):
        if isinstance(one, type) and issubclass(one, Failure):
            for name in one.names:
                found[name] = one
    return found


# The types some failures hold, imported last: their modules build on the failures above.
from ._types.cluster import Applies  # noqa: E402
from ._types.disk import Architecture  # noqa: E402
from ._types.license import Rejection  # noqa: E402
from ._types.machine import Lacking, Most, Phase  # noqa: E402
from ._types.port import PortRange  # noqa: E402
from ._types.secret import SecretRef  # noqa: E402
from ._types.zone import RecordKind  # noqa: E402
