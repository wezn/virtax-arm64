"""What client.disk takes and answers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from .._ids import DiskId, ImageName, NodeName

__all__ = ["Architecture", "Disk", "ImageSays", "Pinned"]

Architecture = Literal["x86-64", "arm64"]


@dataclass(frozen=True, slots=True, kw_only=True)
class ImageSays:
    """What an OCI image itself says to run: what a machine gets for whatever it does not set."""

    image: ImageName
    command: tuple[str, ...]
    args: tuple[str, ...]
    env: dict[str, str]
    workdir: str | None
    user: str | None
    stop_signal: str | None


@dataclass(frozen=True, slots=True, kw_only=True)
class Pinned:
    """How far the cluster has got with keeping a pinned disk or point on every worker that could run a machine made
    from it."""

    on: tuple[NodeName, ...]
    """The workers that have all of it on their own disks now."""
    workers: int
    """How many workers it is to be on: those it was pinned to, or else every worker of its architecture the cluster
    has. It is on all of them when `on` names that many, and on none yet while there is no such worker."""
    waiting: str | None
    """Why a worker has not all of it yet, in plain words, when that is known: it is being fetched, or that worker's
    own disk has no room for it."""
    to: tuple[NodeName, ...]
    """The workers it is pinned to, when it was pinned to some and not to all; none when it is pinned to every one."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Disk:
    """A disk.

    A machine's flush of it is answered as soon as the storage server on its worker has the write, in memory, and the
    worker pushes it to the pool in the background.

    A word of the API this SDK does not know, as a newer cluster may send, is given as the number it is sent as,
    in text ("7"); the wire's first value, where the wire names it so, as "unspecified".
    """

    id: DiskId
    size: int
    """In bytes."""
    ready: bool
    """False while the disk is still being made, as a disk from an image is until the image has been turned into a
    block."""
    frozen: bool
    """A frozen disk never changes: it can be copied, and no machine can have it as a block. The disks of a point are
    frozen."""
    says: ImageSays | None
    """Kept with a disk that was made from an OCI image, and with every copy of it."""
    failed: str | None
    """Why the disk could not be made; such a disk never becomes ready."""
    name: str | None
    """What a person calls the thing. Any number of things can have the same name: only the id tells them apart."""
    labels: dict[str, str]
    """Keys, each with one value."""
    tags: tuple[str, ...]
    """Plain words; a thing has a tag or does not, however often it was given."""
    made: datetime
    """When the thing was made."""
    waiting: str | None
    """Why the disk is not ready yet, in plain words, when that is known: its image is being fetched, the pool has no
    room for it, a worker that has it is not answering. Whoever finds the reason says it; it is gone once the disk is
    ready."""
    doubtful: str | None
    """Why what the disk holds cannot be vouched for: a layer it shares was told whole naming a place in the pool that
    another layer holds, so what that layer wrote there may be another layer's. Such a disk is not copied and no machine
    is started from it (DiskInDoubt), from rules 5. From the rules that hold it, it is put to no new use either: no
    machine is made with it, it is plugged into none, and no machine that has it is captured. A machine that has it
    runs on."""
    lost: str | None
    """The worker whose local store does not have the disk's newest writes, as it said: such a disk can be removed and
    is not used (DiskLost) unless that worker's store comes back with them. From rules 12."""
    architecture: Architecture | str | None
    """For a disk made from an OCI image: the architecture of the image's variant it was made of, and so of the
    programs it holds; kept with every copy of it. A disk made empty or from a URL has none. From rules 8."""
    pinned: Pinned | None
    """There when the disk is pinned: how far the cluster has got with keeping it on every worker."""
