"""The files inside a machine: client.fs."""

from __future__ import annotations

import builtins
from collections.abc import AsyncIterable, AsyncIterator

from google.protobuf.message import Message

from virtax import _given
from virtax._common import pieces, ref
from virtax._convert import decode
from virtax._proto.virtax.control import fs_pb2
from virtax._types.fs import Entry, Read, Sent
from virtax._types.inside import Chunk

from ._wire import AsyncStream, AsyncWire, Method
from .inside import MachineRef

_FS = "virtax.control.fs.Fs"
READ = Method(_FS, "Read", fs_pb2.ReadRequest, fs_pb2.Read)
WRITE = Method(_FS, "Write", fs_pb2.WriteRequest, fs_pb2.Entry)
STAT = Method(_FS, "Stat", fs_pb2.StatRequest, fs_pb2.Entry)
LIST = Method(_FS, "List", fs_pb2.ListRequest, fs_pb2.Entry)
MKDIR = Method(_FS, "Mkdir", fs_pb2.MkdirRequest, fs_pb2.Entry)
REMOVE = Method(_FS, "Remove", fs_pb2.RemoveRequest, fs_pb2.RemoveAnswer)
RENAME = Method(_FS, "Rename", fs_pb2.RenameRequest, fs_pb2.Entry)
REALPATH = Method(_FS, "Realpath", fs_pb2.RealpathRequest, fs_pb2.RealpathAnswer)

Path = str | bytes
"""A path inside the machine: bytes, so that any name works, also one that is not valid UTF-8, or a str, sent as
UTF-8 (a str os.fsdecode made of such a name goes back as it was). A path that does not start with a slash starts in
the home directory of the machine's user."""


def _path(field: str, path: object) -> bytes:
    if isinstance(path, str):
        return path.encode("utf-8", "surrogateescape")
    if isinstance(path, (bytes, bytearray, memoryview)):
        return bytes(path)
    raise TypeError(f"{field} must be bytes or a str, not {path!r}")


def _user(request: Message, user: str | None) -> None:
    if user is not None:
        setattr(request, "user", _given.text("user", user))  # noqa: B010


def _read(message: fs_pb2.Read) -> Read:
    which = message.WhichOneof("read")
    if which == "entry":
        return decode(Entry, message.entry)
    if which == "end":
        return Sent(sent=message.end.sent)
    return Chunk(bytes=message.bytes)


class AsyncFs:
    """The files inside a machine. Each call is done as `user`, a user of the machine, when it is given; else as the
    user the machine's command runs as."""

    def __init__(self, wire: AsyncWire) -> None:
        self._wire = wire

    async def read(
        self,
        machine: MachineRef,
        path: Path,
        *,
        offset: int | None = None,
        length: int | None = None,
        user: str | None = None,
    ) -> AsyncStream[Read]:
        """The contents of a regular file inside the machine, or the part of it asked for: first its entry, then its
        bytes, then how many were sent."""
        request = fs_pb2.ReadRequest(machine=ref(machine, "machine"), path=_path("path", path))
        if offset is not None:
            request.offset = _given.uint64("offset", offset)
        if length is not None:
            request.length = _given.uint64("length", length)
        _user(request, user)
        return await self._wire.stream(READ, request, _read)

    async def write(
        self,
        machine: MachineRef,
        path: Path,
        bytes: builtins.bytes | AsyncIterable[builtins.bytes],
        *,
        mode: int | None = None,
        size: int | None = None,
        user: str | None = None,
    ) -> Entry:
        """Replaces a file's contents with what arrives, all at once, making the directories missing on the way, and
        answers the file as written. BYTES is all of it, or the pieces of it as they come; with `size`, the write
        says how many bytes it sends, and fewer or more is refused (SizeMismatch)."""
        start = fs_pb2.WriteStart(machine=ref(machine, "machine"), path=_path("path", path))
        if mode is not None:
            start.mode = _given.uint32("mode", mode)
        if size is not None:
            start.size = _given.uint64("size", size)
        _user(start, user)
        if isinstance(bytes, str) or not isinstance(bytes, (builtins.bytes, bytearray, memoryview, AsyncIterable)):
            raise TypeError(f"bytes must be bytes or an iterable of bytes, not {bytes!r}")
        return decode(Entry, await self._wire.upload(WRITE, _written(start, bytes)))

    async def stat(self, machine: MachineRef, path: Path, *, user: str | None = None) -> Entry:
        """What is at the path inside the machine."""
        request = fs_pb2.StatRequest(machine=ref(machine, "machine"), path=_path("path", path))
        _user(request, user)
        return decode(Entry, await self._wire.unary(STAT, request))

    async def list(self, machine: MachineRef, path: Path, *, user: str | None = None) -> AsyncStream[Entry]:
        """The entries of a directory inside the machine, one level."""
        request = fs_pb2.ListRequest(machine=ref(machine, "machine"), path=_path("path", path))
        _user(request, user)
        return await self._wire.stream(LIST, request, lambda one: decode(Entry, one))

    async def mkdir(
        self, machine: MachineRef, path: Path, *, mode: int | None = None, user: str | None = None
    ) -> Entry:
        """Makes a directory inside the machine, and every directory missing on the way."""
        request = fs_pb2.MkdirRequest(machine=ref(machine, "machine"), path=_path("path", path))
        if mode is not None:
            request.mode = _given.uint32("mode", mode)
        _user(request, user)
        return decode(Entry, await self._wire.unary(MKDIR, request))

    async def remove(
        self, machine: MachineRef, path: Path, *, recursive: bool | None = None, user: str | None = None
    ) -> builtins.bytes:
        """Removes a file or a symlink inside the machine, or an empty directory; with `recursive`, a directory and
        everything in it. Without `recursive` a directory with anything in it is refused as NotEmpty. Answers the path
        removed."""
        request = fs_pb2.RemoveRequest(machine=ref(machine, "machine"), path=_path("path", path))
        if recursive is not None:
            request.recursive = _given.flag("recursive", recursive)
        _user(request, user)
        return (await self._wire.unary(REMOVE, request)).removed

    async def rename(
        self,
        machine: MachineRef,
        from_: Path,
        to: Path,
        *,
        overwrite: bool | None = None,
        user: str | None = None,
    ) -> Entry:
        """Moves what is at one path inside the machine to another, in one step. Answers what is now at `to`."""
        request = fs_pb2.RenameRequest(machine=ref(machine, "machine"), to=_path("to", to))
        setattr(request, "from", _path("from", from_))
        if overwrite is not None:
            request.overwrite = _given.flag("overwrite", overwrite)
        _user(request, user)
        return decode(Entry, await self._wire.unary(RENAME, request))

    async def realpath(self, machine: MachineRef, path: Path, *, user: str | None = None) -> builtins.bytes:
        """The path inside the machine with its symlinks followed and its . and .. taken out."""
        request = fs_pb2.RealpathRequest(machine=ref(machine, "machine"), path=_path("path", path))
        _user(request, user)
        return (await self._wire.unary(REALPATH, request)).path


async def _written(
    start: fs_pb2.WriteStart, given: builtins.bytes | AsyncIterable[builtins.bytes]
) -> AsyncIterator[fs_pb2.WriteRequest]:
    yield fs_pb2.WriteRequest(start=start)
    if isinstance(given, (builtins.bytes, bytearray, memoryview)):
        for piece in pieces(given):
            yield fs_pb2.WriteRequest(chunk=fs_pb2.Chunk(bytes=piece))
        return
    index = 0
    async for one in given:
        if not isinstance(one, (builtins.bytes, bytearray, memoryview)):
            raise TypeError(f"bytes[{index}] must be bytes, not {one!r}")
        index += 1
        for piece in pieces(one):
            yield fs_pb2.WriteRequest(chunk=fs_pb2.Chunk(bytes=piece))
