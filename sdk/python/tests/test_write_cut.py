"""A write whose bytes fail before they end changes nothing in the machine: the SDK cuts the call, never ends it as
if the bytes were whole, whichever client makes it."""

from __future__ import annotations

import asyncio
import sys
import threading
import time
from collections.abc import AsyncIterator, Iterator

import grpc
import pytest

import virtax
from virtax._proto.virtax.control import fs_pb2

from .fake import serving

# How long a write that ended cleanly waits to hear that it was cancelled instead.
CUT_HEARD = 1.0


class Machine:
    """What a write left in the machine's file: replaced only by a write whose bytes ended, never by one cut."""

    def __init__(self) -> None:
        self.file = b"k" * 3893
        self.ended: str | None = None
        self.done = threading.Event()


def _writes(machine: Machine) -> object:
    def taking(requests: Iterator[bytes], context: grpc.ServicerContext) -> fs_pb2.Entry:
        arrived = b""
        try:
            for raw in requests:
                request = fs_pb2.WriteRequest.FromString(raw)
                if request.WhichOneof("request") == "chunk":
                    arrived += request.chunk.bytes
        except Exception:
            machine.ended = "cut"
            machine.done.set()
            raise
        # grpc-python's server ends the request iterator on the caller's cancel as on its half-close, and marks the
        # call cancelled a moment later: a cancel fires the call's callback at once, a half-close only once this
        # handler returns, so a clean end is taken as one only when nothing fires within the bound.
        cut = threading.Event()
        if not context.add_callback(cut.set) or cut.wait(CUT_HEARD) or not context.is_active():
            machine.ended = "cut"
            machine.done.set()
            return fs_pb2.Entry()
        machine.file = arrived
        machine.ended = "whole"
        machine.done.set()
        return fs_pb2.Entry(size=len(arrived))

    return taking


class Unreadable(Exception):
    pass


def test_a_write_whose_bytes_fail_halfway_is_cut_and_changes_nothing() -> None:
    machine = Machine()

    def given() -> Iterator[bytes]:
        yield b"a" * 1000
        time.sleep(0.2)
        raise Unreadable("the source failed")

    with serving() as (fake, at), virtax.Client(at) as client:
        fake.sent_in("virtax.control.fs.Fs/Write", _writes(machine))  # type: ignore[arg-type]
        with pytest.raises(Unreadable):
            client.fs.write("mch_1", "/data", given())
        machine.done.wait(5)
    assert machine.ended != "whole"
    assert machine.file == b"k" * 3893


def test_asyncio_a_write_whose_bytes_fail_halfway_is_cut_and_changes_nothing() -> None:
    machine = Machine()

    async def given() -> AsyncIterator[bytes]:
        yield b"a" * 1000
        await asyncio.sleep(0.2)
        raise Unreadable("the source failed")

    async def run() -> None:
        with serving() as (fake, at):
            fake.sent_in("virtax.control.fs.Fs/Write", _writes(machine))  # type: ignore[arg-type]
            async with virtax.AsyncClient(at) as client:
                with pytest.raises(Unreadable):
                    await client.fs.write("mch_1", "/data", given())
            machine.done.wait(5)

    asyncio.run(run())
    assert machine.ended != "whole"
    assert machine.file == b"k" * 3893


def test_asyncio_a_write_cancelled_while_its_input_has_not_failed_is_cancelled() -> None:
    """Only an input that failed is given back for a cut: a caller that gives the write up itself is told cancelled."""
    machine = Machine()
    stalled = asyncio.Event()

    async def given() -> AsyncIterator[bytes]:
        yield b"a" * 1000
        stalled.set()
        await asyncio.sleep(3600)
        yield b"never"

    async def run() -> None:
        with serving() as (fake, at):
            fake.sent_in("virtax.control.fs.Fs/Write", _writes(machine))  # type: ignore[arg-type]
            async with virtax.AsyncClient(at) as client:
                writing = asyncio.ensure_future(client.fs.write("mch_1", "/data", given()))
                await asyncio.wait_for(stalled.wait(), 5)
                writing.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await writing
            machine.done.wait(5)

    asyncio.run(run())
    assert machine.ended != "whole"
    assert machine.file == b"k" * 3893


@pytest.mark.skipif(sys.version_info < (3, 11), reason="Python 3.10 cannot tell a caller's cancel from grpc's")
def test_asyncio_a_write_cancelled_by_its_caller_after_its_input_failed_is_cancelled() -> None:
    """A caller that gives the write up is told cancelled, even when its input has failed meanwhile: its own cancel
    is never swallowed, so a timeout or a task group waiting for it sees it come back."""
    machine = Machine()
    writing: asyncio.Task[virtax.Entry] | None = None

    async def given() -> AsyncIterator[bytes]:
        yield b"a" * 1000
        assert writing is not None
        writing.cancel()
        raise Unreadable("the source failed")

    async def run() -> None:
        nonlocal writing
        with serving() as (fake, at):
            fake.sent_in("virtax.control.fs.Fs/Write", _writes(machine))  # type: ignore[arg-type]
            async with virtax.AsyncClient(at) as client:
                writing = asyncio.create_task(client.fs.write("mch_1", "/data", given()))
                with pytest.raises(asyncio.CancelledError):
                    await writing
            machine.done.wait(5)

    asyncio.run(run())
    assert machine.ended != "whole"
    assert machine.file == b"k" * 3893
