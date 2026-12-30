"""A call given up by its caller at any moment ends as given up, and one given up before it was sent asks nothing of
the cluster (client/client.ts). In the asyncio client a call is given up by cancelling the task that awaits it, and a
task cancelled at once never reaches its wire: nothing is sent. The blocking client's calls cannot be given up by their
caller, only bounded by the API's own deadlines, so the sentence has nothing more to ask of it."""

from __future__ import annotations

import asyncio
import contextlib
import threading
import time
from collections.abc import Callable, Iterator

import grpc
import pytest
from google.protobuf.message import Message

import virtax
from virtax._dial import dialing
from virtax._proto.virtax.control import inside_pb2

from .fake import serving


def test_asyncio_a_call_cancelled_just_after_it_is_made_asks_nothing_and_ends_cancelled() -> None:
    async def run() -> None:
        with serving() as (fake, at):
            async with virtax.AsyncClient(at) as client:
                # A first call brings the connection up, whatever it is answered.
                with contextlib.suppress(virtax.VirtaxError):
                    await client.machine.get("mch_m1")
                moving = asyncio.ensure_future(client.machine.move("mch_m1"))
                moving.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await moving

                async def follow() -> None:
                    async for _ in await client.inside.logs("mch_m1", follow=True):
                        pass

                following = asyncio.ensure_future(follow())
                following.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(following, 2)
                await asyncio.sleep(0.2)
            assert fake.called("virtax.control.machine.Machine/Move") == []
            assert fake.called("virtax.control.inside.Inside/Logs") == []

    asyncio.run(run())


def _answers_once_then_holds(answer: Message, ended: threading.Event) -> Callable[..., Iterator[Message]]:
    """A stream that answers ANSWER, then holds until its caller goes: ENDED is set when the call is cancelled."""

    def answering(_: object, context: grpc.ServicerContext) -> Iterator[Message]:
        context.add_callback(ended.set)
        yield answer
        while context.is_active():
            time.sleep(0.02)

    return answering


def test_asyncio_a_call_cancelled_once_it_has_answered_ends_then_and_there() -> None:
    """Given up once under way (a followed log that has answered, a command that has written), the call ends at the
    other end at once, with no `with` block or close: cancelling the task that reads it is enough."""

    async def run() -> None:
        logs_ended, exec_ended = threading.Event(), threading.Event()
        with serving() as (fake, at):
            fake.answer(
                "virtax.control.inside.Inside/Logs",
                _answers_once_then_holds(inside_pb2.Line(line="ready"), logs_ended),
            )
            written = inside_pb2.Written(output=b"hello")
            fake.both_ways("virtax.control.inside.Inside/Exec", _answers_once_then_holds(written, exec_ended))
            async with virtax.AsyncClient(at) as client:
                lines = await client.inside.logs("mch_m1", follow=True)
                first: asyncio.Queue[object] = asyncio.Queue()

                async def follow() -> None:
                    async for line in lines:
                        await first.put(line)

                following = asyncio.ensure_future(follow())
                await asyncio.wait_for(first.get(), 5)
                following.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await following
                assert await asyncio.to_thread(logs_ended.wait, 2), "the followed log ends at the other end"

                command = await client.inside.exec("mch_m1", ["cat"])

                async def read() -> None:
                    async for said in command:
                        await first.put(said)

                reading = asyncio.ensure_future(read())
                await asyncio.wait_for(first.get(), 5)
                reading.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await reading
                assert await asyncio.to_thread(exec_ended.wait, 2), "the command's call ends at the other end"

    asyncio.run(run())


def test_asyncio_a_call_cancelled_while_it_waits_for_its_connection_ends_at_once() -> None:
    """Given up while the client waits for a connection (its API gone away under it), the call ends then, not when
    the connection is next tried."""

    async def run() -> None:
        with serving() as (_, at):
            client = virtax.AsyncClient(at)
            with contextlib.suppress(virtax.VirtaxError):
                await client.machine.get("mch_m1")
            gone = dialing.port
        # serving() gives the port back to whatever was dialed before it, in the whole suite a live stand-in control:
        # the client keeps dialing the fake's own port, where nothing answers now, for the rest of this test.
        before, dialing.port = dialing.port, gone
        try:
            moving = asyncio.ensure_future(client.machine.move("mch_m1"))
            await asyncio.sleep(0.1)
            started = time.monotonic()
            moving.cancel()
            with pytest.raises(asyncio.CancelledError):
                await moving
            assert time.monotonic() - started < 0.3
        finally:
            dialing.port = before
            await client.aclose()

    asyncio.run(run())
