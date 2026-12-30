"""The transport for asyncio: what the blocking client does another way, and nothing else.

The client itself is written once, for asyncio (virtax._async), and the blocking one is made from it by taking the
awaits out; these few things cannot be made so, and virtax._io.blocking has each of them under the same name.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
import ssl
import time
from collections.abc import AsyncIterator, Callable, Coroutine, Sequence
from typing import Any, Generic, TypeVar

import grpc
import grpc.aio

try:
    from grpc._cython import cygrpc  # type: ignore[attr-defined]
except ImportError:  # A grpcio that keeps it elsewhere: its calls are sent to through public names alone.
    cygrpc = None

# What a send the API no longer takes fails with, as this grpcio has it: none when it has not.
_REFUSED_SEND: tuple[type[BaseException], ...] = tuple(
    found for found in (getattr(cygrpc, "InternalError", None),) if isinstance(found, type)
)

Request = TypeVar("Request")
Answer = TypeVar("Answer")

RpcError = grpc.aio.AioRpcError
Metadata = tuple[tuple[str, str | bytes], ...]

# The most one answer of the control API may be, as in every client: a list of every machine is one message.
MOST_ANSWER = 1 << 30
OPTIONS = [("grpc.max_receive_message_length", MOST_ANSWER), ("grpc.http2.lookahead_bytes", 32 << 20)]

# A control node that goes silent is called no more within about six seconds: each connection to a control node is
# asked every 3 s whether its node is still there, idle or not, and one whose answer takes more than 3 s is ended, so
# that its calls fail and the next goes to another node. Every ping core sends waits 3 s at most for its answer (its
# own default is 60 s, and a ping of core's own left unanswered holds the keepalive's back that long). A ping is a few
# bytes on a connection that carries calls anyway, never a call's cost. The API as the outside reaches it is never
# pinged: what answers there is the operator's own balancer, which may count pings and end the connection for them,
# and there is no other node to move to.
PINGED = [
    *OPTIONS,
    ("grpc.keepalive_time_ms", 3_000),
    ("grpc.keepalive_timeout_ms", 3_000),
    ("grpc.keepalive_permit_without_calls", 1),
    ("grpc.http2.max_pings_without_data", 0),
    ("grpc.http2.ping_timeout_ms", 3_000),
]


class Channel:
    """One connection to one place: a control node, or the API as the outside reaches it."""

    def __init__(self, target: str, credentials: grpc.ChannelCredentials | None, *, pinged: bool) -> None:
        self.target = target
        self._loop = asyncio.get_running_loop()
        options = PINGED if pinged else OPTIONS
        if credentials is None:
            self._channel = grpc.aio.insecure_channel(target, options=options)
        else:
            self._channel = grpc.aio.secure_channel(target, credentials, options=options)

    async def ready(self, within: float) -> bool:
        """Whether the channel can carry a call, waiting for it at most WITHIN seconds."""
        try:
            await asyncio.wait_for(self._channel.channel_ready(), within)
        except (asyncio.TimeoutError, grpc.aio.AioRpcError):
            return False
        return True

    async def unary(
        self,
        path: str,
        request: Request,
        serialize: Callable[[Request], bytes],
        deserialize: Callable[[bytes], Answer],
        metadata: Metadata,
    ) -> Answer:
        call = self._channel.unary_unary(path, request_serializer=serialize, response_deserializer=deserialize)
        return await call(request, metadata=metadata)

    async def upload(
        self,
        path: str,
        requests: AsyncIterator[Request],
        serialize: Callable[[Request], bytes],
        deserialize: Callable[[bytes], Answer],
        metadata: Metadata,
    ) -> Answer:
        call = self._channel.stream_unary(path, request_serializer=serialize, response_deserializer=deserialize)
        return await call(requests, metadata=metadata)

    def stream(
        self,
        path: str,
        request: Request,
        serialize: Callable[[Request], bytes],
        deserialize: Callable[[bytes], Answer],
        metadata: Metadata,
    ) -> Streaming[Answer]:
        call = self._channel.unary_stream(path, request_serializer=serialize, response_deserializer=deserialize)
        return Streaming(call(request, metadata=metadata))

    def duplex(
        self,
        path: str,
        serialize: Callable[[Request], bytes],
        deserialize: Callable[[bytes], Answer],
        metadata: Metadata,
    ) -> Duplex[Request, Answer]:
        call = self._channel.stream_stream(path, request_serializer=serialize, response_deserializer=deserialize)
        return Duplex(call(metadata=metadata))

    async def close(self) -> None:
        await self._channel.close()

    def abandon(self) -> None:
        """Lets the channel go for one made on the loop that runs now: it is closed on its own loop when that loop
        still runs, and otherwise goes with its loop."""
        if self._loop.is_running() and not self._loop.is_closed() and self._loop is not _running():
            asyncio.run_coroutine_threadsafe(self._channel.close(), self._loop)


class Streaming(Generic[Answer]):
    """A call that answers a stream: started once the API has answered it, read item by item until it ends."""

    def __init__(self, call: grpc.aio.UnaryStreamCall[Any, Answer]) -> None:
        self._call = call

    async def started(self, within: float | None) -> bool:
        """Waits until the API has answered the call, at most WITHIN seconds when given: False when it has not."""
        return await _started(self._call, within)

    async def next(self) -> Answer | None:
        """The next item, or None once the stream has ended; a failure the stream ends with is raised."""
        item = await self._call.read()
        if item is grpc.aio.EOF:
            return None
        return item  # type: ignore[return-value]

    def cancel(self) -> None:
        self._call.cancel()


_READ = 64
"""How many answers the reader of a call without the parts below holds before it waits for them to be taken."""

_DONE = object()

_ENDED = grpc.aio.AioRpcError(
    grpc.StatusCode.UNAVAILABLE,
    grpc.aio.Metadata(),
    grpc.aio.Metadata(),
    "the call ended before all of what it answered was read",
)


async def _let_fall(sending: Coroutine[Any, Any, None]) -> None:
    """Sends, letting it fall when the send fails or the call has ended, whichever way grpc.aio says so; a
    cancellation of the task that sends is its own, and goes on."""
    writing = asyncio.ensure_future(sending)
    try:
        await asyncio.wait({writing})
    except asyncio.CancelledError:
        writing.cancel()
        raise
    if not writing.cancelled():
        writing.exception()


def sent_to_itself(call: object) -> bool:
    """Whether CALL has the parts of grpc.aio a message is sent through without ending the call when the send fails,
    each as grpcio 1.86 has it: one that lacks any of them, or has it in another shape, is sent to through public
    names alone."""
    cython = getattr(call, "_cython_call", None)
    metadata_sent = getattr(call, "_metadata_sent", None)
    return (
        callable(getattr(cython, "send_serialized_message", None))
        and callable(getattr(metadata_sent, "is_set", None))
        and callable(getattr(metadata_sent, "wait", None))
        and callable(getattr(call, "_request_serializer", None))
        and isinstance(getattr(call, "_done_writing_flag", None), bool)
        and bool(_REFUSED_SEND)
    )


def _put_last(into: asyncio.Queue[object], item: object) -> None:
    """Puts the reader's last item without waiting: when nobody reads, the oldest is let go to make room for it."""
    if into.full():
        with contextlib.suppress(asyncio.QueueEmpty):
            into.get_nowait()
    into.put_nowait(item)


class Duplex(Generic[Request, Answer]):
    """A call that is sent a stream and answers one.

    What is sent once the API has ended the call is let fall: the API ends it when what it carries is over (a
    command has ended, a tunnel's other end has closed), and what it answered up to then is read whole afterwards.
    grpc.aio's own write ends the call, for the reader too, when a send fails (it sets an internal error), so that
    what the API answered and the call's end would be lost; each message is sent to the call itself instead, and a
    send the API no longer takes ends nothing. What is sent after the end of what is sent reaches nothing, and is let
    fall as well.

    A grpcio without those parts, or with them in another shape, is sent to through its public write, whose failure
    is let fall; and the call is then read by a task of its own as its answers come, so that what has come is kept
    when a failed write ends the call.
    """

    def __init__(self, call: grpc.aio.StreamStreamCall[Request, Answer]) -> None:
        self._call = call
        self._itself = sent_to_itself(call)
        self._answers: asyncio.Queue[object] | None = None
        self._reader: asyncio.Task[None] | None = None
        self._last: object = None
        self._closing = False
        if not self._itself:
            self._reading()

    def _reading(self) -> asyncio.Queue[object]:
        """The answers as a task of their own reads them: started once, before anything is sent when it can be."""
        if self._answers is None:
            self._answers = asyncio.Queue(_READ)
            self._reader = asyncio.ensure_future(self._read(self._answers))
        return self._answers

    async def started(self, within: float | None) -> bool:
        return await _started(self._call, within)

    async def send(self, request: Request) -> None:
        if self._itself:
            try:
                await self._send_to_itself(request)
                return
            except (AttributeError, TypeError):
                self._itself = False
        if not self._call.done():
            await _let_fall(self._call.write(request))

    async def _send_to_itself(self, request: Request) -> None:
        call: Any = self._call
        if call.done() or call._done_writing_flag:
            return
        if not call._metadata_sent.is_set():
            await call._metadata_sent.wait()
            if call.done():
                return
        try:
            await call._cython_call.send_serialized_message(call._request_serializer(request))
        except _REFUSED_SEND:
            return
        except asyncio.CancelledError:
            if not call.cancelled():
                call.cancel()
            raise

    async def end(self) -> None:
        if not self._call.done():
            await _let_fall(self._call.done_writing())

    async def next(self) -> Answer | None:
        if self._itself and self._answers is None:
            item = await self._call.read()
            if item is grpc.aio.EOF:
                return None
            return item  # type: ignore[return-value]
        answers = self._reading()
        if self._last is None:
            self._last = await answers.get()
            if self._last is not _DONE and not isinstance(self._last, BaseException):
                item, self._last = self._last, None
                return item  # type: ignore[return-value]
        if isinstance(self._last, BaseException):
            raise self._last
        return None

    async def _read(self, into: asyncio.Queue[object]) -> None:
        try:
            while True:
                item = await self._call.read()
                if item is grpc.aio.EOF:
                    await into.put(_DONE)
                    return
                await into.put(item)
        except asyncio.CancelledError:
            # grpc.aio says a call a failed write ended as cancelled, and leaves the call done; a cancellation of this
            # task (by cancel, or the loop's at its end) leaves it not done, and goes on.
            if self._closing or not self._call.done():
                raise
            _put_last(into, _ENDED)
        except BaseException as error:
            _put_last(into, error)

    def cancel(self) -> None:
        self._closing = True
        if self._reader is not None:
            self._reader.cancel()
        self._call.cancel()


async def _started(call: grpc.aio.Call, within: float | None) -> bool:
    try:
        await asyncio.wait_for(call.initial_metadata(), within)
    except asyncio.TimeoutError:
        return False
    if call.done():
        code = await call.code()
        if code != grpc.StatusCode.OK:
            raise grpc.aio.AioRpcError(
                code, await call.initial_metadata(), await call.trailing_metadata(), await call.details()
            )
    return True


TIMED_OUT = object()
"""What Pending.next gives when nothing came within the time it was given."""

Item = TypeVar("Item")


class Pending(Generic[Item]):
    """The next item of a stream, waited for at most a while: a read that has not come yet stays pending for the
    next wait, so that nothing is lost and the call is not cancelled."""

    def __init__(self, items: AsyncIterator[Item]) -> None:
        self._items = items
        self._reading: asyncio.Task[tuple[bool, Item | None]] | None = None

    async def _one(self) -> tuple[bool, Item | None]:
        try:
            return (True, await self._items.__anext__())
        except StopAsyncIteration:
            return (False, None)

    async def next(self, within: float | None) -> Item | object:
        """The next item; TIMED_OUT when none came within WITHIN seconds; StopAsyncIteration at the end."""
        if self._reading is None:
            self._reading = asyncio.ensure_future(self._one())
        done, _ = await asyncio.wait({self._reading}, timeout=within)
        if not done:
            return TIMED_OUT
        reading, self._reading = self._reading, None
        more, item = reading.result()
        if not more:
            raise StopAsyncIteration
        return item

    def cancel(self) -> None:
        if self._reading is not None:
            self._reading.cancel()
            self._reading = None


T = TypeVar("T")


def spawn(work: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
    """WORK on its own, while the caller goes on."""
    return asyncio.ensure_future(work)


async def finished(task: asyncio.Task[T]) -> T:
    """What TASK did, once it has done it; what failed it fails here."""
    return await task


def stop(task: asyncio.Task[T]) -> None:
    """TASK called off, if it has not done its work."""
    task.cancel()


def _running() -> asyncio.AbstractEventLoop | None:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


def loop() -> object:
    """The event loop the call runs on: a client's channels serve the loop they were made on alone, and are made again
    for another (asyncio.run twice, or a test runner's loop for each test)."""
    return asyncio.get_running_loop()


def lock() -> asyncio.Lock:
    """What one call holds while it opens the client, so that two at once open it once."""
    return asyncio.Lock()


async def sleep(seconds: float) -> None:
    await asyncio.sleep(seconds)


def monotonic() -> float:
    return time.monotonic()


async def resolve(name: str) -> list[str]:
    """Every address of NAME in DNS, IPv4 and IPv6, in the order the resolver gives them; none when it has none."""
    try:
        found = await asyncio.get_running_loop().getaddrinfo(name, None, type=socket.SOCK_STREAM)
    except OSError:
        return []
    return _addresses(found)


def _addresses(found: Sequence[tuple[object, object, object, object, tuple[object, ...]]]) -> list[str]:
    seen: list[str] = []
    for *_, address in found:
        host = str(address[0])
        if host not in seen:
            seen.append(host)
    return seen


async def certificate(host: str, port: int, roots: bytes | None) -> str | None:
    """Why the API at HOST refuses TLS here: "untrusted" or "misnamed", or None when it does not or cannot be told."""
    return await asyncio.get_running_loop().run_in_executor(None, _certificate, host, port, roots)


def _certificate(host: str, port: int, roots: bytes | None) -> str | None:
    context = ssl.create_default_context(cadata=roots.decode() if roots is not None else None)
    try:
        with (
            socket.create_connection((host, port), timeout=2) as raw,
            context.wrap_socket(raw, server_hostname=host),
        ):
            return None
    except ssl.SSLCertVerificationError as refused:
        return "misnamed" if refused.verify_code == 62 else "untrusted"
    except OSError:
        return None
