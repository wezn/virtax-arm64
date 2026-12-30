"""The blocking transport: what virtax._io.aio does for asyncio, under the same names, for a client that blocks."""

from __future__ import annotations

import queue
import socket
import threading
import time
from collections.abc import Callable, Iterator
from typing import Generic, TypeVar, cast

import grpc

from .aio import OPTIONS, PINGED, _addresses, _certificate

Request = TypeVar("Request")
Answer = TypeVar("Answer")

RpcError = grpc.RpcError
Metadata = tuple[tuple[str, str | bytes], ...]


class Channel:
    """One connection to one place: a control node, or the API as the outside reaches it."""

    def __init__(self, target: str, credentials: grpc.ChannelCredentials | None, *, pinged: bool) -> None:
        self.target = target
        options = PINGED if pinged else OPTIONS
        if credentials is None:
            self._channel = grpc.insecure_channel(target, options=options)
        else:
            self._channel = grpc.secure_channel(target, credentials, options=options)

    def ready(self, within: float) -> bool:
        future = grpc.channel_ready_future(self._channel)
        try:
            future.result(timeout=within)
        except grpc.FutureTimeoutError:
            return False
        finally:
            future.cancel()
        return True

    def unary(
        self,
        path: str,
        request: Request,
        serialize: Callable[[Request], bytes],
        deserialize: Callable[[bytes], Answer],
        metadata: Metadata,
    ) -> Answer:
        call = self._channel.unary_unary(path, request_serializer=serialize, response_deserializer=deserialize)
        return call(request, metadata=metadata)

    def upload(
        self,
        path: str,
        requests: Iterator[Request],
        serialize: Callable[[Request], bytes],
        deserialize: Callable[[bytes], Answer],
        metadata: Metadata,
    ) -> Answer:
        call = self._channel.stream_unary(path, request_serializer=serialize, response_deserializer=deserialize)
        return call(requests, metadata=metadata)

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
        return Duplex(lambda requests: call(requests, metadata=metadata))

    def abandon(self) -> None:
        self.close()

    def close(self) -> None:
        # gRPC polls a channel's state on a thread of its own for up to 0.2 s after the last wait for it to be ready,
        # and a channel closed under it says so on that thread: the close waits for it to have stopped, a moment.
        state = getattr(self._channel, "_connectivity_state", None)
        for _ in range(10):
            if state is None or not getattr(state, "polling", False):
                break
            time.sleep(0.05)
        self._channel.close()


class Streaming(Generic[Answer]):
    """A call that answers a stream: started once the API has answered it, read item by item until it ends."""

    def __init__(self, call: object) -> None:
        self._call = call

    def started(self, within: float | None) -> bool:
        return _started(self._call, within)

    def next(self) -> Answer | None:
        try:
            return next(cast(Iterator[Answer], self._call))
        except StopIteration:
            return None

    def cancel(self) -> None:
        cast(grpc.Call, self._call).cancel()


_END = object()


class Duplex(Generic[Request, Answer]):
    """A call that is sent a stream and answers one: what is sent goes through a queue the call reads from."""

    def __init__(self, start: Callable[[Iterator[Request]], object]) -> None:
        self._sent: queue.Queue[object] = queue.Queue()
        self._call = start(cast(Iterator[Request], iter(self._sent.get, _END)))

    def started(self, within: float | None) -> bool:
        return _started(self._call, within)

    def send(self, request: Request) -> None:
        self._sent.put(request)

    def end(self) -> None:
        self._sent.put(_END)

    def next(self) -> Answer | None:
        try:
            return next(cast(Iterator[Answer], self._call))
        except StopIteration:
            return None

    def cancel(self) -> None:
        self._sent.put(_END)
        cast(grpc.Call, self._call).cancel()


def _started(call: object, within: float | None) -> bool:
    answered = cast(grpc.Call, call)
    if within is None:
        answered.initial_metadata()
    else:
        waiting = threading.Thread(target=answered.initial_metadata, daemon=True)
        waiting.start()
        waiting.join(within)
        if waiting.is_alive():
            return False
    future = cast("grpc.Future[object]", call)
    if future.done() and answered.code() != grpc.StatusCode.OK:
        raise cast(grpc.RpcError, call)
    return True


TIMED_OUT = object()

Item = TypeVar("Item")


class Pending(Generic[Item]):
    """The next item of a stream, waited for at most a while: a thread of its own reads the stream, and an item that
    has not come yet is there for the next wait."""

    def __init__(self, items: Iterator[Item]) -> None:
        self._items = items
        self._read: queue.Queue[tuple[bool, Item | None] | BaseException] = queue.Queue()
        self._reader: threading.Thread | None = None

    def _reading(self) -> None:
        try:
            for item in self._items:
                self._read.put((True, item))
            self._read.put((False, None))
        except BaseException as failed:
            self._read.put(failed)

    def next(self, within: float | None) -> Item | object:
        if self._reader is None:
            self._reader = threading.Thread(target=self._reading, daemon=True)
            self._reader.start()
        try:
            got = self._read.get(timeout=within)
        except queue.Empty:
            return TIMED_OUT
        if isinstance(got, BaseException):
            raise got
        more, item = got
        if not more:
            raise StopIteration
        return item

    def cancel(self) -> None:
        return None


T = TypeVar("T")


def spawn(work: T) -> T:
    """The blocking client's work is done as it is called: a send puts what it sends in the call's queue, and never
    waits on what the other end reads."""
    return work


def finished(task: T) -> T:
    """What the work did, done already: see spawn."""
    return task


def stop(task: object) -> None:
    """Nothing is left to call off: see spawn."""


def loop() -> object:
    """None: a blocking client's channels serve every call, from any thread."""
    return None


def lock() -> threading.Lock:
    return threading.Lock()


def sleep(seconds: float) -> None:
    time.sleep(seconds)


def monotonic() -> float:
    return time.monotonic()


def resolve(name: str) -> list[str]:
    try:
        found = socket.getaddrinfo(name, None, type=socket.SOCK_STREAM)
    except OSError:
        return []
    return _addresses(list(found))


def certificate(host: str, port: int, roots: bytes | None) -> str | None:
    return _certificate(host, port, roots)
