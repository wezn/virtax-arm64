"""The calls of the control API, as one client makes them: where it reaches the API, the leader it follows, the proof
every call carries, a leader's change waited out, and each failure read as the API's own."""

from __future__ import annotations

import asyncio
import re
import sys
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Generic, TypeVar

import grpc
from google.protobuf.message import Message

from virtax import _status
from virtax._dial import dialing
from virtax._failures import (
    ApiUnreachable,
    CertificateRefused,
    Closed,
    ConnectionLost,
    NoAddress,
    NotAnApi,
    TimedOut,
    VirtaxError,
    raised,
)
from virtax._io import aio as io
from virtax._proto.virtax.control import cluster_pb2

Request = TypeVar("Request", bound=Message)
Answer = TypeVar("Answer", bound=Message)
Item = TypeVar("Item")

LEADER_WAIT = 10.0
"""How long a call refused because no control node leads is made again before the caller is given that failure."""
FIRST_PAUSE = 0.2
LONGEST_PAUSE = 1.0
FOLLOWED_WITHIN = 1.0
"""How long a leader's own address is given to answer before calls go on through the node that told of it."""

HTTPS = "https://"
_LABEL = re.compile(r"^(?!-)[A-Za-z0-9-]{1,63}(?<!-)$")


@dataclass(frozen=True)
class Method(Generic[Request, Answer]):
    """One operation of the control API: its service, its name and the messages it takes and answers."""

    service: str
    name: str
    request: type[Request]
    answer: type[Answer]

    @property
    def path(self) -> str:
        return f"/{self.service}/{self.name}"

    def serialize(self, request: Request) -> bytes:
        return request.SerializeToString()

    def deserialize(self, data: bytes) -> Answer:
        return self.answer.FromString(data)


def outside_host(api: str) -> str | None:
    """The name of the API as the outside reaches it, for an API given as https:// and a name; None for one that is
    the cluster's own name or a control node's address. Anything else after https:// is refused."""
    if not api.startswith(HTTPS):
        return None
    host = api[len(HTTPS) :].removesuffix("/")
    labels = host.removesuffix(".").split(".")
    named = (
        0 < len(host) <= 253
        and all(_LABEL.match(label) for label in labels)
        and not all(label.isdigit() for label in labels)
    )
    if not named:
        raise raised(NotAnApi(api), f"{api} is not https:// and a name in DNS, written without a port or a path")
    return host


def _target(address: str, port: int) -> str:
    return f"[{address}]:{port}" if ":" in address else f"{address}:{port}"


def _no_leader(error: io.RpcError) -> bool:
    if error.code() != grpc.StatusCode.UNAVAILABLE:
        return False
    return _status.detail_name(_status.detail(error.trailing_metadata())) == "virtax.cluster.NoLeader"


class _Waiting:
    """How long one call may still wait a change of leader out, and the pause before it is made again."""

    def __init__(self) -> None:
        self._started = io.monotonic()
        self._pause = FIRST_PAUSE

    def left(self) -> float:
        return self._started + LEADER_WAIT - io.monotonic()

    def again(self, error: io.RpcError) -> float | None:
        if not _no_leader(error) or self.left() < self._pause:
            return None
        pause = self._pause
        self._pause = min(self._pause * 2, LONGEST_PAUSE)
        return pause


NODES = Method("virtax.control.cluster.Cluster", "Nodes", cluster_pb2.NodesRequest, cluster_pb2.NodesAnswer)


class AsyncWire:
    """The connection of one client: opened by its first call, closed with the client."""

    def __init__(self, api: str, proof: str | None) -> None:
        self.api = api
        self._outside = outside_host(api)
        self._metadata: tuple[tuple[str, str], ...] = (("authorization", f"Bearer {proof}"),) if proof else ()
        self._channels: dict[str, io.Channel] = {}
        self._known: list[str] = []
        self._next = 0
        self._leader: str | None = None
        self._opened = False
        self._closed = False
        self._opening = io.lock()
        self._loop: object = None

    async def _open(self) -> None:
        if self._closed:
            raise raised(Closed(), "the client is closed")
        running = io.loop()
        if running is not self._loop:
            self._loop = running
            self._opening = io.lock()
            abandoned, self._channels = list(self._channels.values()), {}
            for channel in abandoned:
                channel.abandon()
        if self._opened:
            return
        async with self._opening:
            if self._opened:
                return
            if self._outside is not None:
                if dialing.outside_fake is None and not await io.resolve(self._outside):
                    raise raised(NoAddress(self.api), f"{self.api} has no address")
                self._opened = True
                return
            self._known = await io.resolve(self.api)
            if not self._known:
                raise raised(NoAddress(self.api), f"{self.api} has no address")
            self._opened = True
        await self._find_leader()

    async def _find_leader(self) -> None:
        """The leader, followed once its own address answers; from behind a tunnel or a proxy it may not, and calls
        then go on through the node that told of it."""
        if self._outside is not None:
            return
        try:
            nodes = await self.unary(NODES, cluster_pb2.NodesRequest())
        except VirtaxError:
            self._leader = None
            return
        leader = next((one for one in nodes.controls if nodes.HasField("leader") and one.name == nodes.leader), None)
        found = await io.resolve(leader.at) if leader is not None else []
        at = found[0] if found else None
        if at is not None and (at in self._known or await self._channel_to(at).ready(FOLLOWED_WITHIN)):
            self._leader = at
        else:
            self._leader = None

    def _channel_to(self, address: str) -> io.Channel:
        target = _target(address, dialing.port)
        channel = self._channels.get(target)
        if channel is None:
            channel = io.Channel(target, None, pinged=True)
            self._channels[target] = channel
        return channel

    def _channel(self) -> io.Channel:
        if self._outside is not None:
            if dialing.outside_fake is not None:
                target, credentials = _target(dialing.outside_fake, dialing.outside_port), None
            else:
                port = dialing.outside_port
                target = self._outside if port == 443 else f"{self._outside}:{port}"
                credentials = grpc.ssl_channel_credentials(root_certificates=dialing.outside_roots)
            channel = self._channels.get(target)
            if channel is None:
                channel = io.Channel(target, credentials, pinged=False)
                self._channels[target] = channel
            return channel
        address = self._leader or self._known[self._next % len(self._known)]
        return self._channel_to(address)

    def _move_on(self) -> None:
        if self._leader is not None:
            self._leader = None
        else:
            self._next += 1

    async def _ready(self, waiting: _Waiting) -> io.Channel:
        probed = False
        while True:
            channel = self._channel()
            within = min(waiting.left(), 1.0)
            if within > 0 and await channel.ready(within):
                return channel
            if self._outside is not None and dialing.outside_fake is None and not probed:
                probed = True
                refused = await io.certificate(self._outside, dialing.outside_port, dialing.outside_roots)
                if refused is not None:
                    shown = (
                        "a certificate for another name"
                        if refused == "misnamed"
                        else "a certificate that is not trusted here"
                    )
                    raise raised(CertificateRefused(refused == "misnamed"), f"the API at {self._outside} shows {shown}")
            if self._closed or waiting.left() <= 0:
                at = (
                    "no control node of the API answers"
                    if self._outside is None
                    else f"the API at {self._outside} does not answer"
                )
                raise raised(ApiUnreachable(), at)
            if self._outside is None:
                self._move_on()

    def failed(self, error: io.RpcError) -> VirtaxError:
        """ERROR as the failure the API sent; one that is not the API's (the connection broke) moves to another
        control node and finds the leader again."""
        trailers = error.trailing_metadata()
        if error.code() == grpc.StatusCode.UNAVAILABLE and _status.detail(trailers) is None:
            if self._outside is None:
                self._move_on()
            at = "a control node" if self._outside is None else f"the API at {self._outside}"
            return raised(ConnectionLost(), f"the connection to {at} broke before it answered")
        return _status.failure_of(error.code(), error.details() or "", trailers)

    async def unary(self, method: Method[Request, Answer], request: Request) -> Answer:
        """The one call METHOD is, answered."""
        await self._open()
        waiting = _Waiting()
        while True:
            channel = await self._ready(waiting)
            try:
                return await channel.unary(method.path, request, method.serialize, method.deserialize, self._metadata)
            except io.RpcError as error:
                pause = waiting.again(error)
                if pause is not None and not self._closed:
                    await io.sleep(pause)
                    continue
                failure = self.failed(error)
                if isinstance(failure.failure, ConnectionLost):
                    await self.found_again()
                raise failure from None

    async def upload(self, method: Method[Request, Answer], requests: AsyncIterator[Request]) -> Answer:
        """A call sent a stream of requests, answered once; a leader's change is not waited out, the requests being
        spent."""
        await self._open()
        channel = await self._ready(_Waiting())
        kept: list[BaseException] = []

        async def sent() -> AsyncIterator[Request]:
            try:
                async for request in requests:
                    yield request
            except Exception as refused:
                kept.append(refused)
                raise

        try:
            return await channel.upload(method.path, sent(), method.serialize, method.deserialize, self._metadata)
        except io.RpcError as error:
            if kept:
                raise kept[0] from None
            raise self.failed(error) from None
        except asyncio.CancelledError:
            # A request iterator that raises makes grpc cancel the call: the caller is given its input's own failure.
            # A cancel is the caller's own whenever its task is being cancelled, and goes on as one, as does a cancel
            # with no failure of the input. Python 3.10 cannot tell: there, a caller's cancel that comes once its input
            # has failed is the one case answered with the input's failure.
            task = asyncio.current_task()
            cancelled = sys.version_info >= (3, 11) and task is not None and task.cancelling() > 0
            if kept and not cancelled:
                raise kept[0] from None
            raise

    async def stream(
        self,
        method: Method[Request, Answer],
        request: Request,
        convert: Callable[[Answer], Item],
        within: float | None = None,
    ) -> AsyncStream[Item]:
        """A call that answers a stream, given once the API has answered it: its refusal is this call's failure.
        With WITHIN, a stream the API has not started within that many seconds fails, TimedOut, and is called off."""
        await self._open()
        waiting = _Waiting()
        while True:
            channel = await self._ready(waiting)
            streaming = channel.stream(method.path, request, method.serialize, method.deserialize, self._metadata)
            try:
                started = await streaming.started(within)
            except io.RpcError as error:
                pause = waiting.again(error)
                if pause is not None and not self._closed:
                    await io.sleep(pause)
                    continue
                raise self.failed(error) from None
            if not started:
                streaming.cancel()
                raise raised(TimedOut(), f"the cluster's {method.name.lower()} did not start within {within:g} s")
            return AsyncStream(self, streaming, convert)

    async def duplex(
        self,
        method: Method[Request, Answer],
        first: Request,
        convert: Callable[[Answer], Item],
        within: float | None = None,
    ) -> AsyncDuplex[Request, Item]:
        """A call sent a stream that answers one, sent FIRST and given once the API has answered it: its refusal is
        this call's failure. A leader's change is not waited out: what was sent may have been carried out."""
        await self._open()
        channel = await self._ready(_Waiting())
        call = channel.duplex(method.path, method.serialize, method.deserialize, self._metadata)
        await call.send(first)
        try:
            started = await call.started(within)
        except io.RpcError as error:
            raise self.failed(error) from None
        if not started:
            call.cancel()
            raise raised(TimedOut(), f"the cluster's {method.name.lower()} did not start within {within:g} s")
        return AsyncDuplex(self, call, convert)

    async def found_again(self) -> None:
        """The leader found again after a connection broke, as a call made again would find it."""
        if not self._closed:
            await self._find_leader()

    async def close(self) -> None:
        self._closed = True
        channels, self._channels = list(self._channels.values()), {}
        for channel in channels:
            await channel.close()


class AsyncStream(Generic[Item]):
    """What a call answers as a stream: each item as it comes, until the API ends it. Leaving a `with` block over
    it, or closing it, ends the call."""

    def __init__(self, wire: AsyncWire, streaming: io.Streaming[Answer], convert: Callable[[Answer], Item]) -> None:
        self._wire = wire
        self._streaming: io.Streaming[Message] = streaming  # type: ignore[assignment]
        self._convert: Callable[[Message], Item] = convert  # type: ignore[assignment]
        self._ended = False

    def __aiter__(self) -> AsyncStream[Item]:
        return self

    async def __anext__(self) -> Item:
        if self._ended:
            raise StopAsyncIteration
        try:
            item = await self._streaming.next()
        except io.RpcError as error:
            self._ended = True
            failure = self._wire.failed(error)
            if isinstance(failure.failure, ConnectionLost):
                await self._wire.found_again()
            raise failure from None
        if item is None:
            self._ended = True
            raise StopAsyncIteration
        return self._convert(item)

    async def aclose(self) -> None:
        """Ends the call, if the API has not ended it."""
        if not self._ended:
            self._ended = True
            self._streaming.cancel()

    async def __aenter__(self) -> AsyncStream[Item]:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()


class AsyncDuplex(Generic[Request, Item]):
    """A call that is sent a stream and answers one: `send` what goes to the API, `end` when nothing more will, and
    read what it answers as it comes, until the API ends it. Leaving a `with` block over it, or closing it, ends the
    call."""

    def __init__(self, wire: AsyncWire, call: io.Duplex[Request, Answer], convert: Callable[[Answer], Item]) -> None:
        self._wire = wire
        self._call: io.Duplex[Request, Message] = call  # type: ignore[assignment]
        self._convert: Callable[[Message], Item] = convert  # type: ignore[assignment]
        self._ended = False
        self._sent_all = False

    async def send(self, request: Request) -> None:
        await self._call.send(request)

    async def end(self) -> None:
        """Ends what is sent: the API sees the end of the stream it reads."""
        if not self._sent_all:
            self._sent_all = True
            await self._call.end()

    def __aiter__(self) -> AsyncDuplex[Request, Item]:
        return self

    async def __anext__(self) -> Item:
        if self._ended:
            raise StopAsyncIteration
        try:
            item = await self._call.next()
        except io.RpcError as error:
            self._ended = True
            raise self._wire.failed(error) from None
        if item is None:
            self._ended = True
            raise StopAsyncIteration
        return self._convert(item)

    async def aclose(self) -> None:
        if not self._ended:
            self._ended = True
            self._call.cancel()

    async def __aenter__(self) -> AsyncDuplex[Request, Item]:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()
