"""A control node of the test's own making: each method answers what the test says, as bytes of the wire's messages, or
fails with a status and a detail; every call is kept with its metadata."""

from __future__ import annotations

import socket
import threading
from collections.abc import Callable, Iterable, Iterator
from concurrent import futures
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, cast

import grpc
from google.protobuf import any_pb2
from google.protobuf.message import Message

from virtax import _status
from virtax._dial import dialing


@dataclass
class Failing:
    code: grpc.StatusCode
    reason: str
    detail: Message | None = None
    name: str | None = None


Answer = Message | Failing | Callable[[bytes, grpc.ServicerContext], object]


Duplex = Callable[[Iterator[bytes], grpc.ServicerContext], Iterable[Message]]
Upload = Callable[[Iterator[bytes], grpc.ServicerContext], Message]


@dataclass
class Fake:
    answers: dict[str, list[Answer]] = field(default_factory=dict)
    duplexes: dict[str, Duplex] = field(default_factory=dict)
    uploads: dict[str, Upload] = field(default_factory=dict)
    calls: list[tuple[str, bytes, dict[str, str]]] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def answer(self, method: str, *answers: Answer) -> None:
        """METHOD ("virtax.control.disk.Disk/Get") answers these, in turn; the last again and again."""
        self.answers[method] = list(answers)

    def both_ways(self, method: str, answering: Duplex) -> None:
        """METHOD, a call that is sent a stream and answers one, answers what ANSWERING yields for what it is sent; it
        ends the call when ANSWERING returns, whatever is still being sent."""
        self.duplexes[method] = answering

    def sent_in(self, method: str, answering: Upload) -> None:
        """METHOD, a call that is sent a stream and answers once, answers what ANSWERING gives for what it is sent."""
        self.uploads[method] = answering

    def called(self, method: str) -> list[bytes]:
        return [request for name, request, _ in self.calls if name == method]

    def _next(self, method: str) -> Answer | None:
        with self.lock:
            queued = self.answers.get(method)
            if not queued:
                return None
            return queued.pop(0) if len(queued) > 1 else queued[0]

    def unary(self, method: str) -> Callable[[bytes, grpc.ServicerContext], bytes]:
        def handle(request: bytes, context: grpc.ServicerContext) -> bytes:
            self.calls.append((method, request, {k: str(v) for k, v in context.invocation_metadata()}))
            found = self._next(method)
            if found is None:
                return b""
            return _given(found, request, context)

        return handle

    def stream(self, method: str) -> Callable[[bytes, grpc.ServicerContext], Iterator[bytes]]:
        def handle(request: bytes, context: grpc.ServicerContext) -> Iterator[bytes]:
            self.calls.append((method, request, {k: str(v) for k, v in context.invocation_metadata()}))
            found = self._next(method)
            if found is None:
                return
            items = found(request, context) if callable(found) and not isinstance(found, Message) else [found]
            for item in cast(Iterable[object], items):
                yield _given(item, request, context)

        return handle


def _given(found: object, request: bytes, context: grpc.ServicerContext) -> bytes:
    if isinstance(found, Failing):
        status = _status._status_type()()
        status.code = found.code.value[0]  # type: ignore[attr-defined]
        status.message = found.reason  # type: ignore[attr-defined]
        if found.detail is not None or found.name is not None:
            one = status.details.add()  # type: ignore[attr-defined]
            packed = any_pb2.Any()
            if found.detail is not None:
                packed.Pack(found.detail)
            if found.name is not None:
                packed.type_url = f"type.googleapis.com/{found.name}"
            one.ParseFromString(packed.SerializeToString())
        context.set_trailing_metadata(((_status.DETAILS, status.SerializeToString()),))
        context.abort(found.code, found.reason)
    if isinstance(found, Message):
        return found.SerializeToString()
    if callable(found):
        return _given(found(request, context), request, context)
    raise TypeError(found)


STREAMING = {
    "virtax.control.cluster.Cluster/Events",
    "virtax.control.cluster.Cluster/Leadership",
    "virtax.control.inside.Inside/Logs",
}


@contextmanager
def serving() -> Iterator[tuple[Fake, str]]:
    """A fake control node on 127.0.0.1 at a free port, which both clients dial; its address."""
    fake = Fake()

    class Handler(grpc.GenericRpcHandler):
        def service(self, details: grpc.HandlerCallDetails) -> grpc.RpcMethodHandler[Any, Any] | None:
            method = details.method.lstrip("/")
            if method in fake.uploads:
                taking = fake.uploads[method]

                def taken(requests: Iterator[bytes], context: grpc.ServicerContext) -> bytes:
                    return taking(requests, context).SerializeToString()

                return grpc.stream_unary_rpc_method_handler(taken)
            if method in fake.duplexes:
                answering = fake.duplexes[method]

                def both(requests: Iterator[bytes], context: grpc.ServicerContext) -> Iterator[bytes]:
                    for answer in answering(requests, context):
                        yield answer.SerializeToString()

                return grpc.stream_stream_rpc_method_handler(both)
            if method in STREAMING:
                return grpc.unary_stream_rpc_method_handler(fake.stream(method))
            return grpc.unary_unary_rpc_method_handler(fake.unary(method))

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = int(probe.getsockname()[1])
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
    server.add_generic_rpc_handlers((Handler(),))
    server.add_insecure_port(f"127.0.0.1:{port}")
    server.start()
    before = dialing.port
    dialing.port = port
    try:
        yield fake, "127.0.0.1"
    finally:
        dialing.port = before
        server.stop(grace=None)
