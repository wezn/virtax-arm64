"""A control node that goes silent without a word is called no more within a few seconds."""

from __future__ import annotations

import asyncio
import socket
import threading
import time
from collections.abc import Iterator

import pytest

import virtax
from virtax._dial import dialing
from virtax._failures import VirtaxError


class Silenced:
    """A node in front of TO on 127.0.0.1 that can go silent: its connections stay open, and nothing more is read or
    written. It runs on threads of its own, apart from the client's loop."""

    def __init__(self, to: int) -> None:
        self.to = to
        self.quiet = threading.Event()
        self.listener = socket.socket()
        self.held: list[socket.socket] = []

    def _carry(self, source: socket.socket, sink: socket.socket) -> None:
        while not self.quiet.is_set():
            try:
                source.settimeout(0.05)
                data = source.recv(65536)
            except TimeoutError:
                continue
            except OSError:
                return
            if not data:
                return
            if self.quiet.is_set():
                return
            try:
                sink.sendall(data)
            except OSError:
                return

    def _accept(self) -> None:
        while True:
            try:
                caller, _ = self.listener.accept()
            except OSError:
                return
            node = socket.create_connection(("127.0.0.1", self.to))
            self.held += [caller, node]
            threading.Thread(target=self._carry, args=(caller, node), daemon=True).start()
            threading.Thread(target=self._carry, args=(node, caller), daemon=True).start()

    def start(self, address: str, port: int) -> int:
        self.listener.bind((address, port))
        self.listener.listen()
        threading.Thread(target=self._accept, daemon=True).start()
        return int(self.listener.getsockname()[1])

    def close(self) -> None:
        self.listener.close()
        for one in self.held:
            one.close()


def _nodes(name: str) -> object:
    from virtax._proto.virtax.cluster import cluster_pb2 as cluster_model
    from virtax._proto.virtax.control import cluster_pb2

    return cluster_pb2.NodesAnswer(controls=[cluster_model.Control(name=name, at="127.0.0.1")])


class Two:
    """Two control nodes at 127.0.0.11 and 127.0.0.12, the first of which can go silent; the API's name resolves to
    both."""

    def __init__(self, one: object, two: object, first_at: int, second_at: int) -> None:
        one.answer("virtax.control.cluster.Cluster/Nodes", _nodes("one"))  # type: ignore[attr-defined]
        two.answer("virtax.control.cluster.Cluster/Nodes", _nodes("two"))  # type: ignore[attr-defined]
        self.first = Silenced(first_at)
        self.other = Silenced(second_at)
        port = self.first.start("127.0.0.11", 0)
        self.other.start("127.0.0.12", port)
        dialing.port = port

    def close(self) -> None:
        self.first.close()
        self.other.close()


@pytest.fixture
def two(monkeypatch: pytest.MonkeyPatch) -> Iterator[Two]:
    from virtax._io import aio, blocking

    from .fake import serving

    async def resolve_async(_: str) -> list[str]:
        return ["127.0.0.11", "127.0.0.12"]

    monkeypatch.setattr(aio, "resolve", resolve_async)
    monkeypatch.setattr(blocking, "resolve", lambda _: ["127.0.0.11", "127.0.0.12"])
    with serving() as (one, _):
        first_at = dialing.port
        with serving() as (other, _):
            nodes = Two(one, other, first_at, dialing.port)
            try:
                yield nodes
            finally:
                nodes.close()


def test_a_control_node_gone_silent_is_called_no_more_and_another_answers(two: Two) -> None:
    with virtax.Client("api.virtax.example") as client:
        assert client.cluster.nodes().controls[0].name == "one"
        two.first.quiet.set()
        started = time.monotonic()
        while True:
            assert time.monotonic() - started < 10, "calls did not move within ten seconds"
            try:
                asked = client.cluster.nodes().controls[0].name
            except VirtaxError:
                continue
            if asked == "two":
                break
        for _ in range(6):
            before = time.monotonic()
            assert client.cluster.nodes().controls[0].name == "two"
            assert time.monotonic() - before < 3


def test_the_same_for_asyncio(two: Two) -> None:
    async def run() -> None:
        async with virtax.AsyncClient("api.virtax.example") as client:
            assert (await client.cluster.nodes()).controls[0].name == "one"
            two.first.quiet.set()
            started = time.monotonic()
            while True:
                assert time.monotonic() - started < 10, "calls did not move within ten seconds"
                try:
                    asked = (await asyncio.wait_for(client.cluster.nodes(), 10)).controls[0].name
                except VirtaxError:
                    continue
                if asked == "two":
                    break
            for _ in range(6):
                assert (await asyncio.wait_for(client.cluster.nodes(), 3)).controls[0].name == "two"

    asyncio.run(run())
