"""client.inside against the fake of control, which runs a command in /bin/sh on this host and keeps no real guest."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

import virtax
from virtax._async._wire import AsyncWire
from virtax._async._wire import Method as AsyncMethod
from virtax._proto.virtax.cluster import cluster_pb2
from virtax._proto.virtax.control import machine_pb2
from virtax._proto.virtax.machine import model_pb2
from virtax._sync._wire import Method, Wire
from virtax._sync.inside import Command

CREATE = Method("virtax.control.machine.Machine", "Create", machine_pb2.CreateRequest, cluster_pb2.Placed)


def _request(disk: str) -> machine_pb2.CreateRequest:
    inside = model_pb2.Inside(run=model_pb2.Run(command=["/bin/app"]))
    size = model_pb2.Size(cpus=1, memory=virtax.GiB)
    return machine_pb2.CreateRequest(start=model_pb2.Start(oci=model_pb2.FromOci(disk=disk, size=size, inside=inside)))


def running(client: virtax.Client) -> str:
    """A running oci machine of the fake's, made through the wire: client.machine is another area's."""
    disk = client.disk.create(virtax.GiB, wait=True)
    wire: Wire = client._wire
    return wire.unary(CREATE, _request(disk.id)).id


def ran(command: Command) -> list[virtax.Written]:
    """What COMMAND says, but for what it wrote of nothing: the fake says the errors of every command, if none."""
    return [one for one in command if not isinstance(one, (virtax.Output, virtax.Errors)) or one.bytes]


def test_exec_answers_what_the_command_writes_and_how_it_ended(control: str) -> None:
    with virtax.Client(control) as client:
        machine = running(client)
        with client.inside.exec(machine, ["cat"]) as cat:
            cat.send(virtax.Chunk(bytes=b"hello"))
            cat.end()
            assert ran(cat) == [virtax.Output(bytes=b"hello"), virtax.Exited(code=0)]

        script = "echo out; echo err >&2; echo $A; exit 3"
        command = client.inside.exec(machine, ["sh", "-c", script], env={"A": "x"}, timeout=timedelta(seconds=30))
        command.end()
        said = ran(command)
        assert said == [virtax.Output(bytes=b"out\nx\n"), virtax.Errors(bytes=b"err\n"), virtax.Exited(code=3)]
        match said[-1]:
            case virtax.Exited(code=code):
                assert code == 3
            case other:
                raise AssertionError(other)


def test_exec_ends_at_the_last_thing_said(control: str) -> None:
    with virtax.Client(control) as client:
        machine = running(client)
        command = client.inside.exec(machine, ["true"])
        command.end()
        assert ran(command) == [virtax.Exited(code=0)]
        assert ran(command) == []


def test_a_kept_command_is_there_for_a_join_the_moment_after(control: str) -> None:
    with virtax.Client(control) as client:
        machine = running(client)
        first = client.inside.exec(
            machine, ["sh"], as_="kept", keep=True, terminal=virtax.Terminal(columns=80, rows=24)
        )
        joined = client.inside.join(machine, "kept")
        assert ran(first) == [virtax.Taken()]
        assert next(joined) == virtax.Joined(read=0), "a join is first told what the command has read"
        joined.send(virtax.Resize(columns=100, rows=30))
        joined.send(virtax.Chunk(bytes=b"echo hi\n"))
        assert next(joined) == virtax.Output(bytes=b"hi\n")
        joined.send(virtax.Signal(signal="term"))
        assert ran(joined) == [virtax.Signalled(signal="TERM")]


def test_exec_refusals(control: str) -> None:
    with virtax.Client(control) as client:
        machine = running(client)
        held = client.inside.exec(machine, ["sh"], as_="held", keep=True)
        try:
            again = client.inside.exec(machine, ["sh"], as_="held", keep=True)
            ran(again)
        except virtax.Conflict as error:
            assert error.failure == virtax.ExecNameTaken(exec="held")
        else:
            raise AssertionError("not refused")
        held.close()
        try:
            ran(client.inside.join(machine, "nothing"))
        except virtax.Missing as missing:
            assert missing.failure == virtax.NoSuchExec(exec="nothing")
        else:
            raise AssertionError("not refused")
        with pytest.raises(TypeError):
            client.inside.exec(machine, "true")
        with pytest.raises(ValueError):
            client.inside.exec(machine, ["true"], timeout=timedelta(milliseconds=1500))


def test_tunnel_carries_bytes_both_ways(control: str) -> None:
    with virtax.Client(control) as client:
        machine = running(client)
        with client.inside.tunnel(machine, port=8080) as tunnel:
            tunnel.send(virtax.Chunk(bytes=b"ping"))
            assert next(tunnel) == virtax.Chunk(bytes=b"ping")
            tunnel.end()
            assert list(tunnel) == []
        with pytest.raises(TypeError):
            client.inside.tunnel(machine)
        with pytest.raises(TypeError):
            client.inside.tunnel(machine, port=22, socket="/run/s")


def test_call_says_and_answers(control: str) -> None:
    with virtax.Client(control) as client:
        machine = running(client)
        call = client.inside.call(machine, "metrics", "/metrics.Metrics/Read")
        call.send(virtax.Chunk(bytes=b"abc"))
        call.send(virtax.Chunk(bytes=b"de"))
        call.end()
        assert list(call) == [virtax.Chunk(bytes=b"answer to 5 bytes")]


def test_logs(control: str) -> None:
    """The fake starts every stream before it refuses it, so its refusal comes with the first read."""
    with virtax.Client(control) as client:
        machine = running(client)
        lines = list(client.inside.logs(machine))
        assert [one.line for one in lines] == ["starting", "listening on :8080", "ready"]
        assert all(one.stream == "output" and one.at.tzinfo is not None for one in lines)
        assert [one.line for one in client.inside.logs(machine, tail=1, follow=False)] == ["ready"]
        try:
            list(client.inside.logs("mch_nothere"))
        except virtax.Missing as error:
            assert isinstance(error.failure, virtax.NoSuchMachine)
        else:
            raise AssertionError("not refused")


def test_environment_and_set_env(control: str) -> None:
    with virtax.Client(control) as client:
        machine = running(client)
        placed = client.inside.environment(machine, env={"A": "1", "B": "2"})
        assert placed.id == machine
        placed = client.machine.set_env(machine, "C", "3")
        placed = client.machine.set_env(machine, "A", None)
        assert placed.inside is not None
        assert sorted(placed.inside.env) == ["B", "C"]


def test_services_add_and_remove(control: str) -> None:
    with virtax.Client(control) as client:
        machine = running(client)
        uses = virtax.UsesService
        placed = client.inside.services(machine, [uses(service="metrics", config={"every": 5})])
        placed = client.machine.remove_service(machine, "metrics")
        assert placed.inside is not None and list(placed.inside.services) == []
        placed = client.machine.add_service(machine, uses(service="metrics", config=None))
        assert placed.inside is not None and [one.service for one in placed.inside.services] == ["metrics"]
        try:
            client.machine.add_service(machine, uses(service="nothing", config=None))
        except virtax.Missing as error:
            assert error.failure == virtax.NoSuchGuestService(service="nothing")
        else:
            raise AssertionError("not refused")


def test_asyncio_exec_and_join(control: str) -> None:
    async def run() -> None:
        async with virtax.AsyncClient(control) as client:
            disk = await client.disk.create(virtax.GiB, wait=True)
            wire: AsyncWire = client._wire
            create = AsyncMethod(CREATE.service, CREATE.name, CREATE.request, CREATE.answer)
            machine = (await wire.unary(create, _request(disk.id))).id
            async with await client.inside.exec(machine, ["cat"]) as cat:
                await cat.send(virtax.Chunk(bytes=b"over asyncio"))
                await cat.end()
                said = [one async for one in cat if not isinstance(one, virtax.Errors)]
                assert said == [virtax.Output(bytes=b"over asyncio"), virtax.Exited(code=0)]
            first = await client.inside.exec(machine, ["sh"], as_="a", keep=True)
            joined = await client.inside.join(machine, "a")
            assert [one async for one in first] == [virtax.Taken()]
            await joined.send(virtax.Chunk(bytes=b"exit\n"))
            assert [one async for one in joined] == [virtax.Joined(read=0), virtax.Exited(code=0)]
            lines = [one.line async for one in await client.inside.logs(machine, tail=2)]
            assert lines == ["listening on :8080", "ready"]

    asyncio.run(run())


def test_a_kept_command_joined_again_by_itself_goes_on_after_what_it_had(control: str) -> None:
    with virtax.Client(control) as client:
        machine = running(client)
        first = client.inside.exec(
            machine, ["sh"], as_="again", keep=True, terminal=virtax.Terminal(columns=80, rows=24)
        )
        joined = first.join_again()
        assert ran(first) == [virtax.Taken()]
        joined.send(virtax.Chunk(bytes=b"echo again\n"))
        assert next(joined) == virtax.Output(bytes=b"again\n"), (
            "Joined taken by join_again, what was sent sent after it"
        )
        assert joined.had == len(b"again\n")
        again = joined.join_again()
        assert ran(joined) == [virtax.Taken()]
        again.send(virtax.Chunk(bytes=b"echo more\n"))
        assert next(again) == virtax.Output(bytes=b"more\n"), "the command read all that was typed: nothing twice"
        assert again.had == len(b"again\nmore\n"), "it goes on counting after what the caller had"


def test_what_a_command_had_not_read_is_kept_and_typed_again_from_there() -> None:
    from virtax._async.inside import _KEPT, _Kept

    kept = _Kept()
    kept.keep(b"one\n")
    kept.keep(b"two\n")
    assert kept.since(0) == b"one\ntwo\n"
    assert kept.since(4) == b"two\n", "from what the command read on"
    assert kept.since(8) == b""
    kept.keep(b"x" * _KEPT)
    assert kept.since(0) == b"x" * _KEPT, "the last of it only"
    assert kept.since(8 + _KEPT - 1) == b"x"


def test_only_a_kept_named_command_is_joined_again_by_itself(control: str) -> None:
    with virtax.Client(control) as client:
        machine = running(client)
        plain = client.inside.exec(machine, ["true"])
        try:
            plain.join_again()
        except TypeError:
            pass
        else:
            raise AssertionError("joined again")
        plain.close()


async def _async_machine(client: virtax.AsyncClient) -> str:
    disk = await client.disk.create(virtax.GiB, wait=True)
    wire: AsyncWire = client._wire
    create = AsyncMethod(CREATE.service, CREATE.name, CREATE.request, CREATE.answer)
    return (await wire.unary(create, _request(disk.id))).id


def test_a_command_joined_again_through_an_init_that_never_says_joined_goes_on(control: str) -> None:
    """An init before joins said Joined says nothing at a join: join_again waits for it 5 s at most, and what is sent
    to a command that writes nothing until it reads reaches it."""

    async def run() -> None:
        async with virtax.AsyncClient(control) as client:
            machine = await _async_machine(client)
            first = await client.inside.exec(
                machine, ["sh"], as_="older-quiet", keep=True, terminal=virtax.Terminal(columns=80, rows=24)
            )
            joined = await asyncio.wait_for(first.join_again(), 15)
            assert [one async for one in first] == [virtax.Taken()]
            await asyncio.wait_for(joined.send(virtax.Chunk(bytes=b"echo here\n")), 15)
            assert await asyncio.wait_for(joined.__anext__(), 15) == virtax.Output(bytes=b"here\n")

    asyncio.run(run())


def test_what_a_join_is_told_is_gone_counts_in_what_was_had(control: str) -> None:
    with virtax.Client(control) as client:
        machine = running(client)
        first = client.inside.exec(
            machine, ["sh"], as_="lossy-had", keep=True, terminal=virtax.Terminal(columns=80, rows=24)
        )
        joined = first.join_again()
        assert ran(first) == [virtax.Taken()]
        assert next(joined) == virtax.Missed(gone=5)
        assert joined.had == 5, "the next join goes on after what is gone, and is not given it again"
        joined.close()


def test_an_asyncio_send_waits_on_flow_control_and_a_blocking_one_does_not() -> None:
    """What makes join_again type again on its own in the asyncio client: a send there waits while the other end
    reads nothing; the blocking client's send puts what it sends in a queue and never waits."""
    import grpc
    import grpc.aio

    from virtax._io import aio, blocking

    async def run() -> None:
        stalled = asyncio.Event()

        async def never_reads(requests: object, context: object) -> None:
            await stalled.wait()

        server = grpc.aio.server()
        handler: grpc.RpcMethodHandler[bytes, bytes] = grpc.stream_stream_rpc_method_handler(never_reads)
        server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler("t.T", {"S": handler}),))
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        try:
            async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
                method = channel.stream_stream("/t.T/S", request_serializer=bytes, response_deserializer=bytes)
                duplex = aio.Duplex(method())

                async def flood() -> None:
                    for _ in range(256):
                        await duplex.send(b"x" * virtax.MiB)

                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(flood(), 5)
                duplex.cancel()
        finally:
            stalled.set()
            await server.stop(None)

    asyncio.run(run())

    sent: list[object] = []
    queued: blocking.Duplex[bytes, bytes] = blocking.Duplex(lambda requests: sent.append(requests))
    for _ in range(256):
        queued.send(b"x" * virtax.MiB)
    queued.end()


def test_a_join_again_types_the_end_again_when_it_was_typed() -> None:
    """A command whose input was ended is given its end again by a join, after what it had not read: an end still on
    its way when the call broke is lost, and the command would wait for it. On its own input always, for an end it
    has already is let fall; on a terminal only when it had not read all that was typed, as an end there is a key."""
    from virtax._async.inside import AsyncCommand, _Kept
    from virtax._proto.virtax.control import inside_pb2

    piped = _Kept()
    piped.keep(b"12345678")
    assert not piped.ends_again(8), "an input not ended is not ended by a join"
    piped.ended = True
    assert piped.ends_again(8) and piped.ends_again(3), "on its own input, the end is typed again always"
    terminal = _Kept(terminal=True)
    terminal.keep(b"ls\n")
    terminal.ended = True
    assert terminal.ends_again(1), "on a terminal, when something typed was not read"
    assert not terminal.ends_again(3), "on a terminal, not when all was read: a second end is a key a shell takes"

    sent: list[inside_pb2.Typed] = []

    class Call:
        async def send(self, message: inside_pb2.ExecRequest) -> None:
            sent.append(message.typed)

    command = AsyncCommand(Call(), lambda t: inside_pb2.ExecRequest(typed=t))  # type: ignore[arg-type]
    assert asyncio.run(command._type_again(b"5678", True)) == 4
    assert [one.WhichOneof("typed") for one in sent] == ["bytes", "end"], sent
    sent.clear()
    asyncio.run(command._type_again(b"5678", False))
    assert [one.WhichOneof("typed") for one in sent] == ["bytes"]
