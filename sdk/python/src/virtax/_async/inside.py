"""What runs inside a machine: client.inside."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Union, cast

from google.protobuf.message import Message

from virtax import _given
from virtax._common import labels_of, pieces, ref, refs
from virtax._convert import decode, encode
from virtax._failures import VirtaxError
from virtax._ids import ServiceName, StoreId
from virtax._io import aio as io
from virtax._proto.virtax.cluster import cluster_pb2
from virtax._proto.virtax.control import inside_pb2, machine_pb2
from virtax._proto.virtax.machine import model_pb2
from virtax._types import machine as _machine
from virtax._types.inside import (
    Chunk,
    End,
    Errors,
    Exited,
    Joined,
    Line,
    Missed,
    Output,
    Resize,
    Signal,
    Signalled,
    Taken,
    Terminal,
    Typed,
    Written,
)
from virtax._types.secret import SecretRef
from virtax._words import number

from ._wire import AsyncDuplex, AsyncStream, AsyncWire, Method

if TYPE_CHECKING:
    from virtax._types.machine import Placed, SecretFile, UsesService

_INSIDE = "virtax.control.inside.Inside"
EXEC = Method(_INSIDE, "Exec", inside_pb2.ExecRequest, inside_pb2.Written)
JOIN = Method(_INSIDE, "Join", inside_pb2.JoinRequest, inside_pb2.Written)
TUNNEL = Method(_INSIDE, "Tunnel", inside_pb2.TunnelRequest, inside_pb2.Chunk)
LOGS = Method(_INSIDE, "Logs", inside_pb2.LogsRequest, inside_pb2.Line)
CALL = Method(_INSIDE, "Call", inside_pb2.CallRequest, inside_pb2.Chunk)
ENVIRONMENT = Method(_INSIDE, "Environment", inside_pb2.EnvironmentRequest, cluster_pb2.Placed)
SERVICES = Method(_INSIDE, "Services", inside_pb2.ServicesRequest, cluster_pb2.Placed)
MACHINE_GET = Method("virtax.control.machine.Machine", "Get", machine_pb2.GetRequest, cluster_pb2.Placed)

MachineRef = Union["Placed", str]
"""A machine, as the SDK gave it or by its id."""

_SIGNALS = inside_pb2.Signal.DESCRIPTOR


def _placed(message: cluster_pb2.Placed) -> Placed:
    return _machine.placed_of(message)


def _texts(field: str, values: Sequence[str]) -> list[str]:
    if isinstance(values, str) or not isinstance(values, Sequence):
        raise TypeError(f"{field} must be a list of str, not {values!r}")
    return [_given.text(f"{field}[{index}]", one) for index, one in enumerate(values)]


def _typed(typed: Typed) -> inside_pb2.Typed:
    if isinstance(typed, Chunk):
        if not isinstance(typed.bytes, (bytes, bytearray, memoryview)):
            raise TypeError(f"bytes must be bytes, not {typed.bytes!r}")
        return inside_pb2.Typed(bytes=bytes(typed.bytes))
    if isinstance(typed, Resize):
        columns, rows = _given.uint32("columns", typed.columns), _given.uint32("rows", typed.rows)
        return inside_pb2.Typed(resize=inside_pb2.Resize(columns=columns, rows=rows))
    if isinstance(typed, Signal):
        return inside_pb2.Typed(signal=number(_SIGNALS, _given.text("signal", typed.signal), "signal"))  # type: ignore[arg-type]
    if isinstance(typed, End):
        return inside_pb2.Typed(end=True)
    raise TypeError(f"what is typed must be a Chunk, a Resize, a Signal or an End, not {typed!r}")


def _written(message: inside_pb2.Written) -> Written:
    which = message.WhichOneof("written")
    if which == "output":
        return Output(bytes=message.output)
    if which == "errors":
        return Errors(bytes=message.errors)
    if which == "taken":
        return Taken()
    if which == "joined":
        return Joined(read=message.joined.read)
    if which == "missed":
        return Missed(gone=message.missed)
    if message.exited.WhichOneof("exited") == "signal":
        return Signalled(signal=message.exited.signal)
    return Exited(code=message.exited.code)


def _chunk(message: inside_pb2.Chunk) -> Chunk:
    return Chunk(bytes=message.bytes)


def _piece(message: inside_pb2.Chunk) -> Chunk | None:
    """A tunnel's piece: its bytes, or None for the end of what the machine's end sends."""
    if message.ended:
        return None
    return Chunk(bytes=message.bytes)


def _env_value(name: str, value: str | SecretRef) -> model_pb2.EnvValue:
    if isinstance(value, SecretRef):
        secret = model_pb2.SecretRef(
            store=_given.text(f"env[{name!r}] store", value.store), name=_given.text(f"env[{name!r}] name", value.name)
        )
        return model_pb2.EnvValue(secret=secret)
    return model_pb2.EnvValue(value=_given.text(f"env[{name!r}]", value))


def _uses_service(at: str, used: UsesService) -> model_pb2.UsesService:
    message = model_pb2.UsesService(service=_given.text(f"{at}.service", used.service))
    if used.config is not None:
        message.config = json.dumps(used.config)
    return message


_KEPT = 4 << 20
"""The most of what was typed into a kept command that its command keeps, to type it again into a join."""

_JOINED_WAIT = 5.0
"""How long join_again waits for Joined: init says it first and at once; one before joins said it never does."""


class _Kept:
    """What was typed into a command, the last `_KEPT` bytes of it, and whether its input was ended."""

    def __init__(self, terminal: bool = False) -> None:
        self._bytes = bytearray()
        self._begins = 0
        self.ended = False
        self.terminal = terminal

    def ends_again(self, read: int) -> bool:
        """Whether a join that has READ bytes of the command's input types its end again: when the end was typed, on
        its own input always, for an end it already has is let fall; on a terminal, where an end is a key that a shell
        takes for exit, only when the command had not read all that was typed, so that the end cannot have come."""
        return self.ended and (not self.terminal or read < self._begins + len(self._bytes))

    def keep(self, typed: bytes) -> None:
        self._bytes += typed
        over = len(self._bytes) - _KEPT
        if over > 0:
            del self._bytes[:over]
            self._begins += over

    def since(self, read: int) -> bytes:
        """What was typed from byte READ on, of what is kept."""
        return bytes(self._bytes[max(0, read - self._begins) :])


class AsyncCommand:
    """A command running inside a machine, as exec started it or join took it up: `send` what is typed to it, `end`
    when nothing more will be, and read what it writes as it writes it. What it writes ends with how it ended
    (Exited or Signalled), or with Taken when another caller joined it, and nothing is waited for after that.
    `had` is how many bytes of what it wrote this caller has read, and one started with `keep` and `as_` is joined
    again by `join_again` once its call broke. Leaving a `with` block over it, or closing it, ends the call."""

    def __init__(
        self,
        call: AsyncDuplex[Any, Written],
        typed: Callable[[inside_pb2.Typed], Message],
        again: tuple[AsyncInside, MachineRef, str] | None = None,
        kept: _Kept | None = None,
        had: int = 0,
    ) -> None:
        self._call = call
        self._typed = typed
        self._said_last = False
        self._again = again
        self._kept = kept if kept is not None else _Kept()
        self._had = had
        # What join_again read first when it was not Joined, to be read first; what the answers of a command
        # join_again gave are read through, the read it did not wait out pending; and what types again what was
        # kept, which what is sent waits for.
        self._first: Written | None = None
        self._pending: Any = None
        self._replaying: Any = None

    @property
    def had(self) -> int:
        """How many bytes of what the command wrote, output and errors together, this caller has read so far, those of
        the calls before a join_again too."""
        return self._had

    async def join_again(self) -> AsyncCommand:
        """Joins again a command started with `keep` and `as_` whose call broke, going on exactly after what this
        caller has had, and typing again what was typed into it that the command had not read, the last 4 MiB of it,
        before anything typed into the command it gives: nothing it wrote and nothing typed is lost or given twice,
        unless more than is kept came meanwhile, which Missed says. When the input was ended, its end is typed again
        after those bytes, for it may have been lost with the call; on a terminal only when the command had not read
        all that was typed, as an end there is a key. It waits up to 5 s for Joined, which an init
        before joins said it never says; what is typed again goes on its own while the caller reads, and what is sent
        to the command it gives goes after it."""
        if self._again is None:
            raise TypeError("only a command started with keep and as_ is joined again by join_again")
        inside, machine, name = self._again
        joined = await inside.join(machine, name, had=self._had)
        joined._again, joined._kept, joined._had = self._again, self._kept, self._had
        # Read through it from now on: the blocking client's reads it on a thread of its own.
        joined._pending = io.Pending(joined._call)
        try:
            first = await joined._pending.next(_JOINED_WAIT)
        except StopAsyncIteration:
            return joined
        if isinstance(first, Joined):
            again = self._kept.since(first.read)
            joined._replaying = io.spawn(joined._type_again(again, self._kept.ends_again(first.read)))
        elif first is not io.TIMED_OUT:
            joined._first = cast(Written, first)
        return joined

    async def _type_again(self, typed: bytes, end: bool) -> int:
        """Types again what the command had not read of what was kept, and then its end when END, on its own while the
        caller reads: how many bytes."""
        for piece in pieces(typed):
            await self._call.send(self._typed(inside_pb2.Typed(bytes=piece)))
        if end:
            await self._call.send(self._typed(_typed(End())))
        return len(typed)

    async def send(self, typed: Typed) -> None:
        """Sends TYPED to the command; End also ends what is sent. A Chunk goes in pieces the API takes."""
        if self._replaying is not None:
            replaying, self._replaying = self._replaying, None
            await io.finished(replaying)
        if isinstance(typed, Chunk):
            if not isinstance(typed.bytes, (bytes, bytearray, memoryview)):
                raise TypeError(f"bytes must be bytes, not {typed.bytes!r}")
            self._kept.keep(bytes(typed.bytes))
            for piece in pieces(typed.bytes):
                await self._call.send(self._typed(inside_pb2.Typed(bytes=piece)))
            return
        if isinstance(typed, End):
            self._kept.ended = True
        await self._call.send(self._typed(_typed(typed)))
        if isinstance(typed, End):
            await self._call.end()

    async def end(self) -> None:
        """Says that nothing more will be typed, and ends what is sent."""
        await self.send(End())

    def __aiter__(self) -> AsyncCommand:
        return self

    async def __anext__(self) -> Written:
        if self._said_last:
            raise StopAsyncIteration
        if self._first is not None:
            written, self._first = self._first, None
        elif self._pending is not None:
            written = cast(Written, await self._pending.next(None))
        else:
            written = await self._call.__anext__()
        if isinstance(written, (Output, Errors)):
            self._had += len(written.bytes)
        elif isinstance(written, Missed):
            self._had += written.gone
        if isinstance(written, (Exited, Signalled, Taken)):
            self._said_last = True
            await self._call.aclose()
        return written

    async def aclose(self) -> None:
        """Ends the call, if the API has not ended it."""
        if self._replaying is not None:
            replaying, self._replaying = self._replaying, None
            io.stop(replaying)
        if self._pending is not None:
            self._pending.cancel()
        await self._call.aclose()

    async def __aenter__(self) -> AsyncCommand:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()


class AsyncChunks:
    """Bytes sent and bytes answered, as a tunnel or a call to a guest service carries them: `send` a chunk, `end`
    when nothing more will be sent, and read what is answered as it comes, until the API ends it. Leaving a `with`
    block over it, or closing it, ends the call."""

    def __init__(
        self, call: AsyncDuplex[Any, Chunk], chunk: Callable[[inside_pb2.Chunk], Message], *, cut: bool = True
    ) -> None:
        self._call = call
        self._chunk = chunk
        self._cut = cut

    async def send(self, chunk: Chunk) -> None:
        """Sends CHUNK: through a tunnel in pieces the API takes; to a guest service as one message of it."""
        if not isinstance(chunk, Chunk) or not isinstance(chunk.bytes, (bytes, bytearray, memoryview)):
            raise TypeError(f"what is sent must be a Chunk of bytes, not {chunk!r}")
        for piece in pieces(chunk.bytes) if self._cut else [bytes(chunk.bytes)]:
            await self._call.send(self._chunk(inside_pb2.Chunk(bytes=piece)))

    async def end(self) -> None:
        """Ends what is sent: the other end sees the end of what it reads."""
        await self._call.end()

    def __aiter__(self) -> AsyncChunks:
        return self

    async def __anext__(self) -> Chunk:
        return await self._call.__anext__()

    async def aclose(self) -> None:
        """Ends the call, if the API has not ended it."""
        await self._call.aclose()

    async def __aenter__(self) -> AsyncChunks:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()


class AsyncTunnel(AsyncChunks):
    """A tunnel, whose two directions end each by itself, as on a TCP connection: `end` ends what is sent, and what
    is read ends where the machine's end ends what it sends, while what is sent after still reaches it. Once both
    have ended, leaving a `with` block over it, or closing it, lets the tunnel finish; before that it ends the call.
    Through a control or a machine of a build before this, what is read ends with the call."""

    def __init__(self, call: AsyncDuplex[Any, Chunk | None]) -> None:
        super().__init__(
            call,  # type: ignore[arg-type]  # its answers are read here alone, ended pieces included
            lambda c: inside_pb2.TunnelRequest(chunk=inside_pb2.Chunk(bytes=c.bytes)),
        )
        self._tunnel = call
        self._theirs = False
        self._over = False
        self._ours = False

    async def end(self) -> None:
        """Ends what is sent: the machine's end sees the end of what it reads, and goes on being read."""
        if not self._ours:
            self._ours = True
            await self._tunnel.send(inside_pb2.TunnelRequest(chunk=inside_pb2.Chunk(ended=True)))
            await self._tunnel.end()

    async def __anext__(self) -> Chunk:
        if self._theirs:
            raise StopAsyncIteration
        try:
            piece = await self._tunnel.__anext__()
        except StopAsyncIteration:
            self._theirs = self._over = True
            raise
        if piece is None:
            self._theirs = True
            raise StopAsyncIteration
        return piece

    async def aclose(self) -> None:
        """Lets the tunnel finish once both directions have ended; ends the call before that."""
        if self._ours and self._theirs and not self._over:
            self._over = True
            try:
                while True:
                    await self._tunnel.__anext__()
            except (StopAsyncIteration, VirtaxError):
                return
        await self._tunnel.aclose()

    async def __aenter__(self) -> AsyncTunnel:
        return self


class AsyncInside:
    """What runs inside a machine: commands, logs, tunnels, the guest's services and its environment."""

    def __init__(self, wire: AsyncWire) -> None:
        self._wire = wire

    async def exec(
        self,
        machine: MachineRef,
        command: Sequence[str],
        *,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        user: str | None = None,
        terminal: Terminal | None = None,
        timeout: timedelta | None = None,
        as_: str | None = None,
        keep: bool | None = None,
    ) -> AsyncCommand:
        """Runs a command inside a running machine: what is sent to it is its input, and what it writes comes back as
        it writes it, ending with how it ended. A shell with a terminal is one such command. Given once the API has
        answered the call, so a command started with `keep` is there for a join made the moment after.

        `env` is over the machine's own variables, for this command. `terminal` gives the command a terminal; what
        it writes as errors then comes with its output. `timeout` kills the command when it has not ended by then.
        `as_` is a name its caller gives the command, by which the command is joined again once the call that started
        it has broken, as it does when the machine moves; it means something only with `keep`. `keep` leaves the
        command running when whoever asked for it goes away; unless said, a command whose caller is gone is asked to
        end, and ended three seconds later if it still runs."""
        exec_ = inside_pb2.Exec(command=_texts("command", command))
        if cwd is not None:
            exec_.cwd = _given.text("cwd", cwd)
        if env is not None:
            exec_.env.update(labels_of("env", env))
        if user is not None:
            exec_.user = _given.text("user", user)
        if terminal is not None:
            exec_.terminal.columns = _given.uint32("terminal.columns", terminal.columns)
            exec_.terminal.rows = _given.uint32("terminal.rows", terminal.rows)
        if timeout is not None:
            exec_.timeout = _given.seconds("timeout", timeout)
        if as_ is not None:
            setattr(exec_, "as", _given.text("as_", as_))
        if keep is not None:
            exec_.keep = _given.flag("keep", keep)
        start = inside_pb2.ExecStart(machine=ref(machine, "machine"), exec=exec_)
        call = await self._wire.duplex(EXEC, inside_pb2.ExecRequest(start=start), _written)
        again = (self, machine, as_) if keep and as_ is not None else None
        return AsyncCommand(call, lambda t: inside_pb2.ExecRequest(typed=t), again, _Kept(terminal is not None))

    async def join(self, machine: MachineRef, exec: str, *, had: int | None = None) -> AsyncCommand:
        """Takes up again, wherever the machine now runs, a command started in it with `keep` and the name EXEC, as
        init's join does: a caller whose exec broke, because the machine moved or for any other reason, gets back
        what the command wrote meanwhile and goes on with it. The caller that had it is told Taken. With `had`, how
        many bytes of what the command wrote the caller has had, it goes on exactly after them. It is first told
        Joined, how much of what was typed the command has read."""
        start = inside_pb2.JoinStart(machine=ref(machine, "machine"), exec=_given.text("exec", exec))
        if had is not None:
            start.had = _given.uint64("had", had)
        call = await self._wire.duplex(JOIN, inside_pb2.JoinRequest(start=start), _written)
        return AsyncCommand(call, lambda t: inside_pb2.JoinRequest(typed=t))

    async def tunnel(
        self,
        machine: MachineRef,
        *,
        port: int | None = None,
        address: str | None = None,
        socket: str | None = None,
    ) -> AsyncTunnel:
        """A connection to a port (at `address`, when given) or a socket inside the machine that travels to it over
        the machine's own channel: it works for a machine with no net at all. One of `port` and `socket` is given.
        Each direction ends by itself: see AsyncTunnel."""
        start = inside_pb2.TunnelStart(machine=ref(machine, "machine"), halves=True)
        if (port is None) == (socket is None):
            raise TypeError("tunnel takes a port or a socket: one of the two")
        if port is not None:
            start.port.port = _given.uint32("port", port)
            if address is not None:
                start.port.address = _given.text("address", address)
        else:
            if address is not None:
                raise TypeError("address is of a port, and a socket was given")
            start.socket = _given.text("socket", socket)
        call = await self._wire.duplex(TUNNEL, inside_pb2.TunnelRequest(start=start), _piece)
        return AsyncTunnel(call)

    async def logs(
        self, machine: MachineRef, *, follow: bool | None = None, tail: int | None = None
    ) -> AsyncStream[Line]:
        """What the machine's command has written since the machine started, or only its last `tail` lines, and
        then, with `follow`, each line as it is written."""
        request = inside_pb2.LogsRequest(machine=ref(machine, "machine"))
        if follow is not None:
            request.follow = _given.flag("follow", follow)
        if tail is not None:
            request.tail = _given.uint32("tail", tail)
        return await self._wire.stream(LOGS, request, lambda line: decode(Line, line))

    async def call(self, machine: MachineRef, service: ServiceName | str, method: str) -> AsyncChunks:
        """One call to an operation of a guest service the machine has; the service opens no network port for it.
        Each chunk sent is one whole message of the request, and each chunk read one of the answer; a call with no
        chunk sent has no message, and an operation that takes one empty message is called with one chunk of no
        bytes."""
        start = inside_pb2.CallStart(
            machine=ref(machine, "machine"),
            service=_given.text("service", service),
            method=_given.text("method", method),
        )
        call = await self._wire.duplex(CALL, inside_pb2.CallRequest(start=start), _chunk)
        return AsyncChunks(call, lambda c: inside_pb2.CallRequest(chunk=c), cut=False)

    async def environment(
        self,
        machine: MachineRef,
        *,
        env: Mapping[str, str | SecretRef] | None = None,
        env_from: Sequence[StoreId | str] | None = None,
        files: Sequence[SecretFile] | None = None,
    ) -> Placed:
        """Proposes that the machine's variables and secret files are these, in place of the ones it had: what is not
        given is then none. In a running machine, what is started afterwards gets them: a command run inside, and
        the machine's own command when it is started again; what already runs keeps what it was given.

        `env` is variables for the command and for everything started inside later, over the image's own; one that
        names a secret gets the secret's value. `env_from` gives every secret of each store as a variable of the
        secret's name. `files` are secrets as files inside the machine, which follow their secrets."""
        environment = model_pb2.Environment()
        if env is not None:
            for name, value in _env_of(env).items():
                environment.env[name].CopyFrom(_env_value(name, value))
        if env_from is not None:
            environment.env_from.extend(refs(env_from, "env_from"))
        if files is not None:
            if isinstance(files, (str, bytes)) or not isinstance(files, Sequence):
                raise TypeError(f"files must be a list, not {files!r}")
            for index, one in enumerate(files):
                encode(environment.files.add(), one, f"files[{index}].")
        return await self._environment(ref(machine, "machine"), environment)

    async def _environment(self, machine: str, environment: model_pb2.Environment) -> Placed:
        request = inside_pb2.EnvironmentRequest(machine=machine, environment=environment)
        return _placed(await self._wire.unary(ENVIRONMENT, request))

    async def services(self, machine: MachineRef, services: Sequence[UsesService]) -> Placed:
        """Proposes that the machine has exactly these guest services, each with its config. In a running machine,
        one that is new is started, one whose config changed is handed the new config, and one that is gone is
        stopped."""
        if isinstance(services, (str, bytes)) or not isinstance(services, Sequence):
            raise TypeError(f"services must be a list, not {services!r}")
        given = [_uses_service(f"services[{index}]", one) for index, one in enumerate(services)]
        return await self._services(ref(machine, "machine"), given)

    async def _services(self, machine: str, services: list[model_pb2.UsesService]) -> Placed:
        request = inside_pb2.ServicesRequest(machine=machine, services=services)
        return _placed(await self._wire.unary(SERVICES, request))

    async def _read(self, machine: MachineRef) -> cluster_pb2.Placed:
        return await self._wire.unary(MACHINE_GET, machine_pb2.GetRequest(machine=ref(machine, "machine")))

    async def _set_env(self, machine: MachineRef, name: str, value: str | SecretRef | None) -> Placed:
        _given.text("name", name)
        change = None if value is None else _env_value(name, value)
        placed = await self._read(machine)
        environment = model_pb2.Environment()
        environment.CopyFrom(placed.inside.environment)
        if change is None:
            if name in environment.env:
                del environment.env[name]
        else:
            environment.env[name].CopyFrom(change)
        return await self._environment(placed.id, environment)

    async def _add_service(self, machine: MachineRef, service: UsesService) -> Placed:
        added = _uses_service("service", service)
        placed = await self._read(machine)
        kept = [one for one in placed.inside.services if one.service != added.service]
        return await self._services(placed.id, [*kept, added])

    async def _remove_service(self, machine: MachineRef, service: ServiceName | str) -> Placed:
        _given.text("service", service)
        placed = await self._read(machine)
        kept = [one for one in placed.inside.services if one.service != service]
        return await self._services(placed.id, kept)


def _env_of(env: Mapping[str, str | SecretRef]) -> dict[str, str | SecretRef]:
    if not isinstance(env, Mapping):
        raise TypeError(f"env must be a mapping of str to a str or a SecretRef, not {env!r}")
    for key in env:
        _given.text("env key", key)
    return dict(env)
