"""The nightly's sdk stage, Python: every call of virtax, as installed from the wheel release/build-python-sdk made of
sdk/python at the commit under test, called against the cluster VIRTAX_API names, each answer checked. The sibling of
ts/all.ts: the same sections in the same order, the same environment, the same checks of each answer.

    python -I py/run.py OUT.json

It reads VIRTAX_API and VIRTAX_API_KEY as the SDK does, NIGHTLY_LABEL (key=value, on everything it makes),
NIGHTLY_RUN, NIGHTLY_ZONE, NIGHTLY_ISSUER, NIGHTLY_RANGE, NIGHTLY_IMAGE, NIGHTLY_URL (a small raw image an EFI machine
boots), NIGHTLY_CERT and NIGHTLY_KEY (a self-signed certificate and its key for a name of no one's, as PEM files), and
NIGHTLY_LICENSE_FILE (a file that holds a license's text, which boxd signed: a secret; it is sent and never printed).

It writes OUT.json: {sdk, run, seconds, called: [...], checks: [{name, ok, detail, seconds}]}. The calls are every
call of a service of the client that was made, as service.call, seen by a wrapper around each service of both
clients; the stage compares them with every public call of every service of virtax.Client. The blocking client makes
every call but those of the efi section, which the asyncio client makes beside the main line; each call is made within
a bound of time (the blocking client's in a worker thread, the asyncio client's under asyncio.wait_for), so one that
never returns fails by its name and the run goes on. Nothing is printed of a secret: only names, ids and the checks'
words. It runs on the oldest Python the SDK takes, 3.10.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import sys
import threading
import time
from collections.abc import Awaitable, Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Generic, Protocol, TypedDict, TypeVar

import virtax

T = TypeVar("T")
T_co = TypeVar("T_co", covariant=True)
C = TypeVar("C")


def env(name: str, otherwise: str | None = None) -> str:
    value = os.environ.get(name) or otherwise
    if value is None:
        raise SystemExit(f"{name} is not set")
    return value


OUT = sys.argv[1] if len(sys.argv) > 1 else "sdk-py.json"
LABEL_KEY, _, LABEL_VALUE = env("NIGHTLY_LABEL").partition("=")
RUN = env("NIGHTLY_RUN")
SLUG = re.sub(r"[^a-z0-9-]", "-", RUN.lower())[-20:]
LABELS = {LABEL_KEY: LABEL_VALUE, "virtax.test.sdk": "python"}
NIGHTLY = {LABEL_KEY: LABEL_VALUE}
ZONE_NAME = env("NIGHTLY_ZONE", "staging.virtax.dev")
ISSUER_NAME = env("NIGHTLY_ISSUER", "try")
RANGE_NAME = env("NIGHTLY_RANGE", "public")
IMAGE_REF = env("NIGHTLY_IMAGE", "docker.io/library/python:3.12-alpine")
RAW_URL = env("NIGHTLY_URL")
SSH_KEY = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJ2dCbz9eKxW7G1Eo6UVt0wQ0nUu8Hk3cYQGv1Xz2r6P nightly-sdk"
NO_NODE = f"nightly-sdk-{SLUG}-nonode"
GiB = virtax.GiB

checks: list[dict[str, object]] = []
called: set[str] = set()
noted = threading.Lock()
began = time.monotonic()


class Named(TypedDict):
    name: str
    labels: dict[str, str]
    tags: list[str]


def named(what: str, *tags: str) -> Named:
    """How everything the program makes is described: its name, the run's label and the program's, its tags."""
    return {"name": f"nightly-sdk-py-{what}", "labels": dict(LABELS), "tags": ["nightly", *tags]}


def say(line: str) -> None:
    sys.stderr.write(f"{datetime.now(timezone.utc).isoformat()} py {line}\n")
    sys.stderr.flush()


def check(name: str, ok: bool, detail: str = "", start: float | None = None) -> None:
    """A check: OK and its words, timed from START."""
    seconds = time.monotonic() - start if start is not None else 0.0
    with noted:
        checks.append({"name": name, "ok": ok, "detail": detail[:400], "seconds": round(seconds, 3)})
    say(f"{'ok' if ok else 'FAILED'} {name}{': ' + detail[:200] if detail else ''}")


class Late(Exception):
    """A call that did not return within its bound."""


def describe(error: BaseException) -> str:
    if isinstance(error, virtax.VirtaxError):
        return f"{type(error).__name__}/{failure_name(error)}: {error}"
    if isinstance(error, Late):
        return str(error)
    return f"{type(error).__name__}: {error}"


def failure_name(error: virtax.VirtaxError) -> str:
    failure = error.failure
    if isinstance(failure, virtax.Unrecognized):
        return failure.name or "Unrecognized"
    return type(failure).__name__


def within(name: str, seconds: float, work: Callable[[], T]) -> T:
    """WORK within SECONDS, in a worker thread: a call that does not return fails with NAME, and the run goes on (the
    thread is left to itself)."""
    answer: list[T] = []
    failed: list[BaseException] = []

    def run() -> None:
        try:
            answer.append(work())
        except BaseException as error:
            failed.append(error)

    thread = threading.Thread(target=run, name=name, daemon=True)
    thread.start()
    thread.join(seconds)
    if thread.is_alive():
        raise Late(f"{name} did not return within {seconds:g} s")
    if failed:
        raise failed[0]
    return answer[0]


def step(
    name: str, work: Callable[[], T], checked: Callable[[T], str | None] | None = None, seconds: float = 60
) -> T | None:
    """One call and its check: CHECKED says what is wrong with the answer, or nothing."""
    start = time.monotonic()
    try:
        answer = within(name, seconds, work)
    except Exception as error:
        check(name, False, describe(error), start)
        return None
    try:
        wrong = checked(answer) if checked is not None else None
    except Exception as error:
        wrong = f"the answer cannot be checked: {describe(error)}"
    check(name, wrong is None, wrong or "", start)
    return answer


def let_go(work: Callable[[], T], seconds: float = 110) -> T:
    """WORK asked again, once a second for at most SECONDS, while it is refused because a worker has not let a disk go
    yet: an unplugged disk is held by its worker until it says it let it go, and the same call then goes through."""
    until = time.monotonic() + seconds
    while True:
        try:
            return work()
        except virtax.VirtaxError as error:
            if not isinstance(error.failure, virtax.DiskNotLetGo) or time.monotonic() > until:
                raise
        time.sleep(1)


def refused(name: str, work: Callable[[], object], wanted: tuple[type, ...] = (), seconds: float = 60) -> None:
    """A call that must be refused: WANTED are the failures that are right (any refusal of the API when empty)."""
    start = time.monotonic()
    try:
        answer = within(name, seconds, work)
    except virtax.VirtaxError as error:
        right = not wanted or isinstance(error.failure, wanted)
        words = "any" if not wanted else ", ".join(one.__name__ for one in wanted)
        check(name, right, f"refused: {failure_name(error)}" if right else f"not the refusal wanted ({words}): "
              f"{describe(error)}", start)
        return
    except Exception as error:
        check(name, False, f"not a refusal of the API: {describe(error)}", start)
        return
    check(name, False, f"answered where a refusal was wanted: {answer!r}"[:300], start)


def section(name: str, work: Callable[[], None]) -> None:
    """A section: its own failures do not stop the others."""
    say(f"section {name}")
    try:
        work()
    except Exception as error:
        check(f"{name}: the section ended early", False, describe(error))


class Closing(Protocol[T_co]):
    def __iter__(self) -> Iterator[T_co]: ...

    def close(self) -> None: ...


def first(
    name: str, open_: Callable[[], Closing[T]], seconds: float, wanted: Callable[[T], bool] = lambda _: True
) -> T:
    """The first item of the stream OPEN_ answers that is WANTED, within SECONDS; the stream then ended."""
    opened: list[Closing[T]] = []

    def read() -> T:
        stream = open_()
        opened.append(stream)
        for item in stream:
            if wanted(item):
                return item
        raise LookupError("the stream ended with nothing wanted")

    try:
        return within(name, seconds, read)
    finally:
        for stream in opened:
            try:
                stream.close()
            except Exception:
                pass


def every(name: str, open_: Callable[[], Iterable[T]], seconds: float) -> list[T]:
    """Every item of the stream OPEN_ answers, until it ends, within SECONDS."""
    return within(name, seconds, lambda: list(open_()))


@dataclass
class Heard:
    """What a command said within a while: its output, its errors, and how it ended, when it did."""

    output: bytes
    errors: bytes
    last: virtax.Written | None
    error: str | None

    def __str__(self) -> str:
        return f"output {self.output[-160:]!r}, errors {self.errors[-80:]!r}, last {self.last!r}" + (
            f", {self.error}" if self.error else ""
        )


def heard(command: virtax.Command, seconds: float, enough: Callable[[bytes], bool] = lambda _: False) -> Heard:
    """What COMMAND says until it ends, ENOUGH is said, or SECONDS have passed."""
    output, errors = bytearray(), bytearray()
    last: list[virtax.Written] = []
    failed: list[str] = []

    def read() -> None:
        try:
            for written in command:
                if isinstance(written, virtax.Output):
                    output.extend(written.bytes)
                elif isinstance(written, virtax.Errors):
                    errors.extend(written.bytes)
                elif isinstance(written, (virtax.Joined, virtax.Missed)):
                    # Said first to a join, before what the command writes: not how it ended.
                    continue
                else:
                    last.append(written)
                    return
                if enough(bytes(output)):
                    return
        except Exception as error:
            failed.append(describe(error))

    thread = threading.Thread(target=read, daemon=True)
    thread.start()
    thread.join(seconds)
    return Heard(bytes(output), bytes(errors), last[0] if last else None, failed[0] if failed else None)


def drained(chunks: virtax.Chunks, seconds: float, enough: Callable[[bytes], bool] = lambda _: False) -> bytes:
    """The bytes CHUNKS carries until it ends, ENOUGH has come, or SECONDS have passed."""
    got = bytearray()

    def read() -> None:
        try:
            for chunk in chunks:
                got.extend(chunk.bytes)
                if enough(bytes(got)):
                    return
        except Exception:
            pass

    thread = threading.Thread(target=read, daemon=True)
    thread.start()
    thread.join(seconds)
    return bytes(got)


def code(heard_: Heard) -> int | None:
    return heard_.last.code if isinstance(heard_.last, virtax.Exited) else None


class Background(Generic[T]):
    """WORK in a thread of its own, its answer or its failure kept."""

    def __init__(self, work: Callable[[], T]) -> None:
        self.answer: list[T] = []
        self.failed: list[BaseException] = []

        def run() -> None:
            try:
                self.answer.append(work())
            except BaseException as error:
                self.failed.append(error)

        self._thread = threading.Thread(target=run, daemon=True)
        self._thread.start()

    def wait(self, seconds: float) -> bool:
        """True once it has ended, within SECONDS."""
        self._thread.join(seconds)
        return not self._thread.is_alive()


class _Seen:
    """A service of a client, every public call made through it noted as service.call and passed through."""

    def __init__(self, target: object, path: str) -> None:
        self._target = target
        self._path = path

    def __getattr__(self, name: str) -> Any:
        value = getattr(self._target, name)
        if name.startswith("_") or not callable(value):
            return value
        where = f"{self._path}.{name}"

        def call(*args: Any, **kwargs: Any) -> Any:
            with noted:
                called.add(where)
            return value(*args, **kwargs)

        return call


def seen(client: C) -> C:
    """CLIENT with each of its services seen."""
    for attr, service in list(vars(client).items()):
        if not attr.startswith("_"):
            setattr(client, attr, _Seen(service, attr))
    return client


def has_tag(tags: Sequence[str], tag: str = "updated") -> str | None:
    return None if tag in tags else repr(tags)


@dataclass
class Made:
    """What the sections make that the later ones use and removal removes."""

    network: virtax.Network | None = None
    boot: virtax.Disk | None = None
    data: virtax.Disk | None = None
    store: virtax.SecretStore | None = None
    machine: virtax.Placed | None = None
    me: virtax.MeAnswer | None = None


c = seen(virtax.Client())
made = Made()


def the_cluster() -> None:
    def version(v: virtax.VersionAnswer) -> str | None:
        return None if re.fullmatch(r"[0-9a-f]{16}", v.build) and v.rules >= 1 else f"build {v.build}, rules {v.rules}"

    step("cluster.version", c.cluster.version, version)
    nodes = step("cluster.nodes", c.cluster.nodes,
                 lambda n: None if any(isinstance(one, virtax.Worker) for one in n.members) else "no worker")
    if nodes is not None:
        controls = [one.name for one in nodes.controls]
        check("cluster.nodes: the leader is a control node", nodes.leader is not None and nodes.leader in controls,
              f"leader {nodes.leader}, controls {controls}")
    step("cluster.leadership", lambda: first("cluster.leadership", c.cluster.leadership, 30),
         lambda n: None if n.name else "no leader named", 40)
    step("cluster.pool", c.cluster.pool, lambda p: None if p.volumes else "no volume")
    step("cluster.totals", c.cluster.totals, lambda t: None if t.workers > 0 and t.cpus > 0 else repr(t))
    worker = next((one for one in (nodes.members if nodes else ()) if isinstance(one, virtax.Worker)
                   and one.placement != "excluded"), None)
    if worker is not None:
        name = worker.name
        step("cluster.node", lambda: c.cluster.node(name), lambda n: None if n.name == name else n.name)
        step("machine.list (on a worker)", lambda: c.machine.list(on=name),
             lambda m: None if all(one.on == name for one in m) else "a machine on another worker")
        # Included already: a change that changes nothing, as the hosts' round trips do every night.
        step("cluster.include", lambda: c.cluster.include(name),
             lambda n: None if isinstance(n, virtax.Worker) and n.placement != "excluded" else repr(n))
    # Nothing of the cluster's nodes is changed: each is asked of a node that does not exist, and must be refused.
    refused("cluster.drain", lambda: c.cluster.drain(NO_NODE), (virtax.NoSuchNode,))
    refused("cluster.undrain", lambda: c.cluster.undrain(NO_NODE), (virtax.NoSuchNode,))
    refused("cluster.exclude", lambda: c.cluster.exclude(NO_NODE), (virtax.NoSuchNode, virtax.NotWorker))
    refused("cluster.leave", lambda: c.cluster.leave(NO_NODE), (virtax.NoSuchNode,))
    # A join with no name is refused at control's door, before anything is proposed: no node is ever added.
    refused("cluster.join", lambda: c.cluster.join(virtax.Learner(kind="worker", name="", at="")))
    step("range.list", c.range.list,
         lambda r: None if any(one.name == RANGE_NAME for one in r) else f"no range {RANGE_NAME}")
    step("range.get", lambda: c.range.get(RANGE_NAME), lambda r: None if r.name == RANGE_NAME else r.name)
    step("issuer.list", c.issuer.list,
         lambda i: None if any(one.name == ISSUER_NAME for one in i.issuers) else f"no issuer {ISSUER_NAME}")
    step("issuer.get", lambda: c.issuer.get(ISSUER_NAME),
         lambda i: None if i.issuer.name == ISSUER_NAME else i.issuer.name)
    guests = step("guest_service.list", c.guest_service.list, lambda s: None if isinstance(s, list) else "not a list")
    if guests:
        guest = guests[0].name
        step("guest_service.get", lambda: c.guest_service.get(guest), lambda s: None if s.name == guest else s.name)
    else:
        refused("guest_service.get", lambda: c.guest_service.get("nightly-no-such-service"))
    hosted = step("host_service.list", c.host_service.list, lambda s: None if isinstance(s, list) else "not a list")
    if hosted:
        host = hosted[0].name
        step("host_service.get", lambda: c.host_service.get(host), lambda s: None if s.name == host else s.name)
    else:
        refused("host_service.get", lambda: c.host_service.get("nightly-no-such-service"))


# The license and the usage reports, as ts/all.ts checks them: which checks are right is told by what license.get
# answers first. No cluster id: no license is taken (a boxd license is refused RulesNotAgreed), none to remove, and no
# report is sent for want of an id. A cluster id: the file's license is installed and answered with the cluster's id,
# removed and put back only when that can be undone, and the cluster left as it was found, whatever fails between.
def license_id(seen_: virtax.LicenseSeen) -> str | None:
    return seen_.state.license.id if isinstance(seen_.state, virtax.LicenseHeld) else None


def license_said(seen_: virtax.LicenseSeen) -> str:
    state = type(seen_.state).__name__
    return json.dumps({"cluster": seen_.cluster, "state": state, "license": license_id(seen_)})


def the_license() -> None:
    before = step("license.get", c.license.get, lambda s: None if s.cluster is not None or isinstance(
        s.state, virtax.LicenseNone) else f"not none and no id: {license_said(s)}")
    start = time.monotonic()
    try:
        answer = within("license.install (not a license)", 60, lambda: c.license.install("this is not a license"))
        check("license.install (not a license)", False,
              f"answered where NotTaken was wanted: {license_said(answer)}", start)
    except virtax.VirtaxError as error:
        failure = error.failure
        right = isinstance(failure, virtax.NotTaken) and failure.why == "not-a-license"
        why = f" ({failure.why})" if isinstance(failure, virtax.NotTaken) else ""
        check("license.install (not a license)", right, f"refused: {describe(error)}{why}", start)
    except Exception as error:
        check("license.install (not a license)", False, describe(error), start)
    file = os.environ.get("NIGHTLY_LICENSE_FILE")
    text: str | None = None
    if file:
        try:
            with open(file) as read:
                text = read.read().strip() or None
        except OSError:
            text = None
    no_text = (f"the license's file cannot be read: {file}" if file
               else "no license to install: NIGHTLY_LICENSE_FILE is not set")
    if before is None:
        untouched = "license.get did not answer, so the cluster's license is not touched"
        check("license.install (a license)", False, untouched)
        check("license.remove", False, untouched)
        step("usage_reports.get", c.usage_reports.get)
    elif before.cluster is None:
        if text:
            given = text
            refused("license.install (a license)", lambda: c.license.install(given), (virtax.RulesNotAgreed,))
        else:
            check("license.install (a license)", False, no_text)
        refused("license.remove", c.license.remove, (virtax.NoLicense,))

        def unsent(r: virtax.Reporting) -> str | None:
            right = r.sent is False and r.because == "no-cluster-id" and r.next is None
            return None if right else (f"not unsent for want of an id: sent {r.sent}, because {r.because}, "
                                       f"last {r.last}, next {r.next is not None}")

        step("usage_reports.get", c.usage_reports.get, unsent)
    else:
        cluster = before.cluster
        with_id(cluster, before, text, no_text)

        def of_cluster(r: virtax.Reporting) -> str | None:
            sent = r.because in ("not-turned-off", "no-opt-out")
            right = (r.because != "no-cluster-id" and r.sent == sent and r.next is not None
                     and r.next.cluster == cluster and r.next.format == 1)
            nxt = None if r.next is None else {"cluster": r.next.cluster, "format": r.next.format}
            return None if right else f"not a report of cluster {cluster}: sent {r.sent}, because {r.because}, {nxt}"

        step("usage_reports.get", c.usage_reports.get, of_cluster)


def with_id(cluster: str, before: virtax.LicenseSeen, text: str | None, no_text: str) -> None:
    """The license's checks of a cluster that has an id, BEFORE being what license.get answered first."""
    held_before = license_id(before)
    file_id: str | None = None
    # What the cluster is to be left with: none (""), or the file's license by its id; None while that is not known
    # to be undoable, and then nothing more is changed.
    wanted: str | None = "" if isinstance(before.state, virtax.LicenseNone) else None
    try:
        if text:
            given = text
            taken = step("license.install (a license)", lambda: c.license.install(given), lambda s: None if (
                license_id(s) is not None and s.cluster == cluster) else (
                f"not taken, with the cluster's id {cluster}: {license_said(s)}"))
            if taken is not None:
                file_id = license_id(taken)
        else:
            check("license.install (a license)", False, no_text)
        if wanted is None and file_id is not None and held_before == file_id:
            wanted = file_id
        if wanted is None:
            check("license.remove", False,
                  "the cluster held a license its build does not take; not removed"
                  if isinstance(before.state, virtax.LicenseRejected)
                  else f"the cluster held license {held_before}, and the file's was not taken; not removed"
                  if file_id is None else "the cluster held another license; not removed")
            return

        def none(s: virtax.LicenseSeen) -> str | None:
            right = isinstance(s.state, virtax.LicenseNone) and s.cluster == cluster
            return None if right else f"not none: {license_said(s)}"

        if file_id is None:
            refused("license.remove", c.license.remove, (virtax.NoLicense,))
        else:
            step("license.remove", c.license.remove, none)
            step("license.get (removed)", c.license.get, none)
        if wanted and text:
            back, again = wanted, text
            step("license.install (put back)", lambda: c.license.install(again),
                 lambda s: None if license_id(s) == back else f"not back: {license_said(s)}")
            step("license.get (put back)", c.license.get,
                 lambda s: None if license_id(s) == back and s.cluster == cluster else f"not back: {license_said(s)}")
    finally:
        if wanted is not None:
            leave_as_found(wanted, text)


def leave_as_found(wanted: str, text: str | None) -> None:
    """Puts the cluster's license back to WANTED (none when empty) when a check between left it otherwise."""
    start = time.monotonic()
    try:
        now = within("license.get (as found)", 60, c.license.get)
        if not wanted and not isinstance(now.state, virtax.LicenseNone):
            now = within("license.remove (as found)", 60, c.license.remove)
        if wanted and license_id(now) != wanted and text:
            given = text
            now = within("license.install (as found)", 60, lambda: c.license.install(given))
        right = isinstance(now.state, virtax.LicenseNone) if not wanted else license_id(now) == wanted
        check("the license is left as it was found", right,
              f"{'none' if not wanted else 'license ' + wanted} wanted, {type(now.state).__name__} left", start)
    except Exception as error:
        check("the license is left as it was found", False, describe(error), start)


def access() -> None:
    made.me = step("access.me", c.access.me, lambda a: None if a.person.id else "no person")
    step("access.provider", c.access.provider, lambda p: None if p.startswith("https://") else p)
    begun = step("access.begin", c.access.begin,
                 lambda b: None if b.attempt and b.at.startswith("https://") else repr(b))
    attempt = begun.attempt if begun is not None else "nightly-no-attempt"
    refused("access.finish", lambda: c.access.finish(attempt, "https://example.invalid/?code=not-a-code"))
    refused("access.pairing", lambda: c.access.pairing("NIGHTLY0"))
    refused("access.approve", lambda: c.access.approve("NIGHTLY0"))
    # A pairing begun and never approved: paired waits for the approval, so it does not answer within its bound.
    pairing = step("access.pair", lambda: c.access.pair(what=f"nightly-sdk-py {RUN}"),
                   lambda p: None if p.pairing and p.code else repr(p))
    start = time.monotonic()
    try:
        session = within("access.paired", 5, lambda: c.access.paired(pairing or "nightly-no-pairing"))
        check("access.paired", False, f"a session where none was approved: of {session.person.id}", start)
    except Late:
        check("access.paired", pairing is not None, "waits for an approval that does not come", start)
    except virtax.VirtaxError as error:
        right = pairing is None and isinstance(error.failure, virtax.NoSuchPairing)
        check("access.paired", right, f"refused: {describe(error)}", start)
    except Exception as error:
        check("access.paired", False, describe(error), start)
    # The nightly calls as an API key: it reads keys, and every change of one is refused to it (NeedsPerson). The
    # operator's own key is only ever read; a change is asked of a key that does not exist.
    me = made.me
    own = me.with_ if me is not None and me.with_ != "session" else None
    if own is not None:
        key_ = own
        step("access.get_key", lambda: c.access.get_key(key_), lambda k: None if k.id == key_ else k.id)
    step("access.list_keys", c.access.list_keys,
         lambda k: None if own is None or any(one.id == own for one in k) else "the caller's key is not listed")
    start = time.monotonic()
    expires = datetime.now(timezone.utc) + timedelta(hours=1)
    try:
        created = within("access.create_key", 60, lambda: c.access.create_key(expires=expires, **named("key")))
    except Exception as error:
        refusal = isinstance(error, virtax.VirtaxError) and isinstance(error.failure, virtax.NeedsPerson)
        check("access.create_key", own is not None and refusal,
              f"refused to an API key: {describe(error)}" if own else describe(error), start)
        refused("access.update_key", lambda: c.access.update_key("key_nightlynosuchkey", name="nightly"),
                (virtax.NeedsPerson, virtax.NoSuchKey))
        refused("access.revoke_key", lambda: c.access.revoke_key("key_nightlynosuchkey"),
                (virtax.NeedsPerson, virtax.NoSuchKey))
        if own is None:
            refused("access.get_key", lambda: c.access.get_key("key_nightlynosuchkey"), (virtax.NoSuchKey,))
        return
    key = created.key.id
    check("access.create_key", bool(key and created.secret), "made", start)
    step("access.get_key", lambda: c.access.get_key(key), lambda k: None if k.id == key else k.id)
    step("access.update_key", lambda: c.access.update_key(key, **named("key-2")),
         lambda k: None if k.name == "nightly-sdk-py-key-2" else repr(k.name))
    step("access.revoke_key", lambda: c.access.revoke_key(key))


def secrets() -> None:
    made.store = step("secret.create_store",
                      lambda: c.secret.create_store(secrets={"FOURTH": b"four"}, **named("store")),
                      lambda s: None if "FOURTH" in s.secrets else ",".join(s.secrets))
    if made.store is None:
        return
    store = made.store.id
    step("secret.get_store", lambda: c.secret.get_store(store), lambda s: None if s.id == store else s.id)
    step("secret.list_stores", lambda: c.secret.list_stores(labels=NIGHTLY),
         lambda s: None if any(one.id == store for one in s) else "not listed")
    step("secret.update_store", lambda: c.secret.update_store(store, **named("store-2")),
         lambda s: None if s.name == "nightly-sdk-py-store-2" else repr(s.name))
    step("secret.set_all", lambda: c.secret.set_all(store, {"FIRST": b"one", "THIRD": b"three", "FOURTH": b"four"}),
         lambda s: None if all(one in s.secrets for one in ("FIRST", "THIRD", "FOURTH")) else ",".join(s.secrets))
    step("secret.set", lambda: c.secret.set(virtax.SecretRef(store=store, name="SECOND"), b"two"),
         lambda s: None if "SECOND" in s.secrets and "FIRST" in s.secrets else ",".join(s.secrets))
    third = virtax.SecretRef(store=store, name="THIRD")
    step("secret.get", lambda: c.secret.get(third),
         lambda s: None if s.name == "THIRD" and s.set is not None else repr(s))
    step("secret.list", lambda: c.secret.list(store), lambda s: None if len(s) == 4 else f"{len(s)} secrets")
    step("secret.remove", lambda: c.secret.remove(virtax.SecretRef(store=store, name="FOURTH")),
         lambda s: None if "FOURTH" not in s.secrets else "still there")
    password = virtax.SecretRef(store=store, name="SECOND")
    cred = step("registry_credential.create", lambda: c.registry_credential.create(
        "registry.nightly.invalid", username="nightly", password=password, **named("registry")),
        lambda r: None if r.username == "nightly" else r.username)
    if cred is not None:
        cid = cred.id
        step("registry_credential.get", lambda: c.registry_credential.get(cid), lambda r: None if r.id == cid else r.id)
        step("registry_credential.list", lambda: c.registry_credential.list(labels=NIGHTLY),
             lambda r: None if any(one.id == cid for one in r) else "not listed")
        step("registry_credential.update", lambda: c.registry_credential.update(cid, username="nightly-2"),
             lambda r: None if r.username == "nightly-2" else r.username)
        step("registry_credential.remove", lambda: c.registry_credential.remove(cid))


def networks_and_disks() -> None:
    made.network = step("network.create", lambda: c.network.create(**named("net")),
                        lambda n: None if n.id else "no id")
    if made.network is not None:
        net = made.network.id
        step("network.get", lambda: c.network.get(net), lambda n: None if n.id == net else n.id)
        step("network.list", lambda: c.network.list(labels=NIGHTLY),
             lambda n: None if any(one.id == net for one in n) else "not listed")
        step("network.update", lambda: c.network.update(net, **named("net", "updated")), lambda n: has_tag(n.tags))
    image = step("image.oci", lambda: c.image.oci(IMAGE_REF, **named("boot")),
                 lambda i: None if i.disk and i.says is not None else repr(i), 300)
    if image is not None:
        boot = virtax_ref(image.disk)
        made.boot = step("disk.get", lambda: c.disk.get(boot), lambda d: None if d.ready else "not ready")
    from_image = step("disk.from_image", lambda: c.disk.from_image(IMAGE_REF, **named("from-image"), wait=True),
                      lambda d: None if d.ready else "not ready", 300)
    made.data = step("disk.create", lambda: c.disk.create(GiB, **named("data"), wait=True),
                     lambda d: None if d.ready and d.size == GiB else repr(d), 120)
    if made.data is not None:
        data = made.data.id
        step("disk.ready", lambda: c.disk.ready(data), lambda d: None if d.ready else "not ready")
        step("disk.list", lambda: c.disk.list(labels=NIGHTLY),
             lambda d: None if any(one.id == data for one in d) else "not listed")
        step("disk.update", lambda: c.disk.update(data, **named("data", "updated")), lambda d: has_tag(d.tags))
        step("disk.grow", lambda: c.disk.grow(data, 2 * GiB), lambda d: None if d.size == 2 * GiB else f"{d.size}")
        copy = step("disk.copy", lambda: c.disk.copy(data, **named("copy"), wait=True),
                    lambda d: None if d.ready and d.size == 2 * GiB else repr(d), 180)
        if copy is not None:
            copied = copy.id
            step("disk.remove (a copy)", lambda: c.disk.remove(copied))
    if from_image is not None:
        gone = from_image.id
        step("disk.remove (from an image)", lambda: c.disk.remove(gone))


def virtax_ref(thing: virtax.Disk | str) -> str:
    return thing if isinstance(thing, str) else thing.id


# Pinning: a small disk of its own and a point of a small machine of its own, each pinned to every worker (and waited
# for until `pinned` says it is on all of them), then to one worker named, then unpinned; and the refusals of a pin to
# a node that is no worker and to one that does not exist. Beside the rest, as the efi section is; whatever fails, what
# it made is unpinned and removed at its end.
def pinned_said(pinned: virtax.Pinned | None) -> str:
    return repr(pinned)


def whole(get: Callable[[], virtax.Pinned | None], seconds: float,
          there: Callable[[virtax.Pinned], bool] = lambda p: p.workers > 0 and len(p.on) >= p.workers) -> virtax.Pinned:
    """GET until its `pinned` says it is on every worker it is to be on (or THERE says so), within SECONDS."""
    until = time.monotonic() + seconds
    while True:
        now = get()
        if now is not None and there(now):
            return now
        if time.monotonic() > until:
            raise Late(f"not on every worker within {seconds:g} s: {pinned_said(now)}")
        time.sleep(3)


Pinning = Callable[[], "virtax.Pinned | None"]


def pins(what: str, pin: Callable[[list[str] | None], virtax.Pinned | None], unpin: Pinning, get: Pinning,
         workers: Sequence[str], ingress: str | None, control: str | None) -> None:
    """The pins of one disk or point: to every worker, to WORKERS[0] alone, the refusals, and the unpin."""

    def known(p: virtax.Pinned) -> bool:
        return all(one in workers for one in p.on)

    step(f"{what}.pin (every worker)", lambda: pin(None), lambda p: None if (
        p is not None and not p.to and 1 <= p.workers <= len(workers) and known(p)) else pinned_said(p))
    step(f"{what}.pin: on every worker it is to be on", lambda: whole(get, 240), lambda p: None if (
        len(p.on) == p.workers and known(p)) else pinned_said(p), 270)
    one = workers[0]
    step(f"{what}.pin (one worker named)", lambda: pin([one]), lambda p: None if (
        p is not None and p.workers == 1 and tuple(p.to) == (one,)) else pinned_said(p))
    step(f"{what}.pin: on the worker named", lambda: whole(get, 120, lambda p: p.workers == 1 and one in p.on),
         lambda p: None if p.workers == 1 and tuple(p.to) == (one,) and one in p.on else pinned_said(p), 150)
    # A member that is no worker (an ingress node) is refused NotWorker; a control node, which is no member, is no node
    # at all to a worker's operations, as `vx node drain` of one says too: NoSuchNode.
    if ingress is not None:
        node = ingress
        refused(f"{what}.pin (to an ingress member, no worker)", lambda: pin([node]), (virtax.NotWorker,))
    else:
        say(f"{what}.pin to a member that is no worker is left out: the cluster has no ingress member")
    if control is not None:
        ctl = control
        refused(f"{what}.pin (to a control node)", lambda: pin([ctl]), (virtax.NoSuchNode,))
    refused(f"{what}.pin (to a node that does not exist)", lambda: pin([NO_NODE]), (virtax.NoSuchNode,))
    step(f"{what}.unpin", unpin, lambda p: None if p is None else pinned_said(p))


def pinning() -> None:
    nodes = within("cluster.nodes (to pin)", 60, c.cluster.nodes)
    workers = [one.name for one in nodes.members if isinstance(one, virtax.Worker)]
    ingress = next((one.name for one in nodes.members if isinstance(one, virtax.Ingress)), None)
    control = nodes.leader or next((one.name for one in nodes.controls), None)
    if not workers:
        raise LookupError("the cluster has no worker")
    disk: virtax.Disk | None = None
    machine: virtax.Placed | None = None
    point: virtax.Point | None = None
    try:
        disk = step("disk.from_image (to pin)", lambda: c.disk.from_image(IMAGE_REF, **named("pin"), wait=True),
                    lambda d: None if d.ready else "not ready", 300)
        if disk is not None:
            did = disk.id
            pins("disk", lambda on: c.disk.pin(did, on=on).pinned, lambda: c.disk.unpin(did).pinned,
                 lambda: c.disk.get(did).pinned, workers, ingress, control)
        image = step("image.oci (a machine to pin a point of)", lambda: c.image.oci(IMAGE_REF, **named("pin-boot")),
                     lambda i: None if i.disk else repr(i), 300)
        if image is None:
            return
        start = image
        machine = step("machine.create (a point to pin)", lambda: c.machine.create(
            start, cpus=1, memory=512 * virtax.MiB, command=["sh", "-c", "exec sleep 1000000"], **named("pin-machine")),
            lambda m: None if m.shape.kind == "oci" else m.shape.kind, 120)
        if machine is None:
            return
        mid = machine.id
        step("machine.until (a point to pin)", lambda: c.machine.until(mid, "running"),
             lambda m: None if m.phase == "running" else m.phase, 180)
        point = step("machine.capture (a point to pin)",
                     lambda: c.machine.capture(mid, **named("pin-point"), wait=True),
                     lambda p: None if p.ready else "not ready", 240)
        if point is not None:
            pid = point.id
            pins("point", lambda on: c.point.pin(pid, on=on).pinned, lambda: c.point.unpin(pid).pinned,
                 lambda: c.point.get(pid).pinned, workers, ingress, control)
    finally:
        if point is not None:
            pid = point.id
            quietly("point.unpin", lambda: c.point.unpin(pid))
            step("point.remove (pinned)", lambda: c.point.remove(pid), None, 120)
        if machine is not None:
            mid = machine.id

            def gone() -> virtax.RemovedWithDisks:
                c.machine.stop(mid, force=True, wait=True)
                return c.machine.remove(mid, disks="all")

            step("machine.remove (a point to pin, with its disks)", gone,
                 lambda r: None if r.removed == mid else r.removed, 120)
        if disk is not None:
            did = disk.id
            quietly("disk.unpin", lambda: c.disk.unpin(did))
            step("disk.remove (pinned)", lambda: c.disk.remove(did), None, 120)


def quietly(name: str, work: Callable[[], object], seconds: float = 60) -> None:
    """WORK, whatever it answers: what is cleaned up on the way."""
    try:
        within(name, seconds, work)
    except Exception as error:
        say(f"{name}: {describe(error)}")


# The efi section, by the asyncio client, beside the main line: a disk from a URL, an EFI image, a machine the
# firmware boots, its serial console.
async def astep(
    name: str, work: Callable[[], Awaitable[T]], checked: Callable[[T], str | None] | None = None, seconds: float = 60
) -> T | None:
    start = time.monotonic()
    try:
        answer = await asyncio.wait_for(work(), seconds)
    except asyncio.TimeoutError:
        check(name, False, f"{name} did not return within {seconds:g} s", start)
        return None
    except Exception as error:
        check(name, False, describe(error), start)
        return None
    wrong = checked(answer) if checked is not None else None
    check(name, wrong is None, wrong or "", start)
    return answer


async def efi() -> None:
    a = seen(virtax.AsyncClient())
    try:
        from_url = await astep("disk.from_url", lambda: a.disk.from_url(RAW_URL, **named("from-url"), wait=True),
                               lambda d: None if d.ready and d.size > 0 else repr(d), 300)
        image = await astep("image.efi", lambda: a.image.efi(RAW_URL, **named("efi")),
                            lambda i: None if i.disk else repr(i), 300)
        if from_url is not None:
            url_disk = from_url.id
            await astep("disk.remove (from a url)", lambda: a.disk.remove(url_disk), None, 120)
        if image is None:
            return
        start = image
        machine = await astep("machine.create (efi)", lambda: a.machine.create(start, memory=GiB, **named("efi")),
                              lambda m: None if m.shape.kind == "efi" else m.shape.kind, 120)
        if machine is None:
            return
        mid = machine.id
        await astep("machine.until (efi)", lambda: a.machine.until(mid, "running"),
                    lambda m: None if m.phase == "running" else m.phase, 180)
        console = await astep("machine.console", lambda: a.machine.console(mid))
        if console is not None:
            said = bytearray()

            async def read() -> None:
                await console.send(virtax.Chunk(bytes=b"\r\n"))
                async for chunk in console:
                    said.extend(chunk.bytes)
                    if said:
                        return

            try:
                await asyncio.wait_for(read(), 45)
            except (asyncio.TimeoutError, Exception) as error:
                say(f"machine.console: {describe(error) if not isinstance(error, asyncio.TimeoutError) else 'quiet'}")
            check("machine.console says something", len(said) > 0, f"{len(said)} bytes")
            try:
                await asyncio.wait_for(console.aclose(), 10)
            except (asyncio.TimeoutError, Exception):
                pass

        def stopped(arrival: virtax.Arrival) -> str | None:
            return None if isinstance(arrival, virtax.Arrived) else repr(arrival)

        await astep("machine.stop (efi)", lambda: a.machine.stop(mid, force=True, wait=True), stopped, 120)
        await astep("machine.remove (efi, with its disks)", lambda: a.machine.remove(mid, disks="all"),
                    lambda r: None if r.removed == mid else r.removed, 120)
    finally:
        try:
            await asyncio.wait_for(a.aclose(), 10)
        except (asyncio.TimeoutError, Exception):
            pass


def efi_section() -> None:
    section("efi", lambda: asyncio.run(efi()))


def ran(machine: str, command: list[str], given: bytes | None = None, seconds: float = 30,
        enough: Callable[[bytes], bool] = lambda _: False, **exec_: Any) -> Heard:
    """COMMAND run inside MACHINE, GIVEN its input (and then the end of it), and what it said within SECONDS."""
    running = c.inside.exec(machine, command, **exec_)
    try:
        if given is not None:
            running.send(virtax.Chunk(bytes=given))
        running.end()
        return heard(running, seconds, enough)
    finally:
        running.close()


def arrived(phase: virtax.Phase) -> Callable[[virtax.Arrival], str | None]:
    def at(arrival: virtax.Arrival) -> str | None:
        right = isinstance(arrival, virtax.Arrived) and arrival.machine.phase == phase
        return None if right else repr(arrival)[:300]

    return at


def blocks(m: virtax.Placed) -> list[virtax.BlockDevice]:
    return [one for one in m.shape.devices if isinstance(one, virtax.BlockDevice)]


def nets(m: virtax.Placed) -> list[virtax.NetDevice]:
    return [one for one in m.shape.devices if isinstance(one, virtax.NetDevice)]


def a_machine() -> None:
    network, boot, data, store = made.network, made.boot, made.data, made.store
    if network is None or boot is None or data is None or store is None:
        raise LookupError("its network, disks or secrets were not made")
    net, sid = network.id, store.id
    image = virtax.FromOci(disk=boot.id, says=boot.says)
    guests: list[virtax.GuestService] = []
    try:
        guests = within("guest_service.list (for the machine)", 60, c.guest_service.list)
    except Exception as error:
        say(f"guest_service.list: {describe(error)}")
    secret_file = virtax.SecretFile(path="/run/nightly-secret", secret=virtax.SecretRef(store=sid, name="SECOND"),
                                    mode=0o400)
    command = ["sh", "-c", "echo nightly-log-line; mkdir -p /www && echo nightly-tunnel > /www/index.html && "
               "exec python3 -m http.server 8080 -d /www"]
    placed = step("machine.create", lambda: c.machine.create(
        image, cpus=1, memory=GiB, most=virtax.MostGiven(cpus=2, memory=2 * GiB), command=command,
        env={"FROM_CREATE": "yes", "FROM_SECRET": virtax.SecretRef(store=sid, name="FIRST")}, env_from=[sid],
        files=[secret_file], services=[virtax.UsesService(service=guests[0].name)] if guests else [],
        devices=[virtax.NetDevice(name="eth0", network=net),
                 virtax.BlockDevice(name="data", disk=data.id, mount_at="/data")], **named("oci")),
        lambda m: None if m.shape.kind == "oci" else m.shape.kind, 120)
    if placed is None:
        return
    made.machine = placed
    mid = placed.id
    # A machine runs once it is made.
    if step("machine.until", lambda: c.machine.until(mid, "running"),
            lambda m: None if m.phase == "running" else m.phase, 180) is None:
        return
    step("machine.get", lambda: c.machine.get(mid), lambda m: None if m.id == mid and m.phase == "running" else m.phase)
    step("machine.list", lambda: c.machine.list(labels=NIGHTLY),
         lambda m: None if any(one.id == mid for one in m) else "not listed")
    step("machine.watch", lambda: first("machine.watch", lambda: c.machine.watch(mid), 30),
         lambda m: None if m.id == mid else m.id, 40)
    step("machine.update", lambda: c.machine.update(mid, **named("oci", "updated")), lambda m: has_tag(m.tags))
    step("machine.get: its net", lambda: c.machine.get(mid), lambda m: None if any(
        one.name == "eth0" and one.network == net and one.address for one in nets(m)) else repr(nets(m)))
    step("machine.get: its block", lambda: c.machine.get(mid), lambda m: None if any(
        one.name == "data" and one.disk == data.id for one in blocks(m)) else repr(blocks(m)))
    step("machine.list (on the network)", lambda: c.machine.list(network=net),
         lambda m: None if any(one.id == mid for one in m) else "the machine is not on the network")
    step("cluster.events", lambda: first("cluster.events", lambda: c.cluster.events(after=0, machine=mid), 30),
         lambda e: None if e.time else "no event", 40)

    # Inside: exec, a command kept and joined, taken by another caller, a shell, a tunnel, logs, files.
    def exec_said(h: Heard) -> str | None:
        right = (code(h) == 3 and b"from-input" in h.output and b"yes one two" in h.output
                 and b"to-errors" in h.errors)
        return None if right else str(h)

    said_back = "cat; echo to-errors >&2; echo $FROM_CREATE $FROM_SECRET $SECOND; exit 3"
    step("inside.exec", lambda: ran(mid, ["sh", "-c", said_back], b"from-input\n"), exec_said)
    step("inside.exec: input, both outputs and the exit code",
         lambda: ran(mid, ["sh", "-c", "read line; echo out:$line; echo err:$line >&2; exit 4"], b"given\n"),
         lambda h: None if b"out:given" in h.output and b"err:given" in h.errors and code(h) == 4 else str(h))
    try:
        kept = step("inside.exec (kept)", lambda: c.inside.exec(
            mid, ["sh", "-c", "while read line; do echo kept:$line; done"], keep=True, as_="nightly-kept"))
        if kept is not None:
            joined = step("inside.join", lambda: c.inside.join(mid, "nightly-kept"))
            taken = heard(kept, 30)
            check("inside.join takes the command from its first caller", isinstance(taken.last, virtax.Taken),
                  str(taken))
            kept.close()
            if joined is not None:
                joined.send(virtax.Chunk(bytes=b"again\n"))
                said = heard(joined, 20, lambda out: b"kept:again" in out)
                check("inside.join: the joined command answers its new caller", b"kept:again" in said.output, str(said))
                try:
                    joined.send(virtax.Signal(signal="term"))
                except Exception:
                    pass
                joined.close()
    except Exception as error:
        check("inside.exec (kept) and inside.join", False, describe(error))
    try:
        step("inside.exec (a shell, with a terminal)", lambda: ran(
            mid, ["/bin/sh"], b"echo nightly-$((6*7))\nexit\n", 20, lambda out: b"nightly-42" in out,
            terminal=virtax.Terminal(columns=120, rows=40)),
            lambda h: None if b"nightly-42" in h.output else str(h), 40)

        # The tunnel goes to what listens inside: the machine's web server, once it answers there.
        def answers() -> Heard:
            tries = 0
            while True:
                h = ran(mid, ["sh", "-c", "wget -q -O - http://127.0.0.1:8080/"])
                if code(h) == 0 or tries >= 60:
                    return h
                tries += 1
                time.sleep(1)

        step("the machine's port 8080 answers inside it", answers,
             lambda h: None if b"nightly-tunnel" in h.output else str(h), 90)
        tunnel = step("inside.tunnel", lambda: c.inside.tunnel(mid, port=8080))
        if tunnel is not None:
            tunnel.send(virtax.Chunk(bytes=b"GET / HTTP/1.0\r\nHost: nightly\r\n\r\n"))
            got = drained(tunnel, 20, lambda text: b"nightly-tunnel" in text)
            check("inside.tunnel reaches the machine's port", b"nightly-tunnel" in got, repr(got[:120]))
            tunnel.close()
    except Exception as error:
        check("inside.exec (a shell) and inside.tunnel", False, describe(error))
    step("inside.logs", lambda: first("inside.logs", lambda: c.inside.logs(mid, tail=50), 30,
                                      lambda line: "nightly-log-line" in line.line),
         lambda line: None if line.stream == "output" else line.stream, 40)
    fs = c.fs
    written = b"written by the sdk\n"
    step("fs.mkdir", lambda: fs.mkdir(mid, "/tmp/nightly"), lambda e: None if e.type == "directory" else e.type)
    step("fs.write", lambda: fs.write(mid, "/tmp/nightly/a.txt", written),
         lambda e: None if e.size == 19 else f"{e.size}")

    def content(items: list[virtax.Read]) -> bytes:
        return b"".join(one.bytes for one in items if isinstance(one, virtax.Chunk))

    step("fs.read", lambda: every("fs.read", lambda: fs.read(mid, "/tmp/nightly/a.txt", offset=11), 30),
         lambda items: None if content(items) == b"the sdk\n" else repr(content(items)))
    step("fs.read (the whole file: its entry, its bytes, how many were sent)",
         lambda: every("fs.read", lambda: fs.read(mid, "/tmp/nightly/a.txt"), 30),
         lambda items: None if items and isinstance(items[0], virtax.Entry) and isinstance(items[-1], virtax.Sent)
         and items[-1].sent == 19 and content(items) == written else repr(items)[:300])
    step("fs.stat", lambda: fs.stat(mid, "/tmp/nightly/a.txt"),
         lambda e: None if e.type == "file" and e.size == 19 else repr(e))
    step("fs.rename", lambda: fs.rename(mid, "/tmp/nightly/a.txt", "/tmp/nightly/b.txt"),
         lambda e: None if e.name == b"b.txt" else repr(e.name))
    step("fs.list", lambda: every("fs.list", lambda: fs.list(mid, "/tmp/nightly"), 30),
         lambda entries: None if [one.name for one in entries] == [b"b.txt"] else repr([one.name for one in entries]))
    step("fs.realpath", lambda: fs.realpath(mid, "/tmp/nightly/../nightly/b.txt"),
         lambda p: None if p == b"/tmp/nightly/b.txt" else repr(p))
    # Bytes given in pieces, one larger than a message may be, arrive whole: the SDK cuts them.
    big = b"a" * virtax.MiB + b"b" * (4 * virtax.MiB) + b"c" * virtax.MiB
    step("fs.write of 6 MiB given as pieces of 1, 4 and 1 MiB",
         lambda: fs.write(mid, "/tmp/nightly/big", iter([big[: virtax.MiB], big[virtax.MiB : 5 * virtax.MiB],
                                                         big[5 * virtax.MiB :]])),
         lambda e: None if e.size == len(big) else f"{e.size}")
    step("fs.read of those 6 MiB, whole", lambda: every("fs.read", lambda: fs.read(mid, "/tmp/nightly/big"), 60),
         lambda items: None if content(items) == big else f"{len(content(items))} bytes")
    # A write whose input fails is never taken for the file's end: the call is cut, and the machine's file is as it
    # was, or not there if it was not; the write fails with the input's own failure.
    broke = RuntimeError("the input broke")

    def failing() -> Iterator[bytes]:
        yield b"half of it"
        raise broke

    def fails_with(name: str, work: Callable[[], object]) -> None:
        start = time.monotonic()
        try:
            within(name, 60, work)
        except BaseException as error:
            check(name, error is broke, "" if error is broke else describe(error), start)
        else:
            check(name, False, "answered", start)

    step("fs.write from pieces that all come",
         lambda: fs.write(mid, "/tmp/nightly/tried", iter([b"tried ", b"whole\n"])),
         lambda e: None if e.size == 12 else f"{e.size}")
    fails_with("fs.write whose input fails fails with the input's failure",
               lambda: fs.write(mid, "/tmp/nightly/tried", failing()))
    step("fs.write whose input fails leaves the file as it was",
         lambda: every("fs.read", lambda: fs.read(mid, "/tmp/nightly/tried"), 30),
         lambda items: None if content(items) == b"tried whole\n" else repr(content(items)))
    fails_with("fs.write whose input fails, where there was no file, fails with the input's failure",
               lambda: fs.write(mid, "/tmp/nightly/never", failing()))
    refused("fs.write whose input fails leaves no file where there was none",
            lambda: fs.stat(mid, "/tmp/nightly/never"), (virtax.NotFound,))
    step("fs.remove", lambda: fs.remove(mid, "/tmp/nightly", recursive=True))
    step("fs.read of a secret's file", lambda: every("fs.read", lambda: fs.read(mid, "/run/nightly-secret"), 30),
         lambda items: None if content(items) == b"two" else f"{len(content(items))} bytes")

    # What it carries: environment, services, names, egress, devices, size.
    def env_of(m: virtax.Placed) -> dict[str, str | virtax.SecretRef]:
        return dict(m.inside.env) if m.inside is not None else {}

    def services_of(m: virtax.Placed) -> list[str]:
        return [one.service for one in m.inside.services] if m.inside is not None else []

    step("machine.set_env", lambda: c.machine.set_env(mid, "SET_ONE", "1"),
         lambda m: None if env_of(m).get("SET_ONE") == "1" else repr(env_of(m)))
    step("inside.environment", lambda: c.inside.environment(
        mid, env={"SET_ALL": "2", "FROM_CREATE": "yes"}, env_from=[sid], files=[secret_file]),
        lambda m: None if env_of(m).get("SET_ALL") == "2" and "SET_ONE" not in env_of(m) else repr(env_of(m)))
    if guests:
        service = guests[0].name
        step("inside.services", lambda: c.inside.services(mid, [virtax.UsesService(service=service, config={})]),
             lambda m: None if service in services_of(m) else "not used")
        step("machine.remove_service", lambda: c.machine.remove_service(mid, service),
             lambda m: "still used" if service in services_of(m) else None)
        step("machine.add_service", lambda: c.machine.add_service(mid, virtax.UsesService(service=service)),
             lambda m: None if service in services_of(m) else "not used")
    else:
        nosuch = "nightly-no-such-service"
        refused("machine.add_service", lambda: c.machine.add_service(mid, virtax.UsesService(service=nosuch)))
        refused("inside.services", lambda: c.inside.services(mid, [virtax.UsesService(service=nosuch, config={})]))
        # Neither the SDK nor control refuses a service the machine does not have: its services are as they were.
        step("machine.remove_service", lambda: c.machine.remove_service(mid, nosuch),
             lambda m: "used" if nosuch in services_of(m) else None)

    # A call of a guest service the machine does not have, by a method of the right form: NoSuchService.
    def call_no_such() -> bytes:
        call = c.inside.call(mid, "nightly-no-such-service", "/nightly.NoSuch/Method")
        try:
            call.end()
            return b"".join(chunk.bytes for chunk in call)
        finally:
            call.close()

    refused("a call of a guest service the machine does not have", call_no_such, (virtax.NoSuchService,))
    name = f"nightly-sdk-{SLUG}"
    step("machine.names", lambda: c.machine.names(mid, "eth0", [name]),
         lambda m: None if any(one.name == "eth0" and name in one.names for one in nets(m)) else "the name is not kept")
    step("machine.egress", lambda: c.machine.egress(mid, "eth0", True), lambda m: None if m.id == mid else m.id)
    spare = within("disk.create (spare)", 120, lambda: c.disk.create(GiB, **named("spare"), wait=True))
    second: virtax.Network | None = None
    try:
        sp = spare.id

        def plugged(m: virtax.Placed, name: str | None = None) -> bool:
            return any(one.disk == sp and (name is None or one.name == name) for one in blocks(m))

        step("machine.add_block", lambda: c.machine.add_block(mid, disk=sp),
             lambda m: None if plugged(m) else "not plugged", 120)
        now = within("machine.get", 60, lambda: c.machine.get(mid))
        block = next((one.name for one in blocks(now) if one.disk == sp), None)
        if block is not None:
            bname = block
            step("machine.unplug", lambda: c.machine.unplug(mid, bname),
                 lambda m: "still plugged" if plugged(m) else None, 120)
        step("machine.add_device",
             lambda: let_go(lambda: c.machine.add_device(mid, virtax.BlockDevice(disk=sp, name="spare"))),
             lambda m: None if plugged(m, "spare") else "not plugged", 120)
        step("machine.unplug (spare)", lambda: c.machine.unplug(mid, "spare"),
             lambda m: "still plugged" if plugged(m) else None, 120)
        step("machine.plug",
             lambda: let_go(lambda: c.machine.plug(mid, virtax.BlockDevice(disk=sp, name="spare-plugged"))),
             lambda m: None if plugged(m, "spare-plugged") else "not plugged", 120)
        step("machine.unplug (plugged)", lambda: c.machine.unplug(mid, "spare-plugged"),
             lambda m: "still plugged" if plugged(m) else None, 120)
        second = within("network.create (a second)", 60, lambda: c.network.create(**named("net-2")))
        other = second.id
        step("machine.add_net", lambda: c.machine.add_net(mid, network=other),
             lambda m: None if any(one.network == other for one in nets(m)) else "not plugged", 120)
        now = within("machine.get", 60, lambda: c.machine.get(mid))
        net2 = next((one.name for one in nets(now) if one.network == other), None)
        if net2 is not None:
            n2 = net2
            quietly("machine.unplug (a second net)", lambda: c.machine.unplug(mid, n2), 120)
    finally:
        quietly("disk.remove (spare)", lambda: c.disk.remove(spare.id))
        if second is not None:
            other_net = second.id
            quietly("network.remove (a second)", lambda: c.network.remove(other_net))
    step("machine.resize", lambda: c.machine.resize(mid, cpus=2, memory=2 * GiB),
         lambda m: None if m.shape.cpus == 2 and m.shape.memory == 2 * GiB else f"{m.shape.cpus} {m.shape.memory}", 120)
    step("machine.remove_cpu", lambda: c.machine.remove_cpu(mid, 1),
         lambda m: None if m.shape.cpus == 1 else f"{m.shape.cpus}", 120)
    step("machine.add_cpu", lambda: c.machine.add_cpu(mid, 1),
         lambda m: None if m.shape.cpus == 2 else f"{m.shape.cpus}", 120)
    step("machine.remove_memory", lambda: c.machine.remove_memory(mid, GiB),
         lambda m: None if m.shape.memory == GiB else f"{m.shape.memory}", 120)
    step("machine.add_memory", lambda: c.machine.add_memory(mid, GiB),
         lambda m: None if m.shape.memory == 2 * GiB else f"{m.shape.memory}", 120)

    # Its life: pause, resume, stop, start, hibernate, wake, a move and back.
    step("machine.pause", lambda: c.machine.pause(mid, wait=True), arrived("paused"), 120)
    step("machine.resume", lambda: c.machine.resume(mid, wait=True), arrived("running"), 120)
    step("machine.stop", lambda: c.machine.stop(mid, wait=True), arrived("stopped"), 180)
    step("machine.start", lambda: c.machine.start(mid, wait=True), arrived("running"), 180)
    step("machine.hibernate", lambda: c.machine.hibernate(mid, wait=True), arrived("hibernated"), 240)
    step("machine.wake", lambda: c.machine.wake(mid, wait=True), arrived("running"), 240)
    a_move(mid)

    # A point of it, and a machine carried on from the point.
    point = step("machine.capture", lambda: c.machine.capture(placed, **named("point"), wait=True),
                 lambda p: None if p.ready else "not ready", 240)
    if point is not None:
        pid = point.id
        step("point.ready", lambda: c.point.ready(pid), lambda p: None if p.ready else "not ready", 120)
        step("point.get", lambda: c.point.get(pid), lambda p: None if p.id == pid and p.of == mid else repr(p)[:300])
        step("point.list", lambda: c.point.list(of=mid),
             lambda p: None if any(one.id == pid for one in p) else "not listed")
        step("point.update", lambda: c.point.update(pid, **named("point", "updated")), lambda p: has_tag(p.tags))
        resume = step("image.point", lambda: c.image.point(point), lambda r: None if r.disk else "no disk", 240)
        # A machine carried on from a point has the point's devices: its net, and a copy of the point's data disk.
        point_data = next((one.disk for one in point.disks if one.name == "data"), None)
        data_copy = None
        if point_data is not None:
            pd = point_data
            data_copy = step("disk.copy (the point's data disk)",
                             lambda: c.disk.copy(pd, **named("point-data"), wait=True),
                             lambda d: None if d.ready else "not ready", 180)
        carried: virtax.Arrival | None = None
        if resume is not None and data_copy is not None:
            start, copy = resume, data_copy.id
            carried = step("machine.create (from a point)", lambda: c.machine.create(
                start, devices=[virtax.NetDevice(name="eth0", network=net),
                                virtax.BlockDevice(name="data", disk=copy, mount_at="/data")],
                **named("from-point"), wait=True), arrived("running"), 240)
        if carried is not None:
            fid = carried.machine.id
            step("a machine from a point holds the point's files", lambda: ran(fid, ["cat", "/www/index.html"]),
                 lambda h: None if b"nightly-tunnel" in h.output else str(h))

            def gone() -> virtax.RemovedWithDisks:
                c.machine.stop(fid, force=True, wait=True)
                return c.machine.remove(fid, disks="all")

            step("machine.remove (from a point)", gone, lambda r: None if r.removed == fid else r.removed, 120)
        else:
            # What image.point and the copy made, which no machine took: image.point's own copy has no label.
            if resume is not None:
                lost = virtax_ref(resume.disk)
                quietly("disk.remove (image.point's copy)", lambda: c.disk.remove(lost))
            if data_copy is not None:
                dc = data_copy.id
                quietly("disk.remove (the point's data disk's copy)", lambda: c.disk.remove(dc))
        step("point.remove", lambda: c.point.remove(pid), None, 120)


def a_move(mid: str) -> None:
    """The move of the machine, followed as it goes, and the machine brought back."""
    before = within("machine.get", 60, lambda: c.machine.get(mid)).on
    start = time.monotonic()
    moved = Background(lambda: c.machine.move(mid, wait=True))
    # Followed once the move has begun: until then, and once it has ended, moving answers NotMoving.
    followed = ""
    tries = 0
    while True:
        try:
            last = first("machine.moving", lambda: c.machine.moving(mid), 240, lambda p: p.step in ("done", "failed"))
            followed = last.step
            break
        except Exception as error:
            not_moving = isinstance(error, virtax.VirtaxError) and isinstance(error.failure, virtax.NotMoving)
            if not not_moving or tries >= 50:
                followed = describe(error)
                break
            if moved.wait(0.1):
                followed = "ended before it could be followed (NotMoving)"
                break
            tries += 1
    if not moved.wait(max(1.0, 240 - (time.monotonic() - start))):
        check("machine.move", False, "machine.move did not return within 240 s", start)
    elif moved.failed:
        check("machine.move", False, describe(moved.failed[0]), start)
    else:
        arrival = moved.answer[0]
        right = isinstance(arrival, virtax.Arrived) and arrival.machine.on != before
        check("machine.move", right, repr(arrival)[:300], start)
    check("machine.moving follows the move to its end", followed == "done" or followed.startswith("ended before"),
          followed)
    start = time.monotonic()
    try:
        back = within("machine.back", 240, lambda: c.machine.back(mid))
        check("machine.back", back.id == mid, f"on {back.on}", start)
    except Exception as error:
        check("machine.back", isinstance(error, virtax.VirtaxError), f"refused: {describe(error)}", start)


def ingress() -> None:
    if made.machine is None:
        raise LookupError("no machine to point at")
    mid = made.machine.id
    block = "192.0.2.0/24"
    port = step("port.allocate", lambda: c.port.allocate(
        RANGE_NAME, "tcp", to=virtax.Target(machine=mid, net="eth0", port=8080), **named("port")),
        lambda p: None if p.port > 0 and p.to is not None and p.to.machine == mid else repr(p))
    if port is not None:
        po = port.id
        step("port.get", lambda: c.port.get(po), lambda p: None if p.id == po else p.id)
        step("port.list", lambda: c.port.list(labels=NIGHTLY),
             lambda p: None if any(one.id == po for one in p) else "not listed")
        step("port.update", lambda: c.port.update(po, **named("port", "updated")), lambda p: has_tag(p.tags))
        step("port.allow", lambda: c.port.allow(po, from_=[block]),
             lambda p: None if block in p.from_ else repr(p.from_))
        step("port.point", lambda: c.port.point(po, to=None), lambda p: None if p.to is None else repr(p.to))
        step("port.release", lambda: c.port.release(po))
    gateway = step("gateway.create", lambda: c.gateway.create(RANGE_NAME, to=mid, **named("gateway")),
                   lambda g: None if g.port > 0 and g.host_key.key else repr(g))
    if gateway is not None:
        gw = gateway.id
        step("gateway.get", lambda: c.gateway.get(gw), lambda g: None if g.id == gw else g.id)
        step("gateway.list", lambda: c.gateway.list(labels=NIGHTLY),
             lambda g: None if any(one.id == gw for one in g) else "not listed")
        step("gateway.update", lambda: c.gateway.update(gw, **named("gateway", "updated")), lambda g: has_tag(g.tags))
        key = step("gateway.authorize", lambda: c.gateway.authorize(gw, SSH_KEY, users=["root"], **named("ssh-key")),
                   lambda k: None if k.fingerprint else "no fingerprint")
        if key is not None:
            kid = key.id
            step("gateway.revoke", lambda: c.gateway.revoke(gw, kid))
        step("gateway.allow", lambda: c.gateway.allow(gw, from_=[block]),
             lambda g: None if block in g.from_ else repr(g.from_))
        step("gateway.point", lambda: c.gateway.point(gw, to=None), lambda g: None if g.to is None else g.to)
        step("gateway.remove", lambda: c.gateway.remove(gw))
    domain = f"nightly-{SLUG}-py.sdk.invalid"
    zone = step("zone.create", lambda: c.zone.create(domain, **named("zone")),
                lambda z: None if z.domain.rstrip(".") == domain else z.domain)
    if zone is not None:
        zid = zone.id
        step("zone.get", lambda: c.zone.get(zid), lambda z: None if z.id == zid else z.id)
        step("zone.list", lambda: c.zone.list(labels=NIGHTLY),
             lambda z: None if any(one.id == zid for one in z) else "not listed")
        step("zone.update", lambda: c.zone.update(zid, **named("zone", "updated")), lambda z: has_tag(z.tags))
        # A record's name is the whole name in DNS, in the zone: www.<the zone's domain>.
        www = f"www.{domain}"

        def has_a(z: virtax.Zone) -> bool:
            return any(r.name.rstrip(".") == www and r.kind == "a" and "192.0.2.7" in r.values for r in z.records)

        step("zone.set", lambda: c.zone.set(zid, name=www, kind="a", values=["192.0.2.7"]),
             lambda z: None if has_a(z) else repr(z.records)[:300])
        step("zone.unset", lambda: c.zone.unset(zid, name=www, kind="a"), lambda z: "still set" if has_a(z) else None)
        step("zone.remove", lambda: c.zone.remove(zid))
    hostname = f"nightly-{SLUG}-py.{ZONE_NAME}"
    issued = step("certificate.issue", lambda: c.certificate.issue([hostname], ISSUER_NAME, **named("cert")),
                  lambda cert: None if hostname in cert.hostnames else repr(cert.hostnames))
    if issued is not None:
        ce = issued.id
        step("certificate.ready", lambda: c.certificate.ready(ce),
             lambda cert: None if cert.state == "issued" else cert.state, 180)
        step("certificate.get", lambda: c.certificate.get(ce), lambda cert: None if cert.id == ce else cert.id)
        step("certificate.list", lambda: c.certificate.list(labels=NIGHTLY),
             lambda cs: None if any(one.id == ce for one in cs) else "not listed")
        step("certificate.update", lambda: c.certificate.update(ce, **named("cert", "updated")),
             lambda cert: has_tag(cert.tags))
        step("certificate.renew", lambda: c.certificate.renew(ce), lambda cert: None if cert.id == ce else cert.id, 180)
    given: virtax.Certificate | None = None
    if made.store is not None:
        sid = made.store.id
        cert_ref, key_ref = virtax.SecretRef(store=sid, name="CERT"), virtax.SecretRef(store=sid, name="KEY")
        with open(env("NIGHTLY_CERT"), "rb") as read:
            cert_pem = read.read()
        with open(env("NIGHTLY_KEY"), "rb") as read:
            key_pem = read.read()
        within("secret.set (CERT)", 60, lambda: c.secret.set(cert_ref, cert_pem))
        within("secret.set (KEY)", 60, lambda: c.secret.set(key_ref, key_pem))
        given = step("certificate.given", lambda: c.certificate.given(cert_ref, key_ref, **named("given")),
                     lambda cert: None if isinstance(cert.source, virtax.FromSecrets) and cert.hostnames
                     else repr(cert))
    choice: virtax.CertificateId | virtax.FromIssuer = (
        issued.id if issued is not None else virtax.FromIssuer(issuer=ISSUER_NAME))
    host = step("host.create", lambda: c.host.create(
        hostname, to=virtax.HostTarget(machine=mid, port=8080), certificate=choice, **named("host")),
        lambda h: None if h.hostname == hostname else h.hostname)
    if host is not None:
        ho = host.id
        step("host.ready", lambda: c.host.ready(ho), lambda h: None if h.id == ho else h.id, 180)
        step("host.get", lambda: c.host.get(ho), lambda h: None if h.id == ho else h.id)
        step("host.list", lambda: c.host.list(labels=NIGHTLY),
             lambda hs: None if any(one.id == ho for one in hs) else "not listed")
        step("host.update", lambda: c.host.update(ho, **named("host", "updated")), lambda h: has_tag(h.tags))
        step("host.allow", lambda: c.host.allow(ho, from_=[block]),
             lambda h: None if block in h.from_ else repr(h.from_))
        step("host.proxy_protocol", lambda: c.host.proxy_protocol(ho, True),
             lambda h: None if h.proxy_protocol is True else repr(h.proxy_protocol))
        step("host.certify", lambda: c.host.certify(ho, virtax.FromIssuer(issuer=ISSUER_NAME)),
             lambda h: None if h.id == ho else h.id)
        step("host.point", lambda: c.host.point(ho, to=None), lambda h: None if h.to is None else repr(h.to))
        step("host.remove", lambda: c.host.remove(ho))
    if issued is not None:
        ce = issued.id
        step("certificate.remove", lambda: c.certificate.remove(ce))
    if given is not None:
        gi = given.id
        step("certificate.remove (given)", lambda: c.certificate.remove(gi))


def removal() -> None:
    if made.machine is not None:
        mid = made.machine.id
        step("machine.stop (to remove)", lambda: c.machine.stop(mid, force=True, wait=True), arrived("stopped"), 120)
        step("machine.remove", lambda: c.machine.remove(mid, disks="boot"),
             lambda r: None if r.removed == mid else r.removed, 120)
    if made.data is not None:
        data = made.data.id
        step("disk.remove", lambda: c.disk.remove(data), None, 120)
    if made.network is not None:
        net = made.network.id
        step("network.remove", lambda: c.network.remove(net), None, 120)
    if made.store is not None:
        sid = made.store.id
        step("secret.remove_store", lambda: c.secret.remove_store(sid))


def main() -> None:
    pinned = efi_running = None
    try:
        section("the cluster", the_cluster)
        section("the license and the usage reports", the_license)
        section("access", access)
        section("secrets and registry credentials", secrets)
        section("networks and disks", networks_and_disks)
        pinned = threading.Thread(target=lambda: section("pinning", pinning), daemon=True)
        efi_running = threading.Thread(target=efi_section, daemon=True)
        pinned.start()
        efi_running.start()
        section("a machine and everything inside it", a_machine)
        section("ingress: ports, gateways, zones, certificates, hosts", ingress)
    finally:
        # Removal also when a step, or the program, failed: whatever it made is removed.
        for name, thread in (("efi", efi_running), ("pinning", pinned)):
            if thread is not None:
                thread.join(1200)
                if thread.is_alive():
                    check(f"{name}: the section ended", False, "still running after 1200 s")
        section("removal", removal)
        # Last of all: to an API key it is refused (NeedsPerson); a session it would end, so nothing comes after it.
        if made.me is not None and made.me.with_ == "session":
            step("access.sign_out", c.access.sign_out)
        else:
            refused("access.sign_out", c.access.sign_out, (virtax.NeedsPerson,))
        step("close", c.close, None, 30)
        with noted:
            done = list(checks)
            answer = {"sdk": "python", "run": RUN, "seconds": round(time.monotonic() - began, 3),
                      "called": sorted(called), "checks": done}
        with open(OUT, "w") as out:
            json.dump(answer, out, indent=2)
        say(f"done: {sum(1 for one in done if not one['ok'])} of {len(done)} checks failed")
        sys.stderr.flush()
        os._exit(0)


if __name__ == "__main__":
    main()
