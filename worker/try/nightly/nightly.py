"""What the nightly's stages share (worker/try/nightly/*): imported, never run.

A stage is called from the root of a virtax checkout as

    NAME --out DIR --budget SECONDS --run RUN
    NAME --cleanup --run RUN

It reaches staging as the worker/try scripts do: the vx of the build the control node runs, on ctl-0, with the
operator's environment there (~/virtax-env, which reads the API key from its file on ctl-0; the key never leaves
ctl-0 and is never printed). Every machine, disk, network and point it makes carries the label
virtax.test=nightly-RUN; it removes exactly what it made, by id, from its own list (DIR/made.tsv), and --cleanup
removes what a stopped run of RUN left, found by that label and nothing else.

It writes DIR/result.json (status, checks, figures, left_behind, inherited, notes) and its logs into DIR. What a
stage could not remove is its own fault, its left_behind, and is noted in left-behind.tsv beside DIR (the run's
results); a later stage whose sweep finds it tries it once more and, still there, says it as inherited, which does
not make that stage fail: the run says it once, of the stage that left it.
"""

import argparse
import json
import os
import re
import shlex
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

# Beside a stage's directory, among the run's results: what each stage could not remove, an id and the stage a line.
LEFT_BEHIND = "left-behind.tsv"
CONTROL = os.environ.get("NIGHTLY_CONTROL", "ctl-0")
WORKERS = os.environ.get("NIGHTLY_WORKERS", "worker-0 worker-1").split()


def ssh_sockets():
    """Where the night's ssh connections share their sockets: a directory of this user's own that only it can enter,
    never one another user can write. XDG_RUNTIME_DIR/virtax-nightly-ssh (its real path) when it is this user's own or
    root's, else one made for the run: another user's, as root's is under sudo -E, is none of this user's. The runtime
    directory and each directory above it must be this user's or root's, none that others may write in but a sticky
    one above it, as /tmp is. What is not the user's alone and 0700 stops the night, never is used."""
    import stat
    import tempfile
    runtime = os.environ.get("XDG_RUNTIME_DIR", "")
    if os.path.isabs(runtime):
        try:
            runtime = os.path.realpath(runtime, strict=True)
        except OSError as error:
            sys.exit(f"nightly: XDG_RUNTIME_DIR, {runtime}, cannot be looked at: {error}")
        if os.lstat(runtime).st_uid not in (os.geteuid(), 0):
            runtime = ""
    if runtime:
        at, above = runtime, False
        while True:
            found = os.lstat(at)
            sticky = above and found.st_mode & stat.S_ISVTX
            if not stat.S_ISDIR(found.st_mode) or found.st_uid not in (os.geteuid(), 0) or (
                found.st_mode & 0o022 and not sticky
            ):
                if not above:
                    sys.exit(f"nightly: XDG_RUNTIME_DIR, {runtime}, is not a directory of the user's own that only it can change")
                sys.exit(f"nightly: XDG_RUNTIME_DIR, {runtime}, lies in {at}, which another user could change")
            if at == "/":
                break
            at, above = os.path.dirname(at), True
        at = os.path.join(runtime, "virtax-nightly-ssh")
        try:
            os.mkdir(at, 0o700)
        except FileExistsError:
            pass
    else:
        at = tempfile.mkdtemp(prefix="nightly-ssh-", dir="/tmp")
        import atexit
        import shutil
        atexit.register(shutil.rmtree, at, True)
    found = os.lstat(at)
    if not stat.S_ISDIR(found.st_mode) or found.st_uid != os.geteuid() or found.st_mode & 0o777 != 0o700:
        sys.exit(f"nightly: {at} is not a directory of the user's own that only it can enter (0700)")
    for name in os.listdir(at):
        if os.lstat(os.path.join(at, name)).st_uid != os.geteuid():
            sys.exit(f"nightly: {at} holds {name}, which is another user's")
    return at

SSH = [
    "ssh",
    "-o", "BatchMode=yes",
    "-o", "ConnectTimeout=15",
    "-o", "ServerAliveInterval=15",
    "-o", "ControlMaster=auto",
    "-o", "ControlPath=" + ssh_sockets().replace("%", "%%") + "/%C",
    "-o", "ControlPersist=120",
]
# The architecture of the workers the night's machines run on, in the spec's words: staging's x86-64 unless given. A
# machine runs on a worker of its own architecture, so what it is given to run, and what it can do, follow it.
ARCHITECTURE = os.environ.get("NIGHTLY_ARCH", "x86-64")
if ARCHITECTURE not in ("x86-64", "arm64"):
    sys.exit(f"nightly: NIGHTLY_ARCH is {ARCHITECTURE!r}; the architectures are x86-64 and arm64")
GOARCH = {"x86-64": "amd64", "arm64": "arm64"}[ARCHITECTURE]
# What a first version on arm64 leaves out (virtax-workspace notes/arm64.md): no efi machines, no resize or device
# plug on a running machine, no moves between hosts. A part that needs one is said and not run there.
ARM64_LEAVES_OUT = {"efi": "an efi machine", "resize": "a resize of a running machine",
                    "plug": "a device plugged into a running machine", "move": "a move between hosts"}


def left_out(need):
    """Why this night does not run a part that needs `need` (a key of ARM64_LEAVES_OUT), or None when it runs it."""
    if ARCHITECTURE == "arm64" and need in ARM64_LEAVES_OUT:
        return f"arm64 has no {ARM64_LEAVES_OUT[need]} yet"
    return None


KINDS = ("machine", "point", "disk", "network", "port", "host", "gateway", "certificate")
LISTED = {"machine": "machines", "point": "points", "disk": "disks", "network": "networks", "port": "ports",
          "host": "hosts", "gateway": "gateways", "certificate": "certificates"}
LOG_LIMIT = 15 << 20


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ssh(host, command, timeout=60):
    """COMMAND on HOST: (status, stdout, stderr); 255 when HOST does not answer within TIMEOUT."""
    try:
        done = subprocess.run(SSH + [host, command], capture_output=True, text=True, timeout=timeout,
                              stdin=subprocess.DEVNULL)
        return done.returncode, done.stdout, done.stderr
    except subprocess.TimeoutExpired:
        return 255, "", f"no answer from {host} within {timeout} s"


def staging_build():
    """The commit of the build the control node runs, (sha, directory on ctl-0), found by its control binary's
    sha256 among the builds kept on ctl-0; (None, None) when none matches."""
    status, out, _ = ssh(CONTROL, 'h=$(sha256sum /var/tmp/virtax-control/virtax-control | cut -c1-64) && '
                                  'for f in /var/tmp/virtax-[0-9a-f]*/SHA256SUMS; do '
                                  'grep -q "^$h  virtax-control$" "$f" && dirname "$f"; done | head -n 1')
    directory = out.strip() if status == 0 else ""
    if not directory:
        return None, None
    return directory.rsplit("virtax-", 1)[-1], directory


class Failed(Exception):
    pass


class Stage:
    """One stage's run: its arguments, its clock, its log, what it made and its result."""

    def __init__(self, name, cleanup_reserve, staging=True):
        parser = argparse.ArgumentParser(prog=name)
        parser.add_argument("--out")
        parser.add_argument("--budget", type=int, default=0)
        parser.add_argument("--run", required=True)
        parser.add_argument("--cleanup", action="store_true")
        parser.add_argument("--aws", help="the runner's file, for a stage on hosts made for it (aws.py)")
        parser.add_argument("--gcp", help="the runner's file, for a stage on Google Cloud hosts (aws.py's shape)")
        args = parser.parse_args()
        if not args.cleanup and not (args.out and args.budget):
            parser.error("--out and --budget are wanted unless --cleanup is given")
        self.name = name
        self.run = args.run
        self.label = f"virtax.test=nightly-{args.run}"
        self.cleaning = args.cleanup
        self.aws = args.aws or args.gcp
        self.began = time.monotonic()
        self.budget = args.budget
        self.reserve = min(cleanup_reserve, max(30, args.budget // 3)) if args.budget else 0
        self.out = Path(args.out) if args.out else None
        if self.out:
            self.out.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        self.logged = 0
        self.checks = []
        self.figures = {}
        self.left_behind = []
        # What an earlier stage of the run left behind, which this one's sweep found still there.
        self.inherited = []
        self.notes = []
        self.made = []
        self.removed = set()
        self.staging = staging
        if not staging:
            # A stage on hosts made for it alone (arm, bucket): staging is not reached, and its own tools do the work.
            self.sha, self.vx_path = None, None
            self.say(f"{name} of run {args.run}: on hosts made for it")
            return
        sha, directory = staging_build()
        self.sha = sha
        self.vx_path = f"{directory}/vx" if directory else "/usr/local/bin/vx"
        self.say(f"{name} of run {args.run}: vx {self.vx_path} on {CONTROL}"
                 + ("" if sha else " (the control's build is not among those kept on ctl-0)"))

    # The clock.
    def left(self):
        """Seconds left before the work must end, the cleanup's reserve kept."""
        return self.budget - self.reserve - (time.monotonic() - self.began)

    def elapsed(self):
        return time.monotonic() - self.began

    # The log: DIR/log.txt (and standard output, which the runner keeps as stage.log).
    def say(self, line):
        text = f"{now()} {line}"
        with self.lock:
            print(text, flush=True)
            if self.out and self.logged < LOG_LIMIT:
                with open(self.out / "log.txt", "a") as log:
                    log.write(text + "\n")
                self.logged += len(text) + 1

    def write(self, name, text):
        if self.out:
            (self.out / name).write_text(text)

    # vx, on ctl-0.
    def vx(self, *args, timeout=300, as_json=True):
        """vx ARGS on the control host: (ok, answer, seconds). The answer is the parsed JSON when AS_JSON and vx
        said JSON, else its text (standard output and error, one line, cut short)."""
        words = " ".join(shlex.quote(str(arg)) for arg in args)
        command = f"source ~/virtax-env && exec {shlex.quote(self.vx_path)} {'--json ' if as_json else ''}{words}"
        began = time.monotonic()
        status, out, err = ssh(CONTROL, command, timeout=timeout)
        seconds = time.monotonic() - began
        if status == 0 and as_json:
            try:
                return True, json.loads(out) if out.strip() else {}, seconds
            except ValueError:
                pass
        said = " ".join((out + " " + err).split())[:600]
        return status == 0, said, seconds

    def vx_out(self, *args, timeout=120):
        """vx ARGS on the control host, its output kept apart: (ok, stdout, stderr, seconds)."""
        words = " ".join(shlex.quote(str(arg)) for arg in args)
        command = f"source ~/virtax-env && exec {shlex.quote(self.vx_path)} {words}"
        began = time.monotonic()
        status, out, err = ssh(CONTROL, command, timeout=timeout)
        return status == 0, out, " ".join(err.split())[:600], time.monotonic() - began

    def make(self, kind, *args, timeout=300):
        """vx ARGS that make a KIND, labelled for the run and kept in its list: the new thing's id. Fails with vx's
        own words when it is not made."""
        args = list(args)
        at = args.index("--") if "--" in args else len(args)
        ok, answer, _ = self.vx(*args[:at], "--label", self.label, *args[at:], timeout=timeout)
        ident = answer.get("id") if ok and isinstance(answer, dict) else None
        if not ident:
            raise Failed(f"no {kind} from vx {' '.join(str(arg) for arg in args[:2])}: {answer}")
        self.keep(kind, ident)
        return ident

    def inside(self, machine, command, timeout=120):
        """sh -c COMMAND inside MACHINE, through vx machine exec: (ok, standard output as it was written,
        standard error cut short)."""
        ok, out, err, _ = self.vx_out("machine", "exec", "--no-terminal", "--timeout", f"{timeout}s", machine, "--",
                                      "sh", "-c", command, timeout=timeout + 60)
        return ok, out, err

    def vx_at(self, *args, timeout=300, as_json=True):
        """vx ARGS as vx() does, with the times it began and ended on the control host's clock, in seconds:
        (ok, answer, began, ended). A figure taken from them is what a caller on the control host sees, without
        the ssh from here in between. began and ended are None when the control host did not answer."""
        words = " ".join(shlex.quote(str(arg)) for arg in args)
        command = (f"source ~/virtax-env && b=$(date +%s.%N) && {shlex.quote(self.vx_path)} "
                   f"{'--json ' if as_json else ''}{words}; s=$?; echo \"nightly-clock $b $(date +%s.%N)\" >&2; "
                   f"exit $s")
        status, out, err = ssh(CONTROL, command, timeout=timeout)
        began = ended = None
        lines = err.splitlines()
        if lines and lines[-1].startswith("nightly-clock "):
            _, first, last = lines.pop().split()
            began, ended = float(first), float(last)
            err = "\n".join(lines)
        if status == 0 and as_json:
            try:
                return True, json.loads(out) if out.strip() else {}, began, ended
            except ValueError:
                pass
        said = " ".join((out + " " + err).split())[:600]
        return status == 0, said, began, ended

    def vx_program(self, directory):
        """Writes DIRECTORY/vx, a program a worker/try script runs as its vx (VX=...): the same vx on the control
        host, run the same way, that also labels every create with the run's label, so that what the script makes
        is found by that label. It reads nothing from standard input. Returns its path."""
        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        program = directory / "vx"
        ssh_words = " ".join(shlex.quote(word) for word in SSH)
        program.write_text(f"""#!/bin/bash
# vx of the nightly's run {self.run}: {self.vx_path} on {CONTROL}, with the operator's environment there.
args=("$@")
first=-1 second=-1
for i in "${{!args[@]}}"; do
    case "${{args[$i]}}" in --) break ;; -*) continue ;; esac
    if [ $first -lt 0 ]; then first=$i; else second=$i; break; fi
done
if [ $second -ge 0 ]; then
    case "${{args[$first]}} ${{args[$second]}}" in
    "machine create" | "machine capture" | "disk create" | "disk copy" | "disk from-image" | "network create" | "port allocate" | "host create" | "gateway create")
        args=("${{args[@]:0:$((second + 1))}}" --label {shlex.quote(self.label)} "${{args[@]:$((second + 1))}}") ;;
    esac
fi
exec {ssh_words} -n {shlex.quote(CONTROL)} "source ~/virtax-env && exec {shlex.quote(self.vx_path)} $(printf '%q ' "${{args[@]}}")"
""")
        program.chmod(0o755)
        return str(program)

    def listed(self, kind, *filters):
        ok, answer, _ = self.vx(kind, "list", *filters, timeout=120)
        if not ok or not isinstance(answer, dict):
            raise Failed(f"the {kind}s cannot be listed: {answer}")
        return answer.get(LISTED[kind], [])

    # What it made.
    def keep(self, kind, ident):
        with self.lock:
            self.made.append((kind, ident))
            if self.out:
                with open(self.out / "made.tsv", "a") as made:
                    made.write(f"{kind}\t{ident}\n")

    def forget(self, kind, ident):
        with self.lock:
            self.removed.add((kind, ident))

    def remove(self, kind, ident, patience=120):
        """Removes one thing; a machine is stopped first. True once it is gone."""
        until = time.monotonic() + patience
        if kind == "machine":
            self.vx("machine", "stop", ident, "--force", "--wait", timeout=patience, as_json=False)
        verb = {"port": "release"}.get(kind, "remove")
        while True:
            ok, said, _ = self.vx(kind, verb, ident, timeout=60, as_json=False)
            if ok or "no such" in said.lower() or "not found" in said.lower():
                self.forget(kind, ident)
                return True
            if time.monotonic() > until:
                self.say(f"not removed: the {kind} {ident}: {said[:300]}")
                return False
            time.sleep(3)

    def remove_made(self):
        """Removes everything it made and has not removed yet, by id: machines, then points, disks, networks."""
        order = {kind: n for n, kind in enumerate(KINDS)}
        pending = [(kind, ident) for kind, ident in self.made if (kind, ident) not in self.removed]
        pending.sort(key=lambda item: order.get(item[0], 99))
        for kind, ident in pending:
            if (kind, ident) in self.removed:
                continue
            if not self.remove(kind, ident):
                self.left_behind.append(ident)
        self.left_behind.extend(self.sweep_label(self.label))

    def left_earlier(self):
        """What earlier stages of the run left behind, as {id: stage}, from left-behind.tsv beside this stage's
        directory: none for a stage with no directory."""
        if not self.out:
            return {}
        try:
            lines = (self.out.parent / LEFT_BEHIND).read_text().splitlines()
        except OSError:
            return {}
        return {ident: stage for ident, _, stage in (line.partition("\t") for line in lines)
                if ident and stage and stage != self.name}

    def sweep_label(self, label):
        """Removes every thing that carries LABEL (key=value, the label exactly): the ids it could not remove. What
        an earlier stage left behind is tried once, and when it is still there it is inherited, not this stage's."""
        key, value = label.split("=", 1)
        earlier = self.left_earlier()
        left = []
        for kind in KINDS:
            try:
                things = self.listed(kind, "--label", label)
            except Failed as error:
                self.say(str(error))
                continue
            for thing in things:
                if (thing.get("labels") or {}).get(key) != value:
                    continue
                ident = thing.get("id")
                if not ident or (kind, ident) in self.removed:
                    continue
                if ident in earlier:
                    self.say(f"found by {label}: the {kind} {ident} ({thing.get('name', '')}), which {earlier[ident]} "
                             f"left behind; it is tried once more")
                    # Once: no waiting out a worker that has not let it go (a machine still has its stop's time).
                    if not self.remove(kind, ident, patience=120 if kind == "machine" else 0):
                        self.inherited.append(ident)
                    continue
                self.say(f"found by {label}: the {kind} {ident} ({thing.get('name', '')}); it is removed")
                if not self.remove(kind, ident):
                    left.append(ident)
        return left

    # The result.
    def check(self, name, ok, detail=""):
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        self.say(f"check {name}: {'ok' if ok else 'FAILED'}{': ' + detail if detail else ''}")

    def figure(self, name, value, unit, better):
        if value is None:
            return
        self.figures[name] = {"value": round(value, 3) if isinstance(value, float) else value, "unit": unit,
                              "better": better}

    def finish(self, extra=None):
        result = {
            "status": "pass" if all(check["ok"] for check in self.checks) and not self.left_behind else "fail",
            "checks": self.checks,
            "figures": self.figures,
            "left_behind": sorted(set(self.left_behind)),
            "inherited": sorted(set(self.inherited) - set(self.left_behind)),
            "notes": " ".join(self.notes)[:1000],
        }
        if extra:
            result.update(extra)
        if self.out and result["left_behind"]:
            with open(self.out.parent / LEFT_BEHIND, "a") as left:
                left.writelines(f"{ident}\t{self.name}\n" for ident in result["left_behind"])
        if result["inherited"]:
            self.say(f"still here of what earlier stages left behind, not this stage's: {' '.join(result['inherited'])}")
        self.write("result.json", json.dumps(result, indent=2) + "\n")
        self.say(f"{self.name}: {result['status']} after {self.elapsed():.0f} s")
        return result


def cleanup_main(stage):
    """--cleanup: removes what RUN's label names, and says what it could not."""
    left = stage.sweep_label(stage.label)
    print(f"left behind: {' '.join(left)}" if left else "nothing of the run is left")
    return 0 if not left else 1


def percentile(values, share):
    """The nearest-rank percentile (share 0..1) of VALUES, or None."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, int(-(-share * len(ordered) // 1)))
    return ordered[min(rank, len(ordered)) - 1]


def median(values):
    return percentile(values, 0.5)


def worker_log(worker):
    """The path of WORKER's worker.log, from its systemd unit (never ps or pgrep)."""
    status, out, _ = ssh(worker, f"systemctl show -p ExecStart --value virtax-worker-{worker}.service", timeout=30)
    if status != 0:
        return None
    words = out.split()
    for n, word in enumerate(words):
        if word == "--config" and n + 1 < len(words):
            return os.path.dirname(words[n + 1]) + "/worker.log"
    return None


def log_size(worker, path):
    status, out, _ = ssh(worker, f"sudo -n stat -c %s {shlex.quote(path)}", timeout=30)
    return int(out.strip()) if status == 0 and out.strip().isdigit() else None


def log_lines(worker, path, since_byte, needle, most=8 << 20, holding=()):
    """The lines holding NEEDLE that WORKER's log gained from byte SINCE_BYTE on, reading at most MOST bytes; the
    last 200 of them. With HOLDING, only those of them that also hold one of its phrases, so that a caller counting
    certain lines gets all of them however many other lines name NEEDLE."""
    narrowed = "".join(f" -e {shlex.quote(phrase)}" for phrase in holding)
    command = (f"sudo -n tail -c +{since_byte + 1} {shlex.quote(path)} | head -c {most} | "
               f"grep -a -F {shlex.quote(needle)} | sed -E 's/\\x1b\\[[0-9;]*m//g'"
               f"{f' | grep -a -F{narrowed}' if holding else ''} | tail -n 200")
    status, out, _ = ssh(worker, command, timeout=60)
    return out.splitlines() if status in (0, 1) else []


def module_look(worker, what="held"):
    """What WORKER's host module holds, read-only through the build's virtax-module-look (found beside the program
    its systemd unit starts): WHAT is "held" ({abi, in_memory, put_away, room, layers, regions}) or "regions" (each
    region, and per machine its size, held and away). The parsed JSON, or None when it does not answer."""
    command = (f"exec=$(systemctl show -p ExecStart --value virtax-worker-{worker}.service); "
               "bin=$(dirname \"$(printf '%s' \"$exec\" | grep -o 'path=[^ ;]*' | head -1 | cut -d= -f2)\"); "
               f"sudo -n \"$bin/virtax-module-look\" {shlex.quote(what)}")
    status, out, _ = ssh(worker, command, timeout=30)
    try:
        return json.loads(out) if status == 0 else None
    except ValueError:
        return None


def away_by_machine(worker):
    """{machine id: bytes of it put away} on WORKER, as its host module says; None when it does not answer."""
    regions = module_look(worker, "regions")
    if regions is None:
        return None
    return {machine: (held or {}).get("away", 0) for machine, held in (regions.get("machines") or {}).items()}


SWITCH = "the move's switch, step by step"


def micro(name, line):
    """The microseconds field NAME of a worker's log LINE, in milliseconds, or None."""
    found = re.search(rf"\b{name}=(?:Some\()?(\d+)", line or "")
    return int(found.group(1)) / 1000 if found else None


def move_held(worker, path, since, machine):
    """How long MACHINE was held still in its last move's switch, as WORKER (the source) says it in its log PATH from
    byte SINCE on (read bounded): (held_ms, still_ms), None for what it does not say."""
    lines = log_lines(worker, path, since, machine) if path and since is not None else []
    switch = next((line for line in reversed(lines) if SWITCH in line), "")
    return micro("held_us", switch), micro("still_us", switch)


def main(stage_name, cleanup_reserve, body, cleanup=None, staging=True):
    """Runs BODY(stage) as the stage NAME, or its cleanup; exits 0 when it ran to its end, 2 when it could not.
    CLEANUP(stage), when given, removes in --cleanup what a stopped run made outside the API (it returns the
    names it could not remove). A stage with STAGING false runs on hosts made for it alone: staging is not read
    after it, and its cleanup is CLEANUP's alone."""
    stage = Stage(stage_name, cleanup_reserve, staging)
    if stage.cleaning:
        status = cleanup_main(stage) if staging else 0
        if cleanup:
            left = cleanup(stage)
            if left:
                print(f"left behind: {' '.join(left)}")
                status = 1
        sys.exit(status)
    extra = None
    try:
        extra = body(stage)
    except Failed as error:
        stage.check("the stage ran", False, str(error))
        stage.notes.append(f"It could not go on: {error}.")
    except Exception as error:  # noqa: BLE001: whatever happened, what it made is removed
        stage.check("the stage ran", False, f"{type(error).__name__}: {error}")
        stage.notes.append(f"It stopped on an error of its own: {type(error).__name__}: {error}.")
    finally:
        if stage.made:
            stage.say(f"removing what it made: {len(stage.made) - len(stage.removed)} things")
            stage.remove_made()
    if staging:
        import hosts  # noqa: PLC0415: hosts imports this module

        hosts.after_stage(stage)
    stage.finish(extra)
    sys.exit(0)
