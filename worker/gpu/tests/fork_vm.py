#!/usr/bin/env python3
"""Fork a virtual machine in the middle of a CUDA simulation and check every branch.

Starts a private worker with an empty catalog in a temporary directory. The installed
profile only supplies its programs. See fork.md.
"""

import argparse
import json
import os
import re
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import zlib
from contextlib import suppress
from pathlib import Path

PAGE = 2 << 20
MIB = 1 << 20
HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent / "examples/fork.cu"
STATE = "/opt/fork/state"
LAUNCH = """trap 'exit 0' TERM INT
until test -e /opt/fork/start; do sleep 0.1; done
exec /opt/virtax-gpu/bin/virtax-gpu-run /opt/fork/fork --serve /opt/fork/state"""

# Each guest script gets its name as $0 and all its values as arguments.
ASK = """cd /opt/fork/state
printf '%s\\n' "$1 $2" > command.new
mv command.new command
tries=0
until grep -q "^{\\"seq\\":$1," reply 2>/dev/null; do
    tries=$((tries + 1))
    if test $tries -gt 4500; then echo "no reply to $2" >&2; exit 1; fi
    sleep 0.01
done
cat reply"""
READY = """tries=0
until test -s /opt/fork/state/reply; do
    tries=$((tries + 1))
    if test $tries -gt 4500; then echo "the simulation did not start" >&2; exit 1; fi
    sleep 0.01
done
cat /opt/fork/state/reply"""
# Prove that the process uses the forwarding libraries and that this guest
# has neither an NVIDIA device nor any part of NVIDIA's driver.
ISOLATED = """test ! -e /proc/driver/nvidia
for path in /dev/nvidia* /dev/dri/*; do
    if test -e "$path"; then echo "found $path" >&2; exit 1; fi
done
for path in /sys/bus/pci/devices/*/vendor; do
    if test -e "$path" && test "$(cat "$path")" = 0x10de; then echo "found $path" >&2; exit 1; fi
done
grep -o '/[^ ]*\\.so[^ ]*' "/proc/$1/maps" | sort -u"""
VERIFY = """cd /opt/fork
test "$(sha256sum < fork)" = "$1  -"
mkdir -p state
touch start"""


class Failure(Exception):
    pass


def require(condition, message):
    if not condition:
        raise Failure(message)


def equal(actual, expected, what):
    require(actual == expected, f"{what} is {actual}, expected {expected}")


def pages(count):
    require(count % PAGE == 0, f"{count} bytes is not a whole number of 2 MiB pages")
    return count // PAGE


class Timings:
    def __init__(self):
        self.rows = []

    def measure(self, what, call, *args, **options):
        start = time.monotonic()
        result = call(*args, **options)
        self.rows.append((what, (time.monotonic() - start) * 1000))
        return result


class Worker:
    """A worker of our own. Its catalog and sockets are below a temporary directory."""

    def __init__(self, installed, home):
        self.home = home
        self.process = None
        (home / "bin").mkdir()
        for name in ("guest", "console"):
            (home / name).symlink_to(installed / name, target_is_directory=True)
        for entry in (installed / "bin").iterdir():
            # The CLI finds its worker relative to its real path. A symlink
            # would lead it to the installed worker and the user's machines.
            if entry.name in ("vx-gpu", "vx-local"):
                shutil.copy2(entry, home / "bin" / entry.name)
            else:
                (home / "bin" / entry.name).symlink_to(entry)
        self.http = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def start(self):
        self.log = (self.home / "worker.log").open("wb")
        self.process = subprocess.Popen(
            [self.home / "bin/virtax-worker", "local", "--home", self.home, "--port", "0"],
            stdin=subprocess.DEVNULL,
            stdout=self.log,
            stderr=self.log,
            env={**os.environ, "TOKIO_WORKER_THREADS": "4"},
            # Ctrl-C must reach this script alone, so that it can clean up.
            start_new_session=True,
        )
        for _ in range(200):
            require(self.process.poll() is None, "the private worker exited during startup")
            if (self.home / "control.sock").exists():
                break
            time.sleep(0.05)
        else:
            raise Failure("the private worker did not start")
        self.url = (self.home / "url").read_text().strip() + "/api/v1/"
        self.token = (self.home / "token").read_text().strip()

    def api(self, path="inventory", body=None, *, delete=False, timeout=180):
        request = urllib.request.Request(
            self.url + path,
            data=None if body is None else json.dumps(body).encode(),
            method="DELETE" if delete else None,
            headers={"Authorization": "Bearer " + self.token, "Content-Type": "application/json"},
        )
        try:
            with self.http.open(request, timeout=timeout) as answer:
                return json.load(answer)
        except urllib.error.HTTPError as error:
            raise Failure(f"{path} failed with {error.read().decode()}") from None

    def command(self, program, *args, data=None, timeout=180):
        environment = {**os.environ, "VIRTAX_LOCAL_SOCKET": str(self.home / "control.sock")}
        result = subprocess.run(
            [self.home / "bin" / program, *args],
            input=b"" if data is None else data,
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
        )
        if result.returncode:
            detail = (result.stderr or result.stdout).decode(errors="replace").strip()
            raise Failure(f"{program} {' '.join(map(str, args[:4]))} failed with {detail}")
        return result.stdout

    def script(self, vm, script, name, *args, timeout=60):
        command = ["/bin/sh", "-euc", script, name, *map(str, args)]
        result = self.api(f"machines/{vm}/exec", {"command": command, "timeout": timeout})
        require(
            result["code"] == 0,
            f"{name} in {vm} returned {result['code'] or result['signal']} ({result['stderr'].strip()})",
        )
        return result["stdout"]

    def write(self, vm, source, target, mode):
        self.command("vx", "machine", "fs", "write", vm, target, "--input", source, "--mode", mode)

    def machine(self, name):
        found = [m for m in self.api()["machines"] if m["name"] == name]
        require(found, f"machine {name} is gone")
        return found[0]

    def device(self, name):
        # The backend answers this only when it is idle.
        for _ in range(40):
            device = self.machine(name).get("device")
            if device and device.get("ok"):
                return device
            time.sleep(0.1)
        raise Failure(f"{name} has no GPU backend statistics")

    def pool(self, network):
        """Shared page handles that the network's keeper holds for live backends."""
        info = next(n for n in self.api()["networks"] if n["name"] == network)["info"]
        require(info is not None, "the network keeper did not answer")
        return info

    def tails(self):
        found = [self.home / "worker.log", *sorted(self.home.glob("machines/*/*.log"))]
        for path in found:
            with suppress(OSError):
                lines = path.read_text(errors="replace").splitlines()[-25:]
                if lines:
                    yield f"== {path.relative_to(self.home)}\n" + "\n".join(lines)

    def cleanup(self):
        """Remove everything in our catalog. Returns descriptions of what was left."""
        left = []

        def attempt(*args, **options):
            try:
                self.api(*args, **options)
            except (Failure, OSError, ValueError) as error:
                left.append(str(error))

        if self.process and self.process.poll() is None and hasattr(self, "token"):
            try:
                inventory = self.api()
                for machine in inventory["machines"]:
                    path = "machines/" + machine["name"]
                    if machine["phase"] != "stopped":
                        attempt(path + "/force-stop", {})
                    attempt(path, delete=True)
                for kind in ("points", "disks", "networks"):
                    for item in inventory[kind]:
                        attempt(f"{kind}/{item['name']}", delete=True)
                inventory = self.api()
                for kind in ("machines", "points", "disks", "networks"):
                    if inventory[kind]:
                        left.append(f"{kind} remain: " + ", ".join(i["name"] for i in inventory[kind]))
            except (Failure, OSError, ValueError) as error:
                left.append(str(error))
        if self.process:
            self.process.terminate()
            try:
                self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
                left.append("the private worker had to be killed")
            self.log.close()
        left.extend(self.reap())
        return left

    def processes(self):
        """Processes started from our unique directory, and no others."""
        marker = os.fsencode(self.home)
        for entry in Path("/proc").iterdir():
            if entry.name.isdecimal() and int(entry.name) != os.getpid():
                with suppress(OSError):
                    line = (entry / "cmdline").read_bytes()
                    if re.search(re.escape(marker) + rb"(/|\0|$)", line):
                        yield int(entry.name), line.replace(b"\0", b" ").decode(errors="replace").strip()

    def reap(self):
        for _ in range(100):
            if not (found := list(self.processes())):
                return []
            time.sleep(0.1)
        for number in (signal.SIGTERM, signal.SIGKILL):
            for pid, _ in self.processes():
                with suppress(OSError):
                    os.kill(pid, number)
            time.sleep(2)
        return [f"process {pid} was still running ({line[:160]})" for pid, line in found]


class Branch:
    """One VM and the history of commands that led to its state."""

    def __init__(self, worker, name, sequence=0, history=()):
        self.worker = worker
        self.name = name
        self.sequence = sequence
        self.history = list(history)

    def ask(self, text):
        self.sequence += 1
        reply = json.loads(self.worker.script(self.name, ASK, "ask", self.sequence, text))
        require(reply["ok"], f"{self.name} reports that {text!r} failed with {reply['error']}")
        if text.split()[0] in ("step", "tune", "scale", "splash"):
            self.history.append(text)
        return reply

    def verify(self):
        """The guest compares all device memory with its CPU copy, then hashes both."""
        reply = self.ask("check")
        equal(reply["mismatches"], 0, f"{self.name}'s count of wrong values")
        return reply

    def device(self):
        return self.worker.device(self.name)

    def remove(self):
        self.worker.command("vx", "machine", "stop", self.name)
        self.worker.command("vx", "machine", "remove", self.name, "--disks", "all")


class Native:
    """Uninterrupted runs of the same program with NVIDIA's own libraries on this host."""

    def __init__(self, program, libraries, directory):
        self.program = program
        self.directory = directory
        self.env = {"PATH": "/usr/bin:/bin", "LD_LIBRARY_PATH": str(libraries), "CUDA_CACHE_DISABLE": "1"}
        self.known = {}

    def run(self, history):
        key = tuple(history)
        if key not in self.known:
            with tempfile.TemporaryDirectory(dir=self.directory) as directory:
                self.known[key] = self.replay(key, Path(directory))
        return self.known[key]

    def replay(self, history, directory):
        process = subprocess.Popen(
            [self.program, "--serve", directory, "--paused"], env=self.env, stdin=subprocess.DEVNULL
        )
        try:
            for sequence, text in enumerate((*history, "check"), 1):
                (directory / "command.new").write_text(f"{sequence} {text}\n")
                (directory / "command.new").rename(directory / "command")
                deadline = time.monotonic() + 60
                while True:
                    require(process.poll() is None, "the native simulation exited")
                    require(time.monotonic() < deadline, f"the native simulation did not finish {text!r}")
                    with suppress(FileNotFoundError):
                        reply = json.loads((directory / "reply").read_text())
                        if reply["seq"] == sequence:
                            break
                    time.sleep(0.005)
                require(reply["ok"], f"native {text!r} failed with {reply['error']}")
            return reply
        finally:
            process.terminate()
            process.wait(timeout=10)


class Scenario:
    def __init__(self, worker, options, program, native):
        self.worker = worker
        self.options = options
        self.program = program
        self.native = native
        self.time = Timings()
        self.memory = []
        self.compared = 0

    def passed(self, text):
        print("Verified " + text, flush=True)

    # Expected states and counters.

    def same(self, actual, expected, what, identity=True):
        fields = ["state", "cpu", "steps", "dot"]
        if identity:
            # The same process continues, with the same GPU addresses.
            fields += ["pid", "nonce", "nodes", "pointer"]
        for field in fields:
            equal(actual[field], expected[field], f"{what}, {field}")

    def oracle(self, branch, reply):
        """Compare a branch with a run that was never captured, cloned or virtualized."""
        if self.native:
            self.same(reply, self.native.run(branch.history), f"{branch.name} against a native run", False)
            self.compared += 1

    def counters(self, branch, *, shared, cow, imported):
        """Sizes are in 2 MiB pages. Reading them also proves that the backend is idle."""
        device = branch.device()
        actual = {name: pages(device[name + "_bytes"]) for name in ("mapped", "shared", "cow", "imported")}
        expected = {"mapped": self.total, "shared": shared, "cow": cow, "imported": imported}
        equal(actual, expected, f"{branch.name}'s page counters")
        equal(device["sessions"], 1, f"{branch.name}'s GPU sessions")
        return device

    def pooled(self, cached, references, when, *branches):
        """Check how many shared pages exist and how often live backends map them."""
        expected = (cached, references, sorted(branch.name for branch in branches))
        # A backend that has just stopped releases its handles asynchronously.
        for _ in range(80):
            info = self.worker.pool("gpu")
            actual = (info["gpu_cached_pages"], info["gpu_page_references"], info["machines"])
            if actual == expected:
                return
            time.sleep(0.1)
        equal(actual, expected, f"the keeper's (pages, references, machines) {when}")

    def usage(self, phase, *branches):
        """Physical GPU pages behind all branches, against what full copies would take."""
        devices = [branch.device() for branch in branches]
        mapped = sum(d["mapped_bytes"] for d in devices)
        private = sum(d["mapped_bytes"] - d["shared_bytes"] for d in devices)
        cached = self.worker.pool("gpu")["gpu_cached_pages"] * PAGE
        self.memory.append((phase, len(branches), mapped / MIB, (private + cached) / MIB))

    # Actions.

    def capture(self, branch, point):
        self.time.measure(
            f"capture {branch.name} as {point}",
            self.worker.command, "vx", "machine", "capture", branch.name, "--name", point,
        )  # fmt: skip
        equal(self.worker.machine(branch.name)["phase"], "running", f"{branch.name} after its capture")

    def clone(self, point, name, source, label="clone"):
        branch = Branch(self.worker, name, source.sequence, source.history)
        self.time.measure(
            f"{label} {point} to {name}", self.worker.api, f"points/{point}/clone", {"name": name}
        )
        return branch

    def picture(self, branch):
        if self.options.pictures:
            branch.ask("picture")
            data = self.worker.command("vx", "machine", "fs", "read", branch.name, STATE + "/field.ppm")
            self.options.pictures.mkdir(parents=True, exist_ok=True)
            (self.options.pictures / f"{branch.name}.png").write_bytes(png(data))

    def install(self, vm):
        if self.options.bundle:
            bundle = self.options.bundle.resolve()
            names = [line.split("  ")[1] for line in (bundle / "SHA256SUMS").read_text().splitlines()]
            self.worker.script(vm, "mkdir -p /opt/virtax-gpu/lib /opt/virtax-gpu/bin", "bundle")
            for name in (*names, "SHA256SUMS"):
                mode = "755" if name.startswith("bin/") else "644"
                self.worker.write(vm, bundle / name, f"/opt/virtax-gpu/{name}", mode)
            self.worker.script(vm, "cd /opt/virtax-gpu && sha256sum -c SHA256SUMS", "bundle")
        else:
            self.worker.command("vx-gpu", "guest", "install", vm, timeout=600)

    def boot(self):
        self.worker.api("networks", {"name": "gpu", "vgpu": True})
        self.time.measure(
            "create and boot the source",
            self.worker.api,
            "machines",
            {
                "name": "source",
                "image": self.options.image,
                "network": "gpu",
                "cpus": self.options.cpus,
                "memory_mib": self.options.memory,
                "command": ["/bin/sh", "-c", LAUNCH],
            },
            timeout=900,
        )
        source = Branch(self.worker, "source")
        self.time.measure("install the guest libraries", self.install, "source")
        self.worker.script("source", "mkdir -p /opt/fork", "upload")
        self.worker.write("source", self.program, "/opt/fork/fork", "755")
        digest = subprocess.check_output(["sha256sum", self.program], text=True).split()[0]
        self.worker.script("source", VERIFY, "verify", digest)
        ready = json.loads(self.worker.script("source", READY, "ready"))
        libraries = self.worker.script("source", ISOLATED, "isolated", ready["pid"]).split()
        for name in ("libcuda.so.1", "libcudart.so.13", "libcublas.so.13"):
            loaded = [path for path in libraries if path.endswith("/" + name)]
            equal(loaded, ["/opt/virtax-gpu/lib/" + name], f"the loaded {name}")
        vendor = [path for path in libraries if "nvidia" in path.lower()]
        require(not vendor, f"the guest loaded NVIDIA driver files {vendor}")
        self.passed("a CUDA process in a guest with no NVIDIA device or driver")
        return source

    # The test itself.

    def run(self):
        source = self.boot()
        time.sleep(1)  # Let it simulate on its own for a while.
        paused = source.ask("pause")
        require(paused["steps"] > 0, "the autonomous simulation made no progress")
        source.history = [f"step {paused['steps']}"]
        base = source.verify()
        self.oracle(source, base)
        device = source.device()
        self.total = pages(device["mapped_bytes"])
        require(8 * MIB <= base["allocated"] <= device["allocated_bytes"] <= device["mapped_bytes"],
                f"the guest asked for {base['allocated']} bytes but has {device}")  # fmt: skip
        self.counters(source, shared=0, cow=0, imported=0)
        self.passed(
            f"an autonomous simulation at step {base['steps']} with {self.total} private pages, "
            f"{base['allocated'] / MIB:.1f} MiB of data and {base['launches']} kernels launched"
        )

        self.capture(source, "branch")
        self.counters(source, shared=self.total, cow=0, imported=0)
        self.same(source.verify(), base, "source after its capture")
        self.usage("one VM after capture", source)

        left = self.clone("branch", "left", source)
        right = self.clone("branch", "right", source)
        for branch in (left, right):
            self.counters(branch, shared=self.total, cow=0, imported=self.total)
            reply = self.time.measure(f"first full check in {branch.name}", branch.verify)
            self.same(reply, base, f"{branch.name} after the fork")
            # Reading 20 MiB of device memory must not have copied a page.
            self.counters(branch, shared=self.total, cow=0, imported=self.total)
        self.pooled(self.total, 3 * self.total, "with three branches", source, left, right)
        self.usage("three VMs after the fork", source, left, right)
        self.passed("two clones continue the same process with identical memory and shared pages")

        self.known_writes(left, right, source, base)
        ends = self.kernels(left, right, source, base)
        self.nested(left, ends["left"], [source, right])
        self.parent(source, right, ends["right"])
        self.cold(left, base, ends["left"], [source, right])
        if getattr(self.options, "transfer", False):
            self.transfer()
        if self.options.live:
            self.live()
        require(self.compared or not self.native, "no branch was compared with a native run")

    def known_writes(self, left, right, source, base):
        copied = {"shared": self.total - 1, "cow": 1, "imported": self.total - 1}
        reply = left.ask("tune 4096 1024 40")
        self.time.rows.append(("cudaMemcpy that copies one page", reply["ms"]))
        self.counters(left, **copied)
        left.ask("scale 2")
        self.counters(left, **copied)  # The second write lands in the same page.
        reply = right.ask("scale 3")
        self.time.rows.append(("cublasSscal that copies one page", reply["ms"]))
        self.counters(right, **copied)
        self.counters(source, shared=self.total, cow=0, imported=0)
        self.pooled(
            self.total, 3 * self.total - 2, "after one private page in each clone", source, left, right
        )
        self.usage("after known writes", source, left, right)
        states = [left.verify(), right.verify(), source.verify()]
        self.oracle(left, states[0])
        self.oracle(right, states[1])
        self.same(states[2], base, "source after writes in its clones")
        equal(len({s["state"] for s in states}), 3, "the number of distinct branch states")
        self.counters(left, **copied)
        self.passed("cudaMemcpy and cuBLAS each made exactly one 2 MiB page private")

    def kernels(self, left, right, source, base):
        private = {"shared": 0, "cow": self.total, "imported": 0}
        before = left.device()["launches"]
        reply = left.ask("splash 700 400 160 30000")  # Its function was never looked up before.
        self.time.rows.append(("kernel that copies the other pages", reply["ms"]))
        device = self.counters(left, **private)
        equal(device["launches"] - before, 1, "left's kernel launches for one splash")
        self.counters(right, shared=self.total - 1, cow=1, imported=self.total - 1)
        reply = left.ask("step 40")
        self.time.rows.append(("40 steps with private pages", reply["ms"]))
        device = self.counters(left, **private)
        equal(device["launches"] - before, 81, "left's kernel launches after 40 steps")
        right.ask("splash 1400 650 240 -20000")
        right.ask("step 25")
        self.counters(right, **private)
        self.counters(source, shared=self.total, cow=0, imported=0)
        self.pooled(self.total, self.total, "when only the source still shares", source, left, right)
        self.usage("after arbitrary kernels", source, left, right)
        ends = {"left": left.verify(), "right": right.verify()}
        self.oracle(left, ends["left"])
        self.oracle(right, ends["right"])
        self.same(source.verify(), base, "source after kernels in its clones")
        require(ends["left"]["state"] != ends["right"]["state"], "the branches did not diverge")
        self.picture(source)
        self.picture(left)
        self.picture(right)
        self.passed("arbitrary kernels made every page private and left the source unchanged")
        return ends

    def nested(self, left, end, others):
        self.capture(left, "nested")
        self.counters(left, shared=self.total, cow=self.total, imported=0)
        leaf = self.clone("nested", "leaf", left)
        self.counters(leaf, shared=self.total, cow=0, imported=self.total)
        self.pooled(2 * self.total, 3 * self.total, "with two generations of pages", left, leaf, *others)
        self.same(leaf.verify(), end, "leaf after the nested fork")
        leaf.ask("step 10")
        self.counters(leaf, shared=0, cow=self.total, imported=0)
        self.oracle(leaf, leaf.verify())
        self.same(left.verify(), end, "left after kernels in its clone")
        self.picture(leaf)
        leaf.remove()
        self.passed("a fork of a fork, which also diverged alone")

    def parent(self, source, right, end):
        source.ask("step 15")
        self.counters(source, shared=0, cow=self.total, imported=0)
        self.oracle(source, source.verify())
        self.same(right.verify(), end, "right after kernels in its parent")
        self.passed("the source can continue without changing a clone")

    def cold(self, left, base, end, others):
        history = left.history
        for branch in (left, *others):
            branch.remove()
        self.pooled(0, 0, "after every backend stopped")
        origin = Branch(self.worker, "source", others[0].sequence, history[:1])
        # Nothing is left to import, so every page must come from the point.
        cold = self.clone("branch", "cold", origin, "cold restore")
        self.counters(cold, shared=self.total, cow=0, imported=0)
        self.same(cold.verify(), base, "cold restore of the first point")
        warm = self.clone("branch", "warm", cold)
        self.counters(warm, shared=self.total, cow=0, imported=self.total)
        self.pooled(self.total, 2 * self.total, "with a clone of a cold restore", cold, warm)
        for command in history[1:]:
            cold.ask(command)
        self.same(cold.verify(), end, "the left branch replayed from a cold restore")
        self.same(warm.verify(), base, "warm clone of a cold restore")
        deep = self.clone("nested", "deep", left, "cold restore")
        self.counters(deep, shared=self.total, cow=0, imported=0)
        self.same(deep.verify(), end, "cold restore of the nested point")
        deep.remove()
        warm.remove()
        self.cold_branch = cold
        self.passed("both points restore from disk after all live GPU pages were released")

    def transfer(self):
        """A separate worker must reconstruct the live process without access to the first keeper."""
        source = self.cold_branch
        before = source.verify()
        self.capture(source, "exported")
        home = self.worker.home.parent / "receiver"
        home.mkdir()
        remote = Worker(self.options.home, home)
        path = self.worker.home.parent / "private.point"
        try:
            remote.start()
            remote.api("networks", {"name": "other", "vgpu": True})
            self.time.measure(
                "export point", self.worker.command,
                "vx-gpu", "point", "export", "exported", "--output", str(path)
            )
            require(not path.stat().st_mode & 0o077, "point archive is readable by others")
            self.time.measure(
                "import point", remote.command, "vx-gpu", "point", "import", "arrived",
                "--input", str(path), "--network", "other"
            )
            # A damaged upload must leave no visible point.
            with path.open("r+b") as archive:
                archive.truncate(path.stat().st_size - 1)
            try:
                remote.command("vx-gpu", "point", "import", "partial",
                               "--input", str(path), "--network", "other")
            except Failure as error:
                require("incomplete archive digest" in str(error), str(error))
            else:
                raise Failure("a truncated archive was accepted")
            equal([p["name"] for p in remote.api()["points"]], ["arrived"], "receiver points")
            path.unlink()
            self.time.measure("start on second worker", remote.api, "points/arrived/clone", {"name": "copy"})
            copy = Branch(remote, "copy", source.sequence, source.history)
            self.counters(copy, shared=self.total, cow=0, imported=0)
            self.same(copy.verify(), before, "transferred process and pointers")
            copy.ask("step 17")
            self.oracle(copy, copy.verify())
            self.same(source.verify(), before, "source after a remote write")
            self.passed("an independent worker restores the point with no shared page handles")
        except Exception:
            print("\n".join(remote.tails()), file=sys.stderr)
            raise
        finally:
            left = remote.cleanup()
            require(not left, "receiver cleanup failed: " + ", ".join(left))

    def live(self):
        """Capture while kernels and transfers are in progress, without a pause command."""
        cold = self.cold_branch
        started = cold.ask("run")["steps"]
        time.sleep(0.5)
        self.capture(cold, "live")
        copy = self.clone("live", "moving", cold)
        time.sleep(0.5)
        for branch in (cold, copy):
            steps = branch.ask("pause")["steps"]
            require(steps > started, f"{branch.name} did not continue on its own")
            branch.history = [*branch.history, f"step {steps - started}"]
            self.oracle(branch, branch.verify())
        self.passed("a capture in the middle of active GPU work")

    def report(self):
        print(f"\n{'Operation':<44}{'Time':>12}")
        for what, ms in self.time.rows:
            print(f"{what:<44}{ms:>9.1f} ms")
        print(f"\n{'GPU memory':<34}{'VMs':>4}{'Mapped':>12}{'Physical':>12}")
        for phase, count, mapped, physical in self.memory:
            print(f"{phase:<34}{count:>4}{mapped:>8.0f} MiB{physical:>8.0f} MiB")
        points = self.worker.api()["points"]
        print(f"\n{'Snapshot':<14}{'GPU state':>12}{'All files':>12}")
        for point in points:
            gpu, files = point["gpu_bytes"] / MIB, point["allocated"] / MIB
            print(f"{point['name']:<14}{gpu:>8.1f} MiB{files:>8.0f} MiB")
        if self.native:
            print(f"\n{self.compared} branch states match uninterrupted native runs bit for bit.")
        if self.options.json:
            result = {
                "milliseconds": [{"operation": w, "time": round(ms, 3)} for w, ms in self.time.rows],
                "gpu_memory": [
                    {"phase": p, "machines": n, "mapped_mib": m, "physical_mib": f}
                    for p, n, m, f in self.memory
                ],
                "points": [{k: p[k] for k in ("name", "gpu_bytes", "allocated")} for p in points],
                "native_comparisons": self.compared,
            }
            self.options.json.write_text(json.dumps(result, indent=2) + "\n")


def png(ppm):
    """Encode the simulation's binary PPM without an imaging library."""
    magic, size, depth, pixels = ppm.split(b"\n", 3)
    width, height = map(int, size.split())
    require(magic == b"P6" and depth == b"255" and len(pixels) == 3 * width * height, "damaged picture")
    rows = b"".join(b"\0" + pixels[y * 3 * width : (y + 1) * 3 * width] for y in range(height))

    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))

    header = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    body = chunk(b"IHDR", header) + chunk(b"IDAT", zlib.compress(rows)) + chunk(b"IEND", b"")
    return b"\x89PNG\r\n\x1a\n" + body


def build(cuda, output):
    command = [
        cuda / "bin/nvcc", "-std=c++20", "-O2", "-arch=native", "--cudart", "shared",
        SOURCE, "-lcublas", "-o", output,
    ]  # fmt: skip
    if subprocess.run(command).returncode:
        raise Failure("could not build the simulation")
    return output


def preflight(options):
    installed = options.home
    needed = ["bin/virtax-worker", "bin/virtax-vmm", "bin/virtax-gpud", "bin/keeper.py", "bin/vx"]
    if options.bundle:
        needed.append(options.bundle.resolve() / "SHA256SUMS")
    else:
        needed += ["bin/vx-gpu", "bin/guest_install.py", "bin/vgpu/SHA256SUMS"]
    missing = [str(name) for name in needed if not (installed / name).is_file()]
    require(not missing, f"{installed} lacks {', '.join(missing)}. Install with worker/local/install --gpu")
    meminfo = Path("/proc/meminfo").read_text()
    available = int(re.search(r"^MemAvailable:\s+(\d+)", meminfo, re.MULTILINE)[1]) >> 10
    wanted = 4 * (options.memory + 1024)
    require(available >= wanted, f"only {available} MiB of memory is available, this test wants {wanted}")


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--home", type=Path, default=Path.home() / "infrastructure/virtax-gpu",
                        help="installed GPU profile, whose bin, guest and console are read")  # fmt: skip
    parser.add_argument("--bundle", type=Path, metavar="DIR",
                        help="copy this staged vgpu directory, not vx-gpu guest install")  # fmt: skip
    parser.add_argument("--program", type=Path, help="prebuilt examples/fork.cu, otherwise nvcc builds it")
    parser.add_argument("--cuda", type=Path, default=Path("/usr/local/cuda"))
    parser.add_argument("--image", default="docker.io/library/ubuntu:24.04", help="ARM64 image with glibc")
    parser.add_argument("--cpus", type=int, default=2)
    parser.add_argument("--memory", type=int, default=768, metavar="MIB", help="RAM of each machine")
    parser.add_argument("--live", action="store_true", help="also capture during active GPU work")
    parser.add_argument("--transfer", action="store_true", help="move a checkpoint to a second local worker")
    parser.add_argument("--no-native", action="store_true", help="skip the native reference runs")
    parser.add_argument("--pictures", type=Path, metavar="DIR", help="save each branch's field as PNG")
    parser.add_argument("--json", type=Path, metavar="FILE", help="also write the measurements here")
    options = parser.parse_args()
    options.home = options.home.resolve()
    os.umask(0o077)

    def interrupted(number, _frame):
        raise KeyboardInterrupt(signal.Signals(number).name)

    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    status = 1
    # Unix socket paths below this directory have to stay short.
    with tempfile.TemporaryDirectory(prefix="virtax-fork-", dir="/tmp") as directory:
        directory = Path(directory)
        worker = None
        try:
            preflight(options)
            program = (
                options.program.resolve() if options.program else build(options.cuda, directory / "fork")
            )
            native = None if options.no_native else Native(program, options.cuda / "lib64", directory)
            (directory / "home").mkdir()
            worker = Worker(options.home, directory / "home")
            worker.start()
            scenario = Scenario(worker, options, program, native)
            scenario.run()
            scenario.report()
            status = 0
        except (Failure, OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
            print(f"\nFAILED: {error}", file=sys.stderr)
            if worker:
                print("\n".join(worker.tails()), file=sys.stderr)
        except KeyboardInterrupt as signalled:
            print(f"\nInterrupted {signalled}. Cleaning up.", file=sys.stderr)
            status = 130
        finally:
            for number in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
                signal.signal(number, signal.SIG_IGN)
            left = worker.cleanup() if worker else []
            for problem in left:
                print(f"CLEANUP: {problem}", file=sys.stderr)
            if left:
                status = status or 1
    if not status:
        print("Removed all machines, snapshots, disks and networks. The fork test passed.")
    return status


if __name__ == "__main__":
    sys.exit(main())
