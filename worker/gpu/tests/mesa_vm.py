#!/usr/bin/env python3
"""Fork a virtual machine while Ubuntu's own Mesa renders in it, and check every pixel.

Starts a private worker with an empty catalog in a temporary directory. The installed
profile only supplies its programs. See mesa.md.
"""

import argparse
import json
import os
import re
import shutil
import signal
import socket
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

sys.dont_write_bytecode = True
import mesa_stage  # noqa: E402

GUEST = mesa_stage.GUEST
STATE = GUEST + "/state"


def launch(guest, program):
    return f"""trap 'exit 0' TERM INT
until test -e {guest}/start; do sleep 0.1; done
exec {guest}/{program} "$@" --serve {guest}/state"""


LAUNCH = launch(GUEST, "mesa")

# Each guest script gets its name as $0 and all its values as arguments.
UNPACK = """cd "$1"
tar -xf guest.tar --no-same-owner
rm guest.tar
sha256sum --quiet -c SHA256SUMS"""
# The archive's signatures are checked with the keyring of the guest's image.
APT = """export APT_CONFIG="$1/apt.conf" DEBIAN_FRONTEND=noninteractive
shift
exec apt-get -q -o DPkg::Options::=--force-unsafe-io "$@" """
ASK = """cd "$1"
printf '%s\\n' "$2 $3" > command.new
mv command.new command
tries=0
until grep -q "^{\\"seq\\":$2," reply 2>/dev/null; do
    tries=$((tries + 1))
    if test $tries -gt 4500; then echo "no reply to $3" >&2; exit 1; fi
    sleep 0.01
done
cat reply"""
READY = """tries=0
until test -s "$1/reply"; do
    tries=$((tries + 1))
    if test $tries -gt 3000; then echo "the program did not start" >&2; exit 1; fi
    sleep 0.01
done
cat "$1/identity.json" """
REPLAY = """program=$1 state=$2
shift 2
rm -rf "$state"
mkdir "$state"
"$program" "$@" >&2
cat "$state/reply" """
# No NVIDIA device or driver, and one virtio GPU on the PCI bus.
DEVICES = """for path in /proc/driver/nvidia /dev/nvidia*; do
    if test -e "$path"; then echo "found $path" >&2; exit 1; fi
done
for path in /sys/bus/pci/devices/*/vendor; do
    if test "$(cat "$path")" = 0x10de; then echo "found $path" >&2; exit 1; fi
done
test -c "$1"
device=$(readlink -f "/sys/class/drm/$(basename "$1")/device")
case $(basename "$(readlink -f "$device/subsystem")") in virtio) device=$(dirname "$device") ;; esac
cat "$device/vendor" "$device/device" """
# The files which the process has open or mapped, then its environment.
PROCESS = """for fd in "/proc/$1/fd/"*; do readlink "$fd" || true; done | grep '^/dev/dri/' | sort -u
grep -o '/[^ ]*\\.so[^ ]*' "/proc/$1/maps" | sort -u
echo
tr '\\0' '\\n' < "/proc/$1/environ" """
# The package of each library. Old packages list /lib instead of /usr/lib.
OWNERS = """for path in "$@"; do
    dpkg -S "$path" 2>/dev/null || dpkg -S "${path#/usr}"
done | cut -d: -f1 | sort -u"""
VERSIONS = """dpkg-query -W -f '${Package} ${Version}\\n' "$@" """
# Compares installed files with the checksums of their packages.
MODIFIED = """dpkg --verify "$@" || true"""

SOFTWARE = re.compile("llvmpipe|softpipe|swrast|software|lavapipe", re.IGNORECASE)
OVERRIDES = re.compile("LD_|LIBGL_|MESA_|GALLIUM_|GBM_|EGL_|__EGL_|__GLX_|VIRGL_|DRI_")
SAME = ("wave", "cpu", "riders", "picture", "steps", "rng")


class Failure(Exception):
    pass


def require(condition, message):
    if not condition:
        raise Failure(message)


def equal(actual, expected, what):
    require(actual == expected, f"{what} is {actual}, expected {expected}")


def parse_picture(ppm):
    head, pixels = ppm[:15], ppm[15:]
    require(head == b"P6\n640 480\n255\n" and len(pixels) == 640 * 480 * 3, "damaged picture")
    return pixels


def compare(actual, expected, what):
    """Exact comparison, with no tolerance."""
    if actual != expected:
        wrong = [i // 3 for i in range(0, len(expected), 3) if actual[i : i + 3] != expected[i : i + 3]]
        y, x = divmod(wrong[0], 640)
        raise Failure(f"{what}: {len(wrong)} of {640 * 480} pixels differ, the first at {x},{y}")


def check_identity(identity, helper, version, gpu, platform):
    """Mesa has to name its virgl driver and the very GPU which the host's helper opened."""
    renderer = identity["renderer"]
    require(not SOFTWARE.search(renderer), f"Mesa renders in software with {renderer}")
    # Mesa cuts a long name and ends it with dots.
    found = re.fullmatch(r"virgl \((.+?)(\.\.\.)?\)", renderer)
    require(found, f"the renderer is {renderer}, not virgl")
    host = helper["renderer"]
    require(re.search(gpu, host), f"the host renders on {host}, expected {gpu}")
    require(host.startswith(found[1]) if found[2] else host == found[1],
            f"the guest renders on {found[1]} but its helper on {host}")  # fmt: skip
    equal(identity["kernel_driver"], "virtio_gpu", "the kernel driver")
    require(re.fullmatch(r"/dev/dri/renderD\d+", identity["node"]), "the program opened no render node")
    equal(identity["platform"], platform, "the EGL platform")
    equal(identity["egl_vendor"], "Mesa Project", "the EGL vendor")
    require(identity["version"].endswith(f" Mesa {version}"),
            f"the OpenGL version is {identity['version']}, expected Ubuntu's Mesa {version}")  # fmt: skip


def check_process(text, node):
    """Return the mapped libraries of a process which uses nothing but the system's Mesa."""
    files, _, environment = text.partition("\n\n")
    files = files.splitlines()
    require(node in files, f"the process does not have {node} open")
    libraries = [path for path in files if not path.startswith("/dev/")]
    vendor = [path for path in libraries if re.search("nvidia|virtax|/lib(cu|nv)[a-z]*[.]so", path, re.IGNORECASE)]
    require(not vendor, f"the process loaded {vendor}")
    for name in ("libEGL.so", "libEGL_mesa.so", "libOpenGL.so", "libgallium-"):
        require(any(f"/{name}" in path for path in libraries), f"the process did not load {name}")
    forced = [line for line in environment.splitlines() if OVERRIDES.match(line)]
    require(not forced, f"the environment overrides the system's drivers with {forced}")
    return libraries


class Worker:
    """A worker of our own. Its catalog and sockets are below a temporary directory."""

    def __init__(self, installed, home):
        self.home = home
        self.process = None
        (home / "bin").mkdir()
        for name in ("guest", "console"):
            (home / name).symlink_to(installed / name, target_is_directory=True)
        for entry in (installed / "bin").iterdir():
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
            # Keep machine directories private even when a library imports
            # this helper without running the command-line entry point.
            umask=0o077,
            # Ctrl-C must reach this script alone, so that it can clean up.
            start_new_session=True,
        )
        # A fresh local worker often binds in a few milliseconds. Keep the
        # same startup budget, and back off if it needs the full interval.
        started = time.monotonic()
        while time.monotonic() - started < 10:
            require(self.process.poll() is None, "the private worker exited during startup")
            if (self.home / "control.sock").exists():
                break
            time.sleep(0.005 if time.monotonic() - started < 0.1 else 0.05)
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

    def machine(self, *args, timeout=300):
        """The ordinary vx command, on our own socket."""
        result = subprocess.run(
            [self.home / "bin/vx", "machine", *args],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            env={**os.environ, "VIRTAX_LOCAL_SOCKET": str(self.home / "control.sock")},
            timeout=timeout,
        )
        if result.returncode:
            detail = (result.stderr or result.stdout).decode(errors="replace").strip()
            raise Failure(f"vx machine {' '.join(map(str, args[:4]))} failed with {detail}")
        return result.stdout

    def script(self, vm, script, name, *args, timeout=60):
        command = ["/bin/sh", "-euc", script, name, *map(str, args)]
        result = self.api(f"machines/{vm}/exec", {"command": command, "timeout": timeout})
        if result["code"] != 0:
            detail = (result["stderr"].strip() or result["stdout"].strip())[-2000:]
            raise Failure(f"{name} in {vm} returned {result['code'] or result['signal']} ({detail})")
        return result["stdout"]

    def read(self, vm, path):
        return self.machine("fs", "read", vm, path)

    def write(self, vm, source, target):
        self.machine("fs", "write", vm, target, "--input", source, "--mode", "644")

    def record(self, kind, name):
        found = [item for item in self.api()[kind] if item["name"] == name]
        require(found, f"{name} is missing from {kind}")
        return found[0]

    def helper(self, vm):
        """Ask the machine's renderer on the host. The guest cannot reach this socket."""
        with socket.socket(socket.AF_UNIX) as connection:
            connection.settimeout(10)
            connection.connect(str(self.home / "machines" / vm / "virgl.ctrl"))
            connection.sendall(b"I")
            answer = b"".join(iter(lambda: connection.recv(65536), b""))
        reply = json.loads(answer)
        require(reply.get("ok"), f"the helper of {vm} answered {reply}")
        return reply

    def tails(self):
        for path in [self.home / "worker.log", *sorted(self.home.glob("machines/*/*.log"))]:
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
    """One VM and the commands that led to its state."""

    state = STATE
    commands = ("step", "splash", "stamp")

    def __init__(self, worker, name, sequence=0, history=()):
        self.worker = worker
        self.name = name
        self.sequence = sequence
        self.history = list(history)

    def ask(self, text):
        self.sequence += 1
        reply = json.loads(self.worker.script(self.name, ASK, "ask", self.state, self.sequence, text))
        require(reply["ok"], f"{self.name} reports that {text!r} failed with {reply['error']}")
        if text.split()[0] in self.commands:
            self.history.append(text)
        return reply

    def check(self):
        """Read everything back from the GPU. Returns the reply with the picture's bytes."""
        reply = self.ask("check")
        equal(reply["wrong_cells"], 0, f"{self.name}'s count of cells that differ from the CPU copy")
        equal(reply["wrong_pixels"], 0, f"{self.name}'s count of wrong pixels in the GBM front buffer")
        equal(reply["wave"], reply["cpu"], f"{self.name}'s wave")
        return {**reply, "pixels": parse_picture(self.worker.read(self.name, STATE + "/picture.ppm"))}

    def remove(self):
        self.worker.machine("stop", self.name)
        self.worker.machine("remove", self.name, "--disks", "all")


class Scenario:
    guest = GUEST
    launch = LAUNCH

    def __init__(self, worker, options, manifest):
        self.worker = worker
        self.options = options
        self.manifest = manifest
        self.flags = ["--surfaceless"] if options.surfaceless else []
        self.times = []
        self.known = {}

    def passed(self, text):
        print("Verified " + text, flush=True)

    def measure(self, what, call, *args, **options):
        start = time.monotonic()
        result = call(*args, **options)
        self.times.append((what, (time.monotonic() - start) * 1000))
        return result

    def same(self, actual, expected, what, identity=True):
        """The same pixels and data, and the same process unless told otherwise."""
        compare(actual["pixels"], expected["pixels"], what)
        for field in (*SAME, "pid", "nonce") if identity else SAME:
            equal(actual[field], expected[field], f"{what}, {field}")

    def control(self, branch, reply):
        """Compare with an uninterrupted run in a machine which is never captured."""
        key = tuple(branch.history)
        if key not in self.known:
            state = GUEST + "/replay"
            command = [*self.flags, "--replay", state, *key]
            text = self.worker.script(
                "control", REPLAY, "replay", GUEST + "/mesa", state, *command, timeout=120
            )
            pixels = parse_picture(self.worker.read("control", state + "/picture.ppm"))
            self.known[key] = {**json.loads(text), "pixels": pixels}
            equal(self.known[key]["wrong_cells"], 0, "the control's count of wrong cells")
        self.same(reply, self.known[key], f"{branch.name} against the control run", False)

    def picture(self, branch, reply):
        if self.options.pictures:
            self.options.pictures.mkdir(parents=True, exist_ok=True)
            (self.options.pictures / f"{branch.name}.png").write_bytes(png(reply["pixels"]))

    # Machines.

    def create(self, name):
        self.measure(
            f"create and boot {name}",
            self.worker.api,
            "machines",
            {
                "name": name,
                "image": self.options.image,
                "network": "graphics",
                "cpus": self.options.cpus,
                "memory_mib": self.options.memory,
                "disk_mib": 2048,
                "command": ["/bin/sh", "-c", self.launch, "launch", *self.flags],
            },
            timeout=900,
        )
        self.measure(f"install Ubuntu's Mesa in {name}", self.install, name)

    def install(self, name):
        self.worker.script(name, f"mkdir -p -m 755 {self.guest} {self.guest}/state", "prepare")
        self.worker.write(name, self.options.stage / "guest.tar", self.guest + "/guest.tar")
        self.worker.script(name, UNPACK, "unpack", self.guest, timeout=120)
        self.worker.script(name, APT, "apt-get update", self.guest, "update", timeout=120)
        self.worker.script(
            name, APT, "apt-get install", self.guest,
            "install", "--yes", *self.manifest["requested"], timeout=120,
        )  # fmt: skip

    def capture(self, branch, point):
        self.measure(
            f"capture {branch.name} as {point}",
            self.worker.machine, "capture", branch.name, "--name", point,
        )  # fmt: skip
        phase = self.worker.record("machines", branch.name)["phase"]
        equal(phase, "running", f"{branch.name} after its capture")
        record = self.worker.record("points", point)
        require(record["virgl"] and record["virgl_bytes"] > 0, f"{point} has no graphics state")

    def clone(self, point, name, source, label="clone"):
        self.measure(f"{label} {point} to {name}", self.worker.api, f"points/{point}/clone", {"name": name})
        return type(source)(self.worker, name, source.sequence, source.history)

    # Proof that the pixels come from the host's GPU through Ubuntu's packages.

    def identify(self, branch, identity):
        name = branch.name
        version = self.manifest["packages"]["libgl1-mesa-dri"]
        platform = "surfaceless" if self.options.surfaceless else "gbm"
        helper = self.worker.helper(name)
        check_identity(identity, helper, version, self.options.gpu, platform)
        pci = self.worker.script(name, DEVICES, "devices", identity["node"]).split()
        equal(pci, ["0x1af4", "0x1050"], "the PCI identity of the render node")

        libraries = check_process(
            self.worker.script(name, PROCESS, "process", identity["pid"]), identity["node"]
        )
        owners = self.worker.script(name, OWNERS, "owners of the libraries", *libraries).split()
        require("mesa-libgallium" in owners and "libegl-mesa0" in owners, f"the libraries belong to {owners}")
        mesa = ("libegl-mesa0", "libgbm1", "libgl1-mesa-dri", "mesa-libgallium")
        installed = dict(
            line.split() for line in self.worker.script(name, VERSIONS, "versions", *mesa).splitlines()
        )
        equal(installed, {package: version for package in mesa}, "the installed Mesa")
        changed = [
            line
            for line in self.worker.script(name, MODIFIED, "dpkg --verify", *owners).splitlines()
            # The image leaves documentation out.
            if not re.search(r" /usr/share/(doc|man|locale|lintian)/", line)
        ]
        require(not changed, f"packaged files were modified: {changed}")

        # A program which we did not even compile.
        text = self.worker.script(name, "exec eglinfo.aarch64-linux-gnu -B -p surfaceless", "eglinfo")
        require(f"OpenGL core profile renderer: {identity['renderer']}\n" in text, f"eglinfo reports\n{text}")

        before = self.worker.helper(name)
        branch.ask("step 10")
        after = self.worker.helper(name)
        require(after["submissions"] >= before["submissions"] + 10, "new frames did not reach the host's GPU")
        self.passed(f"{identity['renderer']} with Mesa {version} on {identity['node']}")

    # The test itself.

    def run(self):
        self.worker.api("networks", {"name": "graphics", "vgpu": True, "virgl": True})
        self.create("source")
        self.create("control")
        source = Branch(self.worker, "source")
        self.worker.script("source", f"touch {GUEST}/start", "start")
        identity = json.loads(self.worker.script("source", READY, "ready", STATE))
        time.sleep(1)  # Let it animate on its own for a while.
        paused = source.ask("pause")
        require(paused["steps"] > 0, "the program drew no frames on its own")
        source.history = [f"step {paused['steps']}"]
        early = source.check()
        self.identify(source, identity)
        source.ask("step 50")
        base = source.check()
        colors = len({base["pixels"][i : i + 3] for i in range(0, len(base["pixels"]), 3)})
        require(colors > 1000, f"the picture has only {colors} colors")
        require(base["pixels"] != early["pixels"], "the animation does not move")
        self.control(source, base)
        self.picture(source, base)
        self.passed(f"an animation of {base['steps']} frames, which equals the control run")

        trunk = list(source.history)
        self.capture(source, "branch")
        self.same(source.check(), base, "source after its capture")
        left, right = (self.clone("branch", name, source) for name in ("left", "right"))
        for branch in (left, right):
            # Nothing has been drawn since the capture. These are restored pixels.
            reply = self.measure(f"first check in {branch.name}", branch.check)
            self.same(reply, base, f"{branch.name} after the fork")
        self.passed("two clones continue the same process with identical pixels")

        # A shader compiled only now, and an upload from guest memory.
        left.ask("splash 90 60 24 200")
        left.ask("step 60")
        right.ask("stamp 150 140 64 40000")
        right.ask("step 45")
        ends = {}
        for branch in (left, right):
            ends[branch.name] = branch.check()
            self.control(branch, ends[branch.name])
            self.picture(branch, ends[branch.name])
        self.same(source.check(), base, "source after its clones went on")
        # At equal frame numbers the pictures must differ through the commands alone.
        right.ask("step 15")
        ends["right"] = right.check()
        equal(ends["right"]["steps"], ends["left"]["steps"], "right's frame number")
        self.control(right, ends["right"])
        require(ends["left"]["pixels"] != ends["right"]["pixels"], "the branches did not diverge")
        self.passed("both clones diverged, each exactly like its own control run")

        self.capture(left, "nested")
        leaf = self.clone("nested", "leaf", left)
        self.same(leaf.check(), ends["left"], "leaf after the nested fork")
        leaf.ask("step 20")
        self.control(leaf, leaf.check())
        self.same(left.check(), ends["left"], "left after its clone went on")
        source.ask("step 30")
        self.control(source, source.check())
        self.same(right.check(), ends["right"], "right after its parent went on")
        self.passed("a fork of a fork, and a source which goes on without changing a clone")

        history = left.history
        for branch in (leaf, left, right, source):
            branch.remove()
        # Nothing of the old renderers is left, so all state comes from the files.
        origin = Branch(self.worker, "source", left.sequence, trunk)
        cold = self.clone("branch", "cold", origin, "cold restore")
        self.same(cold.check(), base, "cold restore of the first point")
        for command in history[len(trunk) :]:
            cold.ask(command)
        self.same(cold.check(), ends["left"], "the left branch repeated from a cold restore")
        deep = self.clone("nested", "deep", left, "cold restore")
        self.same(deep.check(), ends["left"], "cold restore of the nested point")
        deep.remove()
        self.passed("both points restore from disk after every renderer stopped")
        if self.options.live:
            self.live(cold)

    def live(self, cold):
        """Capture while frames are being drawn, without a pause command."""
        started = cold.ask("run")["steps"]
        time.sleep(0.5)
        self.capture(cold, "live")
        moving = self.clone("live", "moving", cold)
        time.sleep(0.5)
        for branch in (cold, moving):
            steps = branch.ask("pause")["steps"]
            require(steps > started, f"{branch.name} did not continue on its own")
            branch.history = [*branch.history, f"step {steps - started}"]
            self.control(branch, branch.check())
        self.passed("a capture in the middle of the animation")

    def report(self):
        print(f"\n{'Operation':<44}{'Time':>12}")
        for what, ms in self.times:
            print(f"{what:<44}{ms:>9.1f} ms")
        points = self.worker.api()["points"]
        print(f"\n{'Snapshot':<14}{'VirGL state':>14}{'All files':>12}")
        for point in points:
            print(f"{point['name']:<14}{point['virgl_bytes'] / 2**20:>10.1f} MiB"
                  f"{point['allocated'] / 2**20:>8.0f} MiB")  # fmt: skip
        print(f"\n{len(self.known)} states equal their control runs in every pixel.")


def png(pixels, width=640, height=480):
    rows = b"".join(b"\0" + pixels[y * 3 * width : (y + 1) * 3 * width] for y in range(height))

    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))

    header = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    body = chunk(b"IHDR", header) + chunk(b"IDAT", zlib.compress(rows)) + chunk(b"IEND", b"")
    return b"\x89PNG\r\n\x1a\n" + body


def preflight(options):
    needed = ["bin/virtax-worker", "bin/virtax-vmm", "bin/virtax-gpud", "bin/keeper.py", "bin/vx",
              "bin/virtax-virgl", "bin/libvirglrenderer.so.1", "guest/virgl"]  # fmt: skip
    missing = [name for name in needed if not (options.home / name).is_file()]
    require(
        not missing,
        f"{options.home} lacks {', '.join(missing)}. Install with worker/local/install --gpu --virgl",
    )
    meminfo = Path("/proc/meminfo").read_text()
    available = int(re.search(r"^MemAvailable:\s+(\d+)", meminfo, re.MULTILINE)[1]) >> 10
    wanted = 5 * (options.memory + 512)
    require(available >= wanted, f"only {available} MiB of memory is available, this test wants {wanted}")


def main(scenario_type=Scenario, stage=mesa_stage, description=__doc__):
    parser = argparse.ArgumentParser(description=description, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--home", type=Path, default=Path.home() / "infrastructure/virtax-gpu",
                        help="installed GPU profile, whose bin, guest and console are read")  # fmt: skip
    parser.add_argument("--stage", type=Path, default=stage.OUTPUT,
                        help="guest stage directory, built if missing")  # fmt: skip
    parser.add_argument("--image", default="docker.io/library/ubuntu:24.04", help="ARM64 image of Ubuntu 24.04")
    parser.add_argument("--gpu", default=r"^NVIDIA .*\bGB10\b", help="pattern for the host's OpenGL renderer")
    parser.add_argument("--cpus", type=int, default=2)
    parser.add_argument("--memory", type=int, default=1024, metavar="MIB", help="RAM of each machine")
    parser.set_defaults(surfaceless=False)
    if scenario_type is Scenario:
        parser.add_argument("--surfaceless", action="store_true", help="use EGL without a GBM window")
        parser.add_argument("--live", action="store_true", help="also capture during the animation")
    parser.add_argument("--pictures", type=Path, metavar="DIR", help="save the branches as PNG")
    options = parser.parse_args()
    options.home, options.stage = options.home.resolve(), options.stage.resolve()

    def interrupted(number, _frame):
        raise KeyboardInterrupt(signal.Signals(number).name)

    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    status = 1
    # Unix socket paths below this directory have to stay short.
    with tempfile.TemporaryDirectory(prefix="virtax-mesa-", dir="/tmp") as directory:
        worker = None
        try:
            preflight(options)
            manifest = stage.stage(options.stage)
            os.umask(0o077)
            home = Path(directory) / "home"
            home.mkdir()
            worker = Worker(options.home, home)
            worker.start()
            scenario = scenario_type(worker, options, manifest)
            scenario.run()
            scenario.report()
            status = 0
        except (
            Failure, mesa_stage.StageError, OSError, ValueError, KeyError, subprocess.SubprocessError
        ) as error:  # fmt: skip
            print(f"\nFAILED: {error!r}" if isinstance(error, KeyError) else f"\nFAILED: {error}",
                  file=sys.stderr)  # fmt: skip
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
        print("Removed all machines, snapshots, disks and networks. The VM test passed.")
    return status


if __name__ == "__main__":
    sys.exit(main())
