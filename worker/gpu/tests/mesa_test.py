#!/usr/bin/env python3
"""Test the Mesa test itself, without a VM, a GPU or root.

  python3 mesa_test.py [-k NAME]

The scenario of mesa_vm.py runs against fake machines. Each is a native process of
examples/mesa.c on the software renderer of this host's Mesa. Such a process cannot be
forked, so a fake clone repeats the commands of its source. The proof of the renderer is
left out of these runs, and one test shows that it rejects them. A pass here says nothing
about virgl or a VM.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.dont_write_bytecode = True
import mesa_stage  # noqa: E402
import mesa_vm  # noqa: E402
from mesa_vm import GUEST, Branch, Failure, Scenario  # noqa: E402

STAGE = mesa_stage.OUTPUT
VENDOR = Path("/usr/share/glvnd/egl_vendor.d/50_mesa.json")
ENV = {
    "PATH": "/usr/bin:/bin",
    "LIBGL_ALWAYS_SOFTWARE": "1",
    "LP_NUM_THREADS": "4",
    "__EGL_VENDOR_LIBRARY_FILENAMES": str(VENDOR),
}
MESA = "25.2.8-0ubuntu0.24.04.5"
VIRGL = {
    "pid": 7, "platform": "gbm", "node": "/dev/dri/renderD128", "kernel_driver": "virtio_gpu",
    "egl_vendor": "Mesa Project", "vendor": "Mesa", "renderer": "virgl (NVIDIA GB10/PCIe)",
    "version": f"3.3 (Core Profile) Mesa {MESA}",
}  # fmt: skip


class FakeWorker:
    """Machines are directories with one native process each."""

    def __init__(self, home, fault=None):
        self.home = home
        self.fault = fault
        self.machines = {}
        self.points = {}

    def local(self, vm, text):
        return str(text).replace(GUEST, str(self.home / vm))

    def spawn(self, vm, flags):
        command = ["/bin/sh", "-c", self.local(vm, mesa_vm.LAUNCH), "launch", *flags]
        with (self.home / vm / "log").open("wb") as log:
            self.machines[vm]["process"] = subprocess.Popen(
                command, env=ENV, stdin=subprocess.DEVNULL, stderr=log
            )

    def api(self, path="inventory", body=None, **_):
        if path == "inventory":
            return {
                "machines": [{"name": name, "phase": "running"} for name in self.machines],
                "points": [{"name": n, "virgl": True, "virgl_bytes": 1, "allocated": 1} for n in self.points],
            }
        if path == "networks":
            assert body == {"name": "graphics", "vgpu": True, "virgl": True}
        elif path == "machines":
            (self.home / body["name"]).mkdir()
            self.machines[body["name"]] = {"flags": body["command"][4:], "history": [], "identity": {}, "sequence": 0}
            self.spawn(body["name"], body["command"][4:])
        else:
            self.clone(path.split("/")[1], body["name"])

    def clone(self, point, name):
        saved = self.points[point]
        root = self.home / name
        (root / "state").mkdir(parents=True)
        shutil.copy2(saved["program"], root / "mesa")
        self.machines[name] = {**saved, "history": list(saved["history"])}
        (root / "start").touch()
        self.spawn(name, [*saved["flags"], "--paused"])
        history = saved["history"][:-1] if self.fault == "lost-command" else saved["history"]
        self.script(name, mesa_vm.READY, "ready", mesa_vm.STATE)
        # Stay below the sequence numbers of the test.
        self.machines[name]["sequence"] = 0
        for text in [*history, "run" if saved["running"] else "pause"]:
            self.ask(name, text)

    def ask(self, vm, text):
        """Use our own sequence, which differs from the caller's in a clone."""
        self.machines[vm]["sequence"] += 1
        command = [self.local(vm, mesa_vm.STATE), str(self.machines[vm]["sequence"]), text]
        result = subprocess.run(
            ["/bin/sh", "-euc", mesa_vm.ASK, "ask", *command], capture_output=True, text=True, timeout=60
        )
        if result.returncode:
            raise Failure(f"{vm} failed ({result.stderr})")
        return json.loads(result.stdout)

    def script(self, vm, script, name, *args, timeout=60):
        if name == "ask":
            return self.answer(vm, args[2], self.ask(vm, args[2]))
        command = ["/bin/sh", "-euc", self.local(vm, script), name, *(self.local(vm, a) for a in args)]
        result = subprocess.run(command, env=ENV, capture_output=True, text=True, timeout=timeout)
        if result.returncode:
            raise Failure(f"{name} in {vm} failed ({result.stderr[-1000:]})")
        return result.stdout

    def answer(self, vm, text, reply):
        machine = self.machines[vm]
        verb = text.split()[0]
        if verb == "pause" and reply["steps"] > machine.get("steps", 0):
            machine["history"].append(f"step {reply['steps'] - machine.get('steps', 0)}")
        if verb in ("step", "splash", "stamp"):
            machine["history"].append(text)
        machine["steps"], machine["running"] = reply["steps"], verb == "run"
        machine["identity"] = machine["identity"] or {key: reply[key] for key in ("pid", "nonce")}
        if self.fault == "clone-draws-in-source" and vm == "left" and verb == "splash":
            self.ask("source", text)
        if self.fault != "new-process":
            reply.update(machine["identity"])
        return json.dumps(reply)

    def read(self, vm, path):
        data = Path(self.local(vm, path)).read_bytes()
        if self.fault == "one-pixel" and vm == "right":
            data = data[:-1] + bytes([data[-1] ^ 1])
        return data

    def machine(self, verb, vm, *args):
        if verb == "capture":
            machine = self.machines[vm]
            self.points[args[1]] = {**machine, "program": STAGE / "mesa", "history": list(machine["history"])}
        elif verb == "stop":
            self.stop(vm)
        elif verb == "remove":
            del self.machines[vm]

    def record(self, kind, name):
        return next(item for item in self.api()[kind] if item["name"] == name)

    def stop(self, vm):
        process = self.machines[vm]["process"]
        process.terminate()
        process.wait(timeout=10)

    def close(self):
        for vm in self.machines:
            self.stop(vm)


class Rehearsal(Scenario):
    """The real scenario, but openly on software and with no claim about the renderer."""

    def __init__(self, worker, options):
        super().__init__(worker, options, {"packages": {}, "requested": []})
        self.flags = ["--software"]
        self.identity = None

    def passed(self, text):
        pass

    def install(self, name):
        root = self.worker.home / name
        (root / "state").mkdir()
        shutil.copy2(STAGE / "mesa", root / "mesa")

    def identify(self, branch, identity):
        self.identity = identity
        branch.ask("step 10")


class WorkerStartup(unittest.TestCase):
    def start(self, ready_after):
        # The private catalog is real. Simulate the daemon and clock so
        # scheduling jitter cannot affect the startup or timeout checks.
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            installed = home / "profile"
            (installed / "bin").mkdir(parents=True)
            worker = mesa_vm.Worker(installed, home)
            elapsed = 0

            def wait(seconds):
                nonlocal elapsed
                self.intervals.append(seconds)
                elapsed += seconds
                if elapsed >= ready_after:
                    (home / "token").write_text("test")
                    (home / "url").write_text("http://127.0.0.1:1234")
                    (home / "control.sock").touch()

            self.intervals = []
            with patch.object(mesa_vm, "time") as clock, patch.object(subprocess, "Popen") as launch:
                clock.monotonic.side_effect = lambda: elapsed
                clock.sleep.side_effect = wait
                launch.return_value.poll.return_value = None
                try:
                    worker.start()
                    self.assertEqual(worker.url, "http://127.0.0.1:1234/api/v1/")
                finally:
                    worker.log.close()
            return elapsed

    def test_a_fast_worker_does_not_wait_a_full_poll_interval(self):
        self.assertLess(self.start(0.008), 0.020)

    def test_a_slow_worker_backs_off_and_keeps_its_timeout(self):
        self.assertLess(self.start(0.17), 0.23)
        self.assertGreater(self.intervals[-1], self.intervals[0])
        with self.assertRaisesRegex(Failure, "worker did not start"):
            self.start(20)
        self.assertAlmostEqual(sum(self.intervals), 10, delta=0.051)
        self.assertLess(len(self.intervals), 240)


class Script(unittest.TestCase):
    def scenario(self, fault=None, live=False):
        with tempfile.TemporaryDirectory(prefix="mesa-test-") as home:
            worker = FakeWorker(Path(home), fault)
            options = argparse.Namespace(
                surfaceless=True, live=live, pictures=None, image="", cpus=1, memory=1, stage=STAGE
            )
            scenario = Rehearsal(worker, options)
            try:
                scenario.run()
            finally:
                worker.close()
            return scenario

    def test_the_whole_scenario(self):
        scenario = self.scenario(live=True)
        self.assertGreaterEqual(len(scenario.known), 6)
        with self.assertRaisesRegex(Failure, "renders in software with llvmpipe"):
            mesa_vm.check_identity(scenario.identity, {"renderer": "NVIDIA GB10/PCIe"}, MESA, "GB10", "gbm")

    def test_faults(self):
        for fault, message in {
            "one-pixel": "right after the fork: 1 of 307200 pixels differ, the first at 639,479",
            "lost-command": "left after the fork: .* pixels differ",
            "new-process": "left after the fork, pid is",
            "clone-draws-in-source": "source after its clones went on, wave is",
        }.items():
            with self.subTest(fault), self.assertRaisesRegex(Failure, message):
                self.scenario(fault)


class Proof(unittest.TestCase):
    def identity(self, host="NVIDIA GB10/PCIe", **changes):
        mesa_vm.check_identity({**VIRGL, **changes}, {"renderer": host}, MESA, r"\bGB10\b", "gbm")

    def test_only_virgl_on_the_same_gpu_passes(self):
        self.identity()
        self.identity("NVIDIA GB10/PCIe/A-long-name", renderer="virgl (NVIDIA GB10/PCIe/A-lo...)")
        for host, changes, message in (
            ("NVIDIA GB10/PCIe", {"renderer": "virgl (llvmpipe (LLVM 20.1.2, 128 bits))"}, "software"),
            ("NVIDIA GB10/PCIe", {"renderer": "NVIDIA GB10/PCIe"}, "not virgl"),
            ("NVIDIA GB10/PCIe", {"renderer": "zink Vulkan 1.4(NVIDIA GB10)"}, "not virgl"),
            ("NVIDIA GB10/PCIe", {"renderer": "virgl (NVIDIA GB10)"}, "but its helper"),
            ("NVIDIA RTX A2000/PCIe", {"renderer": "virgl (NVIDIA RTX A2000/PCIe)"}, "expected"),
            ("NVIDIA GB10/PCIe", {"kernel_driver": "nvidia-drm"}, "kernel driver"),
            ("NVIDIA GB10/PCIe", {"node": ""}, "render node"),
            ("NVIDIA GB10/PCIe", {"platform": "surfaceless"}, "platform"),
            ("NVIDIA GB10/PCIe", {"version": "3.3 (Core Profile) Mesa 25.2.8"}, "Ubuntu's Mesa"),
        ):
            with self.subTest(changes), self.assertRaisesRegex(Failure, message):
                self.identity(host, **changes)

    def test_the_process_may_load_only_the_systems_libraries(self):
        lib = "/usr/lib/aarch64-linux-gnu/"
        names = ("libEGL.so.1.1.0", "libEGL_mesa.so.0.0.0", "libOpenGL.so.0.0.0", "libgallium-25.2.8.so")
        good = ["/dev/dri/renderD128", *(lib + name for name in names)]

        def check(files, *environment):
            text = "\n".join(files) + "\n\n" + "\n".join(["PATH=/bin", *environment]) + "\n"
            return mesa_vm.check_process(text, "/dev/dri/renderD128")

        self.assertEqual(check(good), good[1:])
        for files, environment, message in (
            (good[1:], (), "does not have /dev/dri/renderD128 open"),
            ([*good, lib + "libEGL_nvidia.so.0"], (), "loaded"),
            ([*good, "/opt/virtax-gpu/lib/libGL.so.1"], (), "loaded"),
            ([*good, lib + "libcuda.so.1"], (), "loaded"),
            (good[:-1], (), "did not load libgallium"),
            (good, ("LD_PRELOAD=/tmp/x.so",), "overrides"),
            (good, ("MESA_LOADER_DRIVER_OVERRIDE=virgl",), "overrides"),
            (good, ("GALLIUM_DRIVER=llvmpipe",), "overrides"),
        ):
            with self.subTest(message), self.assertRaisesRegex(Failure, message):
                check(files, *environment)

    def test_the_guest_scripts_on_this_host(self):
        def script(text, *args):
            command = ["/bin/sh", "-euc", text, "script", *map(str, args)]
            return subprocess.run(command, check=True, capture_output=True, text=True).stdout

        with tempfile.TemporaryDirectory() as state:
            program = [STAGE / "mesa", "--software", "--serve", state, "--paused"]
            process = subprocess.Popen(program, env=ENV, stderr=subprocess.DEVNULL)
            try:
                self.assertEqual(json.loads(script(mesa_vm.READY, state))["pid"], process.pid)
                found = script(mesa_vm.PROCESS, process.pid)
            finally:
                process.terminate()
                self.assertEqual(process.wait(timeout=10), 0)
        with self.assertRaisesRegex(Failure, "overrides .*LIBGL_ALWAYS_SOFTWARE=1"):
            mesa_vm.check_process("/dev/dri/renderD128\n" + found, "/dev/dri/renderD128")
        libraries = [path for path in found.partition("\n\n")[0].splitlines() if ".so" in path]
        owners = script(mesa_vm.OWNERS, *libraries).split()
        self.assertLessEqual({"libc6", "libegl-mesa0", "libopengl0", "mesa-libgallium"}, set(owners))
        versions = dict(line.split() for line in script(mesa_vm.VERSIONS, *owners).splitlines())
        self.assertEqual(set(versions), set(owners))
        script(mesa_vm.MODIFIED, *owners)

    def test_the_program_refuses_a_host_without_virtio_gpu(self):
        with tempfile.TemporaryDirectory() as state:
            command = [STAGE / "mesa", "--replay", state, "step 1"]
            result = subprocess.run(command, env=ENV, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("no render node of the virtio_gpu driver", result.stderr)


class Archive(unittest.TestCase):
    """The guest's copy of the archive must stand on its own and resist changes."""

    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="mesa-archive-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        with tarfile.open(STAGE / "guest.tar") as tar:
            tar.extractall(self.root / "guest", filter="data")
        self.archive = self.root / "guest/archive"

    def apt(self):
        return mesa_stage.Apt(self.root / "apt", self.archive)

    def test_everything_installs_offline(self):
        subprocess.run(["sha256sum", "--quiet", "-c", "SHA256SUMS"], cwd=self.root / "guest", check=True)
        apt = self.apt()
        apt.run("update")
        manifest = json.loads((STAGE / "manifest.json").read_text())
        # With file: this opens and verifies every package in place.
        apt.run("install", "--yes", "--download-only", *manifest["requested"])
        self.assertEqual(len(list(self.archive.glob("pool/**/*.deb"))), len(manifest["packages"]))

    def test_a_changed_release_index_or_package_is_refused(self):
        release = self.archive / "dists/noble-updates/InRelease"
        original = release.read_bytes()
        release.write_bytes(original.replace(b"Origin: Ubuntu", b"Origin: Ubuntv", 1))
        with self.assertRaises(mesa_stage.StageError):
            self.apt().run("update")
        release.write_bytes(original)
        shutil.rmtree(self.root / "apt")

        apt = self.apt()
        apt.run("update")
        package = next(self.archive.glob("pool/**/mesa-libgallium_*.deb"))
        data = bytearray(package.read_bytes())
        data[len(data) // 2] ^= 1
        package.write_bytes(data)
        with self.assertRaises(mesa_stage.StageError):
            apt.run("install", "--yes", "--download-only", "libgl1-mesa-dri")

        index = self.archive / "dists/noble-updates/main/binary-arm64/Packages.xz"
        index.write_bytes((self.archive / "dists/noble-security/main/binary-arm64/Packages.xz").read_bytes())
        shutil.rmtree(self.root / "apt")
        with self.assertRaises(mesa_stage.StageError):
            self.apt().run("update")


if __name__ == "__main__":
    if not VENDOR.is_file():
        sys.exit("This test needs Mesa's EGL on this host (libegl-mesa0)")
    mesa_stage.stage(STAGE)
    unittest.main()
