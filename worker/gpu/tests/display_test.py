#!/usr/bin/env python3
"""Test examples/display.c without a VM, a GPU, a monitor or root.

  python3 display_test.py [-k NAME]
  python3 display_test.py --pictures DIR     only draw the start and the three fates as PNG

Everything is drawn by this host's Mesa in software. display_kms.c hides /dev/dri from the
program and pretends to be the monitor. A pass here says nothing about virgl or a VM.
"""

import itertools
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
import display_stage  # noqa: E402
import mesa_stage  # noqa: E402
import mesa_vm  # noqa: E402

HERE = Path(__file__).resolve().parent
PROGRAM = display_stage.OUTPUT / "display"
VENDOR = Path("/usr/share/glvnd/egl_vendor.d/50_mesa.json")
HEAD = b"P6\n1280 720\n255\n"
STATE = ("steps", "rng", "fate", "water", "sparks", "trails", "picture")
OFFSCREEN = ("--software", "--offscreen")
MONITOR = ("--software", "--card", "/virtual/card0")
FATES = ("calm", "bloom", "storm", "collapse")
ENV = {
    "PATH": "/usr/bin:/bin",
    "LIBGL_ALWAYS_SOFTWARE": "1",
    "LP_NUM_THREADS": "3",
    "__EGL_VENDOR_LIBRARY_FILENAMES": str(VENDOR),
}


def state(reply):
    return {key: reply[key] for key in STATE}


def pixels(directory):
    data = (Path(directory) / "picture.ppm").read_bytes()
    assert data.startswith(HEAD) and len(data) == len(HEAD) + 1280 * 720 * 3
    return data[len(HEAD) :]


def run(directory, *commands, flags=OFFSCREEN, **env):
    command = [PROGRAM, *flags, "--replay", directory, *commands]
    return subprocess.run(command, env={**ENV, **env}, capture_output=True, text=True, timeout=180)


def replay(directory, *commands, **options):
    result = run(directory, *commands, **options)
    if result.returncode:
        raise AssertionError(result.stderr)
    return json.loads((Path(directory) / "reply").read_text())


class Server:
    """A running program which is controlled only through files, as in a guest."""

    def __init__(self, directory, *flags, **env):
        self.directory, self.sequence = Path(directory), 0
        with (self.directory / "log").open("wb") as log:
            command = [PROGRAM, *flags, "--serve", directory]
            self.process = subprocess.Popen(command, env={**ENV, **env}, stdin=subprocess.DEVNULL, stderr=log)
        self.shell(mesa_vm.READY, directory)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.process.terminate()
        try:
            self.status = self.process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
            raise

    @staticmethod
    def shell(script, *args):
        command = ["/bin/sh", "-euc", script, "script", *map(str, args)]
        return subprocess.run(command, check=True, capture_output=True, text=True, timeout=120).stdout

    def ask(self, text):
        """The very shell script which mesa_vm.py runs in its guests."""
        self.sequence += 1
        return json.loads(self.shell(mesa_vm.ASK, self.directory, self.sequence, text))


class Base(unittest.TestCase):
    def directory(self):
        temp = tempfile.TemporaryDirectory(prefix="display-test-")
        self.addCleanup(temp.cleanup)
        return Path(temp.name)


class Scene(Base):
    def test_a_run_repeats_exactly(self):
        commands = ("warp 100", "fate storm", "warp 150", "pulse", "step 3")
        first, second = (replay(self.directory(), *commands) for _ in range(2))
        self.assertEqual(state(first), state(second))
        self.assertEqual((first["steps"], first["broken"]), (253, 0))

    def test_one_moment_has_four_distinct_outcomes(self):
        pictures, replies = {}, {}
        for fate in FATES:
            directory = self.directory()
            replies[fate] = replay(directory, "warp 200", "step 2", f"fate {fate}", "warp 260", "step 4")
            self.assertEqual((replies[fate]["steps"], replies[fate]["broken"]), (466, 0))
            pictures[fate] = pixels(directory)[::7]  # a sample is enough
        for a, b in itertools.combinations(FATES, 2):
            with self.subTest(f"{a} and {b}"):
                self.assertNotEqual(replies[a]["sparks"], replies[b]["sparks"])
                far = sum(abs(x - y) for x, y in zip(pictures[a], pictures[b], strict=True))
                self.assertGreater(far / len(pictures[a]), 15, "mean difference of a colour value, of 255")

    def test_freeze_branch_and_continue(self):
        """The branches replay a common past, because a native process cannot be forked."""
        trunk, seen = ("warp 60", "step 2"), {}
        for name, future in {"left": ("fate bloom", "step 5"), "right": ("fate collapse", "step 5")}.items():
            with Server(self.directory(), *OFFSCREEN, "--paused") as server:
                for command in trunk:
                    server.ask(command)
                frozen = server.ask("check")
                time.sleep(0.6)
                again = server.ask("check")
                self.assertEqual(state(again), state(frozen), "a frozen scene must not move")
                self.assertEqual((again["pid"], again["nonce"]), (server.process.pid, frozen["nonce"]))
                for command in future:
                    self.assertTrue(server.ask(command)["ok"])
                seen[name] = (state(frozen), state(server.ask("check")))
            self.assertEqual(server.status, 0)
            # --serve draws one frame before its first command.
            control = replay(self.directory(), "step 1", *trunk, *future)
            self.assertEqual(seen[name][1], state(control), f"{name} against its control run")
        self.assertEqual(seen["left"][0], seen["right"][0])
        self.assertNotEqual(seen["left"][1]["picture"], seen["right"][1]["picture"])

    def test_run_and_pause(self):
        with Server(self.directory(), *OFFSCREEN) as server:
            time.sleep(1)
            paused = server.ask("pause")
            self.assertGreater(paused["steps"], 1)
            self.assertFalse(paused["running"])
            still = server.ask("check")
            self.assertEqual(still["steps"], paused["steps"])
            self.assertTrue(server.ask("run")["running"])
            time.sleep(1)
            steps = server.ask("pause")["steps"]
            self.assertGreater(steps, paused["steps"])
            final = state(server.ask("check"))
        # Frames drawn against the clock are the same as frames drawn on command.
        self.assertEqual(final, state(replay(self.directory(), f"step {steps}")))

    def test_commands(self):
        directory = self.directory()
        (directory / "command").write_text("99 fate storm\n")  # left by an earlier process
        with Server(directory, *OFFSCREEN, "--paused") as server:
            for text in ("", "explode", "step", "step x", "step -1", "step 36001", "step 1 1", "fate",
                         "fate glory", "pause now", "check 1", "bloom"):  # fmt: skip
                with self.subTest(text):
                    reply = server.ask(text)
                    self.assertFalse(reply["ok"])
                    self.assertEqual((reply["steps"], reply["fate"], reply["running"]), (1, "calm", False))
            # The second way to send commands counts by itself.
            tell = [PROGRAM, "--tell", directory]
            result = subprocess.run([*tell, "fate bloom", "warp 3"], capture_output=True, text=True, timeout=60)
            last = json.loads(result.stdout.splitlines()[-1])
            self.assertEqual((result.returncode, last["steps"], last["fate"]), (0, 4, "bloom"))
            result = subprocess.run([*tell, "nonsense", "step 1"], capture_output=True, text=True, timeout=60)
            self.assertEqual((result.returncode, len(result.stdout.splitlines())), (1, 1))
        result = subprocess.run([PROGRAM, "--tell", self.directory(), "run"], capture_output=True, text=True)
        self.assertIn("nothing serves", result.stderr)


class Monitor(Base):
    """What display.c does with a card node, against the pretend monitor."""

    def shown(self, log):
        return [line.split() for line in log.read_text().splitlines()]

    def test_the_monitor_shows_the_picture(self):
        directory = self.directory()
        log = directory / "flips"
        reply = replay(directory, "warp 100", "step 5", flags=MONITOR, DISPLAY_KMS_LOG=str(log))
        self.assertEqual((reply["wrong_pixels"], reply["flips"]), (0, 5))
        first, *flips = self.shown(log)
        self.assertEqual(first[0], "mode")
        self.assertEqual([kind for kind, _, _ in flips], ["flip"] * 5)
        order = [first[1], *(buffer for _, buffer, _ in flips)]
        self.assertTrue(all(a != b for a, b in itertools.pairwise(order)), "never draw into the visible buffer")
        self.assertEqual(len({picture for _, _, picture in flips}), 5)
        self.assertEqual(flips[-1][2], reply["picture"])
        identity = json.loads((directory / "identity.json").read_text())
        self.assertEqual((identity["mode"], identity["scanout"]), ("1280x720@60", "dumb"))
        # The monitor changes nothing in the scene.
        self.assertEqual(state(reply), state(replay(self.directory(), "warp 100", "step 5")))

    def test_a_frozen_picture_is_shown_again(self):
        directory = self.directory()
        log = directory / "flips"
        with Server(directory, *MONITOR, "--paused", DISPLAY_KMS_LOG=str(log)) as server:
            time.sleep(1.8)
            reply = server.ask("check")
        self.assertEqual((reply["steps"], reply["wrong_pixels"]), (1, 0))
        flips = self.shown(log)[1:]
        self.assertGreaterEqual(len(flips), 3)
        self.assertEqual({picture for _, _, picture in flips}, {reply["picture"]})

    def test_a_wrong_framebuffer_is_noticed(self):
        reply = replay(self.directory(), "step 2", flags=MONITOR, DISPLAY_KMS_FAULT="stale")
        self.assertEqual(reply["wrong_pixels"], 1)

    def test_a_monitor_which_appears_late(self):
        reply = replay(self.directory(), "step 1", flags=MONITOR, DISPLAY_KMS_FAULT="late")
        self.assertEqual((reply["wrong_pixels"], reply["flips"]), (0, 1))

    def test_faults(self):
        for fault, message in {
            "unplugged": "no connected monitor with a mode of 1280x720 (modes: none)",
            "small": "(modes: 1024x768)",
            "headless": "has no KMS",
            "busy": "Another program controls the monitor",
            "stuck": "did not finish a page flip",
            "silent": "did not finish a page flip",
        }.items():
            with self.subTest(fault):
                result = run(self.directory(), "step 2", flags=MONITOR, DISPLAY_KMS_FAULT=fault)
                self.assertEqual(result.returncode, 1)
                self.assertIn(message, result.stderr)

    def test_only_a_virtio_gpu_will_do(self):
        for flags, env, message in (
            ((), {}, "no render node of the virtio_gpu driver"),
            ((), {"DISPLAY_KMS_NODE": "nvidia-drm"}, "no render node of the virtio_gpu driver"),
            (("--software",), {}, "no card node belongs to --software"),
        ):
            with self.subTest(env):
                result = run(self.directory(), "step 1", flags=flags, **env)
                self.assertEqual(result.returncode, 1)
                self.assertIn(message, result.stderr)


class Stage(Base):
    def test_the_guest_gets_ubuntus_files_unchanged(self):
        def contents(path):
            with tarfile.open(path) as tar:
                return {
                    entry.name: (entry.mode, tar.extractfile(entry).read()) for entry in tar if entry.isfile()
                }

        ours, theirs = contents(display_stage.OUTPUT / "guest.tar"), contents(mesa_stage.OUTPUT / "guest.tar")
        archive = {name for name in theirs if name.startswith("archive/")}
        self.assertEqual({name for name in ours if name.startswith("archive/")}, archive)
        self.assertTrue(all(ours[name][1] == theirs[name][1] for name in archive))
        self.assertEqual(set(ours) - archive, {"display", "sources.list", "apt.conf", "SHA256SUMS"})
        self.assertEqual(ours["display"][0], 0o755)
        for name in ("sources.list", "apt.conf"):
            self.assertIn(display_stage.GUEST.encode(), ours[name][1])
            self.assertNotIn(mesa_stage.GUEST.encode(), ours[name][1])

        root = self.directory()
        with tarfile.open(display_stage.OUTPUT / "guest.tar") as tar:
            tar.extractall(root, filter="data")
        subprocess.run(["sha256sum", "--quiet", "-c", "SHA256SUMS"], cwd=root, check=True)

    def test_the_program_needs_only_stock_libraries(self):
        text = subprocess.run(["readelf", "-d", PROGRAM], check=True, capture_output=True, text=True).stdout
        needed = {line.split("[")[1].rstrip("]") for line in text.splitlines() if "(NEEDED)" in line}
        needed -= {"libm.so.6", "libc.so.6", "ld-linux-aarch64.so.1"}  # all from libc6
        self.assertEqual(needed, {"libEGL.so.1", "libgbm.so.1", "libOpenGL.so.0"})
        self.assertNotIn("RUNPATH", text)
        self.assertNotIn("RPATH", text)


def pictures(output):
    output.mkdir(parents=True, exist_ok=True)
    for fate in FATES:
        with tempfile.TemporaryDirectory() as directory:
            replay(directory, "warp 900", f"fate {fate}", f"warp {0 if fate == 'calm' else 500}", "step 12")
            (output / f"{fate}.png").write_bytes(mesa_vm.png(pixels(directory), 1280, 720))
            print(output / f"{fate}.png")


def main():
    if not VENDOR.is_file():
        sys.exit("This test needs Mesa's EGL on this host (libegl-mesa0)")
    os.nice(10)
    display_stage.stage()
    with tempfile.TemporaryDirectory(prefix="display-kms-") as directory:
        library = Path(directory) / "kms.so"
        subprocess.run(
            ["gcc", "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC", "-U_FORTIFY_SOURCE",
             HERE / "display_kms.c", "-o", library, "-ldl"],
            check=True,
        )  # fmt: skip
        ENV["LD_PRELOAD"] = str(library)
        if sys.argv[1:2] == ["--pictures"] and len(sys.argv) == 3:
            pictures(Path(sys.argv[2]))
        else:
            unittest.main()


if __name__ == "__main__":
    main()
