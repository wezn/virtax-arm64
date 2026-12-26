#!/usr/bin/env python3
"""Test fork_vm.py itself, without a VM or a GPU backend.

  python3 fork_mock.py [--program FORK] [-k NAME]

fork_vm.py runs unmodified against a fake installation. Its fake machines are native CUDA
processes, so this needs the host GPU. A native process cannot be forked with its GPU state.
A fake clone therefore replays the commands of its source, and the fake worker calculates the
page counters and rewrites process identities. Each injected fault must fail the test for the
expected reason. A pass here says nothing about the real backend.
"""

import argparse
import base64
import http.server
import json
import os
import re
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.request
from pathlib import Path

PAGE = 2 << 20
PAGES = 12
GAINS = 3  # The page which holds the gains. Any single page would do.
HERE = Path(__file__).resolve().parent
CUDA = Path("/usr/local/cuda")
PROGRAM = None

# Fault to inject, and what fork_vm.py has to say about it.
FAULTS = {
    "nvidia-device": "found /dev/nvidia0",
    "vendor-library": "loaded libcuda.so.1",
    "copy-everything": "left's page counters",
    "copy-nothing-for-kernels": "left's page counters",
    "copy-on-read": "left's page counters",
    "clone-writes-to-source": "source after writes in its clones, state",
    "clone-loses-a-command": "leaf after the nested fork",
    "new-process": "left after the fork, pid",
    "moved-pointer": "left after the fork, pointer",
    "stale-pages": "after every backend stopped",
    "cold-import": "cold's page counters",
    "corrupt-memory": "values differ from the CPU copy",
    "undeletable-disk": "CLEANUP: ",
}


class Machine:
    """A native process, its command history and its imaginary page table."""

    def __init__(self, worker, name, command=None, point=None):
        self.worker = worker
        self.name = name
        self.command = command
        self.root = worker.home / "machines" / name
        (self.root / "opt").mkdir(parents=True)
        self.process = None
        self.sequence = 0
        self.history = []
        self.launches = 0
        self.identity = None
        self.pages = {index: secrets.token_hex(8) for index in range(PAGES)}
        self.shared, self.imported, self.cow = set(), set(), 0
        if point:
            self.restore(point)

    def path(self, name):
        return self.root / name.lstrip("/")

    def localize(self, text):
        return text.replace("/opt/", f"{self.root}/opt/")

    def boot(self):
        self.process = subprocess.Popen(
            [self.command[0], self.command[1], self.localize(self.command[2])],
            stdin=subprocess.DEVNULL, start_new_session=True,
        )  # fmt: skip

    def restore(self, point):
        shutil.copytree(
            point["root"] / "opt/fork", self.root / "opt/fork", ignore=shutil.ignore_patterns("state")
        )
        state = self.path("/opt/fork/state")
        state.mkdir()
        self.process = subprocess.Popen(
            [self.path("/opt/fork/fork"), "--serve", state, "--paused"],
            env={**os.environ, "LD_LIBRARY_PATH": str(CUDA / "lib64")},
            stdin=subprocess.DEVNULL, start_new_session=True,
        )  # fmt: skip
        history = point["history"]
        if self.worker.fault == "clone-loses-a-command" and len(history) > 1:
            history = history[:-1]
        for text in history:
            self.ask(text)
        reply = self.ask("run" if point["running"] else "pause")
        self.history = list(point["history"])
        self.launches = point["launches"]
        self.identity = {**point["identity"], "moved": point["identity"]["nodes"] - reply["nodes"]}
        self.pages, self.cow = dict(point["pages"]), 0
        self.shared = set(self.pages)
        live = {self.pages[i] for i in self.pages if self.worker.references(self.pages[i])}
        self.imported = {i for i in self.pages if self.pages[i] in live}
        if self.worker.fault == "cold-import":
            self.imported = set(self.pages)

    def copy(self, indices):
        for index in set(indices) & self.shared:
            self.pages[index] = secrets.token_hex(8)
            self.cow += 1
            self.shared.discard(index)
            self.imported.discard(index)

    def ask(self, text, script=None):
        """Run a command with our own sequence, which differs from the caller's."""
        self.sequence += 1
        if script:
            command = ["/bin/sh", "-euc", self.localize(script), "ask", str(self.sequence), text]
            result = subprocess.run(command, capture_output=True, text=True)
            if result.returncode:
                raise RuntimeError(result.stderr)
            return json.loads(result.stdout)
        state = self.path("/opt/fork/state")
        (state / "command.new").write_text(f"{self.sequence} {text}\n")
        (state / "command.new").rename(state / "command")
        while True:
            try:
                reply = json.loads((state / "reply").read_text())
            except FileNotFoundError:
                reply = {"seq": -1}
            if reply["seq"] == self.sequence:
                return reply
            if self.process.poll() is not None:
                raise RuntimeError("the fake guest exited")
            time.sleep(0.002)

    def forward(self, script, sequence, text):
        fault, verb = self.worker.fault, text.split()[0]
        if fault == "corrupt-memory" and verb == "check" and self.name == "right":
            reply = {**self.ask(text, script), "ok": False, "error": "7 values differ from the CPU copy"}
        else:
            reply = self.ask(text, script)
        if verb == "pause":
            done = sum(int(t.split()[1]) for t in self.history if t.startswith("step"))
            if reply["steps"] > done:
                self.history.append(f"step {reply['steps'] - done}")
        elif verb in ("step", "tune", "scale", "splash"):
            self.history.append(text)
        if verb in ("tune", "scale"):
            self.copy(self.pages if fault == "copy-everything" else [GAINS])
            if fault == "clone-writes-to-source" and self.name != "source":
                self.worker.machines["source"].ask(text)
        elif verb in ("step", "splash", "run") and fault != "copy-nothing-for-kernels":
            self.copy(self.pages)
        elif verb == "check" and fault == "copy-on-read":
            self.copy([0])
        self.launches = reply["launches"]
        reply["seq"] = sequence
        if self.identity:
            moved = self.identity["moved"] + (16 if fault == "moved-pointer" else 0)
            if reply["pointer"]:
                reply["pointer"] += moved
            reply["nodes"] = self.identity["nodes"]
            if fault != "new-process":
                reply["pid"], reply["nonce"] = self.identity["pid"], self.identity["nonce"]
        self.last = reply
        return reply

    def exec(self, command):
        script, name, *args = command[2:]
        if name == "ask":
            out = json.dumps(self.forward(script, int(args[0]), args[1]))
        elif name == "isolated":
            # The host does have a GPU, so only imitate the guest's answer.
            if self.worker.fault == "nvidia-device":
                return {"code": 1, "signal": None, "stdout": "", "stderr": "found /dev/nvidia0"}
            library = "/usr/lib" if self.worker.fault == "vendor-library" else "/opt/virtax-gpu/lib"
            names = ("libcuda.so.1", "libcudart.so.13", "libcublas.so.13")
            out = "\n".join([f"{library}/{n}" for n in names] + ["/usr/lib/libc.so.6"])
        else:
            result = subprocess.run(
                ["/bin/sh", "-euc", self.localize(script), name, *args], capture_output=True, text=True
            )
            return {
                "code": result.returncode,
                "signal": None,
                "stdout": result.stdout,
                "stderr": result.stderr,
            }
        return {"code": 0, "signal": None, "stdout": out, "stderr": ""}

    def stop(self):
        if self.process:
            os.killpg(self.process.pid, signal.SIGTERM)
            self.process.wait()
        self.process = None

    def device(self):
        return {
            "ok": True, "sessions": 1, "launches": self.launches,
            "allocated_bytes": PAGES * PAGE - 1000, "mapped_bytes": PAGES * PAGE,
            "shared_bytes": len(self.shared) * PAGE, "cow_bytes": self.cow * PAGE,
            "imported_bytes": len(self.imported) * PAGE,
        }  # fmt: skip


class FakeWorker:
    def __init__(self, home):
        self.home = home
        self.fault = os.environ.get("VIRTAX_FORK_FAULT")
        self.machines, self.points, self.disks, self.networks = {}, {}, set(), {"lab": {"vgpu": False}}
        self.stale = 0

    def references(self, page):
        return sum(page == m.pages[i] for m in self.machines.values() for i in m.shared)

    def inventory(self):
        held = [m.pages[i] for m in self.machines.values() for i in m.shared]
        info = {
            "gpu_cached_pages": len(set(held)) + self.stale,
            "gpu_page_references": len(held) + self.stale,
            "machines": sorted(self.machines),
        }
        return {
            "machines": [
                {"name": m.name, "phase": "running", "device": m.device()} for m in self.machines.values()
            ],
            "points": [{"name": n, "gpu_bytes": PAGES * PAGE, "allocated": 1 << 28} for n in self.points],
            "disks": [{"name": n} for n in sorted(self.disks)],
            "networks": [{"name": n, "info": info, **net} for n, net in self.networks.items()],
        }

    def capture(self, name, point):
        machine = self.machines[name]
        running = machine.ask("check")["running"]
        machine.shared = set(machine.pages)
        root = self.home / "points" / point
        (root / "opt/fork").mkdir(parents=True)
        shutil.copy2(machine.path("/opt/fork/fork"), root / "opt/fork/fork")
        self.points[point] = {
            "root": root, "history": list(machine.history), "pages": dict(machine.pages), "running": running,
            "launches": machine.launches, "identity": {k: machine.last[k] for k in ("pid", "nonce", "nodes")},
        }  # fmt: skip

    def cli(self, args, data):
        _, verb, *rest = args
        if verb == "fs" and rest[0] == "write":
            target = self.machines[rest[1]].path(rest[2])
            target.write_bytes(Path(rest[4]).read_bytes())
            target.chmod(int(rest[6], 8))
        elif verb == "fs":
            return self.machines[rest[1]].path(rest[2]).read_bytes()
        elif verb == "capture":
            self.capture(rest[0], rest[2])
        elif verb == "stop":
            self.machines[rest[0]].stop()
        elif verb == "remove":
            self.delete("machines", rest[0])
            self.disks.discard(rest[0])
        else:
            raise ValueError(f"unknown command {args}")
        return b""

    def delete(self, kind, name):
        if kind == "machines":
            machine = self.machines.pop(name)
            machine.stop()
            shutil.rmtree(machine.root)
            self.stale += self.fault == "stale-pages"
        elif kind == "disks":
            if self.fault == "undeletable-disk":
                raise RuntimeError("the disk is stuck")
            self.disks.remove(name)
        else:
            {"points": self.points, "networks": self.networks}[kind].pop(name)

    def post(self, path, body):
        match path.split("/"):
            case ["cli"]:
                out = self.cli(body["args"], base64.b64decode(body["data"]))
                return {"data": base64.b64encode(out).decode()}
            case ["networks"]:
                self.networks[body["name"]] = {"vgpu": body["vgpu"]}
            case ["machines"]:
                machine = Machine(self, body["name"], body["command"])
                self.machines[machine.name] = machine
                self.disks.add(machine.name)
                machine.boot()
            case ["machines", name, "exec"]:
                return self.machines[name].exec(body["command"])
            case ["machines", name, "force-stop"]:
                self.machines[name].stop()
            case ["points", point, "clone"]:
                self.disks.add(body["name"])
                self.machines[body["name"]] = Machine(self, body["name"], point=self.points[point])
            case _:
                raise ValueError(f"unknown path {path}")
        return {}


def serve(home):
    worker, token = FakeWorker(home), secrets.token_hex(32)
    lock = threading.Lock()

    class Handler(http.server.BaseHTTPRequestHandler):
        def answer(self, action):
            try:
                if self.headers["Authorization"] != "Bearer " + token:
                    raise PermissionError("wrong token")
                with lock:
                    status, reply = 200, action()
            except Exception as error:  # The real worker also reports every failure as JSON.
                status, reply = 400, {"error": f"{type(error).__name__}: {error}"}
            data = json.dumps(reply).encode()
            self.send_response(status)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def route(self):
            return self.path.removeprefix("/api/v1/")

        def do_GET(self):
            self.answer(worker.inventory)

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            self.answer(lambda: worker.post(self.route(), body))

        def do_DELETE(self):
            self.answer(lambda: worker.delete(*self.route().split("/")) or {})

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    (home / "url").write_text(f"http://127.0.0.1:{server.server_port}")
    (home / "token").write_text(token)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    (home / "control.sock").touch()
    server.serve_forever()


def client(args):
    home = Path(os.environ["VIRTAX_LOCAL_SOCKET"]).parent
    body = {"args": args, "data": base64.b64encode(sys.stdin.buffer.read()).decode()}
    request = urllib.request.Request(
        (home / "url").read_text() + "/api/v1/cli",
        data=json.dumps(body).encode(),
        headers={"Authorization": "Bearer " + (home / "token").read_text()},
    )
    try:
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request) as answer:
            sys.stdout.buffer.write(base64.b64decode(json.load(answer)["data"]))
    except urllib.error.HTTPError as error:
        sys.exit(error.read().decode())


class ForkScript(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary = tempfile.TemporaryDirectory(prefix="virtax-mock-", dir="/tmp")
        cls.addClassCleanup(cls.temporary.cleanup)
        cls.root = Path(cls.temporary.name)
        installed = cls.root / "installed"
        for name in ("bin", "guest", "console", "vgpu/bin", "vgpu/lib"):
            (installed / name).mkdir(parents=True)
        for name in ("virtax-vmm", "virtax-gpud", "keeper.py"):
            (installed / "bin" / name).touch()
        for name, role in (("virtax-worker", "serve"), ("vx", "client")):
            program = installed / "bin" / name
            program.write_text(f'#!/bin/sh\nexec {sys.executable} {HERE / "fork_mock.py"} {role} "$@"\n')
            program.chmod(0o755)
        wrapper = installed / "vgpu/bin/virtax-gpu-run"
        wrapper.write_text(f'#!/bin/sh\nexport LD_LIBRARY_PATH={CUDA}/lib64\nexec "$@"\n')
        (installed / "vgpu/lib/libcuda.so.1").write_text("not a library\n")
        sums = subprocess.check_output(
            ["sha256sum", "bin/virtax-gpu-run", "lib/libcuda.so.1"], cwd=installed / "vgpu", text=True
        )
        (installed / "vgpu/SHA256SUMS").write_text(sums)
        cls.installed = installed
        cls.program = PROGRAM
        if not cls.program:
            cls.program = cls.root / "fork"
            subprocess.check_call(
                [CUDA / "bin/nvcc", "-std=c++20", "-O2", "-arch=native", "--cudart", "shared",
                 HERE.parent / "examples/fork.cu", "-lcublas", "-o", cls.program]
            )  # fmt: skip

    def command(self, *extra):
        return [
            sys.executable, HERE / "fork_vm.py", "--home", self.installed,
            "--bundle", self.installed / "vgpu", "--program", self.program, *extra,
        ]  # fmt: skip

    def fork(self, *extra, fault=None):
        env = {**os.environ, **({"VIRTAX_FORK_FAULT": fault} if fault else {})}
        result = subprocess.run(
            self.command(*extra),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=180,
        )
        return result.returncode, result.stdout

    def leftovers(self):
        found = subprocess.run(["pgrep", "-af", "/tmp/virtax-fork-"], capture_output=True, text=True).stdout
        return [line for line in found.splitlines() if "pgrep" not in line], list(
            Path("/tmp").glob("virtax-fork-*")
        )

    def test_every_branch(self):
        pictures, report = self.root / "pictures", self.root / "report.json"
        status, output = self.fork("--live", "--pictures", pictures, "--json", report)
        self.assertEqual(status, 0, output)
        self.assertIn("The fork test passed", output)
        self.assertEqual(sorted(p.stem for p in pictures.iterdir()), ["leaf", "left", "right", "source"])
        self.assertGreaterEqual(json.loads(report.read_text())["native_comparisons"], 8)
        print("\n" + output)
        self.assertEqual(self.leftovers(), ([], []))

    def test_faults(self):
        for fault, message in FAULTS.items():
            with self.subTest(fault):
                status, output = self.fork("--no-native", fault=fault)
                self.assertEqual(status, 1, output)
                self.assertIn(message, output)
                self.assertNotIn("The fork test passed", output)
                self.assertEqual(self.leftovers(), ([], []))
                print(f"{fault}: {re.search('(FAILED|CLEANUP): .*', output)[0][:170]}")

    def test_interruption(self):
        process = subprocess.Popen(
            self.command("--no-native"), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        for line in process.stdout:
            if "autonomous simulation" in line:
                process.send_signal(signal.SIGTERM)
                break
        output = process.communicate(timeout=60)[0]
        self.assertEqual(process.returncode, 130, output)
        self.assertNotIn("CLEANUP", output)
        self.assertEqual(self.leftovers(), ([], []))


if __name__ == "__main__":
    if sys.argv[1:2] == ["serve"]:
        options = argparse.ArgumentParser()
        options.add_argument("local")
        options.add_argument("--home", type=Path)
        options.add_argument("--port")
        serve(options.parse_args(sys.argv[2:]).home)
    elif sys.argv[1:2] == ["client"]:
        client(sys.argv[2:])
    else:
        parser = argparse.ArgumentParser(add_help=False)
        parser.add_argument("--program", type=lambda p: Path(p).resolve())
        options, rest = parser.parse_known_args()
        PROGRAM = options.program
        unittest.main(argv=[sys.argv[0], *rest])
