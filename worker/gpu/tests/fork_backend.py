#!/usr/bin/env python3
"""Check the GPU half of a fork on the host, with the real backend, keeper and guest libraries.

  python3 fork_backend.py --gpud .build/virtax-gpud --bundle .build/vgpu [--program FORK]

One running process stands in for the guest. Its backend is captured, restored several times and
replaced, and the process reconnects to a restored backend with the same session. This covers
everything in fork_vm.py except the VM. The process itself cannot be cloned here.
"""

import argparse
import asyncio
import json
import os
import sys
import tempfile
from contextlib import suppress
from pathlib import Path

from fork_vm import MIB, Failure, Native, build, equal, pages, require

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from keeper import Backend, PagePool  # noqa: E402


class Lab:
    def __init__(self, root, gpud):
        self.root = root
        self.pool = PagePool()
        self.backends = {}
        (root / "bin").mkdir()
        (root / "bin/virtax-gpud").symlink_to(gpud)
        self.sequence = 0
        self.history = []

    async def start(self, name, point=None):
        directory = self.root / name
        directory.mkdir()
        if point:
            (directory / "pending.bin").touch()
            (directory / "gpu.required").touch()
            (directory / "gpu.restore").write_bytes(point)
        self.backends[name] = Backend(self.pool)
        try:
            await self.backends[name].start(self.root, directory)
        except RuntimeError:
            raise Failure(f"{name} did not start\n{(directory / 'gpu.log').read_text()}") from None

    async def stop(self, *names):
        for name in names:
            await self.backends.pop(name).close()

    def connect(self, name):
        """Lead the process to another backend the next time it connects."""
        (self.root / "next").symlink_to(name)
        (self.root / "next").rename(self.root / "current")

    async def control(self, name, command):
        reader, writer = await asyncio.open_unix_connection(self.root / name / "gpu.ctrl")
        writer.write(command)
        answer = json.loads(await asyncio.wait_for(reader.read(), 60))
        writer.close()
        require(answer["ok"], f"{name} failed with {answer.get('error')}")
        return answer

    async def capture(self, name):
        await self.control(name, b"S")
        return (self.root / name / "gpu.save").read_bytes()

    async def ask(self, text):
        self.sequence += 1
        state = self.root / "state"
        (state / "command.new").write_text(f"{self.sequence} {text}\n")
        (state / "command.new").rename(state / "command")
        for _ in range(6000):
            with suppress(FileNotFoundError):
                reply = json.loads((state / "reply").read_text())
                if reply["seq"] == self.sequence:
                    break
            require(self.process.returncode is None, "the simulation exited")
            await asyncio.sleep(0.005)
        else:
            raise Failure(f"no reply to {text}")
        require(reply["ok"], f"{text!r} failed with {reply['error']}")
        if text != "check":
            self.history.append(text)
        return reply

    async def counters(self, name, shared, cow, imported):
        stats = await self.control(name, b"I")
        actual = tuple(pages(stats[key + "_bytes"]) for key in ("mapped", "shared", "cow", "imported"))
        equal(actual, (self.total, shared, cow, imported), f"{name}'s (mapped, shared, cow, imported) pages")
        return stats

    def pooled(self, cached, references):
        # The keeper handles releases on this event loop, before their replies.
        actual = (len(self.pool.pages), sum(holders for _, holders in self.pool.pages.values()))
        equal(actual, (cached, references), "the keeper's (pages, references)")


async def test(root, options, program):
    lab = Lab(root, options.gpud.resolve())
    native = None if options.no_native else Native(program, options.cuda / "lib64", root)
    (root / "state").mkdir()
    lab.process = None

    async def verify(expected=None):
        reply = await lab.ask("check")
        if native:
            reference = native.run(lab.history)
            equal((reply["state"], reply["cpu"]), (reference["state"], reference["cpu"]), "the native state")
        if expected:
            equal(reply["state"], expected["state"], "the state")
            equal(reply["pointer"], expected["pointer"], "the pointer read from GPU memory")
        return reply

    try:
        await lab.start("source")
        lab.connect("source")
        lab.process = await asyncio.create_subprocess_exec(
            options.bundle.resolve() / "bin/virtax-gpu-run", program, "--serve", root / "state", "--paused",
            env={"PATH": "/usr/bin:/bin", "VIRTAX_GPU_SOCKET": str(root / "current/gpu.sock")},
        )  # fmt: skip
        await lab.ask("step 30")
        base = await verify()
        stats = await lab.control("source", b"I")
        lab.total = total = pages(stats["mapped_bytes"])
        await lab.counters("source", 0, 0, 0)
        print(f"{total} pages back {stats['allocated_bytes'] / MIB:.2f} MiB of allocations")

        point = await lab.capture("source")
        await lab.counters("source", total, 0, 0)
        for name in ("left", "right"):
            await lab.start(name, point)
            await lab.counters(name, total, 0, total)
        lab.pooled(total, 3 * total)
        print("Verified that a capture and two restores share every page")

        lab.connect("left")
        await lab.stop("source")
        await verify(base)
        await lab.counters("left", total, 0, total)
        await lab.ask("tune 4096 1024 40")
        await lab.counters("left", total - 1, 1, total - 1)
        await lab.ask("scale 2")
        await verify()
        launches = (await lab.counters("left", total - 1, 1, total - 1))["launches"]
        lab.pooled(total, 2 * total - 1)
        print("Verified that cudaMemcpy and cuBLAS copy only the page they write")

        await lab.ask("splash 700 400 160 30000")
        stats = await lab.counters("left", 0, total, 0)
        equal(stats["launches"] - launches, 1, "the count of launches for one splash")
        await lab.ask("step 10")
        end = await verify()
        await lab.counters("left", 0, total, 0)
        await lab.counters("right", total, 0, total)
        print("Verified that a new kernel makes all pages private")

        nested = await lab.capture("left")
        await lab.stop("left", "right")
        lab.pooled(0, 0)
        await lab.start("cold", nested)
        lab.connect("cold")
        await lab.counters("cold", total, 0, 0)
        await verify(end)
        await lab.start("warm", nested)
        await lab.counters("warm", total, 0, total)
        await lab.ask("step 10")
        await verify()
        await lab.counters("cold", 0, total, 0)
        await lab.counters("warm", total, 0, total)
        print("Verified a restore of a nested capture after every backend had stopped")
    except Failure:
        for name in lab.backends:
            print(f"== {name}\n{(root / name / 'gpu.log').read_text()}", file=sys.stderr)
        raise
    finally:
        if lab.process and lab.process.returncode is None:
            lab.process.kill()
            await lab.process.wait()
        await lab.stop(*list(lab.backends))


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--gpud", type=Path, required=True)
    parser.add_argument("--bundle", type=Path, required=True)
    parser.add_argument("--program", type=Path)
    parser.add_argument("--cuda", type=Path, default=Path("/usr/local/cuda"))
    parser.add_argument("--no-native", action="store_true")
    options = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="virtax-fork-", dir="/tmp") as directory:
        root = Path(directory)
        try:
            program = options.program.resolve() if options.program else build(options.cuda, root / "fork")
            asyncio.run(test(root, options, program))
        except Failure as error:
            sys.exit(f"FAILED: {error}")
    print("The backend fork test passed.")


if __name__ == "__main__":
    main()
