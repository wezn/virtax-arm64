#!/usr/bin/env python3
"""Restore the GPU backend between a CNN's forward and backward passes. See conv.md.

The PyTorch process stays alive and stands in for the guest. Its backend is captured and
stopped, and a new one starts from the saved file alone. No VM is involved.
"""

import argparse
import asyncio
import json
import os
import tempfile
from pathlib import Path

from fork_backend import Lab
from fork_vm import require


async def test(root, options):
    lab = Lab(root, options.gpud.resolve())
    graph = root / "graph"
    process = None

    async def wait(name):
        for _ in range(2400):
            if (graph / name).is_file():
                return json.loads((graph / name).read_text())
            require(process.returncode is None, f"PyTorch exited with {process.returncode}")
            await asyncio.sleep(0.05)
        require(False, f"no {name}")

    try:
        await lab.start("source")
        lab.connect("source")
        bundle = options.bundle.resolve()
        process = await asyncio.create_subprocess_exec(
            bundle / "bin/virtax-gpu-run", "--torch", options.python,
            "-B", Path(__file__).with_name("conv_torch.py"), "--guest", bundle / "lib", "--branch", graph,
            env={**os.environ, "VIRTAX_GPU_SOCKET": str(root / "current/gpu.sock")},
        )  # fmt: skip
        ready = await wait("ready.json")
        point = await lab.capture("source")
        await lab.stop("source")
        lab.pooled(0, 0)
        await lab.start("cold", point)
        before = (await lab.control("cold", b"I"))["launches"]
        lab.connect("cold")
        (graph / "next").write_text("2")
        (graph / "next").rename(graph / "scale")
        done = await wait("done.json")
        launches = (await lab.control("cold", b"I"))["launches"] - before
        require(await asyncio.wait_for(process.wait(), 60) == 0, "PyTorch failed after its result")
        require(all(done[key] == ready[key] for key in ready), "the process state changed")
        require(launches > 0, "backward launched no GPU kernels")
        print(f"Backward ran {launches} kernels on the restored backend, "
              f"worst gradient error {done['worst_gradient_error']:.2g}")
    finally:
        if process and process.returncode is None:
            process.kill()
            await process.wait()
        await lab.stop(*list(lab.backends))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--gpud", type=Path, required=True)
    parser.add_argument("--bundle", type=Path, required=True)
    parser.add_argument("--python", required=True, help="the interpreter of a CUDA PyTorch wheel")
    options = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="vgpu-conv-", dir="/tmp") as directory:
        asyncio.run(test(Path(directory), options))
