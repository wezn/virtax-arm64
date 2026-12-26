#!/usr/bin/env python3
"""Run a guest program on this host against its own private GPU backend.

Usage: run_backend.py VIRTAX_GPUD COMMAND [ARGUMENT ...]
"""

import asyncio
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from keeper import Backend, PagePool  # noqa: E402


async def run(server, command):
    # A Unix socket path must be short, so do not use the build directory.
    with tempfile.TemporaryDirectory(prefix="vgpu-", dir="/tmp") as temporary:
        home = Path(temporary)
        (home / "bin").mkdir()
        (home / "bin/virtax-gpud").symlink_to(server)
        backend = Backend(PagePool())
        try:
            path = await backend.start(home, home, limit_mib=int(os.getenv("VGPU_TEST_MIB", "8192")))
            program = await asyncio.create_subprocess_exec(
                *command, env={**os.environ, "VIRTAX_GPU_SOCKET": path}
            )
            status = await program.wait()
        except RuntimeError as error:
            print(error, file=sys.stderr)
            status = 1
        finally:
            await backend.close()
            log = (home / "gpu.log").read_text(errors="replace")
        if status:
            print(f"{command[0]} returned {status}. Backend log\n{log}", file=sys.stderr)
        return status if status >= 0 else 128 - status


if __name__ == "__main__":
    if len(sys.argv) < 3:
        raise SystemExit(__doc__)
    binary = Path(sys.argv[1]).resolve()
    if not os.access(binary, os.X_OK):
        raise SystemExit(f"Build {binary} first")
    raise SystemExit(asyncio.run(run(binary, sys.argv[2:])))
