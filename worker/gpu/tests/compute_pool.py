"""Run by compute.sh. Forks one session into processes that share a page pool."""

import asyncio
import os
import socket
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from keeper import PagePool  # noqa: E402


async def main(program, directory):
    pool = PagePool()
    ready, finished = os.pipe(), os.pipe()
    children = []
    for role in range(3):
        mine, channel = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        pool.attach(mine)
        pipes = (finished[0], ready[1]) if role == 0 else (ready[0], finished[1])
        with channel:
            fds = (channel.fileno(), *pipes)
            children.append(await asyncio.create_subprocess_exec(
                program, directory, str(role), *map(str, fds), pass_fds=fds))
    codes = await asyncio.gather(*(child.wait() for child in children))
    return any(codes) or bool(pool.pages and await leftover(pool))


async def leftover(pool):
    # The pool notices the last exits on its next turn of the loop.
    await asyncio.sleep(0.2)
    if pool.pages:
        print("FAIL pages left in the pool")
    return bool(pool.pages)


sys.exit(asyncio.run(main(*sys.argv[1:])))
