"""Local launch and immutable GPU page ownership. No guest-facing listener."""
import array
import asyncio
import contextlib
import os
import resource
import socket
import struct


def page_capacity():
    """Leave room for control connections, VMMs and in-flight descriptors."""
    # One exported file per 2 MiB page. The usual 1024-file soft limit
    # cannot even hold a single VM's default 8 GiB. Each local network
    # allows 16 VMs. Only its private keeper needs this many files.
    reserve = 512
    target = 16 * (8192 // 2) + reserve
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft == resource.RLIM_INFINITY:
        return target - reserve
    goal = target if hard == resource.RLIM_INFINITY else min(target, hard)
    if goal > soft:
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (goal, hard))
            soft = goal
        except (OSError, ValueError):
            pass  # A restricted keeper can still restore from disk.
    return max(0, soft - reserve)


class PagePool:
    """Only live mappings retain handles. Checkpoints never need the pool.

    Each backend has a private socketpair. A key is a random 128-bit checkpoint
    page identity supplied by the host, never a guest-provided object handle.
    """

    def __init__(self):
        self.capacity = page_capacity()
        self.pages = {}  # key -> [OS descriptor, holder count]
        self.holders = {}  # socket -> set of referenced keys

    def attach(self, channel):
        self.holders[channel] = set()
        channel.setblocking(False)
        asyncio.get_running_loop().add_reader(channel, self._ready, channel)

    def _drop(self, channel, key):
        self.holders[channel].remove(key)
        page = self.pages[key]
        page[1] -= 1
        if not page[1]:
            os.close(page[0])
            del self.pages[key]

    def detach(self, channel):
        if channel not in self.holders:
            return
        asyncio.get_running_loop().remove_reader(channel)
        for key in list(self.holders[channel]):
            self._drop(channel, key)
        del self.holders[channel]
        channel.close()

    def _ready(self, channel):
        handles = []
        try:
            msg, ancillary, flags, _address = channel.recvmsg(
                17, socket.CMSG_SPACE(4), socket.MSG_CMSG_CLOEXEC
            )
            for level, kind, data in ancillary:
                if (level, kind) == (socket.SOL_SOCKET, socket.SCM_RIGHTS):
                    handles.extend(array.array('i', data))
            if len(msg) != 17 or flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC):
                self.detach(channel)
                return
            command, key = msg[:1], msg[1:]
            held = self.holders[channel]
            if command == b'-' and key in held:
                self._drop(channel, key)
                channel.send(b'1')
            elif command == b'+' and len(handles) == 1 and key not in held:
                # Two concurrent cold restores may race to publish the same
                # page. Return the winner's descriptor in that case.
                if key in self.pages:
                    self._share(channel, key)
                elif len(self.pages) >= self.capacity:
                    # Decline just this page. Keep the channel usable for
                    # releasing and importing pages we already hold.
                    channel.send(b'0')
                else:
                    self.pages[key] = [handles.pop(), 1]
                    held.add(key)
                    channel.send(b'1')
            elif command == b'?' and key not in held:
                if key in self.pages:
                    self._share(channel, key)
                else:
                    channel.send(b'0')
            else:
                self.detach(channel)
        except OSError:
            self.detach(channel)
        finally:
            for fd in handles:
                os.close(fd)

    def _share(self, channel, key):
        page = self.pages[key]
        channel.sendmsg([b'2'], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, struct.pack('i', page[0]))])
        page[1] += 1
        self.holders[channel].add(key)


class Backend:
    def __init__(self, pool):
        self.pool = pool
        self.channel = None
        self.child = None

    async def start(self, home, directory, limit_mib=8192, *, defer_context=False):
        """The limit bounds the VM's CUDA memory, not its other GPU use."""
        self.channel, peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        self.pool.attach(self.channel)
        try:
            with peer, (directory / 'gpu.log').open('wb') as log:
                args = [home / 'bin/virtax-gpud', '--pool', str(peer.fileno()), '--limit-mib', str(limit_mib)]
                if defer_context:
                    args.append('--defer-context')
                if (directory / 'pending.bin').is_file() and (directory / 'gpu.required').is_file():
                    args += ['--restore', 'gpu.restore']
                self.child = await asyncio.create_subprocess_exec(
                    *args, cwd=directory, pass_fds=(peer.fileno(),),
                    env={'PATH': '/usr/bin:/bin', 'CUDA_CACHE_DISABLE': '1'},
                    stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=log,
                )
            hello = await asyncio.wait_for(self.child.stdout.readline(), 80)
            if hello != b'READY\n':
                raise RuntimeError('could not start vGPU, see gpu.log')
            return str(directory / 'gpu.sock')
        except BaseException:
            await self.close()
            raise

    async def close(self):
        self.pool.detach(self.channel)
        if self.child and self.child.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                self.child.terminate()
            try:
                await asyncio.wait_for(self.child.wait(), 3)
            except asyncio.TimeoutError:
                with contextlib.suppress(ProcessLookupError):
                    self.child.kill()
                await self.child.wait()
