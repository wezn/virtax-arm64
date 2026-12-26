"""Exercise the actual GPU handle transfer protocol without needing CUDA."""

import asyncio
import os
import socket
import struct
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from keeper import PagePool  # noqa: E402


class Pages(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.pool = PagePool()
        self.key = os.urandom(16)
        self.fd = os.memfd_create("test-page")
        self.addCleanup(os.close, self.fd)
        os.write(self.fd, b"contents")

    async def detach(self, channel):
        self.pool.detach(channel)

    def client(self):
        a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        a.settimeout(2)
        self.addCleanup(a.close)
        self.addAsyncCleanup(self.detach, b)
        self.pool.attach(b)
        return a, b

    async def transfer(self, client, op, fd=None):
        extra = [] if fd is None else [(socket.SOL_SOCKET, socket.SCM_RIGHTS, struct.pack("i", fd))]
        client.sendmsg([op + self.key], extra)
        byte, ancillary, *_ = await asyncio.to_thread(client.recvmsg, 1, socket.CMSG_SPACE(4))
        if byte == b"2":
            received, = struct.unpack("i", ancillary[0][2])
            self.addCleanup(os.close, received)
            self.assertEqual(os.pread(received, 8, 0), b"contents")
        return byte

    async def test_share_and_release(self):
        parent, _ = self.client()
        clone, peer = self.client()
        self.assertEqual(await self.transfer(parent, b"?", None), b"0")
        self.assertEqual(await self.transfer(parent, b"+", self.fd), b"1")
        self.assertEqual(await self.transfer(clone, b"?"), b"2")
        self.assertEqual(self.pool.pages[self.key][1], 2)
        self.assertEqual(await self.transfer(parent, b"-"), b"1")
        self.assertEqual(self.pool.pages[self.key][1], 1)
        self.pool.detach(peer)
        self.assertFalse(self.pool.pages)

    async def test_simultaneous_cold_imports(self):
        first, _ = self.client()
        second, _ = self.client()
        self.assertEqual(await self.transfer(first, b"+", self.fd), b"1")
        self.assertEqual(await self.transfer(second, b"+", self.fd), b"2")
        self.assertEqual(self.pool.pages[self.key][1], 2)

    async def test_invalid_drop_cannot_evict_another_backend(self):
        first, _ = self.client()
        second, _ = self.client()
        self.assertEqual(await self.transfer(first, b"+", self.fd), b"1")
        self.assertEqual(await self.transfer(second, b"-"), b"")
        self.assertEqual(self.pool.pages[self.key][1], 1)


if __name__ == "__main__":
    unittest.main()
