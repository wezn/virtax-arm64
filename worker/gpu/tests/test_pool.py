"""Exercise the actual GPU handle transfer protocol without needing CUDA."""

import asyncio
import os
import resource
import socket
import struct
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from keeper import PagePool, page_capacity  # noqa: E402


class Limits(unittest.TestCase):
    def test_raise_only_the_soft_limit(self):
        with (
            patch("resource.getrlimit", return_value=(1024, 100000)),
            patch("resource.setrlimit") as set_limit,
        ):
            self.assertEqual(page_capacity(), 65536)
            set_limit.assert_called_once_with(resource.RLIMIT_NOFILE, (66048, 100000))

    def test_restricted_keeper(self):
        with (
            patch("resource.getrlimit", return_value=(1024, 2048)),
            patch("resource.setrlimit") as set_limit,
        ):
            self.assertEqual(page_capacity(), 1536)
            set_limit.assert_called_once_with(resource.RLIMIT_NOFILE, (2048, 2048))
            set_limit.side_effect = OSError()
            self.assertEqual(page_capacity(), 512)
        with patch("resource.getrlimit", return_value=(256, 256)):
            self.assertEqual(page_capacity(), 0)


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

    async def test_full_pool_declines_new_pages_but_can_still_import_and_release(self):
        self.pool.capacity = 1
        parent, _ = self.client()
        child, _ = self.client()
        first = self.key
        self.assertEqual(await self.transfer(parent, b"+", self.fd), b"1")
        self.key = os.urandom(16)
        self.assertEqual(await self.transfer(parent, b"+", self.fd), b"0")
        self.assertEqual(await self.transfer(child, b"?"), b"0")
        self.key = first
        self.assertEqual(await self.transfer(child, b"+", self.fd), b"2")
        self.assertEqual(await self.transfer(child, b"-"), b"1")
        self.assertEqual(await self.transfer(parent, b"-"), b"1")
        self.key = os.urandom(16)
        self.assertEqual(await self.transfer(parent, b"+", self.fd), b"1")


if __name__ == "__main__":
    unittest.main()
