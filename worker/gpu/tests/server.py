"""Run with python3 tests/server.py /path/to/virtax-gpud on an NVIDIA host."""

import hashlib
import json
import os
import select
import socket
import struct
import subprocess
import sys
import tempfile
import unittest
from contextlib import ExitStack, contextmanager
from pathlib import Path

MAGIC = 0x31554756
HEADER = struct.Struct("<IIQQII")
REPLY = struct.Struct("<IIQII")
MIB = 1 << 20
OPEN, CLOSE, MEMORY, NEW, FREE, UPLOAD, DOWNLOAD = 1, 2, 5, 6, 7, 9, 10
LOAD, FUNCTION, LAUNCH, SYNC, GL = 12, 14, 16, 18, 36
INVALID, OOM = 1, 2
PTX = b".version 8.0\n.target sm_80\n.address_size 64\n.visible .entry noop() {ret;}\n\0"


def words(*values):
    return struct.pack(f"<{len(values)}Q", *values)


def gl(*values):
    return struct.pack(f"<{len(values) + 1}I", 0x314C4756, *values)


def frame(session, seq, op, payload=b""):
    return HEADER.pack(MAGIC, op, session, seq, len(payload), 0) + payload


def exactly(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise EOFError("short GPU reply")
        data.extend(chunk)
    return bytes(data)


class Server(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.vm = Path(temp.name)
        self.point = self.vm / "gpu.save"

    @contextmanager
    def running(self, *args, pass_fds=()):
        with subprocess.Popen([BINARY, *args], cwd=self.vm, stdout=subprocess.PIPE,
                              pass_fds=pass_fds, env={"PATH": "/usr/bin:/bin", "CUDA_CACHE_DISABLE": "1"}) as p:
            try:
                self.assertTrue(select.select([p.stdout], [], [], 15)[0], "startup timeout")
                self.assertEqual(p.stdout.readline(), b"READY\n")
                # No writer may keep the one-shot readiness pipe open. In
                # particular, device printf must never block on this pipe.
                self.assertTrue(select.select([p.stdout], [], [], 3)[0], "readiness pipe still open")
                self.assertEqual(p.stdout.read(1), b"")
                yield
            finally:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
                    raise
            self.assertEqual(p.returncode, 0)
        for name in ("gpu.sock", "gpu.ctrl"):
            self.assertFalse((self.vm / name).exists())

    def refused(self, *args):
        failed = subprocess.run([BINARY, *args], cwd=self.vm, capture_output=True, timeout=15)
        self.assertEqual(failed.returncode, 1, failed.stderr)
        self.assertEqual(failed.stdout, b"")
        self.assertIn(b"virtax-gpud:", failed.stderr)

    def connect(self, name="gpu.sock"):
        sock = socket.socket(socket.AF_UNIX)
        sock.settimeout(10)
        sock.connect(str(self.vm / name))
        return sock

    def control(self, cmd=b"I", ok=True):
        with self.connect("gpu.ctrl") as sock:
            sock.sendall(cmd)
            with sock.makefile("rb") as stream:
                result = json.loads(stream.read(16384))
        self.assertIs(result["ok"], ok, result)
        if not ok:
            self.assertTrue(result["error"])
        return result

    def reply(self, sock, seq, expected=0):
        magic, status, returned, size, reserved = REPLY.unpack(exactly(sock, REPLY.size))
        self.assertEqual((magic, returned, reserved), (MAGIC, seq, 0))
        self.assertEqual(status, expected)
        self.assertLessEqual(size, 0 if status else 32 * MIB)
        return exactly(sock, size)

    def call(self, sock, session, seq, op, payload=b"", expected=0):
        sock.sendall(frame(session, seq, op, payload))
        return self.reply(sock, seq, expected)

    def test_startup_and_cleanup(self):
        self.refused("--defer-context", "--defer-context")
        self.refused("--pool", "0")
        self.refused("--limit-mib", "0")
        self.refused("--restore", "missing")
        data = self.vm / "gpu.sock"
        data.write_bytes(b"keep")
        self.refused()
        self.assertEqual(data.read_bytes(), b"keep")
        self.assertFalse((self.vm / "gpu.ctrl").exists())
        data.unlink()
        with socket.socket(socket.AF_UNIX) as live:
            live.bind(str(data))
            live.listen()
            self.refused()
            self.assertTrue(data.is_socket())
        # Stale entry from the previous listener. Use a real keeper-style fd.
        host, pool = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        with host, pool, self.running("--pool", str(pool.fileno()), pass_fds=(pool.fileno(),)):
            self.assertEqual(data.stat().st_mode & 0o777, 0o600)
            self.assertEqual((self.vm / "gpu.ctrl").stat().st_mode & 0o777, 0o600)
            self.refused()
            self.control(b"?", ok=False)
            stats = self.control()
            self.assertTrue(stats["name"])
            self.assertIs(stats["cuda_context"], True)
            self.assertEqual(stats["limit_bytes"], 8 << 30)
            for field in ("allocated_bytes", "mapped_bytes", "shared_bytes", "cow_bytes",
                          "imported_bytes", "launches", "sessions"):
                self.assertEqual(stats[field], 0)
            self.point.mkdir()
            self.control(b"S", ok=False)
            self.assertEqual(list(self.vm.glob("gpu.save.*")), [])
            self.point.rmdir()
            self.control(b"S")
            self.assertEqual(self.point.stat().st_mode & 0o777, 0o600)

    def test_display_context_only_on_open_or_nonempty_restore(self):
        with self.running("--defer-context", "--limit-mib", "4"), self.connect() as sock:
            self.assertIs(self.control()["cuda_context"], False)
            self.call(sock, 1, 2, OPEN, expected=INVALID)
            self.call(sock, 1, 1, OPEN, b"bad", expected=INVALID)
            self.call(sock, 1, 0, CLOSE)
            self.control(b"S")
            self.assertIs(self.control()["cuda_context"], False)
        empty = self.point.read_bytes()
        self.point.write_bytes(empty[:-1])
        self.refused("--defer-context", "--restore", "gpu.save")
        self.point.write_bytes(empty)
        with self.running("--restore", "gpu.save", "--defer-context"), self.connect() as sock:
            self.assertIs(self.control()["cuda_context"], False)
            self.control(b"S")
            self.assertEqual(self.point.read_bytes(), empty)
            self.call(sock, 1, 1, OPEN)
            self.assertIs(self.control()["cuda_context"], True)
            self.control(b"S")
        # Even an open session with zero allocations has replay state.
        with self.running("--defer-context", "--restore", "gpu.save"), self.connect() as sock:
            stats = self.control()
            self.assertIs(stats["cuda_context"], True)
            self.assertEqual(stats["sessions"], 1)
            self.assertEqual(stats["limit_bytes"], 4 * MIB)
            self.call(sock, 1, 1, OPEN)
            ptr = self.call(sock, 1, 2, NEW, words(16))
            self.call(sock, 1, 3, UPLOAD, ptr + b"live")
            self.control(b"S")
        with self.running("--defer-context", "--restore", "gpu.save"), self.connect() as sock:
            self.assertIs(self.control()["cuda_context"], True)
            self.assertEqual(self.call(sock, 1, 4, DOWNLOAD, ptr + words(4)), b"live")
            self.call(sock, 1, 5, FREE, ptr)
            self.call(sock, 1, 6, CLOSE)
            self.control(b"S")
        with self.running("--restore", "gpu.save", "--defer-context"):
            self.assertIs(self.control()["cuda_context"], False)
            self.assertEqual(self.control()["sessions"], 0)

    def test_framing_and_session_lifetime(self):
        with self.running(), self.connect() as sock:
            for magic, size, reserved in [(0, 0, 0), (MAGIC, 32 * MIB + 1, 0), (MAGIC, 0, 1)]:
                with self.connect() as bad:
                    bad.sendall(HEADER.pack(magic, OPEN, 1, 1, size, reserved))
                    self.assertEqual(bad.recv(1), b"")
            for session, seq, op in [(0, 1, OPEN), (1, 0, OPEN), (1, 2, OPEN), (1, 1, SYNC)]:
                self.call(sock, session, seq, op, expected=INVALID)
            self.call(sock, 1, 1, OPEN, b"bad", INVALID)
            for byte in frame(1, 1, OPEN):
                sock.sendall(bytes([byte]))
            self.reply(sock, 1)
            self.call(sock, 1, 1, OPEN)
            self.call(sock, 1, 3, SYNC, expected=INVALID)
            with self.connect() as partial:
                partial.sendall(frame(1, 2, NEW, words(4096))[:-1])
                self.control(b"S")
            self.assertEqual(self.control()["allocated_bytes"], 0)
            sock.sendall(frame(1, 2, 999) + frame(1, 3, SYNC))
            self.reply(sock, 2, INVALID)
            self.reply(sock, 3)
            self.call(sock, 1, 1, OPEN, expected=INVALID)
            self.call(sock, 1, 4, CLOSE, b"x", INVALID)
            self.call(sock, 1, 5, CLOSE)
            self.call(sock, 1, 6, SYNC, expected=INVALID)
            self.assertEqual(self.control()["sessions"], 0)

    def test_owner_reap(self):
        with self.running("--limit-mib", "4"), self.connect() as sock:
            self.call(sock, 1, 1, OPEN)
            for sid in range(2, 42):
                self.call(sock, sid, 1, OPEN)
                self.call(sock, sid, 2, NEW, words(MIB))
                self.call(sock, sid, 0, CLOSE, b"x", INVALID)
                self.call(sock, sid, 3, SYNC)
                self.call(sock, sid, 0, CLOSE)
                self.call(sock, sid, 0, CLOSE)
                self.assertEqual(self.control()["allocated_bytes"], 0)
            self.call(sock, 1, 2, SYNC)
            self.assertEqual(self.control()["sessions"], 1)

    def test_replay_and_quota(self):
        with self.running("--limit-mib", "4"), self.connect() as sock:
            for sid in (1, 2, 3):
                self.call(sock, sid, 1, OPEN)
            self.call(sock, 1, 2, CLOSE)  # Keep a hole in the slot table.
            self.assertEqual(self.call(sock, 2, 2, MEMORY), words(4 * MIB, 4 * MIB))
            with self.connect() as lost:
                lost.sendall(frame(2, 3, NEW, words(4 * MIB)))
                self.assertTrue(lost.recv(1))
            ptr = self.call(sock, 2, 3, NEW, words(4 * MIB))
            self.assertEqual(len(ptr), 8)
            self.call(sock, 2, 3, NEW, words(1), INVALID)
            self.call(sock, 2, 3, FREE, ptr, INVALID)
            self.call(sock, 3, 2, NEW, words(128), OOM)
            self.assertEqual(self.control()["allocated_bytes"], 4 * MIB)
            self.control(b"S")
        self.refused("--limit-mib", "2", "--restore", "gpu.save")
        with self.running("--restore", "gpu.save"), self.connect() as sock:
            self.assertEqual(self.control()["limit_bytes"], 4 * MIB)
            self.assertEqual(self.call(sock, 2, 3, NEW, words(4 * MIB)), ptr)
            self.call(sock, 2, 4, FREE, ptr)
            # The quota now permits this allocation. A retry must still fail.
            self.call(sock, 3, 2, NEW, words(128), OOM)
            self.call(sock, 3, 3, NEW, words(128))
            self.assertEqual(self.control()["allocated_bytes"], 128)
            self.call(sock, 3, 4, CLOSE)
            self.assertEqual(self.control()["allocated_bytes"], 0)

    def test_page_quota_across_sessions(self):
        # Each session needs a separate 2 MiB page, even for one byte.
        with self.running("--limit-mib", "2"), self.connect() as sock:
            for sid in (1, 2):
                self.call(sock, sid, 1, OPEN)
            self.call(sock, 1, 2, NEW, words(1))
            self.call(sock, 2, 2, NEW, words(1), OOM)
            stats = self.control()
            self.assertEqual(stats["allocated_bytes"], 1)
            self.assertEqual(stats["mapped_bytes"], 2 * MIB)
            self.assertEqual(self.call(sock, 2, 3, MEMORY), words(0, 2 * MIB))
            self.call(sock, 1, 3, CLOSE)
            self.assertEqual(self.call(sock, 2, 4, MEMORY), words(2 * MIB, 2 * MIB))
            self.call(sock, 2, 5, NEW, words(1))

    def test_concurrent_reconnects(self):
        # All 32 sessions reconnect before the previous sockets disappear.
        with self.running(), ExitStack() as stack:
            peers = [stack.enter_context(self.connect()) for _ in range(64)]
            for i, sock in enumerate(peers):
                sock.sendall(frame(1 + i % 32, 1, OPEN))
            for sock in peers:
                self.reply(sock, 1)
            self.call(peers[0], 33, 1, OPEN, expected=OOM)
            for sock in peers:
                sock.sendall(frame(1, 2, NEW, words(64)))
            pointers = {self.reply(sock, 2) for sock in peers}
            self.assertEqual(len(pointers), 1)
            for sock in peers:
                sock.sendall(HEADER.pack(MAGIC, UPLOAD, 1, 3, 32 * MIB, 0))
            self.control(b"S")
            stats = self.control()
            self.assertEqual(stats["sessions"], 32)
            self.assertEqual(stats["allocated_bytes"], 64)

    def test_slow_reader_and_restore(self):
        with self.running(), self.connect() as sock, self.connect() as slow:
            self.call(sock, 1, 1, OPEN)
            ptr = self.call(sock, 1, 2, NEW, words(MIB))
            payload = os.urandom(MIB)
            self.call(sock, 1, 3, UPLOAD, ptr + payload)
            request = ptr + words(len(payload))
            slow.sendall(frame(1, 4, DOWNLOAD, request))
            prefix = exactly(slow, REPLY.size)
            self.assertEqual(REPLY.unpack(prefix), (MAGIC, 0, 4, len(payload), 0))
            self.control(b"S")
            self.assertEqual(self.call(sock, 1, 4, DOWNLOAD, request), payload)
            self.call(sock, 1, 5, CLOSE)
            self.assertEqual(exactly(slow, len(payload)), payload)
        with self.running("--restore", "gpu.save"), self.connect() as sock:
            self.assertEqual(self.call(sock, 1, 4, DOWNLOAD, request), payload)
            self.assertEqual(self.call(sock, 1, 5, DOWNLOAD, request), payload)

    def test_launch_and_graphics(self):
        with self.running(), self.connect() as sock:
            self.call(sock, 42, 1, OPEN)
            module = self.call(sock, 42, 2, LOAD, PTX)
            fn = self.call(sock, 42, 3, FUNCTION, module + struct.pack("<I", 4) + b"noop")
            self.assertEqual(len(fn), 12)
            launch = fn[:8] + struct.pack("<7IQ", 1, 1, 1, 1, 1, 1, 0, 0)
            self.assertEqual(self.call(sock, 42, 4, GL, gl(2, 8, 8)), bytes(4))  # Start
            self.assertEqual(self.call(sock, 42, 5, GL, gl(5, 0x500)), struct.pack("<I", 0x500))
            self.call(sock, 42, 6, LAUNCH, launch)
            self.call(sock, 42, 6, LAUNCH, launch)
            self.assertEqual(self.control()["launches"], 1)
            self.control(b"S")
        with self.running("--restore", "gpu.save"), self.connect() as sock:
            self.call(sock, 42, 6, LAUNCH, launch)
            self.assertEqual(self.control()["launches"], 1)
            self.assertEqual(self.call(sock, 42, 7, GL, gl(4)), struct.pack("<II", 0, 0x500))
            self.call(sock, 42, 8, LAUNCH, launch)
            self.assertEqual(self.control()["launches"], 2)

    def test_bad_points(self):
        with self.running(), self.connect() as sock:
            self.call(sock, 21, 1, OPEN)
            self.control(b"S")
        point = self.point.read_bytes()
        self.assertEqual(hashlib.sha256(point[:-32]).digest(), point[-32:])

        def signed(data):
            return data + hashlib.sha256(data).digest()

        raw = point[:-32]
        # Wrong version, session count, slot, ID and opening sequence with
        # valid outer checksums. Also reject trailing bytes and truncation.
        cases = [point[:-1], bytes(1) + point[1:], signed(raw + b"?"), signed(raw[:-1])]
        for offset, value in [(0, 0), (24, 33), (32, 32), (40, 0), (48, 0)]:
            cases.append(signed(raw[:offset] + words(value) + raw[offset + 8:]))
        for bad in cases:
            self.point.write_bytes(bad)
            self.refused("--restore", "gpu.save")
            self.assertFalse((self.vm / "gpu.sock").exists())
            self.assertFalse((self.vm / "gpu.ctrl").exists())


if __name__ == "__main__":
    BINARY = Path(sys.argv.pop(1)).resolve(strict=True)
    unittest.main()
