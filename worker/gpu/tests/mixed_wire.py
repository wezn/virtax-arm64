"""Check mixed-precision products over the raw protocol. See mixed.md.

Usage: python3 tests/mixed_wire.py /path/to/virtax-gpud
"""

import asyncio
import json
import math
import os
import shutil
import socket
import struct
import sys
import tempfile
import threading
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from keeper import Backend, PagePool  # noqa: E402
from server import DOWNLOAD, INVALID, MIB, NEW, OPEN, REPLY, UPLOAD, exactly, frame, words  # noqa: E402

GEMM, GEMM_EX, GEMM_STRIDED_EX, UNASSIGNED = 29, 37, 38, 0xffff
F32, F64, F16, BF16 = 0, 1, 2, 14
STRICT = 16
UNSUPPORTED = 801
PAGE = 2 * MIB
SESSION = 77


class Machine:
    """One private backend and one session, in the way a VM's keeper runs them."""

    def __init__(self, test, restore=None):
        temporary = tempfile.TemporaryDirectory(prefix="vgpu-", dir="/tmp")
        test.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        (self.directory / "bin").mkdir()
        (self.directory / "bin/virtax-gpud").symlink_to(BINARY)
        self.sequence = 0
        if restore:
            shutil.copy(restore.directory / "gpu.save", self.directory / "gpu.restore")
            for name in ("pending.bin", "gpu.required"):
                (self.directory / name).touch()
            self.sequence = restore.saved
        self.backend = Backend(test.pool)
        test.addCleanup(lambda: test.wait(self.backend.close()))
        test.wait(self.backend.start(self.directory, self.directory))
        self.sock = self.connect("gpu.sock")
        test.addCleanup(self.sock.close)
        if not restore:
            self.call(OPEN)

    def connect(self, name):
        sock = socket.socket(socket.AF_UNIX)
        sock.settimeout(60)
        sock.connect(str(self.directory / name))
        return sock

    def send(self, sequence, op, payload):
        self.sock.sendall(frame(SESSION, sequence, op, payload))
        _, status, _, size, _ = REPLY.unpack(exactly(self.sock, REPLY.size))
        return status, exactly(self.sock, size)

    def status(self, op, payload=b""):
        self.sequence += 1
        return self.send(self.sequence, op, payload)[0]

    def call(self, op, payload=b""):
        self.sequence += 1
        status, data = self.send(self.sequence, op, payload)
        if status:
            raise AssertionError(f"operation {op} failed with {status}")
        return data

    def new(self, size):
        return struct.unpack("<Q", self.call(NEW, words(size)))[0]

    def write(self, address, form, *values):
        self.call(UPLOAD, words(address) + struct.pack(f"<{len(values)}{form}", *values))

    def read(self, address, form, count):
        size = struct.calcsize(f"<{form}")
        return struct.unpack(f"<{count}{form}", self.call(DOWNLOAD, words(address, size * count)))

    def save(self):
        self.control(b"S")
        self.saved = self.sequence

    def control(self, command):
        with self.connect("gpu.ctrl") as sock, sock.makefile("rb") as stream:
            sock.sendall(command)
            reply = json.loads(stream.read())
        if not reply["ok"]:
            raise AssertionError(reply)
        return reply


def product(a, b, c, m=2, n=2, k=2, alpha=1.0, beta=0.0, ta=0, tb=0, lda=2, ldb=2, ldc=2, stream=0,
            batch=None, types=(F16, F16), mode=0, tail=b""):
    data = struct.pack("<5if", ta, tb, m, n, k, alpha)
    data += struct.pack("<QiQif", a, lda, b, ldb, beta) + struct.pack("<QiQ", c, ldc, stream)
    if batch:
        data += struct.pack("<3qi", *batch)
    return data + struct.pack("<3I", *types, mode) + tail


class Mixed(unittest.TestCase):
    def setUp(self):
        self.loop = asyncio.new_event_loop()
        thread = threading.Thread(target=self.loop.run_forever)
        thread.start()

        def stop():
            self.loop.call_soon_threadsafe(self.loop.stop)
            thread.join()
            self.loop.close()

        self.addCleanup(stop)
        self.pool = PagePool()

    def wait(self, coroutine):
        return asyncio.run_coroutine_threadsafe(coroutine, self.loop).result(120)

    def inputs(self, vm):
        a, b = vm.new(8), vm.new(8)
        vm.write(a, "e", 1, 2, 3, 4)
        vm.write(b, "e", 5, 6, 7, 8)
        return a, b

    def test_validation(self):
        vm = Machine(self)
        a, b = self.inputs(vm)
        c = vm.new(16)
        before = (9, 9, 9, 9, 9, 9, 9, 9)
        vm.write(c, "e", *before)
        good = product(a, b, c)
        strided = {"batch": (0, 0, 4, 2)}
        for size in range(0, len(good), 4):  # truncated anywhere
            self.assertEqual(vm.status(GEMM_EX, good[:size]), INVALID, size)
        for expected, op, request in [
            (INVALID, GEMM_EX, good + b"\0"),
            (INVALID, GEMM_EX, product(a, b, c, **strided)),
            (INVALID, GEMM_STRIDED_EX, good),
            (INVALID, GEMM, good),
            (INVALID, UNASSIGNED, good),
            *((INVALID, GEMM_EX, product(a, b, c, **bad)) for bad in (
                {"m": -1}, {"n": -1}, {"k": -1}, {"ta": 3}, {"tb": 3}, {"lda": 1}, {"ldb": 1},
                {"ldc": 1}, {"ldc": 2**31 - 1}, {"n": 5}, {"m": 9, "lda": 9, "ldc": 9},
                {"types": (F16, F32), "n": 3})),
            (INVALID, GEMM_EX, product(a + 1, b, c)),
            (INVALID, GEMM_EX, product(a, b + 1, c)),
            (INVALID, GEMM_EX, product(a, b, c + 1)),
            (INVALID, GEMM_EX, product(a, b, c + 2, types=(F16, F32), m=1)),
            (INVALID, GEMM_EX, product(a + 2, b, c)),
            (INVALID, GEMM_EX, product(a, b, c + 10)),
            (INVALID, GEMM_EX, product(0, b, c)),
            (INVALID, GEMM_EX, product(a, b, 0)),
            (INVALID, GEMM_EX, product(a, b, 0x1000)),
            (400, GEMM_EX, product(a, b, c, stream=12345)),
            *((UNSUPPORTED, GEMM_EX, product(a, b, c, types=types)) for types in (
                (F16, BF16), (BF16, F16), (F32, F32), (F64, F64), (F16, F64), (3, F32), (99, 99))),
            *((UNSUPPORTED, GEMM_EX, product(a, b, c, mode=mode))
              for mode in (1, 2, 3, 4, 8, STRICT | 2, 32, 1 << 31)),
            (INVALID, GEMM_STRIDED_EX, product(a, b, c, batch=(0, 0, 0, 2))),
            (INVALID, GEMM_STRIDED_EX, product(a, b, c, batch=(0, 0, 4, 3))),
            (INVALID, GEMM_STRIDED_EX, product(a, b, c, batch=(1, 0, 4, 2))),
            (INVALID, GEMM_STRIDED_EX, product(a, b, c, batch=(0, 0, 4, -1))),
            (INVALID, GEMM_STRIDED_EX, product(a, b, c, batch=(0, 0, 2**62, 5))),
            (INVALID, GEMM_STRIDED_EX, product(a, b, c, batch=(0, 2**63 - 1, 4, 2))),
            (UNSUPPORTED, GEMM_STRIDED_EX, product(a, b, c, batch=(0, 0, -4, 2))),
        ]:
            with self.subTest(op=op, request=request.hex()):
                self.assertEqual(vm.status(op, request), expected)
        self.assertEqual(vm.read(c, "e", 8), before)

        # The same session still works, with the types' exact layouts.
        vm.call(GEMM_EX, good)
        self.assertEqual(vm.read(c, "e", 8), (23, 34, 31, 46, 9, 9, 9, 9))
        vm.call(GEMM_STRIDED_EX, product(a, b, c, beta=1, **strided))
        self.assertEqual(vm.read(c, "e", 8), (46, 68, 62, 92, 32, 43, 40, 55))
        vm.call(GEMM_EX, product(a, b, c, types=(F16, F32), mode=STRICT))
        self.assertEqual(vm.read(c, "f", 4), (23, 34, 31, 46))

    def test_unreferenced_inputs(self):
        vm = Machine(self)
        c = vm.new(8)
        for bad in (0, 0x1000, 2**64 - 2):
            for empty in ({"alpha": 0.0}, {"k": 0}):
                vm.write(c, "e", 1, 2, 3, 4)
                vm.call(GEMM_EX, product(bad, bad, c, beta=2, **empty))
                self.assertEqual(vm.read(c, "e", 4), (2, 4, 6, 8))
        vm.write(c, "e", *[math.nan] * 4)
        vm.call(GEMM_EX, product(0, 0, c, alpha=0))
        self.assertEqual(vm.read(c, "e", 4), (0, 0, 0, 0))
        for size in ({"m": 0}, {"n": 0}):
            vm.call(GEMM_EX, product(0, 0, 0, **size))

    def test_math_mode_does_not_leak(self):
        # A sum of 32 whose partial sums overflow FP16 needs the strict mode.
        # Alternate modes and FP32 products on the session's one handle.
        vm = Machine(self)
        k = 8192
        a, b, c = vm.new(2 * k), vm.new(2 * k), vm.new(4)
        vm.write(a, "e", *[4] * k)
        vm.write(b, "e", 16, *[8] * (k // 2 - 1), *[-8] * (k // 2))
        shape = {"m": 1, "n": 1, "k": k, "ta": 1, "lda": k, "ldb": k, "ldc": 1}
        results = []
        for mode in (0, STRICT, 0, STRICT):
            vm.call(GEMM_EX, product(a, b, c, mode=mode, **shape))
            results.append(struct.pack("<e", *vm.read(c, "e", 1)))
        self.assertEqual(struct.unpack("<e", results[1]), (32,))
        self.assertEqual(results[:2], results[2:])
        vm.write(a, "f", 3)
        vm.call(GEMM, product(a, a, c, m=1, n=1, k=1)[:-12])
        self.assertEqual(vm.read(c, "f", 1), (9,))

    def test_sharing(self):
        vm = Machine(self)
        a, b = self.inputs(vm)
        c = vm.new(8 * PAGE)
        elements = PAGE // 2
        for page in range(8):
            vm.write(c + page * PAGE, "e", *[page + 1] * 4)
        column = {"m": 2, "n": 1, "ldb": 2}
        # Requests and the pages of C that they touch.
        cases = [
            (GEMM_EX, product(a, b, c, ldc=2 * elements), {0, 2}),
            (GEMM_STRIDED_EX, product(a, b, c + 2 * PAGE, ldc=elements,
                                      batch=(0, 0, 3 * elements, 2)), {2, 3, 5, 6}),
            (GEMM_STRIDED_EX, product(a, b, c + PAGE - 2, ldc=2, batch=(0, 0, 6 * elements, 2),
                                      **column), {0, 1, 6, 7}),
            (GEMM_STRIDED_EX, product(a, b, c + PAGE, ldc=2, batch=(0, 0, elements // 2, 5),
                                      **column), {1, 2, 3}),
        ]
        vm.save()
        self.assertGreater(vm.control(b"I")["shared_bytes"], 8 * PAGE)
        for op, request, touched in cases:
            with self.subTest(touched=touched):
                branch = Machine(self, restore=vm)
                before = branch.control(b"I")
                self.assertGreater(before["imported_bytes"], 8 * PAGE)
                self.assertEqual(before["cow_bytes"], 0)
                self.assertEqual(branch.status(op, request[:-4]), INVALID)
                self.assertEqual(branch.control(b"I")["cow_bytes"], 0)
                branch.call(op, request)
                after = branch.control(b"I")
                self.assertEqual(after["cow_bytes"], len(touched) * PAGE)
                self.assertEqual(before["shared_bytes"] - after["shared_bytes"],
                                 len(touched) * PAGE)
                # A lost reply is not a second product.
                self.assertEqual(branch.send(branch.sequence, op, request), (0, b""))
                for page in range(8):
                    self.assertEqual(vm.read(c + page * PAGE, "e", 4), (page + 1,) * 4)
        # The replay record of a new operation survives a restore.
        request = product(a, b, c, beta=1)
        vm.call(GEMM_EX, request)
        result = vm.read(c, "e", 4)
        vm.call(GEMM_EX, request)
        vm.save()
        branch = Machine(self, restore=vm)
        self.assertEqual(branch.send(branch.sequence, GEMM_EX, request), (0, b""))
        self.assertEqual(branch.read(c, "e", 4),
                         tuple(x + y for x, y in zip(result, (23, 34, 31, 46))))


if __name__ == "__main__":
    BINARY = Path(sys.argv.pop(1)).resolve(strict=True)
    if not os.access(BINARY, os.X_OK):
        raise SystemExit(__doc__)
    unittest.main()
