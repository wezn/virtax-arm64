"""Run host/memory.cpp on the real device, in several processes and with the real page pool.

It needs g++, the CUDA headers and a GPU, and uses less than 1 GiB of GPU memory. Run it with
python3 worker/gpu/tests/memory_test.py
"""

import asyncio
import hashlib
import os
import random
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from keeper import PagePool  # noqa: E402

CUDA = Path(os.environ.get("CUDA_HOME", "/usr/local/cuda"))
MIB = 1 << 20
PAGE = 2 * MIB
ARENA = 32 << 30
BASE = 0x300000000000
INVALID_VALUE, OUT_OF_MEMORY, UNKNOWN = 1, 2, 999
CALLS = (
    "cuMemCreate", "cuMemMap", "cuMemUnmap", "cuMemSetAccess", "cuMemcpyDtoD_v2",
    "cuMemImportFromShareableHandle", "cuMemExportToShareableHandle",
)


def setUpModule():
    global build, driver
    build = tempfile.TemporaryDirectory(prefix="vx-memory-")
    unittest.addModuleCleanup(build.cleanup)
    driver = Path(build.name) / "driver"
    subprocess.run(
        ["g++", "-std=c++20", "-O2", "-g", "-Wall", "-Wextra", "-Werror", f"-I{CUDA}/include",
         HERE / "memory_driver.cpp", HERE.parent / "host/memory.cpp", "-o", driver,
         *(f"-Wl,--wrap={name}" for name in CALLS), "-lcuda", "-lcrypto"],
        check=True,
    )
    probe = subprocess.run([driver], stdin=subprocess.DEVNULL, capture_output=True, text=True)
    if probe.stdout.startswith("no GPU"):
        raise unittest.SkipTest(probe.stdout.strip())


class Failed(Exception):
    @property
    def cuda(self):
        kind, _, code = str(self).partition(" ")
        return int(code) if kind == "cuda" else None


class Stats:
    def __init__(self, text):
        self.allocated, self.mapped, self.shared, self.cow, self.imported = map(int, text.split())


class Backend:
    """A driver process. Each method is one of its commands."""

    def __init__(self, channel=None):
        args, files = [driver], ()
        if channel:
            args, files = [driver, str(channel.fileno())], (channel.fileno(),)
        self.process = subprocess.Popen(
            args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1,
            pass_fds=files,
        )
        hello = self.process.stdout.readline()
        assert hello == "ready\n", f"the backend did not start: {hello}"

    def send(self, *words):
        self.process.stdin.write(" ".join(map(str, words)) + "\n")

    def receive(self):
        kind, _, rest = self.process.stdout.readline().rstrip("\n").partition(" ")
        if kind != "ok":
            raise Failed(f"{kind} {rest}")
        return rest

    def __getattr__(self, name):
        def call(*words):
            self.send(name, *words)
            answer = self.receive()
            return int(answer) if answer.lstrip("-").isdigit() else answer
        return call

    def stats(self):
        self.send("stats")
        return Stats(self.receive())

    def stop(self):
        self.process.stdin.close()
        code = self.process.wait(30)
        self.process.stdout.close()
        return code


class Memory(unittest.TestCase):
    def setUp(self):
        self.pool = PagePool()
        self.loop = asyncio.new_event_loop()
        thread = threading.Thread(target=self.loop.run_forever)
        thread.start()
        self.addCleanup(self.loop.close)
        self.addCleanup(thread.join)
        self.addCleanup(self.loop.call_soon_threadsafe, self.loop.stop)
        self.files = tempfile.TemporaryDirectory(prefix="vx-memory-")
        self.addCleanup(self.files.cleanup)
        self.point = f"{self.files.name}/point"

    def in_loop(self, function, *args):
        async def call():
            return function(*args)
        return asyncio.run_coroutine_threadsafe(call(), self.loop).result(30)

    def backend(self, pooled=True, slot=0, limit=ARENA):
        ours = theirs = None
        if pooled:
            ours, theirs = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
            self.in_loop(self.pool.attach, ours)
        b = Backend(theirs)
        if theirs:
            theirs.close()
        b.channel = ours

        def cleanup():
            if b.process.returncode is None:
                b.process.kill()
                b.process.wait()
            b.process.stdin.close()
            b.process.stdout.close()
        self.addCleanup(cleanup)
        if slot is not None:
            b.open(slot, limit)
        return b

    def held(self):
        """How many backends hold each page. Waits for exits the pool has yet to notice."""
        return self.in_loop(lambda: sorted(count for _, count in self.pool.pages.values()))

    def wait_empty(self):
        async def wait():
            while self.pool.pages:
                await asyncio.sleep(0.01)
        asyncio.run_coroutine_threadsafe(asyncio.wait_for(wait(), 10), self.loop).result()

    def assertCuda(self, code, call, *args):
        with self.assertRaises(Failed) as caught:
            call(*args)
        self.assertEqual(caught.exception.cuda, code, caught.exception)

    def assertInvalid(self, call, *args):
        with self.assertRaisesRegex(Failed, "^invalid"):
            call(*args)

    # Allocation

    def test_small_allocations_share_pages(self):
        b = self.backend(pooled=False)
        small = [b.alloc(100) for _ in range(1000)]
        self.assertEqual(len(set(small)), 1000)
        self.assertTrue(all(p % 512 == 0 for p in small))
        s = b.stats()
        self.assertEqual((s.allocated, s.mapped), (100_000, PAGE))
        self.assertEqual(b.same(small[0], 512 * 1000), 0)
        for i, p in enumerate(small):
            b.fill(p, 100, i % 251)
        self.assertTrue(all(b.same(p, 100) == i % 251 for i, p in enumerate(small)))
        # Holes are used again and merge back to a whole page.
        for p in small[::2]:
            b.free(p)
        again = [b.alloc(300) for _ in range(500)]
        self.assertEqual(set(again), set(small[::2]))
        for p in again + small[1::2]:
            b.free(p)
        s = b.stats()
        self.assertEqual((s.allocated, s.mapped), (0, 0))

    def test_ranges(self):
        b = self.backend(pooled=False)
        p = b.alloc(1000)
        large = b.alloc(5 * MIB + 1)
        self.assertEqual(large, BASE)
        self.assertEqual(b.stats().mapped, 4 * PAGE)
        for ptr, size, inside in (
            (p, 1000, 1), (p + 999, 1, 1), (p, 1001, 0), (p + 1000, 1, 0), (p - 1, 1, 0),
            (p, 2**64 - 1, 0), (large, 5 * MIB + 1, 1), (large, 5 * MIB + 2, 0), (0, 1, 0),
            (large + 5 * MIB, 1, 1), (2**64 - 1, 1, 0),
        ):
            self.assertEqual(b.contains(ptr, size), inside, (ptr, size))
        self.assertInvalid(b.writable, p, 1001)
        self.assertCuda(INVALID_VALUE, b.alloc, 0)
        self.assertCuda(INVALID_VALUE, b.free, p + 512)
        b.free(0)
        b.free(p)
        self.assertCuda(INVALID_VALUE, b.free, p)

    def test_limit_and_reuse(self):
        b = self.backend(pooled=False, limit=32 * MIB)
        blocks = [b.alloc(8 * MIB) for _ in range(4)]
        self.assertCuda(OUT_OF_MEMORY, b.alloc, 1)
        b.free(blocks[1])
        self.assertCuda(OUT_OF_MEMORY, b.alloc, 8 * MIB + 1)
        for _ in range(200):
            p = b.alloc(8 * MIB)
            self.assertEqual(p, blocks[1])
            b.free(p)
        self.assertCuda(OUT_OF_MEMORY, b.alloc, 2**64 - 1)
        s = b.stats()
        self.assertEqual((s.allocated, s.mapped), (24 * MIB, 24 * MIB))

    def test_slots(self):
        b = self.backend(slot=None)
        for slot in range(32):
            b.open(slot, ARENA)
            self.assertEqual(b.alloc(1) // ARENA, BASE // ARENA + slot)
        for slot in range(32):
            b.close(slot)
        self.assertInvalid(b.open, 32, MIB)
        b.open(3, ARENA)
        p = b.alloc(PAGE)
        self.assertEqual(p, BASE + 3 * ARENA)
        b.fill(p, PAGE, 3)
        b.open(31, ARENA)
        q = b.alloc(PAGE)
        self.assertEqual(q, BASE + 31 * ARENA)
        b.fill(q, PAGE, 31)
        b.save(self.point)
        self.assertEqual(b.stats().shared, PAGE)
        b.use(3)
        self.assertEqual(b.stats().shared, 0)
        self.assertInvalid(b.restore, self.point)
        b.close(3)
        b.open(3, ARENA)
        self.assertEqual(b.alloc(PAGE), p)
        self.assertEqual(b.same(p, PAGE), 0)
        b.use(31)
        self.assertEqual(b.same(q, PAGE), 31)

    # Checkpoints

    def graph(self, b):
        """Integers in a small and a large allocation, and a list of pointers to them."""
        small, large, pointers = b.alloc(64), b.alloc(10 * MIB), b.alloc(64)
        far = large + 9 * MIB
        b.fill(large, 10 * MIB, 7)
        b.put(small, 100)
        b.put(far, 200)
        b.put(pointers, small)
        b.put(pointers + 8, far)
        return small, large, far, pointers

    def test_cold_restore_after_every_process_exits(self):
        for pooled in (False, True):
            with self.subTest(pooled=pooled):
                a = self.backend(pooled)
                small, large, far, pointers = self.graph(a)
                before = a.stats()
                a.save(self.point)
                self.assertEqual(a.stop(), 0)
                self.wait_empty()
                b = self.backend(pooled)
                b.restore(self.point)
                s = b.stats()
                self.assertEqual((s.allocated, s.mapped), (before.allocated, before.mapped))
                self.assertEqual((s.imported, s.shared), (0, s.mapped if pooled else 0))
                self.assertEqual((b.get(pointers), b.get(pointers + 8)), (small, far))
                self.assertEqual(b.same(large, 9 * MIB), 7)
                # Pointers in buffers work in kernels, and allocation continues where it was.
                b.touch(pointers, 2)
                self.assertEqual((b.get(small), b.get(far)), (101, 201))
                other = b.alloc(64)
                self.assertNotIn(other, (small, pointers))
                self.assertEqual(b.stats().mapped, before.mapped)
                for p in (small, large, pointers, other):
                    b.free(p)
                self.assertEqual(b.stats().mapped, 0)
                self.assertEqual(b.stop(), 0)
                self.wait_empty()

    def test_branches_share_and_copy_single_pages(self):
        a = self.backend()
        p = a.alloc(16 * MIB)
        a.fill(p, 16 * MIB, 1)
        self.assertEqual(a.access(p), 3)
        a.save(self.point)
        self.assertEqual(a.access(p), 1)
        branches = [self.backend() for _ in range(3)]
        for b in branches:
            b.restore(self.point)
            s = b.stats()
            self.assertEqual((s.mapped, s.shared, s.imported, s.cow), (16 * MIB,) * 3 + (0,))
            self.assertEqual(b.access(p), 1)
        self.assertEqual(self.held(), [4] * 8)
        # A write across a page boundary copies two pages.
        branches[0].fill(p + PAGE - 1, 2, 9)
        s = branches[0].stats()
        self.assertEqual((s.cow, s.shared, s.imported), (2 * PAGE, 6 * PAGE, 6 * PAGE))
        self.assertEqual([branches[0].access(p + i * PAGE) for i in range(4)], [3, 3, 1, 1])
        self.assertEqual(branches[0].same(p, PAGE - 1), 1)
        self.assertEqual(branches[0].same(p + PAGE - 1, 2), 9)
        self.assertEqual(branches[0].same(p + PAGE + 1, 14 * MIB - 1), 1)
        a.fill(p, 16 * MIB, 2)
        self.assertEqual(self.held(), [2, 2] + [3] * 6)
        for b in branches[1:]:
            self.assertEqual(b.same(p, 16 * MIB), 1)
        # Branches outlive the parent and each other.
        a.stop()
        branches[0].free(p)
        self.assertEqual(branches[0].stats().mapped, 0)
        branches[1].close(0)
        self.assertEqual(branches[2].same(p, 16 * MIB), 1)
        self.assertEqual(self.held(), [1] * 8)
        branches[2].process.kill()
        self.wait_empty()

    def test_pages_come_from_the_pool_and_not_the_file(self):
        a = self.backend()
        p = a.alloc(PAGE)
        a.fill(p, PAGE, 5)
        a.save(self.point)
        data = bytearray(Path(self.point).read_bytes()[:-32])
        self.assertEqual(data[-PAGE:], b"\5" * PAGE)
        data[-PAGE:] = b"\6" * PAGE
        changed = f"{self.files.name}/changed"
        Path(changed).write_bytes(data + hashlib.sha256(data).digest())
        b = self.backend()
        b.restore(changed)
        self.assertEqual(b.same(p, PAGE), 5)
        unpooled = self.backend(pooled=False)
        unpooled.restore(changed)
        self.assertEqual(unpooled.same(p, PAGE), 6)

    def test_kernel_writes_stay_in_their_branch(self):
        a = self.backend()
        small, large, far, pointers = self.graph(a)
        a.save(self.point)
        b, c = self.backend(), self.backend()
        b.restore(self.point)
        c.restore(self.point)
        for _ in range(3):
            b.touch(pointers, 2)
        a.touch(pointers, 1)
        self.assertEqual([(x.get(small), x.get(far)) for x in (a, b, c)],
                         [(101, 200), (103, 203), (100, 200)])
        s = b.stats()
        self.assertEqual((s.shared, s.imported, s.cow), (0, 0, s.mapped))
        b.touch(pointers, 2)
        self.assertEqual(b.stats().cow, s.cow)

    def test_many_points_and_branches(self):
        """Each point keeps its contents whatever its ancestors and descendants do."""
        a = self.backend()
        p = a.alloc(8 * MIB)
        points = []
        for i in range(4):
            a.fill(p + i * PAGE, PAGE, 10 + i)
            points.append(f"{self.point}{i}")
            a.save(points[-1])
        self.assertEqual(a.stats().cow, 3 * PAGE)
        expected = [[10 + k if k <= i else 0 for k in range(4)] for i in range(4)]

        def contents(b):
            return [b.same(p + k * PAGE, PAGE) for k in range(4)]
        a.fill(p, 8 * MIB, 99)
        branches = [self.backend() for _ in points]
        for b, point, want in zip(branches, points, expected):
            b.restore(point)
            self.assertEqual(contents(b), want)
        # Points 0 and 1 have the page written before the first in common.
        self.assertGreater(branches[1].stats().imported, 0)
        # A point of a branch, and going back to earlier ones in the same process.
        b = branches[3]
        b.fill(p, PAGE, 77)
        b.save(self.point)
        for _ in range(3):
            for point, want in zip(points, expected):
                b.restore(point)
                self.assertEqual(contents(b), want)
                b.fill(p, 8 * MIB, 55)
            b.restore(self.point)
            self.assertEqual(contents(b), [77, 11, 12, 13])
        self.assertEqual([contents(x) for x in branches[:3]], expected[:3])
        self.assertEqual(contents(a), [99] * 4)
        for x in (a, *branches):
            self.assertEqual(x.stop(), 0)
        self.wait_empty()

    def test_random_histories(self):
        """Two branches allocate, write, free, save and go back, against a model of the contents."""
        for seed in range(4):
            rng = random.Random(seed)
            branches = [(self.backend(limit=96 * MIB), {}) for _ in range(2)]
            points = []
            for step in range(400):
                b, model = rng.choice(branches)
                action = rng.random()
                if action < 0.45:
                    size = rng.choice((1, 512, 700, 5000, 70_000, MIB, MIB + 1, 3 * MIB, 5 * MIB))
                    try:
                        p = b.alloc(size)
                    except Failed as failure:
                        self.assertEqual(failure.cuda, OUT_OF_MEMORY)
                        continue
                    self.assertFalse(any(p < q + n and q < p + size for q, (n, _) in model.items()))
                    model[p] = (size, rng.randrange(256))
                    b.fill(p, *model[p])
                elif action < 0.7 and model:
                    p = rng.choice(sorted(model))
                    b.free(p)
                    del model[p]
                elif action < 0.9 and model:
                    p = rng.choice(sorted(model))
                    model[p] = (model[p][0], rng.randrange(256))
                    b.fill(p, *model[p])
                elif action < 0.95:
                    points.append((f"{self.files.name}/{seed}-{step}", dict(model)))
                    b.save(points[-1][0])
                elif points:
                    path, saved = rng.choice(points)
                    b.restore(path)
                    model.clear()
                    model.update(saved)
                    self.assertEqual({p: (n, b.same(p, n)) for p, (n, _) in model.items()}, model)
            for b, model in branches:
                self.assertEqual({p: (n, b.same(p, n)) for p, (n, _) in model.items()}, model)
                self.assertEqual(b.stats().allocated, sum(n for n, _ in model.values()))
                for p in model:
                    b.free(p)
                self.assertEqual(b.stats().mapped, 0)
                self.assertEqual(b.stop(), 0)
            self.wait_empty()

    def test_concurrent_cold_restores(self):
        a = self.backend()
        p = a.alloc(128 * MIB)
        a.fill(p, 128 * MIB, 4)
        a.save(self.point)
        a.stop()
        self.wait_empty()
        branches = [self.backend() for _ in range(3)]
        for _ in range(3):
            for b in branches:
                b.send("restore", self.point)
            for b in branches:
                b.receive()
            self.assertEqual(self.held(), [3] * 64)
            self.assertEqual(sum(b.stats().imported for b in branches), 2 * 128 * MIB)
            for i, b in enumerate(branches):
                self.assertEqual(b.same(p, 128 * MIB), 4)
                b.fill(p, 128 * MIB, 5 + i)
            for i, b in enumerate(branches):
                self.assertEqual(b.same(p, 128 * MIB), 5 + i)
            self.assertEqual(self.held(), [])

    def test_bad_points(self):
        a = self.backend()
        small, large, *_ = self.graph(a)
        a.save(self.point)
        good = Path(self.point).read_bytes()[:-32]
        bad = f"{self.files.name}/bad"

        def write(data):
            Path(bad).write_bytes(bytes(data) + hashlib.sha256(data).digest())

        def word(at, value):
            data = bytearray(good)
            struct.pack_into("<Q", data, at, value)
            return data
        # Tag, slot, count, then address and size of large, small and pointers.
        pages = 24 + 3 * 16
        self.assertEqual(struct.unpack_from("<QQQ", good, 8), (0, 3, large))
        self.assertEqual(struct.unpack_from("<Q", good, pages), (6,))
        cases = {
            "tag": word(0, 1), "slot": word(8, 1), "count": word(16, 2**40),
            "fewer": word(16, 2), "outside": word(24, large - PAGE), "unaligned": word(24, large + 512),
            "far": word(24, BASE + ARENA), "wrap": word(24, 2**64 - PAGE), "empty": word(32, 0),
            "huge": word(32, 2**63), "overlap": word(56, large + PAGE), "pages": word(pages, 5),
            "same key": good[:pages + 24] + good[pages + 8:pages + 24] + good[pages + 40:],
            "long page": word(pages + 8 + 6 * 16, 4 * MIB), "short": good[:-1], "nothing": b"",
        }
        b = self.backend()
        for name, data in cases.items():
            with self.subTest(name):
                write(data)
                # An earlier state is gone, but the session still works.
                p = b.alloc(3 * MIB)
                self.assertInvalid(b.restore, bad)
                self.assertEqual(b.stats().mapped, 0)
                self.assertEqual(b.contains(p, 1), 0)
        Path(bad).write_bytes(good + bytes(32))
        self.assertInvalid(b.restore, bad)
        tight = self.backend(slot=None)
        tight.open(0, 8 * MIB)
        self.assertCuda(OUT_OF_MEMORY, tight.restore, self.point)
        self.assertEqual(tight.stats().mapped, 0)
        b.restore(self.point)
        self.assertEqual(b.get(small), 100)

    # Failures

    def test_lost_pool(self):
        a, b, c = (self.backend() for _ in range(3))
        p = a.alloc(4 * PAGE)
        a.fill(p, 4 * PAGE, 1)
        a.save(self.point)
        b.restore(self.point)
        self.in_loop(self.pool.detach, a.channel)
        self.in_loop(self.pool.detach, c.channel)
        # What is shared stays shared, so it still has to be copied.
        a.fill(p, PAGE, 2)
        self.assertEqual(a.stats().cow, PAGE)
        self.assertEqual(b.same(p, 4 * PAGE), 1)
        a.save(self.point + "2")
        self.assertEqual(a.stats().shared, 3 * PAGE)
        c.restore(self.point)
        self.assertEqual((c.stats().shared, c.same(p, 4 * PAGE)), (0, 1))
        a.free(p)
        a.stop()
        d = self.backend()
        d.restore(self.point + "2")
        self.assertEqual((d.same(p, PAGE), d.same(p + PAGE, 3 * PAGE)), (2, 1))
        self.assertEqual(d.stats().imported, 3 * PAGE)

    def test_no_descriptors_left(self):
        a, b = self.backend(), self.backend()
        p = a.alloc(4 * PAGE)
        a.fill(p, 4 * PAGE, 1)
        a.save(self.point)
        # Room for the point itself and nothing sent by the pool.
        used = len(os.listdir(f"/proc/{b.process.pid}/fd"))
        highest = max(map(int, os.listdir(f"/proc/{b.process.pid}/fd")))
        self.assertGreaterEqual(highest + 1, used)
        free = next(i for i in range(highest + 2) if not os.path.exists(f"/proc/{b.process.pid}/fd/{i}"))
        b.files(free + 1)
        try:
            b.restore(self.point)
        except Failed as failure:
            self.assertIsNotNone(failure.cuda, failure)
            self.assertEqual(b.stats().mapped, 0)
        else:
            self.assertEqual(b.same(p, 4 * PAGE), 1)
        b.files(4096)
        b.restore(self.point)
        self.assertEqual(b.same(p, 4 * PAGE), 1)
        self.assertEqual(b.stats().imported, 4 * PAGE)
        self.assertEqual(self.held(), [2] * 4)

    def every_failure(self, name, prepare, act, check):
        """Fails each call in turn until act no longer reaches it."""
        for n in range(1, 200):
            state = prepare()
            state.fail(name, n)
            failed = None
            try:
                act(state)
            except Failed as failure:
                self.assertEqual(failure.cuda, UNKNOWN, failure)
                failed = failure
            reached = not state.failing()
            state.fail(name, 0)
            with self.subTest(call=name, number=n):
                check(state, failed)
            if not reached:
                self.assertGreater(n, 1, f"{name} is never called")
                return
        self.fail("no end of calls")

    def test_failed_driver_calls(self):
        a = self.backend()
        p = a.alloc(3 * PAGE)
        a.fill(p, 3 * PAGE, 1)
        a.save(self.point)
        b = self.backend()

        def restored():
            b.restore(self.point)
            return b

        def copied(b, failed):
            # The old contents are intact and the same call then succeeds.
            self.assertEqual(b.same(p, 3 * PAGE), 1)
            b.writable(p, 3 * PAGE)
            self.assertEqual([b.access(p + i * PAGE) for i in range(3)], [3] * 3)
            b.fill(p, 3 * PAGE, 8)
            self.assertEqual((b.same(p, 3 * PAGE), a.same(p, 3 * PAGE)), (8, 1))
            self.assertEqual((b.stats().shared, b.stats().mapped), (0, 3 * PAGE))
        for name in ("cuMemCreate", "cuMemMap", "cuMemUnmap", "cuMemSetAccess", "cuMemcpyDtoD_v2"):
            self.every_failure(name, restored, lambda b: b.writable(p, 3 * PAGE), copied)

        def empty():
            b.restore(self.point)
            b.free(p)
            return b

        def allocated(b, failed):
            self.assertEqual(b.stats().mapped, 0 if failed else 3 * PAGE)
            q = b.alloc(3 * PAGE)
            self.assertEqual(b.same(q, 3 * PAGE), 0)
        for name in ("cuMemCreate", "cuMemMap", "cuMemSetAccess"):
            self.every_failure(name, empty, lambda b: b.alloc(3 * PAGE), allocated)

        def private():
            b.restore(self.point)
            b.fill(p, 3 * PAGE, 6)
            return b
        other = f"{self.files.name}/other"

        def saved(b, failed):
            if not failed:
                c = self.backend(pooled=False)
                c.restore(other)
                self.assertEqual(c.same(p, 3 * PAGE), 6)
                c.stop()
            b.save(other)
            self.assertEqual([b.access(p + i * PAGE) for i in range(3)], [1] * 3)
            self.assertEqual((b.same(p, 3 * PAGE), b.stats().shared), (6, 3 * PAGE))
        for name in ("cuMemExportToShareableHandle", "cuMemSetAccess"):
            self.every_failure(name, private, lambda b: b.save(other), saved)

        def loaded(b, failed):
            if failed:
                self.assertEqual(b.stats().mapped, 0)
                b.restore(self.point)
            self.assertEqual(b.same(p, 3 * PAGE), 1)
        for name in ("cuMemImportFromShareableHandle", "cuMemMap", "cuMemSetAccess"):
            self.every_failure(name, lambda: b, lambda b: b.restore(self.point), loaded)

        # Addresses that cannot be unmapped are not used again until that works.
        b.restore(self.point)
        b.fail("cuMemUnmap", 2)
        self.assertCuda(UNKNOWN, b.free, p)
        self.assertEqual((b.contains(p, 1), b.stats().mapped), (0, PAGE))
        self.assertEqual(b.alloc(PAGE), p)
        self.assertEqual(b.alloc(2 * PAGE), p + 2 * PAGE)
        b.restore(self.point)
        self.assertEqual((b.same(p, 3 * PAGE), b.stats().mapped), (1, 3 * PAGE))
        for x in (a, b):
            self.assertEqual(x.stop(), 0)
        self.wait_empty()


if __name__ == "__main__":
    unittest.main()
