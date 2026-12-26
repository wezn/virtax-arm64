"""Exercise opcode 41 directly, including checkpoint isolation and replay."""

import struct
import sys
import unittest
from pathlib import Path

import mixed_wire as wire

LT = 41


def product(a, b, c, bias, source, dtype=wire.F16, **kwargs):
    # Same GEMM prefix, followed by one type, optional bias and the C input.
    return wire.product(a, b, c, **kwargs)[:-12] + struct.pack("<IQQ", dtype, bias, source)


class Lt(unittest.TestCase):
    setUp = wire.Mixed.setUp
    wait = wire.Mixed.wait

    def test_product(self):
        vm = wire.Machine(self)
        a, b = wire.Mixed.inputs(self, vm)
        bias = vm.new(4)
        vm.write(bias, "e", 2, -1)
        c = vm.new(8)
        vm.write(c, "e", 1, 2, 3, 4)
        vm.save()
        branch = wire.Machine(self, restore=vm)
        request = product(a, b, c, bias, c, beta=1)
        for bad in (
            request[:-1], request + b"x", product(a, b, c, c, c), product(a, b, a, bias, c),
            product(a, b, c, bias + 2, c),
            product(a, b, c, bias + 1, c), product(a, b, c, bias, c + 2),
            product(a + 2, b, c, bias, c, alpha=0), product(a, b + 2, c, bias, c),
            product(a, b, c + 2, bias, c), product(a, b, c, bias, c, ldc=2**31 - 1),
            product(a, b, c, bias, c, ta=3), product(a, b, c, bias, c, k=0),
        ):
            self.assertEqual(branch.status(LT, bad), wire.INVALID)
        self.assertEqual(branch.status(LT, product(a, b, c, bias, c, wire.F64)), wire.UNSUPPORTED)
        self.assertEqual(branch.control(b"I")["cow_bytes"], 0)
        branch.call(LT, request)
        self.assertEqual(branch.send(branch.sequence, LT, request), (0, b""))
        self.assertEqual(branch.control(b"I")["cow_bytes"], wire.PAGE)
        self.assertEqual(branch.read(c, "e", 4), (26, 35, 36, 49))
        self.assertEqual(vm.read(c, "e", 4), (1, 2, 3, 4))


if __name__ == "__main__":
    wire.BINARY = Path(sys.argv.pop(1)).resolve(strict=True)
    unittest.main()
