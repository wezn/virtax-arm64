"""Check the built guest bundle without loading it. Needs readelf and nm."""

import os
import re
import subprocess
import sys
import unittest
from pathlib import Path

GPU = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(GPU))
from guest_install import read_bundle  # noqa: E402

BUNDLE = Path(os.environ.get("VIRTAX_GPU_BUNDLE", GPU / ".build/vgpu"))
OURS = {"libcuda.so.1", "libcudart.so.13", "libcublas.so.13", "libcublasLt.so.13", "libEGL.so.1", "libGLESv2.so.2",
        "libvirtax_torch.so.1"}
GLIBC = {"libc.so.6", "libm.so.6", "ld-linux-aarch64.so.1"}


def output(*command):
    return subprocess.run(command, check=True, capture_output=True, text=True).stdout


def dynamic(path):
    found = {}
    for tag, value in re.findall(r"\((\w+)\)\s+[^\[\n]*\[([^\]]*)\]", output("readelf", "-dW", path)):
        found.setdefault(tag, []).append(value)
    return found


@unittest.skipUnless(BUNDLE.is_dir(), "run make bundle first")
class Bundle(unittest.TestCase):
    def elves(self):
        for path in sorted(BUNDLE.glob("*/*")):
            if not path.is_symlink() and path.read_bytes().startswith(b"\x7fELF"):
                yield path

    def test_contents(self):
        files, links = read_bundle(BUNDLE)
        self.assertEqual({f[4:] for f in files if f.startswith("lib/")}, OURS)
        self.assertEqual(
            dict(links), {"lib/" + name.split(".so.")[0] + ".so": name for name in OURS}
        )
        for path in (BUNDLE / "bin").iterdir():
            self.assertTrue(os.access(path, os.X_OK), path)

    def test_only_glibc_is_needed(self):
        for path in self.elves():
            with self.subTest(path.name):
                self.assertIn("AArch64", output("readelf", "-hW", path))
                info = dynamic(path)
                self.assertLessEqual(set(info.get("NEEDED", [])), OURS | GLIBC)
                versions = re.findall(r"GLIBC_(\d+)\.(\d+)", output("readelf", "-VW", path))
                # The installer names this version when the libraries do not load.
                self.assertLessEqual(max(((int(a), int(b)) for a, b in versions), default=(0, 0)), (2, 38))
                if path.parent.name == "lib":
                    self.assertEqual(info["SONAME"], [path.name])
                    self.assertEqual(info["RPATH"], ["$ORIGIN"])
                    self.assertNotIn("RUNPATH", info)
                else:
                    self.assertEqual(info["RUNPATH"], ["$ORIGIN/../lib"])

    def test_exports(self):
        """Neither the static C++ library nor test transports leak out."""
        prefixes = {
            "libcuda.so.1": ("cu", "vxGpuCall"),
            "libcudart.so.13": ("cuda", "__cuda", "libcudart.so.13"),
            "libcublas.so.13": ("cublas", "libcublas.so.13"),
            "libcublasLt.so.13": ("cublasLt", "libcublasLt.so.13"),
            "libEGL.so.1": ("egl",),
            "libGLESv2.so.2": ("gl", "vxGlControl", "vxGlCurrent"),
        }
        for name, allowed in prefixes.items():
            lines = output("nm", "-D", "--defined-only", BUNDLE / "lib" / name).splitlines()
            symbols = [line.split()[-1] for line in lines]
            self.assertGreater(len(symbols), 20, name)
            self.assertFalse([s for s in symbols if not s.startswith(allowed)], name)
            if name in ("libcudart.so.13", "libcublas.so.13", "libcublasLt.so.13"):
                functions = [s for s in symbols if s != name]
                self.assertTrue(all(s.endswith("@@" + name) for s in functions), name)
        # A preload must override this one ATen function and nothing else.
        gate = output("nm", "-D", "--defined-only", BUNDLE / "lib/libvirtax_torch.so.1")
        self.assertEqual([line.split()[-1] for line in gate.splitlines()],
                         ["_ZNK2at7Context16userEnabledCuDNNEv"])
        driver = output("nm", "-D", "--defined-only", BUNDLE / "lib/libcuda.so.1")
        self.assertIn(" vxGpuCall\n", driver)


if __name__ == "__main__":
    unittest.main()
