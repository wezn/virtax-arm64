"""Check the VirGL opt-in from the CLI to the guest image, without a VM or a GPU."""

import asyncio
import importlib.util
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from importlib.machinery import SourceFileLoader
from pathlib import Path
from unittest import mock

LOCAL = Path(__file__).resolve().parents[1]
KEEPER = """
class PagePool:
    pages = {}
class Backend:
    def __init__(self, pool): pass
    async def start(self, home, directory, limit_mib, *, defer_context): return str(directory / 'gpu.sock')
    async def close(self): pass
"""
VMM = """#!/bin/sh
env > "$(dirname "$2")/env.new"
mv "$(dirname "$2")/env.new" "$(dirname "$2")/env"
"""


def load(name):
    loader = SourceFileLoader(name.replace("-", "_").removesuffix(".py"), str(LOCAL / name))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    module = importlib.util.module_from_spec(spec)
    with mock.patch("sys.dont_write_bytecode", True):
        loader.exec_module(module)
    return module


def script(path, text):
    path.write_text(text)
    path.chmod(0o700)


class Temporary(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)


class Keeper(Temporary):
    def setUp(self):
        super().setUp()
        self.vm = self.home / "machines/vm"
        for directory in ("bin", "assets", "networks/lab", "machines/vm"):
            (self.home / directory).mkdir(parents=True)
        (self.home / "bin/keeper.py").write_text(KEEPER)
        script(self.home / "bin/virtax-vmm", VMM)
        (self.vm / "config.json").write_text('{"network": "lab"}')

    def install(self):
        script(self.home / "bin/virtax-virgl", "")
        (self.home / "bin/libvirglrenderer.so.1").touch()

    def launch(self, **access):
        """Launch once and return the environment the VMM received."""
        config = {"name": "lab", "index": 0, "gpu": False, **access}
        (self.home / "networks/lab/config.json").write_text(json.dumps(config))

        async def run():
            gateway = load("gateway.py").Gateway(self.home, "lab")
            self.assertEqual(gateway.info()["virgl"], bool(access.get("virgl")))
            await gateway.launch("vm")
            await gateway.children["vm"]

        asyncio.run(run())
        return dict(line.split("=", 1) for line in (self.vm / "env").read_text().splitlines())

    def test_only_a_virgl_network_passes_the_helper_to_the_vmm(self):
        self.install()
        # The first record is from before either field existed.
        for access in ({}, {"vgpu": False, "virgl": False}, {"vgpu": True}, {"vgpu": True, "virgl": False}):
            with self.subTest(access):
                env = self.launch(**access)
                self.assertFalse([name for name in env if "VIRGL" in name])
                self.assertEqual("VIRTAX_GPU_SOCKET" in env, access.get("vgpu", False))
        env = self.launch(vgpu=True, virgl=True)
        self.assertEqual(env["VIRTAX_VIRGL_BIN"], str(self.home / "bin/virtax-virgl"))
        self.assertEqual(env["VIRTAX_VIRGL_DIR"], str(self.vm))
        self.assertIn("VIRTAX_GPU_SOCKET", env)

    def test_a_monitor_is_opt_in_and_does_not_survive_a_different_setting(self):
        self.install()
        display = self.vm / "virgl.display"
        with self.assertRaisesRegex(ValueError, "monitor requires VirGL"):
            self.launch(vgpu=True, display=True)
        self.launch(vgpu=True, virgl=True, display=True)
        self.assertEqual(display.read_bytes(), b"")
        self.assertEqual(display.stat().st_mode & 0o777, 0o600)
        self.launch(vgpu=True, virgl=True)
        self.assertFalse(display.exists())

    def test_a_virgl_machine_does_not_start_without_every_part(self):
        with self.assertRaisesRegex(ValueError, "requires vGPU"):
            self.launch(virgl=True)
        with self.assertRaisesRegex(ValueError, "not installed"):
            self.launch(vgpu=True, virgl=True)
        self.install()
        (self.home / "bin/virtax-virgl").chmod(0o600)
        with self.assertRaisesRegex(ValueError, "not installed"):
            self.launch(vgpu=True, virgl=True)
        self.assertFalse((self.vm / "env").exists())

    def test_files_of_a_killed_vmm_are_cleared_but_a_pending_restore_is_kept(self):
        self.install()
        names = ("virgl.ctrl", "virgl.save", "virgl.restore", "virgl.required")
        for name in names:
            (self.vm / name).touch()
        self.launch(vgpu=True, virgl=True)
        self.assertEqual([(self.vm / name).exists() for name in names], [False, False, True, True])


class Command(unittest.TestCase):
    def create(self, *options):
        cli = load("vx-local")
        with mock.patch.object(cli, "api", return_value={"name": "lab"}) as api, mock.patch("builtins.print"):
            cli.main(["network", "create", "--name", "lab", *options])
        (path, body), _ = api.call_args
        self.assertEqual(path, "networks")
        return body

    def test_virgl_is_a_separate_explicit_choice(self):
        self.assertFalse(self.create("--internet")["virgl"])
        self.assertFalse(self.create("--vgpu")["virgl"])
        body = self.create("--vgpu", "--virgl")
        self.assertTrue(body["vgpu"] and body["virgl"])
        self.assertFalse(body["display"])
        self.assertTrue(self.create("--vgpu", "--virgl", "--display")["display"])
        with mock.patch("sys.stderr"), self.assertRaises(SystemExit):
            self.create("--vgpu", "--display")
        self.assertFalse(body["gpu"] or body["internet"])
        for options in (["--virgl"], ["--gpu", "--virgl"]):
            with mock.patch("sys.stderr") as stderr, self.assertRaises(SystemExit):
                self.create(*options)
            self.assertIn("--virgl requires --vgpu", str(stderr.write.call_args_list))


class Install(Temporary):
    def test_invalid_options_stop_before_any_change(self):
        for options, reason in (
            (["--virgl"], "--virgl requires --gpu"),
            (["--virgl", "--prebuilt"], "--virgl requires --gpu"),
            (["--gpu", "--virgl", "--other"], "Usage"),
        ):
            result = subprocess.run(
                [LOCAL / "install", *options],
                env={**os.environ, "HOME": str(self.home)},
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 2, options)
            self.assertIn(reason, result.stderr)
        self.assertFalse(list(self.home.iterdir()))


@unittest.skipUnless(Path("/bin/busybox").is_file(), "needs busybox")
class Guest(Temporary):
    def start(self, **env):
        """Run the guest's /start with its root and its programs replaced."""
        text = (LOCAL / "start").read_text()
        for old, new in (
            ("exec </dev/console >/dev/console 2>&1\n", ""),
            ("/bin/busybox", f"{self.home}/busybox"),
            ("/kernel/", f"{self.home}/kernel/"),
            ("/init/virtax-init", f"{self.home}/init"),
            ("/init/virtax-gpu-owner", f"{self.home}/owner"),
        ):
            self.assertIn(old, text)
            text = text.replace(old, new)
        log = self.home / "log"
        log.write_text("")
        script(self.home / "busybox", f'#!/bin/sh\n[ "$1" = mount ] || echo "$@" >> {log}\n')
        script(self.home / "init", f'#!/bin/sh\necho "init $VIRTAX_VIRGL" >> {log}\n')
        result = subprocess.run(
            ["/bin/busybox", "sh", "-c", text], env=env, stdin=subprocess.DEVNULL, capture_output=True
        )
        lines = log.read_text().replace(f"insmod {self.home}/kernel/", "").splitlines()
        return result.returncode, [line.strip() for line in lines]

    def test_only_an_enabled_machine_starts_the_gpu_monitor(self):
        script(self.home / "owner", f'#!/bin/sh\necho "$@" >> {self.home}/log\n')
        self.assertEqual(self.start(), (0, ["init"]))
        self.assertEqual(self.start(VIRTAX_GPU_OWNER="1"), (0, ["--background", "init"]))

    def test_only_an_enabled_machine_loads_the_driver_in_order(self):
        kernel = self.home / "kernel"
        kernel.mkdir()
        (kernel / "vsock.ko").touch()
        self.assertEqual(self.start(), (0, ["vsock.ko", "init"]))
        self.assertEqual(self.start(VIRTAX_VIRGL="1"), (1, ["vsock.ko"]))
        (kernel / "virgl").write_text("virtio_dma_buf\nvirtio-gpu\n")
        self.assertEqual(self.start(), (0, ["vsock.ko", "init"]))
        drivers = ["vsock.ko", "virtio_dma_buf.ko", "virtio-gpu.ko", "init"]
        self.assertEqual(self.start(VIRTAX_VIRGL="1"), (0, drivers))

    @unittest.skipIf(
        shutil.which("cpio") is None
        or subprocess.run(["/usr/sbin/modinfo", "-n", "virtio_gpu"], capture_output=True).returncode,
        "needs cpio and the running kernel's modules",
    )
    def test_the_image_has_the_matching_driver_only_on_request(self):
        for name in ("virtax-init", "libvirtax_init.so"):
            shutil.copy(os.path.realpath("/bin/busybox"), self.home / name)

        def contents(*options):
            image = self.home / "initramfs.cpio"
            subprocess.run(
                [LOCAL / "prepare-guest", self.home, image, *options], check=True, capture_output=True
            )
            root = self.home / ("root" + "".join(options))
            root.mkdir()
            subprocess.run(["cpio", "-idm", "--quiet"], cwd=root, input=image.read_bytes(), check=True)
            return root / "kernel", {p.name for p in (root / "kernel").iterdir()}

        _, plain = contents()
        kernel, full = contents("--virgl")
        listed = (kernel / "virgl").read_text().split()
        self.assertEqual(full - plain, {"virgl", *(f"{name}.ko" for name in listed)})
        self.assertFalse(plain - full)
        release = os.uname().release.encode()
        for name in listed:
            module = (kernel / f"{name}.ko").read_bytes()
            self.assertEqual(module[:4], b"\x7fELF")
            self.assertIn(b"vermagic=" + release, module)
        if listed:
            self.assertEqual(listed[-1].replace("-", "_"), "virtio_gpu")


if __name__ == "__main__":
    unittest.main()
