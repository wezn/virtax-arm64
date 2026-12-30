"""Check the per-machine CUDA limit from the CLI to the backend, without a VM or a GPU."""

import asyncio
import json
import shutil
import unittest
from unittest import mock

import test_virgl as local

GPUD = """#!/bin/sh
echo "$@" > gpud.args
echo READY
exec sleep 30
"""


class Backend(local.Temporary):
    """Launch through the real gateway and keeper. Only the programs are fake."""

    def setUp(self):
        super().setUp()
        self.vm = self.home / "machines/vm"
        for directory in ("bin", "assets", "networks/lab", "machines/vm"):
            (self.home / directory).mkdir(parents=True)
        shutil.copy(local.LOCAL.parent / "gpu/keeper.py", self.home / "bin")
        local.script(self.home / "bin/virtax-gpud", GPUD)
        local.script(self.home / "bin/virtax-vmm", local.VMM)
        (self.vm / "config.json").write_text('{"network": "lab"}')

    def launch(self, **access):
        config = {"name": "lab", "index": 0, "gpu": False, **access}
        (self.home / "networks/lab/config.json").write_text(json.dumps(config))

        async def run():
            gateway = local.load("gateway.py").Gateway(self.home, "lab")
            await gateway.launch("vm")
            await gateway.children["vm"]

        asyncio.run(run())
        args = self.vm / "gpud.args"
        return args.read_text().split() if args.exists() else None

    def test_every_backend_gets_the_limit_of_its_network(self):
        # The first record is from before the field existed.
        for access, expected in (({}, "8192"), ({"vgpu_memory_mib": 8192}, "8192"),
                                 ({"vgpu_memory_mib": 2}, "2"), ({"vgpu_memory_mib": 4096}, "4096")):
            with self.subTest(access):
                args = self.launch(vgpu=True, **access)
                self.assertEqual(args.count("--limit-mib"), 1)
                self.assertEqual(args[args.index("--limit-mib") + 1], expected)
                self.assertNotIn("--restore", args)

    def test_a_restore_is_bounded_too(self):
        for name in ("pending.bin", "gpu.required"):
            (self.vm / name).touch()
        args = self.launch(vgpu=True, vgpu_memory_mib=4096)
        self.assertEqual(args[2:], ["--limit-mib", "4096", "--restore", "gpu.restore"])

    def test_only_display_networks_defer_the_cuda_context(self):
        local.script(self.home / "bin/virtax-virgl", "")
        (self.home / "bin/libvirglrenderer.so.1").touch()
        for display in (True, False):
            args = self.launch(vgpu=True, virgl=True, display=display, vgpu_memory_mib=256)
            self.assertEqual(args.count("--defer-context"), int(display))
            self.assertEqual(args[args.index("--limit-mib") + 1], "256")
        self.assertNotIn("--defer-context", self.launch(vgpu=True))

    def test_a_damaged_setting_never_starts_a_backend(self):
        for value in (0, -2, 1, 3, 8194, True, 4096.0, "4096", "2 --pool 0", [2]):
            with self.subTest(value), self.assertRaisesRegex(ValueError, "invalid CUDA memory limit"):
                self.launch(vgpu=True, vgpu_memory_mib=value)
        with self.assertRaisesRegex(ValueError, "requires vGPU"):
            self.launch(vgpu_memory_mib=4096)
        self.assertFalse((self.vm / "gpud.args").exists())
        self.assertIsNone(self.launch())


class Command(unittest.TestCase):
    def create(self, *options):
        cli = local.load("vx-local")
        with (
            mock.patch.object(cli, "api", return_value={"name": "lab"}) as api,
            mock.patch.object(cli, "run") as native,
            mock.patch("builtins.print"),
        ):
            cli.main(["network", "create", "--name", "lab", *options])
        native.assert_not_called()
        (path, body), _ = api.call_args
        self.assertEqual(path, "networks")
        return body

    def test_the_limit_is_sent_only_when_chosen(self):
        for options in ([], ["--virgl"], ["--gpu", "--internet"]):
            self.assertNotIn("vgpu_memory_mib", self.create("--vgpu", *options))
        for mib in (2, 4096, 8192):
            for option in (["--vgpu-memory-mib", str(mib)], [f"--vgpu-memory-mib={mib}"]):
                body = self.create("--vgpu", "--virgl", *option)
                self.assertEqual(body["vgpu_memory_mib"], mib)
                self.assertTrue(body["vgpu"] and body["virgl"])

    def test_invalid_combinations_stop_before_the_worker(self):
        for options, reason in (
            (["--vgpu-memory-mib", "4096"], "requires --vgpu"),
            (["--vgpu-memory-mib=4096"], "requires --vgpu"),
            (["--gpu", "--vgpu-memory-mib=4096"], "requires --vgpu"),
            *((["--vgpu", f"--vgpu-memory-mib={n}"], "steps of 2") for n in (-2, 0, 1, 4095, 8194)),
            (["--vgpu", "--vgpu-memory-mib=4G"], "invalid int"),
        ):
            with self.subTest(options), mock.patch("sys.stderr") as stderr:
                with self.assertRaises(SystemExit):
                    self.create(*options)
                self.assertIn(reason, str(stderr.write.call_args_list))


if __name__ == "__main__":
    unittest.main()
