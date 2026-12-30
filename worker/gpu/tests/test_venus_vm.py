"""Check lab isolation without starting a worker or using a GPU."""

import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import venus_vm as vx


class PrivateProfile(unittest.TestCase):
    def test_only_temporary_wrapper_and_base_image_are_written(self):
        with tempfile.TemporaryDirectory(prefix="venus test ") as temp:
            root = Path(temp)
            profile, home = root / "profile", root / "lab"
            binary = profile / "bin/virtax-vmm"
            binary.parent.mkdir(parents=True)
            binary.write_bytes(b"installed VMM")
            image = profile / "images/ubuntu"
            image.mkdir(parents=True)
            (image / "config.json").write_text(json.dumps({"reference": vx.IMAGE}))
            (image / "base.ext4").write_bytes(b"clean base")
            (image / "unrelated").write_bytes(b"other data")
            (profile / "token").write_text("installed worker")
            server = root / "renderer/server"
            server.mkdir(parents=True)
            (server / "virgl_render_server").touch()
            (server / "libvirglrenderer.so.1").touch()
            vmm = root / "test vmm"
            vmm.write_text(
                '#!/bin/sh\nprintf "%s\\n" "$VIRTAX_VENUS_SERVER" "$VK_DRIVER_FILES" "$@"\n'
            )
            vmm.chmod(0o700)
            home.mkdir()
            vx.Worker(profile, home)
            with patch.object(vx, "HOST_DRIVER", root / "driver.json"):
                vx.HOST_DRIVER.touch()
                vx.private_profile(profile, home, vmm, root)
            wrapper = home / "bin/virtax-vmm"
            self.assertFalse(wrapper.is_symlink())
            self.assertEqual(
                subprocess.check_output(
                    [wrapper, "arg with spaces"], text=True
                ).splitlines(),
                [
                    str(server / "virgl_render_server"),
                    str(root / "driver.json"),
                    "arg with spaces",
                ],
            )
            self.assertEqual(binary.read_bytes(), b"installed VMM")
            self.assertFalse((home / "token").exists())
            copy = home / "images/ubuntu"
            self.assertEqual(
                {p.name for p in copy.iterdir()}, {"config.json", "base.ext4"}
            )
            (copy / "base.ext4").write_bytes(b"changed")
            self.assertEqual((image / "base.ext4").read_bytes(), b"clean base")

    def test_explicit_outbound_access_and_cleanup(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            slirp = root / "slirp"
            slirp.mkdir()
            for name in ("slirp4netns", "libslirp.so.0"):
                (slirp / name).touch()
            with (
                patch.object(vx.os, "geteuid", return_value=1000),
                patch.object(
                    vx.os, "uname", return_value=SimpleNamespace(machine="aarch64")
                ),
                patch.object(
                    Path, "read_text", return_value="MemAvailable: 16000000 kB"
                ),
                patch("builtins.print"),
                patch.object(vx, "runtime"),
                patch.object(vx, "private_profile"),
                patch.object(vx, "Worker") as worker,
            ):
                worker.return_value.script.return_value = "0x1af4 0x1050"
                worker.return_value.cleanup.return_value = []
                for egress in (None, slirp):
                    with self.subTest(egress=egress):
                        worker.reset_mock()
                        with vx.guest(root, internet_via=egress) as instance:
                            home = worker.call_args.args[1]
                            self.assertEqual(
                                (home / "slirp").exists(), egress is not None
                            )
                            network = instance.api.call_args_list[0].args[1]
                            self.assertIs(network["internet"], egress is not None)
                        instance.cleanup.assert_called_once()
                        self.assertFalse(home.exists())
                        self.assertTrue((slirp / "slirp4netns").is_file())
                with (
                    self.assertRaisesRegex(vx.Failure, "missing"),
                    vx.guest(root, internet_via=root / "missing"),
                ):
                    self.fail("booted without the requested egress helper")


if __name__ == "__main__":
    unittest.main()
