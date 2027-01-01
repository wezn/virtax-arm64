"""Check lab isolation without starting a worker or using a GPU."""

import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import venus_vm as vx


class PrivateProfile(unittest.TestCase):
    def test_both_clients_must_draw_and_finish_each_timeline(self):
        worker = Mock()
        worker.machine.side_effect = vx.Failure("cannot snapshot")
        worker.record.return_value = {"phase": "running"}
        worker.api.return_value = {"points": []}
        driver = (
            "apiVersion = 1.4.312\ndriverName = venus\nVirtio-GPU Venus (NVIDIA GB10)\n"
        )
        draw = "Matching pixels: 4096, clipped: 403, negative control: 0\n"
        peer = "Verified peer 128 MiB mapped across 2 buffers, timeline 0 -> 1 -> 2\n"
        main = "Verified 1152 MiB mapped across 18 buffers, timeline 0 -> 1 -> 2\n"
        pair = draw + draw + peer + main
        worker.script.side_effect = [driver + pair * 2, ""]
        self.assertIn("Presented 30 Vulkan frames", vx.check(worker, 2048))
        for missing in (draw, peer, main):
            worker.script.side_effect = [
                driver + pair + pair.replace(missing, "", 1),
                "",
            ]
            with self.assertRaises(vx.Failure):
                vx.check(worker, 2048)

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
                '#!/bin/sh\nprintf "%s\\n" "$VIRTAX_VENUS_SERVER" "$VK_DRIVER_FILES" '
                '"$VIRTAX_VENUS_HOSTMEM_MIB" "$@"\n'
            )
            vmm.chmod(0o700)
            home.mkdir()
            vx.Worker(profile, home)
            with patch.object(vx, "HOST_DRIVER", root / "driver.json"):
                vx.HOST_DRIVER.touch()
                for bad in (128, 1536, "2048", "2048\nexit 1", 4096.0):
                    with self.assertRaisesRegex(vx.Failure, "memory window"):
                        vx.private_profile(profile, home, vmm, root, bad)
                vx.private_profile(profile, home, vmm, root, 4096)
            wrapper = home / "bin/virtax-vmm"
            self.assertFalse(wrapper.is_symlink())
            self.assertEqual(
                subprocess.check_output(
                    [wrapper, "arg with spaces"], text=True
                ).splitlines(),
                [
                    str(server / "virgl_render_server"),
                    str(root / "driver.json"),
                    "4096",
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

    def test_linux_bar_must_match_the_requested_window(self):
        for mib in vx.HOSTMEM_MIB:
            start = 16 << 30
            end = start + (mib << 20) - 1
            vx.check_window(f"{start:#x} {end:#x} 0x14220c", mib)
            for resource in ("", "invalid", f"{start:#x} {end:#x} 0x200"):
                with self.assertRaisesRegex(vx.Failure, "BAR2"):
                    vx.check_window(resource, mib)
            for moved, last in [
                (0, end - start),
                (start + 4096, end + 4096),
                (start, end - 1),
            ]:
                with self.assertRaisesRegex(vx.Failure, "BAR2"):
                    vx.check_window(f"{moved:#x} {last:#x} 0x14220c", mib)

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
                worker.return_value.script.return_value = (
                    "0x1af4 0x1050\n0x100000000 0x13fffffff 0x14220c"
                )
                worker.return_value.cleanup.return_value = []
                for egress, options in (
                    (None, {}),
                    (None, {"scratch": root}),
                    (slirp, {}),
                ):
                    with self.subTest(egress=egress, options=options):
                        worker.reset_mock()
                        with vx.guest(root, internet_via=egress, **options) as instance:
                            home = worker.call_args.args[1]
                            self.assertEqual(
                                home.parent.parent, options.get("scratch", Path("/tmp"))
                            )
                            self.assertEqual(home.parent.stat().st_mode & 0o777, 0o700)
                            self.assertEqual(
                                vx.runtime.call_args.args[0].parent, home.parent
                            )
                            self.assertEqual(
                                (home / "slirp").exists(), egress is not None
                            )
                            network = instance.api.call_args_list[0].args[1]
                            self.assertIs(network["internet"], egress is not None)
                        instance.cleanup.assert_called_once()
                        self.assertFalse(home.exists())
                        self.assertFalse(home.parent.exists())
                        self.assertTrue((slirp / "slirp4netns").is_file())
                with (
                    self.assertRaises(FileNotFoundError),
                    vx.guest(root, scratch=root / "missing"),
                ):
                    self.fail("fell back to unbounded scratch storage")
                with (
                    self.assertRaisesRegex(vx.Failure, "missing"),
                    vx.guest(root, internet_via=root / "missing"),
                ):
                    self.fail("booted without the requested egress helper")


if __name__ == "__main__":
    unittest.main()
