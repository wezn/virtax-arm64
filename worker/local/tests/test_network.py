"""Exercise the embedded network setup without a privileged namespace."""

import subprocess
import unittest

import test_virgl as local


class PrivateNetwork(local.Temporary):
    def setUp(self):
        super().setUp()
        # Keep all network writes and the gateway in this temporary directory.
        self.setup = (local.LOCAL / "network.sh").read_text()
        self.setup = self.setup.replace("/usr/sbin/ip", "./ip")
        self.setup = self.setup.replace("/proc/sys/net/ipv4", "./ipv4")
        self.setup = self.setup.replace("/usr/bin/setpriv", "./gateway")
        for number in range(2, 18):
            (self.home / f"ipv4/conf/vxt{number}").mkdir(parents=True)
        local.script(self.home / "gateway", "#!/bin/sh\ntouch started\n")
        local.script(
            self.home / "ip",
            """#!/bin/sh
echo "$@" >> calls
if [ "$*" = "-batch -" ]; then
    cat > batch
    if [ -e fail ]; then exit 2; fi
fi
""",
        )

    def configure(self, index):
        return subprocess.run(
            [
                "/bin/bash",
                "-ec",
                self.setup,
                "virtax-net",
                "1234",
                str(index),
                str(self.home),
                "game",
                "private",
            ],
            cwd=self.home,
            check=False,
            stdin=subprocess.DEVNULL,
            timeout=5,
        )

    def test_one_batch_configures_every_tap_before_starting_the_gateway(self):
        self.configure(254).check_returncode()
        self.assertEqual(
            (self.home / "calls").read_text().splitlines(),
            ["link set lo up", "-batch -"],
        )
        lines = (self.home / "batch").read_text().splitlines()
        self.assertEqual(len(lines), 16 * 4)
        for number in range(2, 18):
            tap = f"vxt{number}"
            start = (number - 2) * 4
            self.assertEqual(
                lines[start : start + 4],
                [
                    f"tuntap add dev {tap} mode tap user 1234 multi_queue vnet_hdr",
                    f"link set {tap} address 02:77:01:00:fe:{number:02x} up",
                    f"addr add 10.77.254.1/32 dev {tap}",
                    f"route add 10.77.254.{number}/32 dev {tap} src 10.77.254.1",
                ],
            )
            self.assertEqual(
                (self.home / "ipv4/conf" / tap / "rp_filter").read_text(), "1\n"
            )
        self.assertTrue((self.home / "started").exists())

    def test_a_failed_batch_does_not_start_the_gateway(self):
        (self.home / "fail").touch()
        self.assertEqual(self.configure(0).returncode, 2)
        self.assertTrue((self.home / "batch").is_file())
        self.assertFalse((self.home / "started").exists())


if __name__ == "__main__":
    unittest.main()
