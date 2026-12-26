"""Exercise vx-gpu guest install against a directory standing in for a guest.

The substitute vx runs the real guest scripts in the local shell and maps
their absolute path arguments into that directory. No worker or VM is needed.
"""

import contextlib
import hashlib
import http.server
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

GPU = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(GPU))
import guest_install  # noqa: E402

CLI = GPU.parent / "local/vx-local"
VX = """#!{python}
import json, os, pathlib, subprocess, sys
home = pathlib.Path({home!r})
guest = home / "guest"
fault = (home / "fault").read_text() if (home / "fault").exists() else ""
args = sys.argv[1:]
with (home / "calls").open("a") as calls:
    print(json.dumps(args), file=calls)
assert os.environ["VIRTAX_LOCAL_SOCKET"] == str(home / "control.sock")
inside = lambda path: str(guest) + path if path.startswith(("/opt", "/lib/ld")) else path
if args[:3] == ["machine", "fs", "write"]:
    machine, path, _, source, _, mode = args[3:]
    assert _ == "--mode" and path.startswith("/opt/.virtax-gpu-")
    if fault == "write" and path.endswith("libtest.so.1"):
        sys.exit(1)
    target = pathlib.Path(inside(path))
    data = pathlib.Path(source).read_bytes()
    target.write_bytes(b"corrupt" if fault == "corrupt" and "/lib/" in path else data)
    target.chmod(int(mode, 8))
    print("Wrote \\x1b[31mguest-controlled text")
else:
    assert args[:3] == ["machine", "exec", "--no-terminal"] and args[3] == "--timeout"
    assert args[6] == "--"
    if fault == "offline":
        sys.exit(125)
    path = f"{{home}}/commands:{{os.environ['PATH']}}"
    command = [inside(word) for word in args[7:]]
    sys.exit(subprocess.run(command, env={{**os.environ, "PATH": path}}).returncode)
"""


class Install(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.home = Path(temporary.name).resolve()
        self.opt = self.home / "guest/opt"
        self.root = self.opt / "virtax-gpu"
        self.machine = {"name": "trusted", "phase": "running", "vgpu": True}
        self.script("bin/vx", VX.format(python=sys.executable, home=str(self.home)))
        self.script("commands/uname", "#!/bin/sh\necho aarch64\n")
        self.script("commands/id", "#!/bin/sh\necho 0\n")
        self.script("guest/lib/ld-linux-aarch64.so.1", "")
        # The bundle may be anywhere, as when a test worker borrows an installed one.
        self.script("elsewhere/lib/libtest.so.1", "library")
        self.script("elsewhere/lib/libcublasLt.so.13", "Lt")
        self.script("elsewhere/bin/virtax-gpu-info", '#!/bin/sh\n[ "$1" = --load-only ]\n')
        self.script("elsewhere/bin/virtax-gpu-run", "#!/bin/sh\n")
        self.script("elsewhere/bin/virtax-gpu-test", "#!/bin/sh\necho tested\nexit 7\n")
        self.bundle = self.home / "elsewhere"
        (self.bundle / "lib/libtest.so").symlink_to("libtest.so.1")
        (self.bundle / "lib/libcublasLt.so").symlink_to("libcublasLt.so.13")
        (self.home / "bin/vgpu").symlink_to(self.bundle)
        self.sign()

    def script(self, name, text):
        path = self.home / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        path.chmod(0o755)

    def sign(self):
        with (self.bundle / "SHA256SUMS").open("w") as sums:
            for path in sorted(self.bundle.glob("*/*")):
                if not path.is_symlink():
                    digest = hashlib.sha256(path.read_bytes()).hexdigest()
                    print(f"{digest}  {path.relative_to(self.bundle)}", file=sums)

    def install(self, *options, name="trusted"):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            guest_install.main(
                ["install", name, *options], self.home, lambda path: {"machines": [self.machine]}
            )
        return out.getvalue()

    def refused(self, message, **options):
        with self.assertRaises(SystemExit) as raised:
            self.install(**options)
        self.assertIn(message, str(raised.exception))

    def calls(self):
        path = self.home / "calls"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def fault(self, name):
        (self.home / "fault").write_text(name)

    def assertOnly(self, *names):
        found = sorted(p.name for p in self.opt.iterdir()) if self.opt.exists() else []
        self.assertEqual(found, sorted(names))

    def test_install_and_replace(self):
        for content in ("library", "newer library"):
            self.script("elsewhere/lib/libtest.so.1", content)
            self.sign()
            shown = self.install()
            self.assertNotIn("guest-controlled", shown)
            self.assertIn("/opt/virtax-gpu/bin/virtax-gpu-run", shown)
            self.assertOnly("virtax-gpu")
            self.assertEqual((self.root / "lib/libtest.so").read_text(), content)
            self.assertEqual((self.root / "lib/libcublasLt.so").read_text(), "Lt")
            self.assertEqual(os.readlink(self.root / "lib/libcublasLt.so"), "libcublasLt.so.13")
            self.assertEqual(os.readlink(self.root / "lib/libtest.so"), "libtest.so.1")
            self.assertEqual((self.root / "lib/libtest.so.1").stat().st_mode & 0o777, 0o644)
            self.assertEqual((self.root / "bin/virtax-gpu-run").stat().st_mode & 0o777, 0o755)
            self.assertEqual(self.root.stat().st_mode & 0o777, 0o755)

    def test_test_returns_the_guest_status(self):
        with self.assertRaises(SystemExit) as raised:
            self.install("--test")
        self.assertEqual(raised.exception.code, 7)
        self.assertEqual(self.calls()[-1][-1], "/opt/virtax-gpu/bin/virtax-gpu-test")

    def test_only_a_running_vgpu_machine_is_touched(self):
        self.refused("no machine", name="other")
        self.refused("Invalid", name="../trusted")
        self.refused("Invalid", name="a" * 33)
        for value in (False, None, "yes"):
            self.machine["vgpu"] = value
            self.refused("not on a --vgpu network")
        self.machine["vgpu"] = True
        for phase in ("paused", "stopped", "unavailable"):
            self.machine["phase"] = phase
            self.refused(phase)
        self.assertEqual(self.calls(), [])

    def test_the_host_bundle_is_checked_first(self):
        library = self.bundle / "lib/libtest.so.1"
        library.write_text("altered")
        self.refused("does not match SHA256SUMS")
        library.write_text("library")
        alias = self.bundle / "lib/libtest.so"
        alias.unlink()
        alias.symlink_to("/etc/passwd")
        self.refused("does not name a file beside it")
        alias.unlink()
        library.unlink()
        self.refused("files are missing")
        self.assertEqual(self.calls(), [])

    def test_unsuitable_guests(self):
        (self.home / "guest/lib/ld-linux-aarch64.so.1").unlink()
        self.refused("needs glibc")
        self.script("guest/lib/ld-linux-aarch64.so.1", "")
        self.script("commands/uname", "#!/bin/sh\necho x86_64\n")
        self.refused("not ARM64")
        self.script("commands/uname", "#!/bin/sh\necho aarch64\n")
        self.script("commands/id", "#!/bin/sh\necho 1000\n")
        self.refused("as root")
        self.fault("offline")
        self.refused("could not run a command")
        self.assertOnly()

    def test_an_unrelated_directory_is_kept(self):
        self.root.mkdir(parents=True)
        (self.root / "mine").write_text("data")
        self.refused("not a GPU bundle")
        self.assertEqual((self.root / "mine").read_text(), "data")
        shutil.rmtree(self.root)
        self.root.symlink_to(self.home)
        self.refused("not a GPU bundle")
        self.assertOnly("virtax-gpu")

    def test_a_failed_update_keeps_the_previous_bundle(self):
        self.install()
        for fault, message in (("write", "Could not copy"), ("corrupt", "do not match")):
            self.fault(fault)
            self.refused(message)
        self.fault("")
        self.script("elsewhere/bin/virtax-gpu-info", "#!/bin/sh\nexit 1\n")
        self.sign()
        self.refused("did not load")
        self.assertOnly("virtax-gpu")
        self.assertEqual((self.root / "lib/libtest.so.1").read_text(), "library")

    def test_cleanup_restores_a_bundle_moved_aside(self):
        self.install()
        guest = guest_install.Guest(self.home, "trusted")
        self.root.rename(self.opt / ".virtax-gpu-x.old")
        self.assertEqual(guest.script(guest_install.CLEAN, "/opt/virtax-gpu", "/opt/.virtax-gpu-x"), 0)
        self.assertOnly("virtax-gpu")

    @unittest.skipUnless(CLI.is_file(), "needs worker/local/vx-local")
    def test_command_line(self):
        """Rename the CLI as worker/local/install does and give it a worker's API."""
        body = json.dumps({"machines": [self.machine]}).encode()
        seen = []

        class Worker(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                seen.append((self.path, self.headers["Authorization"]))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = http.server.HTTPServer(("127.0.0.1", 0), Worker)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        (self.home / "url").write_text(f"http://127.0.0.1:{server.server_port}")
        (self.home / "token").write_text("secret\n")
        text = CLI.read_text().replace("vx-local", "vx-gpu").replace("virtax-local", "virtax-gpu")
        self.script("bin/vx-gpu", text)

        def run(*args):
            command = [sys.executable, self.home / "bin/vx-gpu", *args]
            return subprocess.run(command, capture_output=True, text=True, timeout=60)

        self.assertIn("guest install MACHINE", run("--help").stdout)
        missing = run("guest", "install", "trusted")
        self.assertNotEqual(missing.returncode, 0)
        self.assertIn("--gpu", missing.stderr)
        self.assertEqual(self.calls(), [])
        (self.home / "bin/guest_install.py").symlink_to(GPU / "guest_install.py")
        done = run("guest", "install", "trusted")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(seen, [("/api/v1/inventory", "Bearer secret")])
        self.assertOnly("virtax-gpu")


if __name__ == "__main__":
    unittest.main()
