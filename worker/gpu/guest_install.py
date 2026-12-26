"""Copy the GPU guest bundle into a running machine for vx-gpu guest install.

The host decides everything here. Guest scripts report only an exit status.
Their output is discarded and never becomes a host path or command.
"""

import argparse
import hashlib
import os
import re
import secrets
import subprocess

ROOT = "/opt/virtax-gpu"
LOADER = "/lib/ld-linux-aarch64.so.1"
FILE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+-]*")
MACHINE = re.compile(r"[a-z]([a-z0-9-]{0,30}[a-z0-9])?")

# All paths reach these scripts as arguments. ROOT is replaced only if a
# previous bundle is there.
PREPARE = """exec >/dev/null 2>&1
root=$1 stage=$2 loader=$3
[ "$(uname -m)" = aarch64 ] || exit 41
[ "$(id -u)" = 0 ] || exit 42
[ -e "$loader" ] || exit 43
command -v sha256sum && command -v realpath && command -v mktemp || exit 44
if [ -e "$root" ] || [ -L "$root" ]; then
    [ -d "$root" ] && [ ! -L "$root" ] && [ -f "$root/SHA256SUMS" ] &&
        [ -f "$root/bin/virtax-gpu-run" ] || exit 45
fi
mkdir -p "$(dirname "$stage")" && mkdir -m 755 "$stage" "$stage/lib" "$stage/bin" || exit 46
"""
ACTIVATE = """exec >/dev/null 2>&1
root=$1 stage=$2
shift 2
cd "$stage" && sha256sum -c SHA256SUMS || exit 47
while [ $# -gt 0 ]; do
    ln -s "$2" "$1" || exit 46
    shift 2
done
bin/virtax-gpu-info --load-only || exit 48
if [ -e "$root" ]; then mv -T "$root" "$stage.old" || exit 46; fi
mv -T "$stage" "$root" || exit 46
rm -rf "$stage.old"
exit 0
"""
# Put back the previous bundle if it was moved aside but not replaced.
CLEAN = """exec >/dev/null 2>&1
if [ -d "$2.old" ] && [ ! -e "$1" ]; then mv -T "$2.old" "$1" || exit 46; fi
rm -rf "$2" "$2.old"
"""
REASONS = {
    41: "the guest is not ARM64",
    42: "the guest command did not run as root",
    43: "the guest needs glibc. Use an image such as ubuntu:24.04, not Alpine",
    44: "the guest needs sha256sum, realpath and mktemp from coreutils",
    45: f"{ROOT} exists in the guest and is not a GPU bundle. Move it away first",
    46: f"the guest could not write {ROOT}. Check its free space and permissions",
    47: "the copied files do not match their digests",
    48: "the libraries did not load. The guest needs glibc 2.38 or later, as in ubuntu:24.04",
    125: "vx could not run a command in the guest",
}


def read_bundle(directory):
    """Return the regular files and library aliases, checked against SHA256SUMS."""
    sums = {}
    try:
        for line in (directory / "SHA256SUMS").read_text().splitlines():
            digest, name = line.split("  ")
            sums[name] = digest
        files, links = [], []
        for area in ("lib", "bin"):
            for entry in sorted(os.scandir(directory / area), key=lambda e: e.name):
                name = f"{area}/{entry.name}"
                if not FILE.fullmatch(entry.name):
                    raise ValueError(f"unexpected name {entry.name!r}")
                if entry.is_symlink():
                    target = os.readlink(entry.path)
                    if f"{area}/{target}" not in sums:
                        raise ValueError(f"{name} does not name a file beside it")
                    links.append((name, target))
                elif entry.is_file():
                    with open(entry.path, "rb") as stream:
                        digest = hashlib.file_digest(stream, "sha256").hexdigest()
                    if sums.get(name) != digest:
                        raise ValueError(f"{name} does not match SHA256SUMS")
                    files.append(name)
                else:
                    raise ValueError(f"{name} is not a file")
        if set(files) != set(sums) or "bin/virtax-gpu-info" not in sums:
            raise ValueError("files are missing")
    except (OSError, ValueError) as error:
        raise SystemExit(f"The GPU bundle in {directory} is unusable ({error})") from None
    return files, links


class Guest:
    def __init__(self, home, machine):
        self.home = home
        self.machine = machine

    def vx(self, *args, **options):
        environment = {**os.environ, "VIRTAX_LOCAL_SOCKET": str(self.home / "control.sock")}
        command = [str(self.home / "bin/vx"), "machine", *args]
        return subprocess.run(command, stdin=subprocess.DEVNULL, env=environment, **options).returncode

    def script(self, script, *args):
        return self.vx(
            "exec", "--no-terminal", "--timeout", "60s", self.machine, "--",
            "/bin/sh", "-c", script, "virtax-gpu-install", *args,
            stdout=subprocess.DEVNULL, timeout=90,
        )  # fmt: skip

    def check(self, script, *args):
        status = self.script(script, *args)
        if status:
            reason = REASONS.get(status, f"a guest command returned {status}")
            raise SystemExit(f"Could not install the GPU bundle, {reason}")

    def copy(self, source, target, mode):
        status = self.vx(
            "fs", "write", self.machine, target, "--input", str(source), "--mode", mode,
            stdout=subprocess.DEVNULL, timeout=300,
        )  # fmt: skip
        if status:
            raise SystemExit(f"Could not copy {source.name} to {self.machine}")


def select(api, name):
    """Only a running machine that the worker placed on a --vgpu network qualifies."""
    if not MACHINE.fullmatch(name):
        raise SystemExit("Invalid machine name")
    machine = next((m for m in api("inventory")["machines"] if m["name"] == name), None)
    if machine is None:
        raise SystemExit(f"There is no machine {name}")
    if machine.get("vgpu") is not True:
        raise SystemExit(f"{name} is not on a --vgpu network. Nothing was copied")
    if machine["phase"] != "running":
        raise SystemExit(f"{name} is {machine['phase']}. Start or resume it first")


def install(home, api, name):
    directory = home / "bin/vgpu"
    files, links = read_bundle(directory)
    select(api, name)
    guest = Guest(home, name)
    stage = f"{os.path.dirname(ROOT)}/.virtax-gpu-{secrets.token_hex(8)}"
    done = False
    try:
        guest.check(PREPARE, ROOT, stage, LOADER)
        for file in (*files, "SHA256SUMS"):
            guest.copy(directory / file, f"{stage}/{file}", "755" if file.startswith("bin/") else "644")
        guest.check(ACTIVATE, ROOT, stage, *(part for link in links for part in link))
        done = True
    except subprocess.TimeoutExpired:
        raise SystemExit(f"{name} did not answer in time") from None
    finally:
        if not done:
            try:
                guest.script(CLEAN, ROOT, stage)
            except subprocess.TimeoutExpired:
                pass
    print(f"Installed the GPU libraries in {name} at {ROOT}")
    return guest


def main(args, home, api):
    parser = argparse.ArgumentParser(prog="vx-gpu guest")
    commands = parser.add_subparsers(dest="command", required=True)
    add = commands.add_parser(
        "install",
        help="copy the GPU libraries and examples into a running machine",
        description=f"Copy the GPU libraries and examples to {ROOT} in a running machine on a "
        "--vgpu network, replacing an earlier copy. For trusted guests only.",
    )
    add.add_argument("machine")
    add.add_argument("--test", action="store_true", help="then run the examples in the guest")
    options = parser.parse_args(args)
    guest = install(home, api, options.machine)
    if options.test:
        command = [options.machine, "--", f"{ROOT}/bin/virtax-gpu-test"]
        raise SystemExit(guest.vx("exec", "--no-terminal", "--timeout", "5m", *command))
    print(f"Run a program with vx-gpu exec {options.machine} -- {ROOT}/bin/virtax-gpu-run COMMAND")
