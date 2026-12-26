#!/usr/bin/env python3
"""Stage Ubuntu's Mesa and examples/mesa.c for a guest, without root or installing anything.

Builds a partial copy of a dated Ubuntu archive. It keeps Ubuntu's signed InRelease files,
so apt in the guest verifies the same signatures again. See mesa.md.
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import tarfile
import tempfile
import urllib.parse
import urllib.request
from pathlib import Path

SNAPSHOT = "20261225T000000Z"
SUITES = ("noble", "noble-updates", "noble-security")
COMPONENTS = ("main", "universe")  # eglinfo is in universe
RUNTIME = ("libegl1", "libgbm1", "libgl1-mesa-dri", "libopengl0", "mesa-utils-bin")
BUILD = ("libegl-dev", "libgl-dev", "libgbm-dev", "libegl1", "libgbm1", "libopengl0")
KEYRING = "/usr/share/keyrings/ubuntu-archive-keyring.gpg"
GUEST = "/opt/virtax-mesa"
HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent / "examples/mesa.c"
OUTPUT = HERE.parent / ".build/mesa"


class StageError(Exception):
    pass


def digest(path, algorithm="sha256"):
    with path.open("rb") as file:
        return hashlib.file_digest(file, algorithm).hexdigest()


def sources(archive):
    """The same source lines serve this script and the guest."""
    options = f"arch=arm64 signed-by={KEYRING}"
    return "".join(f"deb [{options}] file:{archive} {suite} {' '.join(COMPONENTS)}\n" for suite in SUITES)


def configuration(sources_list):
    """Settings for both sides. No file of the system's own apt configuration is read."""
    return f"""Dir::Etc::parts "/dev/null";
Dir::Etc::main "/dev/null";
Dir::Etc::sourcelist "{sources_list}";
Dir::Etc::sourceparts "/dev/null";
Dir::Etc::trusted "/dev/null";
Dir::Etc::trustedparts "/dev/null";
Dir::Etc::preferences "/dev/null";
Dir::Etc::preferencesparts "/dev/null";
APT::Architecture "arm64";
APT::Architectures {{ "arm64"; }};
APT::Install-Recommends "false";
APT::Get::AllowUnauthenticated "false";
Acquire::AllowInsecureRepositories "false";
Acquire::Languages "none";
"""


class Apt:
    """apt with its own empty state. The host's sources, keys and packages play no part."""

    def __init__(self, directory, archive):
        self.archive = archive
        for name in ("lists/partial", "cache/archives/partial"):
            (directory / name).mkdir(parents=True)
        (directory / "status").touch()  # Nothing is installed, so nothing is left out.
        (directory / "sources.list").write_text(sources(archive))
        state = f"""Dir::State "{directory}";
Dir::State::lists "{directory}/lists";
Dir::State::status "{directory}/status";
Dir::Cache "{directory}/cache";
"""
        (directory / "apt.conf").write_text(configuration(directory / "sources.list") + state)
        self.env = {**os.environ, "APT_CONFIG": str(directory / "apt.conf"), "LC_ALL": "C"}

    def run(self, *args):
        result = subprocess.run(["apt-get", "-q", *args], env=self.env, capture_output=True, text=True)
        # A bad signature or index can be a mere warning to apt.
        if result.returncode or re.search(r"^[EW]:", result.stderr, re.MULTILINE):
            raise StageError(f"apt-get {args[0]} failed\n{result.stderr.strip()}")
        return result.stdout

    def packages(self, *command):
        """Archive paths and SHA-512 digests, both from signed indices."""
        found = {}
        for uri, value in re.findall(r"^'([^']+)' \S+ \d+ SHA512:([0-9a-f]{128})$", self.run(*command), re.M):
            path = urllib.parse.unquote(urllib.parse.urlsplit(uri).path)
            found[Path(path).relative_to(self.archive)] = value
        if not found:
            raise StageError("apt found no packages")
        return found


def fetch(base, path, archive):
    target = archive / path
    target.parent.mkdir(parents=True, exist_ok=True)
    with urllib.request.urlopen(f"{base}/{path}", timeout=60) as answer, target.open("wb") as file:
        shutil.copyfileobj(answer, file)
    return target


def download(base, archive, packages):
    for path, expected in packages.items():
        if not (archive / path).exists() and digest(fetch(base, path, archive), "sha512") != expected:
            raise StageError(f"{path} does not match Ubuntu's signed index")


def compile_program(libraries, output):
    include, lib = libraries / "usr/include", libraries / "usr/lib/aarch64-linux-gnu"
    command = [
        "gcc", "-std=gnu11", "-O2", "-Wall", "-Wextra", "-ffp-contract=off", f"-I{include}", SOURCE,
        "-o", output, f"-L{lib}", "-l:libEGL.so.1", "-l:libgbm.so.1", "-l:libOpenGL.so.0", "-lm",
        "-Wl,--unresolved-symbols=ignore-in-shared-libs",
    ]  # fmt: skip
    if subprocess.run(command).returncode:
        raise StageError("could not build examples/mesa.c")


def pack(root, output):
    def plain(entry):
        entry.uid = entry.gid = entry.mtime = 0
        entry.uname = entry.gname = "root"
        entry.mode = 0o755 if entry.isdir() or entry.name == "mesa" else 0o644
        return entry

    with tarfile.open(output, "w") as tar:
        for path in sorted(root.iterdir()):
            tar.add(path, path.name, filter=plain)


def recipe(snapshot):
    parts = [snapshot.encode(), SOURCE.read_bytes(), Path(__file__).read_bytes()]
    return hashlib.sha256(b"\0".join(parts)).hexdigest()


def stage(output=OUTPUT, snapshot=SNAPSHOT):
    """Return the manifest of a complete stage in output, building it if necessary."""
    output = Path(output).resolve()
    manifest = output / "manifest.json"
    if manifest.is_file():
        found = json.loads(manifest.read_text())
        if found["recipe"] == recipe(snapshot) and digest(output / "guest.tar") == found["guest_sha256"]:
            return found
    if output.exists() and not manifest.is_file() and any(output.iterdir()):
        raise StageError(f"{output} is not empty and not a stage of this script")
    if not re.fullmatch(r"\d{8}T\d{6}Z", snapshot):
        raise StageError("a snapshot looks like " + SNAPSHOT)
    base = "https://snapshot.ubuntu.com/ubuntu/" + snapshot
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="mesa-stage-", dir=output.parent) as work:
        work = Path(work)
        root, done = work / "guest", work / "done"
        archive = root / "archive"
        done.mkdir()
        print(f"Downloading from Ubuntu's archive of {snapshot}", flush=True)
        for suite in SUITES:
            fetch(base, f"dists/{suite}/InRelease", archive)
            for component in COMPONENTS:
                fetch(base, f"dists/{suite}/{component}/binary-arm64/Packages.xz", archive)
        apt = Apt(work / "apt", archive)
        apt.run("update")  # Checks the signatures, then the indices.
        runtime = apt.packages("install", "--option=Acquire::ForceHash=SHA512", "--yes", "--print-uris", *RUNTIME)
        download(base, archive, runtime)

        build = work / "build"
        for path, expected in apt.packages("download", "--print-uris", *BUILD).items():
            download(base, build / "archive", {path: expected})
            subprocess.run(["dpkg-deb", "-x", build / "archive" / path, build / "root"], check=True)
        compile_program(build / "root", root / "mesa")
        (root / "sources.list").write_text(sources(f"{GUEST}/archive"))
        (root / "apt.conf").write_text(configuration(f"{GUEST}/sources.list"))

        versions = {}
        for path in runtime:
            fields = ["dpkg-deb", "-f", archive / path, "Package", "Version"]
            text = subprocess.run(fields, check=True, capture_output=True, text=True).stdout
            package, version = (line.split(": ")[1] for line in text.splitlines())
            versions[package] = version
        files = sorted(path for path in root.rglob("*") if path.is_file())
        (root / "SHA256SUMS").write_text("".join(f"{digest(p)}  {p.relative_to(root)}\n" for p in files))
        pack(root, done / "guest.tar")
        shutil.copy2(root / "mesa", done / "mesa")
        result = {
            "recipe": recipe(snapshot),
            "snapshot": snapshot,
            "requested": RUNTIME,
            "packages": versions,
            "program_sha256": digest(done / "mesa"),
            "guest_sha256": digest(done / "guest.tar"),
        }
        (done / "manifest.json").write_text(json.dumps(result, indent=2) + "\n")
        if output.exists():
            shutil.rmtree(output)
        done.rename(output)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--output", type=Path, default=OUTPUT)
    parser.add_argument("--snapshot", default=SNAPSHOT, help="time stamp on snapshot.ubuntu.com")
    options = parser.parse_args()
    try:
        result = stage(options.output, options.snapshot)
    except (StageError, OSError, subprocess.SubprocessError) as error:
        raise SystemExit(f"FAILED: {error}") from None
    size = (options.output / "guest.tar").stat().st_size >> 20
    print(f"{options.output.resolve()}/guest.tar has {size} MiB, {len(result['packages'])} packages "
          f"and Mesa {result['packages']['libgl1-mesa-dri']}")  # fmt: skip


if __name__ == "__main__":
    main()
