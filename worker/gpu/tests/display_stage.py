#!/usr/bin/env python3
"""Stage Ubuntu's Mesa and examples/display.c for a guest, without root or installing anything.

The packages are those of mesa_stage.py, from the same signed copy of Ubuntu's archive. Only
the program and the directory in the guest differ. See display.md.
"""

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

sys.dont_write_bytecode = True
import mesa_stage  # noqa: E402
from mesa_stage import StageError, digest  # noqa: E402

GUEST = "/opt/virtax-display"
HERE = Path(__file__).resolve().parent
SOURCES = [HERE.parent / "examples" / name for name in ("display.c", "display_shaders.h")]
OUTPUT = HERE.parent / ".build/display"


def compile_program(libraries, output):
    include, lib = libraries / "usr/include", libraries / "usr/lib/aarch64-linux-gnu"
    command = [
        "gcc", "-std=gnu11", "-O2", "-Wall", "-Wextra", "-ffp-contract=off", f"-I{include}", SOURCES[0],
        "-o", output, f"-L{lib}", "-l:libEGL.so.1", "-l:libgbm.so.1", "-l:libOpenGL.so.0", "-lm",
        "-Wl,--unresolved-symbols=ignore-in-shared-libs",
    ]  # fmt: skip
    if subprocess.run(command).returncode:
        raise StageError("could not build examples/display.c")


def build(work, archive, output):
    """Compile against the headers and libraries of the staged archive."""
    apt = mesa_stage.Apt(work / "apt", archive)
    apt.run("update")  # Checks Ubuntu's signatures again.
    base = "https://snapshot.ubuntu.com/ubuntu/" + mesa_stage.SNAPSHOT
    for path, expected in apt.packages("download", "--print-uris", *mesa_stage.BUILD).items():
        package = archive / path  # The libraries are staged, only the headers are not.
        if not package.exists():
            mesa_stage.download(base, work / "headers", {path: expected})
            package = work / "headers" / path
        subprocess.run(["dpkg-deb", "-x", package, work / "root"], check=True)
    compile_program(work / "root", output)


def pack(root, output):
    def plain(entry):
        entry.uid = entry.gid = entry.mtime = 0
        entry.uname = entry.gname = "root"
        entry.mode = 0o755 if entry.isdir() or entry.name == "display" else 0o644
        return entry

    with tarfile.open(output, "w") as tar:
        for path in sorted(root.iterdir()):
            tar.add(path, path.name, filter=plain)


def recipe(mesa):
    parts = [mesa["guest_sha256"].encode(), Path(__file__).read_bytes(), *(path.read_bytes() for path in SOURCES)]
    return hashlib.sha256(b"\0".join(parts)).hexdigest()


def stage(output=OUTPUT, mesa_output=mesa_stage.OUTPUT):
    """Return the manifest of a complete stage in output, building it if necessary."""
    output = Path(output).resolve()
    mesa = mesa_stage.stage(mesa_output)
    manifest = output / "manifest.json"
    if manifest.is_file():
        found = json.loads(manifest.read_text())
        if found["recipe"] == recipe(mesa) and digest(output / "guest.tar") == found["guest_sha256"]:
            return found
    elif output.exists() and any(output.iterdir()):
        raise StageError(f"{output} is not empty and not a stage of this script")
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="display-stage-", dir=output.parent) as work:
        work = Path(work)
        root, done = work / "guest", work / "done"
        done.mkdir()
        with tarfile.open(Path(mesa_output) / "guest.tar") as tar:
            tar.extractall(root, filter="data")
        (root / "mesa").unlink()
        build(work, root / "archive", root / "display")
        (root / "sources.list").write_text(mesa_stage.sources(f"{GUEST}/archive"))
        (root / "apt.conf").write_text(mesa_stage.configuration(f"{GUEST}/sources.list"))
        (root / "SHA256SUMS").unlink()
        files = sorted(path for path in root.rglob("*") if path.is_file())
        (root / "SHA256SUMS").write_text("".join(f"{digest(p)}  {p.relative_to(root)}\n" for p in files))
        pack(root, done / "guest.tar")
        shutil.copy2(root / "display", done / "display")
        result = {
            "recipe": recipe(mesa),
            "snapshot": mesa["snapshot"],
            "requested": mesa["requested"],
            "packages": mesa["packages"],
            "program_sha256": digest(done / "display"),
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
    parser.add_argument("--mesa", type=Path, default=mesa_stage.OUTPUT, help="output of mesa_stage.py, built if missing")
    options = parser.parse_args()
    try:
        result = stage(options.output, options.mesa)
    except (StageError, OSError, subprocess.SubprocessError) as error:
        raise SystemExit(f"FAILED: {error}") from None
    size = (options.output / "guest.tar").stat().st_size >> 20
    print(f"{options.output.resolve()}/guest.tar has {size} MiB, {len(result['packages'])} packages "
          f"and Mesa {result['packages']['libgl1-mesa-dri']}")  # fmt: skip


if __name__ == "__main__":
    main()
