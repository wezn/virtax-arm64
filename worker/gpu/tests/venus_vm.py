#!/usr/bin/env python3
"""Run Vulkan in disposable Virtax VMs. See virgl/README.md."""

import argparse
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import tarfile
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

sys.dont_write_bytecode = True
from mesa_vm import DEVICES, Failure, Worker, equal, require

GPU = Path(__file__).resolve().parents[1]
BUILD = GPU / "virgl/.build/venus-lab"
PROFILE = Path.home() / "infrastructure/virtax-gpu"
VMM = GPU.parents[1] / "target/debug/virtax-vmm"
IMAGE = "docker.io/library/ubuntu:24.04"
VM = "venus"
GUEST = "/opt/venus"
HOST_DRIVER = Path("/usr/share/vulkan/icd.d/nvidia_icd.json")
HOSTMEM_MIB = (1024, 2048, 4096, 8192)
LIB = Path("/lib/aarch64-linux-gnu")
# A consumer can install its own long-lived program and then create 'start'.
LAUNCH = """trap 'exit 0' TERM INT
until test -e /opt/venus/start; do sleep 0.1; done
cd /opt/venus
exec ./run ./app >app.log 2>&1"""
INSTALL = """cd /opt/venus
tar xf runtime.tar --no-same-owner
rm runtime.tar
mkdir -p /usr/share/X11 /var/lib/xkb /tmp/.X11-unix
ln -s "$PWD/xkb" /usr/share/X11/xkb
ln -s "$PWD/xkbcomp" /usr/bin/xkbcomp
chmod 700 .
cat >run <<'EOF'
#!/bin/sh
set -eu
cd /opt/venus
export DISPLAY=:1 XDG_RUNTIME_DIR=$PWD PATH=$PWD:$PATH LD_LIBRARY_PATH=$PWD
export VK_DRIVER_FILES=$PWD/virtio_icd.json
Xvfb :1 -screen 0 1920x1080x24 -nolisten tcp -noreset -extension GLX >x.log 2>&1 &
pid=$!
trap 'kill "$pid" 2>/dev/null || true; wait "$pid" || true' EXIT
for i in $(seq 1 50); do
    if xdpyinfo >/dev/null 2>&1; then "$@"; exit 0; fi
    sleep 0.1
done
cat x.log >&2
exit 1
EOF
chmod 700 run"""


def runtime(path, build, extra):
    """Stage only Venus, X11 and their runtime dependencies in the guest."""
    with tarfile.open(path, "w", dereference=True) as archive:
        added = set()

        def add(source):
            if source.name in added:
                return
            added.add(source.name)
            archive.add(source, arcname=source.name)

        add(Path("/usr/share/X11/xkb"))
        add(build / "guest/virtio_icd.json")
        for binary in [
            LIB / "libvulkan.so.1",
            build / "guest/libvulkan_virtio.so",
            build / "triangle",
            build / "usr/bin/vulkaninfo",
            build / "usr/bin/vkcube",
            Path("/usr/bin/Xvfb"),
            Path("/usr/bin/xkbcomp"),
            Path("/usr/bin/xdpyinfo"),
            *extra,
        ]:
            add(binary)
            libraries = subprocess.check_output(
                ["ldd", binary], text=True, env={"PATH": "/usr/bin:/bin"}
            )
            require(
                "not found" not in libraries,
                f"missing dependencies for {binary}: {libraries}",
            )
            for lib in re.findall(r"=> (/\S+)", libraries):
                if Path(lib).name not in {
                    "libc.so.6",
                    "libm.so.6",
                    "libdl.so.2",
                    "libpthread.so.0",
                }:
                    add(Path(lib))


def private_profile(profile, home, vmm, build, hostmem_mib=1024):
    """Only the throwaway worker launches the experimental VMM."""
    require(
        type(hostmem_mib) is int and hostmem_mib in HOSTMEM_MIB,
        "invalid Venus host memory window",
    )
    server = build / "renderer/server/virgl_render_server"
    for path in (vmm, server, server.with_name("libvirglrenderer.so.1"), HOST_DRIVER):
        require(path.is_file(), f"missing {path}")
    wrapper = home / "bin/virtax-vmm"
    require(wrapper.is_symlink(), "missing VMM in the installed GPU profile")
    wrapper.unlink()
    with wrapper.open("x") as output:
        output.write(
            "#!/bin/sh\n"
            f"export VIRTAX_VENUS_SERVER={shlex.quote(str(server))}\n"
            f"export VIRTAX_VENUS_HOSTMEM_MIB={hostmem_mib}\n"
            f"export VK_DRIVER_FILES={shlex.quote(str(HOST_DRIVER))}\n"
            f'exec {shlex.quote(str(vmm))} "$@"\n'
        )
    wrapper.chmod(0o700)
    # Reuse a clean cached root filesystem, never a VM disk or live catalog.
    for config in (profile / "images").glob("*/config.json"):
        if json.loads(config.read_text()).get("reference") == IMAGE:
            dest = home / "images" / config.parent.name
            dest.mkdir(parents=True)
            subprocess.run(
                ["cp", "--reflink=auto", config, config.parent / "base.ext4", dest],
                check=True,
            )
            break


def check_window(resource, hostmem_mib):
    """Check the actual PCI BAR2 assigned to this GPU by the guest kernel."""
    try:
        start, end, flags = (int(value, 16) for value in resource.split())
    except ValueError as error:
        raise Failure(f"invalid guest GPU BAR2 resource: {resource!r}") from error
    size = hostmem_mib << 20
    equal(end - start + 1, size, "guest GPU BAR2 size")
    require(start >= 1 << 32 and start % size == 0, "invalid guest GPU BAR2 base")
    # Linux IORESOURCE_MEM, IORESOURCE_PREFETCH and IORESOURCE_MEM_64.
    required = 0x200 | 0x2000 | 0x100000
    require(flags & required == required, "invalid guest GPU BAR2 flags")


@contextmanager
def guest(
    profile=PROFILE,
    vmm=VMM,
    build=BUILD,
    *,
    cpus=2,
    memory=2048,
    disk=4096,
    hostmem_mib=1024,
    extra=(),
    internet_via=None,
    scratch="/tmp",
):
    """Boot an isolated GPU guest. Only an explicit slirp directory enables egress."""
    require(
        os.geteuid() != 0 and os.uname().machine == "aarch64",
        "use an unprivileged ARM64 host",
    )
    available = (
        int(re.search(r"MemAvailable:\s+(\d+)", Path("/proc/meminfo").read_text())[1])
        >> 10
    )
    require(available >= memory + 4096, f"only {available} MiB of available host RAM")
    profile, vmm, build = profile.resolve(), vmm.resolve(), build.resolve()
    # A supervising service can own the parent and reclaim the entire
    # catalog even if a hard memory or time limit kills this process.
    with tempfile.TemporaryDirectory(prefix="vx-vk-", dir=scratch) as temp:
        home = Path(temp) / "local"
        home.mkdir(mode=0o700)
        if internet_via is not None:
            slirp = internet_via.resolve()
            for name in ("slirp4netns", "libslirp.so.0"):
                require((slirp / name).is_file(), f"missing {slirp / name}")
            (home / "slirp").symlink_to(slirp, target_is_directory=True)
        payload = Path(temp) / "runtime.tar"
        runtime(payload, build, extra)
        worker = Worker(profile, home)
        try:
            private_profile(profile, home, vmm, build, hostmem_mib)
            worker.start()
            worker.api(
                "networks",
                {
                    "name": "graphics",
                    "vgpu": True,
                    "virgl": True,
                    "display": True,
                    "vgpu_memory_mib": 256,
                    "internet": internet_via is not None,
                },
            )
            worker.api(
                "machines",
                {
                    "name": VM,
                    "network": "graphics",
                    "image": IMAGE,
                    "cpus": cpus,
                    "memory_mib": memory,
                    "disk_mib": disk,
                    "command": ["/bin/sh", "-ec", LAUNCH],
                },
            )
            nodes = worker.script(
                VM,
                DEVICES + """\nsed -n '3p' "$device/resource" """,
                "devices",
                "/dev/dri/renderD128",
            )
            fields = nodes.split(maxsplit=2)
            equal(fields[:2], ["0x1af4", "0x1050"], "guest PCI GPU")
            require(len(fields) == 3, "missing guest GPU BAR2")
            check_window(fields[2], hostmem_mib)
            print(f"Venus host-visible window: {hostmem_mib} MiB", flush=True)
            print("Host VirGL renderer", worker.helper(VM)["renderer"], flush=True)
            worker.script(VM, "mkdir /opt/venus", "stage")
            worker.write(VM, payload, GUEST + "/runtime.tar")
            worker.script(VM, INSTALL, "install")
            yield worker
        except Exception:
            print("\n".join(worker.tails()), file=sys.stderr)
            raise
        finally:
            left = worker.cleanup()
            require(not left, f"private worker cleanup failed: {left}")


def check(worker, hostmem_mib=1024):
    # A refused snapshot must leave a usable guest and no unusable point.
    try:
        worker.machine("capture", VM, "--name", "denied", timeout=60)
    except Failure as error:
        require("cannot snapshot" in str(error), str(error))
    else:
        raise Failure("the worker accepted a snapshot of a Venus device")
    equal(
        worker.record("machines", VM)["phase"],
        "running",
        "machine after refused capture",
    )
    equal(worker.api()["points"], [], "snapshots after refused capture")
    large = hostmem_mib >= 2048
    output = worker.script(
        VM,
        """cd /opt/venus
./run sh -ec '
    timeout -k 1 15 vulkaninfo >info 2>&1 || { tail -20 info >&2; exit 1; }
    grep -E "(apiVersion|deviceName|driverName|driverInfo) " info
    grep -q VK_KHR_swapchain info
    timeout -k 1 30 triangle "$1"
    if test "$1" = --mapped-large; then timeout -k 1 30 triangle "$1"; fi
    timeout -k 1 20 vkcube --wsi xcb --c 30
' render "$1" 2>&1""",
        "render",
        "--mapped-large" if large else "--mapped",
        timeout=105 if large else 75,
    )
    require(re.search(r"apiVersion\s+= 1\.4\.", output), "missing Vulkan 1.4")
    require(re.search(r"driverName\s+= venus", output), "wrong guest driver")
    require("Virtio-GPU Venus (NVIDIA" in output, "no NVIDIA-backed Venus device")
    runs = 2 if large else 1
    lines = output.splitlines()
    equal(
        lines.count("Matching pixels: 4096, clipped: 403, negative control: 0"),
        2 * runs,
        "verified Vulkan draws",
    )
    expected = (
        "1152 MiB mapped across 18 buffers"
        if large
        else "128 MiB mapped across 2 buffers"
    )
    for buffers in (expected, "peer 128 MiB mapped across 2 buffers"):
        marker = f"Verified {buffers}, timeline 0 -> 1 -> 2"
        equal(lines.count(marker), runs, f"mapped copy checks for {buffers}")
    errors = worker.script(
        VM,
        "dmesg | grep -Ei 'virtio[_-]gpu.*(error|fail)|\\*ERROR\\*|BUG:|Oops:' || true",
        "kernel log",
    )
    require(not errors.strip(), f"guest kernel errors: {errors}")
    return (
        "Vulkan snapshot rejected, guest still running\n"
        f"{output.strip()}\nPresented 30 Vulkan frames through XCB"
    )


def check_sharing(worker, args):
    """Run the same test in two private workers and stop the second one first."""
    worker.script(VM, "touch /tmp/first-guest", "mark first guest")
    with guest(args.home, args.vmm, args.build) as other:
        require(worker.home != other.home, "shared worker catalog")
        other.script(
            VM, "test ! -e /tmp/first-guest; touch /tmp/second-guest", "second guest"
        )
        with ThreadPoolExecutor(max_workers=1) as pool:
            second = pool.submit(check, other)
            first = check(worker, args.hostmem_mib)
            print(f"First guest\n{first}\nSecond guest\n{second.result()}", flush=True)
    require(not other.home.exists(), "second worker still present")
    worker.script(
        VM, "test -e /tmp/first-guest; test ! -e /tmp/second-guest", "first guest"
    )
    print("Second worker removed. Rechecking first guest.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--home", type=Path, default=PROFILE)
    parser.add_argument("--build", type=Path, default=BUILD)
    parser.add_argument("--vmm", type=Path, default=VMM)
    parser.add_argument("--hostmem-mib", type=int, choices=HOSTMEM_MIB, default=1024)
    parser.add_argument(
        "--check-sharing",
        action="store_true",
        help="also test a second offline VM on the same GPU",
    )
    args = parser.parse_args()

    def interrupted(number, _frame):
        raise KeyboardInterrupt(signal.Signals(number).name)

    for signum in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(signum, interrupted)
    os.umask(0o077)
    try:
        with guest(
            args.home, args.vmm, args.build, hostmem_mib=args.hostmem_mib
        ) as worker:
            if args.check_sharing:
                check_sharing(worker, args)
            print(check(worker, args.hostmem_mib), flush=True)
    except (Failure, OSError, ValueError, subprocess.SubprocessError) as error:
        sys.exit(f"FAILED: {error}")
    print("Venus VM test passed and the private worker was removed.")


if __name__ == "__main__":
    main()
