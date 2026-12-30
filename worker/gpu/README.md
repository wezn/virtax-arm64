# GPU snapshots on ARM64

The local worker can capture more than a machine’s RAM and disks. It also saves supported GPU resources so a clone can continue from inside a CUDA computation or an OpenGL scene. Each machine then runs independently.

[Run the demo](#run-the-demo) · [Measured results](#what-we-verified) · [Implementation](#how-it-works) · [Limits](#limits) · [Fork maintenance](MAINTAINING.md)

## Run the demo

The reference host is an NVIDIA GB10 running Ubuntu 24.04 on ARM64 with KVM, CUDA 13 and the NVIDIA driver. Use a dedicated development machine with **trusted guests only**. The tests launch real VMs. The host fetches Ubuntu images and Mesa packages, reads the installed kernel and uses existing noninteractive sudo access for private network namespaces.

1. Check the [ARM64 toolchain and kernel requirements](../local/README.md#build-from-the-fork), [CUDA prerequisites](BUILD.md#build) and [VirGL libraries](virgl/README.md#build-and-install). Install Pillow for Python 3 (`python3-pil` on Ubuntu).
2. From the repository root, as an ordinary user, run the following.

```sh
worker/local/prepare-tools
worker/local/check-gpu
```

The first command downloads the pinned host tools into this checkout. The second builds and stages a private profile, tests the local API, forks a graphics scene and moves a CUDA checkpoint between two workers. The tests clean up their VMs and the temporary profile. They leave the installed service and its machines alone.

Open the printed `target/gpu-check.*/display/` directory to compare `source.png` with `bloom.png`, `storm.png` and `collapse.png`. Look in `cuda.json` next to that directory for timings and memory use. To repeat with the existing worker build, add `--prebuilt`. For two Vulkan guests, install the [additional build dependencies](virgl/README.md#disposable-vm-test) and add `--venus`.

For a persistent console and a VM of your own, follow the [GPU worker guide](../local/README.md#native-gpu-profile-for-trusted-guests). To work directly with applications, see the [CUDA guest kit](BUILD.md#install-in-a-machine), [PyTorch training example](tests/torch.md) and [virtual monitor](../local/README.md#watch-a-guest-on-the-virtual-monitor).

## What we verified

These observations are from a test on 30 December 2026 with [this worker build](https://github.com/wezn/virtax-arm64/commit/c56b908fdf015991b696c7f6d043821a4153444d), Linux 6.17.0-1031-nvidia and a GB10. Memory figures describe the test allocations. Driver and backend overhead are additional.

| Test | Observation |
| --- | --- |
| [CUDA simulation](tests/fork.md#what-the-test-checks) | A source and two clones initially mapped 66 MiB across the three machines with 22 MiB of physical pages. Two known writes took that to 26 MiB. Arbitrary kernels made all 66 MiB private. |
| [Capture and transfer](tests/fork_vm.py) | All ten checked branch states matched native execution bit for bit. The run covered a second-generation clone, a live capture, cold restore and transfer to an independent worker. |
| [One seed, three fates](tests/display.md) | All three clones started at frame 73. The three outcomes at frame 373 matched uninterrupted replays. The source stayed at frame 73. Six distinct checked states matched at every pixel. |
| [Vulkan via Venus](tests/venus_vm.py) | Two guests rendered concurrently. The larger mapped-copy test used 1,152 MiB across 18 buffers. The pixel check matched all 4,096 expected pixels. Each guest refused a snapshot and kept rendering. |

## How it works

**CUDA.** [Guest libraries](BUILD.md#layout) forward supported calls over vsock to a [backend per VM](host/server.cpp). The [keeper](keeper.py) retains shared device allocations. The [memory manager](host/memory.cpp) maps them at the guest’s expected addresses and makes 2 MiB pages private before writes. When a kernel might write anywhere, it copies all shared pages first. A [portable point](../local/README.md#transfer-a-point-to-another-local-worker) also contains the bytes needed after the original backend exits.

**Graphics.** The guest’s Mesa driver submits work to the [virtio-gpu PCI device](../vmm/src/vm/virtio/gpu/mod.rs). The [host renderer](virgl/README.md) runs it on the NVIDIA driver. While vCPUs are parked, the worker quiesces the device and captures supported [renderer state](virgl/README.md#checkpoints). A clone reconstructs that state before the guest resumes. The [monitor test](tests/display_vm.py) compares the guest framebuffer with the host PNG and a separately rendered control.

**Vulkan.** The [Venus backend](../vmm/src/vm/virtio/gpu/venus/mod.rs) lets a guest talk to a separate render server. Guest-visible mappings and fences are live resources. The experimental configuration refuses capture and restore. [VMM contract and limits](virgl/README.md#vmm-contract-and-limitations)

## Limits

- This is a trusted, single-host development worker. A guest can submit native GPU code and shaders to the host. Keep untrusted images away from GPU networks.
- The CUDA shims implement a [subset of the driver](tests/driver.md) and [runtime](tests/runtime.md). Check workload support before relying on a snapshot. Some [renderer operations](virgl/README.md#when-a-checkpoint-is-refused) also prevent capture.
- A point contains guest memory, disks and potentially credentials. Keep it private. Use compatible worker builds, kernel, GPU and driver for restores. External services and network connections do not travel with a point.
