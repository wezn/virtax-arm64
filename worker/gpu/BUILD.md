# Build and use the GPU guest bundle

This directory builds two things for Linux ARM64.

* `virtax-gpud`, the backend that runs on the NVIDIA host, one process per machine.
* A guest bundle with Virtax's own `libcuda`, `libcudart`, `libcublas`, `libcublasLt`, `libEGL` and
  `libGLESv2`. They forward calls to the backend over vsock. A small `libvirtax_torch` selects
  PyTorch's own convolution kernels in place of cuDNN. The bundle contains no NVIDIA
  driver or library files.

The local keeper passes `--defer-context` to `virtax-gpud` for networks with
a monitor. The backend's `gpu.ctrl` information reply includes `cuda_context`.
It stays false during display-only operation and becomes true when a guest
opens a session or a saved session needs restoration. The backend retains
that context until exit. This option leaves the checkpoint format and the
guest protocol unchanged.

**Use this for trusted guests only.** A guest on a `--vgpu` network submits native GPU work to
the host. See [protocol.md](protocol.md).

## Install in a machine

Install the GPU profile with `worker/local/install --gpu` and start it. Then create a machine
from a glibc image on a `--vgpu` network. Alpine and other musl images cannot load the libraries.

```sh
vx-gpu network create --name trusted --vgpu
vx-gpu disk from-image docker.io/library/ubuntu:24.04 --name gpu-boot
vx-gpu machine create gpu-boot --name gpu --memory 2G --cpus 4 --net eth0=trusted \
  --command /bin/sh --command -c -- 'trap "exit 0" TERM INT; while :; do sleep 86400 & wait "$!"; done'
vx-gpu guest install gpu --test
```

`guest install MACHINE` copies the bundle to `/opt/virtax-gpu` in the guest. `--test` then runs
the examples there and returns their exit status. Nothing is installed in a guest unless you
run this command. Without `--test` it does not contact the GPU.

The command exits with zero only if the new bundle is in place. It refuses a machine that is not
running or that the worker does not report on a `--vgpu` network, before anything is copied. It
checks the host files against `SHA256SUMS`, copies them to a new directory beside
`/opt/virtax-gpu`, checks them again in the guest, loads every library, and only then replaces an
earlier bundle. An earlier bundle stays in place if a step fails. Another directory or symlink at
that path is never replaced. Programs already running keep the libraries they loaded. Guest output
from these steps is discarded. Only exit statuses are used.

To remove the bundle, run `vx-gpu exec gpu -- rm -rf /opt/virtax-gpu`.

## Run programs in the guest

```sh
vx-gpu exec gpu -- /opt/virtax-gpu/bin/virtax-gpu-info
vx-gpu exec gpu -- /opt/virtax-gpu/bin/virtax-gpu-run ./my-program --option
vx-gpu exec gpu -- /opt/virtax-gpu/bin/orrery /tmp/orrery.ppm 180 100
vx-gpu machine fs read gpu /tmp/orrery.ppm --output orrery.ppm
```

`virtax-gpu-run` puts the bundle first in `LD_LIBRARY_PATH` and replaces itself with your command.
Child processes inherit the setting. To set it for a shell or a service, export
`LD_LIBRARY_PATH=/opt/virtax-gpu/lib`.

Build CUDA programs with `nvcc --cudart shared`. By default `nvcc` links its own static runtime,
which this bundle does not support. Such a program fails with
`cudaErrorCallRequiresNewerDriver`. Programs that link `-lcublas -lcudart` or `-lEGL -lGLESv2` on the
host run unchanged. The supported calls are a subset, described in
[graphics/README.md](graphics/README.md) for EGL and GLES2.

## Layout

The staged directory and the guest directory have the same layout.

| Path | Contents |
| --- | --- |
| `lib/` | `libcuda.so.1`, `libcudart.so.13`, `libcublas.so.13`, `libcublasLt.so.13`, `libEGL.so.1`, `libGLESv2.so.2`, `libvirtax_torch.so.1` and a relative `.so` symlink for each |
| `bin/virtax-gpu-run` | Run a command with the libraries. Add `--torch` before Python for the [PyTorch test](tests/torch.md) |
| `bin/virtax-gpu-info` | Show the GPU. `--load-only` checks the libraries without a backend |
| `bin/virtax-gpu-test` | Run the three examples and check their results |
| `bin/runtime`, `bin/blas`, `bin/orrery` | CUDA runtime, cuBLAS and GLES2 examples |
| `SHA256SUMS` | Digests of the files above. The symlinks are not listed |

Each library except `libvirtax_torch` has NVIDIA's SONAME, and the runtime and cuBLAS have its symbol versions. Each uses
an `$ORIGIN` RPATH. This makes them all share the one session in the `libcuda.so.1` beside them,
even if another `libcuda` is on the search path. libstdc++ and libgcc are linked statically and
hidden, so the guest needs only glibc 2.38 or later. Ubuntu 24.04 has 2.39. Installing also uses
`sha256sum`, `realpath` and `mktemp`, which are in its base image.

## Build

On Ubuntu 24.04 ARM64 you need GCC 13, make, Python 3.11 or later, the CUDA 13 toolkit
in `/usr/local/cuda`, OpenSSL and zstd development files, and the NVIDIA driver with its
EGL and GLES libraries. The host uses cuBLAS and the toolkit's static PTX compiler
(`libnvptxcompiler_static.a`). If the Khronos headers are missing, the build downloads
three Ubuntu packages with `apt-get download` and extracts them below `graphics/.build`
without installing them.

```sh
make -C worker/gpu -j4
make -C worker/gpu install DESTDIR=/absolute/staging/bin
```

`install` is what `worker/local/install --gpu` calls. It writes `virtax-gpud`, `keeper.py`,
`guest_install.py` and `vgpu/` to `DESTDIR`, and replaces an existing `vgpu/` there. `make bundle`
builds only the guest side in `.build/vgpu`. Set `CUDA_HOME`, `CUDA_ARCH` (default `sm_121`),
`CXX`, `CXXFLAGS` or `BUILD` to change the build.

## Test

| Target | Needs | Checks |
| --- | --- | --- |
| `test` | CUDA toolkit | Guest driver against a local peer, page keeper, bundle contents, and installation into a directory that stands in for a guest |
| `test-python` | Python 3.11 | The keeper and installation tests only |
| `test-native` | Host GPU | The examples on NVIDIA's libraries, then the guest runtime and cuBLAS on NVIDIA's driver |
| `test-backend` | Host GPU | The backend tests, then the bundle and the driver, runtime, cuBLAS and Thrust tests through a private `virtax-gpud`. Compares the final orrery image with a native render |
| `test-mixed` | Host GPU | Compare FP16 and BF16 products with native cuBLAS, check rejected requests and forked writes |
| `test-lt` | Host GPU and CUDA PyTorch wheel | Check cuBLASLt bias, layout and replay behavior with [ordinary PyTorch layers](tests/mixed.md) |
| `test-torch` | Host GPU and CUDA PyTorch wheel | Run [FP32 training](tests/torch.md) and a [mixed-precision transformer](tests/mixed.md) through the guest ABI. Set `TORCH_PYTHON` to the wheel’s Python interpreter |
| `test-conv` | Host GPU and CUDA PyTorch wheel | Check [convolutions and a small CNN](tests/conv.md), and restore the backend between forward and backward |
| `test-graphs` | Host GPU | Check deferred capture, replay, invalidation and ABI behavior |
| `test-torch-graphs` | Host GPU and CUDA PyTorch wheel | Capture and replay a matrix product using the installed bundle layout |
| `test-graphics` | Host GPU | The core targets in [graphics](graphics/README.md) |

To run any program on the host through a private backend, without a VM, use the following.

```sh
cd worker/gpu
python3 tests/run_backend.py .build/virtax-gpud .build/vgpu/bin/virtax-gpu-run ./my-program
```

These tests do not cover vsock or a VM. Use `vx-gpu guest install MACHINE --test` for that.

## CUDA stream capture

Use an explicit stream and warm up kernels and library handles before capture.
The guest supports one linear capture per context. It records packed kernel
arguments, device copies, fills, and supported host-scalar cuBLAS scale, AXPY,
GEMM and Lt matmul commands. Keep device allocations and modules alive through
replay. Scalar values are copied at capture time. Device pointers keep their
addresses and read current device data on each launch.

Graph and executable handles own the recorded packets in guest RAM, so regular
guest checkpoints include them. Destroying the original graph or capture stream
does not release an executable's packets. Launch submits each packet through
the existing backend validation and GPU copy-on-write paths, using the launch
stream for kernels and BLAS. Copies and fills retain their synchronous transport
semantics. A replay error stops submission and earlier work may have completed.
There is no native graph upload or reduction in RPC count.

Host transfers, stream synchronization, event joins and records, callbacks,
stream-ordered allocation/free and nested launches invalidate capture on that
stream. End the failed capture to clear it. The three capture modes enforce
end-thread ownership except in relaxed mode. CUDA's full cross-thread unsafe
API restrictions are absent. Independent streams and ordinary allocator
bookkeeping remain eager. Graph editing, allocation nodes, device launch and
multi-stream capture are unsupported. Auto-free and node-priority flags are
accepted for PyTorch. There are no graph allocations or parallel ready nodes,
and scheduling uses the replay stream's priority.

Run these from worker/gpu. Each process uses a private Unix backend with a
1024 MiB CUDA allocation limit.

```sh
make -j2 test-graphs
make -j2 test-torch-graphs TORCH_PYTHON=/path/to/torch/python
```

### Fork a captured PyTorch graph

Follow the [training fork procedure](tests/torch.md) with both
`torch_cuda.py` and `torch_graphs.py` in the same guest directory. Run
`torch_graphs.py` in place of `torch_cuda.py` with the same `--guest` and
`--branch` arguments. The process writes `ready.json` after graph capture
and waits for the VM to be forked before replay. Supply a different
`scale` file in each VM as in the training example.

After two replays each element must equal `16 * (scale + 2)**2 + 3`.
Inputs of -1, 1 and 2 produce 19, 147 and 259 respectively. Compare
the process nonce, PID and tensor addresses across the two copies of
`done.json`. The outputs should differ while these three fields match.

### Vulkan host diagnostic

[tests/venus.c](tests/venus.c) includes standalone build instructions.
It queries the Venus capability set and checks a Vulkan GPU fill through
an opaque file descriptor shared between two logical devices on the host.
This probe does not enable guest Vulkan or implement Vulkan snapshots.
On the GB10 with driver 580.173.02 the coherent buffer check passed.
The driver did not advertise DMA-BUF or sync FD support in this test.

For a hardware-backed Venus rendering test over a private local socket, see
[Vulkan development on GB10](virgl/README.md#vulkan-development-on-gb10).
