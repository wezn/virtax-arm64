# CUDA 13 guest driver checks

Run from `worker/gpu` on Linux/aarch64 with Bash and the CUDA 13.0 headers.
Only the guest driver contains `client.cpp`. Link the runtime, cuBLAS and
other guest clients to the same `libcuda.so.1` so they share one session.

## Build and test without a GPU

```bash
set -e
out=$(mktemp -d)
flags=(-std=c++20 -O2 -I/usr/local/cuda/include -Wall -Wextra -Werror -Wpedantic)
g++ "${flags[@]}" -fPIC -shared -fvisibility=hidden -fvisibility-inlines-hidden \
  -Wl,-soname,libcuda.so.1 -Wl,-z,defs guest/client.cpp guest/driver.cpp \
  -ldl -pthread -o "$out/libcuda.so.1"
for test in driver driver_transport driver_images driver_proc; do
  g++ "${flags[@]}" "tests/$test.cpp" -L"$out" -Wl,-rpath,"$out" \
    -l:libcuda.so.1 -ldl -pthread -o "$out/$test"
  LD_LIBRARY_PATH="$out" "$out/$test"
done
```

The tests start private Unix socket peers as needed. They check replay,
fork and thread behavior, context cleanup, bounds, launches, image decoding
and procedure versions. Add `-DCUDA_API_PER_THREAD_DEFAULT_STREAM` when
compiling the test executables to check the per-thread ABI. For sanitizers
add `-fsanitize=address,undefined -fno-omit-frame-pointer` to `flags` before
building both the driver and tests.

## Compare on hardware

In the same shell on a CUDA host with `nvcc` and NVIDIA's driver, build once
and run the same binary against each driver. Use a private test backend for
the guest run. In a GPU-enabled VM, omit `VIRTAX_GPU_SOCKET` to use vsock
host CID 2, port 994.

```bash
for fmt in ptx cubin fatbin; do
  nvcc -arch=native "--$fmt" tests/driver_kernel.cu -o "$out/kernel.$fmt"
done
images=("$out/kernel.ptx" "$out/kernel.cubin" "$out/kernel.fatbin")
"$out/driver_images" "${images[@]}"
g++ "${flags[@]}" tests/driver_native.cpp -lcuda -o "$out/driver_native"
"$out/driver_native" "${images[@]}"
VIRTAX_GPU_SOCKET=/path/to/test.sock LD_LIBRARY_PATH="$out" \
  "$out/driver_native" "${images[@]}"
```

Both runs should verify file and memory loading, module globals, offset
writes, packed arguments, zero-argument kernels and cooperative launch
when supported. Keep `LD_LIBRARY_PATH` scoped to the guest process so the
backend continues loading NVIDIA's libraries.
