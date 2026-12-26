# Guest CUDA runtime and cuBLAS checks

Run from `worker/gpu` in Bash on Linux/aarch64 with CUDA 13.0 and an SM 12.1 GPU.
The tests compile against NVIDIA's libraries once. Changing `LD_LIBRARY_PATH`
only for the process under test exercises the same NVCC binary on each stack.

## Build the libraries and programs

The version scripts give the exports the symbol versions requested by
CUDA 13 binaries. Keep the guest driver in its own directory until
the native and bridge runs are complete.

```bash
set -e
out=$(mktemp -d)
mkdir "$out/bin" "$out/guest" "$out/bridge"
cuda=/usr/local/cuda
nvcc=("$cuda/bin/nvcc" -arch=sm_121 --cudart shared)
flags=(-std=c++20 -O2 -I"$cuda/include" -Wall -Wextra -Werror -Wpedantic
       -fPIC -shared -fvisibility=hidden -fvisibility-inlines-hidden -pthread -Wl,-z,defs)
echo 'libcudart.so.13 { global: cuda*; __cuda*; local: *; };' > "$out/runtime.map"
echo 'libcublas.so.13 { global: cublas*; local: *; };' > "$out/blas.map"

build_runtime() {
  local dir=$1
  shift
  g++ "${flags[@]}" guest/runtime*.cpp -L"$dir" "$@" \
    -Wl,-soname,libcudart.so.13,--version-script="$out/runtime.map" -o "$dir/libcudart.so.13"
}
build_blas() {
  local dir=$1
  shift
  g++ "${flags[@]}" guest/blas*.cpp -L"$dir" -l:libcudart.so.13 "$@" \
    -Wl,-soname,libcublas.so.13,--version-script="$out/blas.map" -o "$dir/libcublas.so.13"
}

"${nvcc[@]}" examples/runtime.cu -o "$out/bin/runtime"
"${nvcc[@]}" examples/blas.cu -lcublas -o "$out/bin/blas"
"${nvcc[@]}" tests/blas.cu -lcublas -o "$out/bin/blas-test"
"${nvcc[@]}" tests/blas_thrust.cu -lcublas -o "$out/bin/blas-thrust"
for mode in legacy per-thread; do
  "${nvcc[@]}" --default-stream "$mode" -Xcompiler=-pthread tests/runtime.cu -lcuda \
    -o "$out/bin/runtime-test-$mode"
done
for program in "$out/bin/"*; do "$program"; done
```

## Use NVIDIA's driver without a protocol server

This path runs guest kernels on the native driver. The test-only bridge
decodes each of the five BLAS requests and calls the installed NVIDIA
cuBLAS by absolute path. Keep the bridge out of the guest image.

```bash
g++ "${flags[@]}" tests/blas_bridge.cpp -ldl -Wl,-soname,libtest-vx.so \
  -o "$out/bridge/libtest-vx.so"
build_runtime "$out/bridge" -lcuda
build_blas "$out/bridge" -ltest-vx -lcuda
for program in "$out/bin/"*; do
  LD_LIBRARY_PATH="$out/bridge" LD_BIND_NOW=1 "$program" --guest
done
```

## Use the guest driver and a private GPU backend

With the guest driver sources present, link both libraries
to one `libcuda.so.1`. It owns the session and exports `vxGpuCall`. Set
`VIRTAX_GPU_SOCKET` to the private backend's Unix socket for local testing.
Leave it unset inside a GPU-enabled VM to use vsock.

```bash
g++ "${flags[@]}" guest/client.cpp guest/driver.cpp -ldl -Wl,-soname,libcuda.so.1 \
  -o "$out/guest/libcuda.so.1"
build_runtime "$out/guest" -l:libcuda.so.1
build_blas "$out/guest" -l:libcuda.so.1
for program in "$out/bin/"*; do
  LD_LIBRARY_PATH="$out/guest" LD_BIND_NOW=1 "$program" --guest
done
```

The runtime example checks 4,099 outputs and event timing. The cuBLAS
example checks a dot product of 200 and two 2×2 matrix products. The mixed
Thrust test checks all 12,345 scan outputs with a final sum of 1,271,449.
The regression tests cover both default-stream ABIs, driver contexts,
device reset, multichunk copies, scalar modes, padded matrices and pointer
batches. The `--guest` option also checks errors specific to protocol v1.

The BLAS wire operations use FP32, signed 32-bit dimensions and default
math. The `_64` entry points check representability. Named memory pools,
guest-page mapping, managed memory and graph capture are unavailable.
Operations may synchronize, including scalar transfers in device pointer mode.
