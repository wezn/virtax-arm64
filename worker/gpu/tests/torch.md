# Eager PyTorch CUDA smoke test

Run from `worker/gpu` on Linux ARM64. Tested with guest libraries built
against CUDA 13.0, Python 3.12, PyTorch 2.15.0+cu132 and an NVIDIA GB10.
Use a CUDA wheel with its normal dependencies, including cuBLASLt. The
Virtax guest bundle does not supply those dependencies.

## Build

Link `guest/runtime_optional.cpp` into `libcudart.so.13` and
`guest/blas_optional.cpp` into `libcublas.so.13`. The wildcard builds in
[runtime.md](runtime.md) include both. For a combined backend and guest
build, use the commands below. Set `python` to the CUDA wheel's interpreter.

```bash
lib="$PWD/.build/lib"
python=/path/to/venv/bin/python
preload="$lib/libcuda.so.1:$lib/libcudart.so.13:$lib/libcublas.so.13"

g++ -std=c++20 -O2 -Wall -Wextra -Wpedantic -Werror -pthread \
    -I/usr/local/cuda/include tests/torch_abi.cpp -L"$lib" -Wl,-rpath,"$lib" \
    -l:libcublas.so.13 -l:libcudart.so.13 -o .build/torch_abi
python3 tests/run_backend.py .build/virtax-gpud .build/torch_abi
```

The ABI test needs no Python packages. It checks the runtime priority
range, capture-mode isolation, last-error reporting and rejected operations.

## Run with a private backend

```bash
python3 tests/run_backend.py .build/virtax-gpud env \
    LD_PRELOAD="$preload" CUBLAS_WORKSPACE_CONFIG=:0:0 \
    "$python" -B tests/torch_cuda.py --guest "$lib"
```

Set the preload on the Python workload only. The wheel uses DT_RPATH and
may also open its own copies of the runtime and cuBLAS by absolute path.
The test checks the global driver, launch and GEMM bindings before importing
PyTorch. Use `LD_DEBUG=bindings` on the workload to inspect libtorch's own
bindings. Keep the NVIDIA driver on the backend.

For a VM with the bundle installed, use `lib=/opt/virtax-gpu/lib`, recompute
`preload` and run the same command starting at `env`, leaving
`VIRTAX_GPU_SOCKET` unset for vsock. For a native reference run on a CUDA
host, use `"$python" -B tests/torch_cuda.py` without the preload.

The test creates CUDA tensors with `arange`, runs elementwise math, a
matrix product, ReLU, sum and backward. It checks the full product, loss
of 124 and both gradients exactly. On the tested wheel the backend's
`launches` counter increased by nine. Three additional `BlasGemm` requests
carry the forward and backward matrix products. These are visible in a wire
trace and excluded from `launches`.

## Limits

* `CUBLAS_WORKSPACE_CONFIG=:0:0` stops PyTorch from assigning a guest
  workspace to the BLAS handle. The backend manages its own scratch memory.
* The runtime exposes only default-priority streams because the protocol
  cannot report the backend priority range. The direct driver API still
  forwards requested priorities.
* This tests eager FP32 with default math. TF32, mixed precision, complex
  and double BLAS, batched solvers, graph capture, cross-process handles
  and runtime library loading are outside this path. Optional imports
  return explicit unsupported errors. Other wheels may need different
  imports or kernel images.
