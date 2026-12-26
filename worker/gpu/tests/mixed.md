# FP16 and BF16 matrix products

The guest cuBLAS forwards mixed-precision products to NVIDIA's cuBLAS on the
host. `BlasGemmEx` and `BlasGemmStridedBatchedEx` in
[protocol.md](../protocol.md) carry them. The FP32 operations are separate.

## Support

| A and B | C | Compute, alpha and beta |
| --- | --- | --- |
| `CUDA_R_16F` | `CUDA_R_16F` or `CUDA_R_32F` | `CUBLAS_COMPUTE_32F`, FP32 |
| `CUDA_R_16BF` | `CUDA_R_16BF` or `CUDA_R_32F` | `CUBLAS_COMPUTE_32F`, FP32 |

These combinations work in `cublasGemmEx`, `cublasGemmStridedBatchedEx`,
`cublasGemmBatchedEx` and `cublasSgemmEx`, including the `_64` forms, all
transposes, and host or device scalars. A pointer batch sends one request per
product, so prefer the strided form for many small products.

In the default math mode, cuBLAS may split a product with a long inner
dimension and add the parts in C's type. With a 16-bit C this can round more
or overflow. As with NVIDIA's library, set
`CUBLAS_MATH_DISALLOW_REDUCED_PRECISION_REDUCTION` with `cublasSetMathMode`
to add them in FP32. The guest sends this flag with each product.

Everything else returns `CUBLAS_STATUS_NOT_SUPPORTED`: FP16 or pedantic
compute, the reduced-precision FP32 modes (TF32 and similar), different types
for A and B, integers, FP8, and 16-bit vector operations such as
`cublasDotEx`. Negative strides and dimensions beyond 32 bits are refused too.

The guest cuBLASLt library handles the column-major layouts that PyTorch
uses for biased and unbiased `nn.Linear` and `torch.addmm`, with FP32,
FP16 or BF16 tensors. It supports the default and bias epilogues. Other
epilogues, arbitrary algorithm configuration, fused activations and cuDNN
are outside this test. Use the installed `virtax-gpu-run --torch` wrapper
to keep a wheel's own cuBLASLt from receiving guest handles.

## Test

Run from `worker/gpu` after `make`, on a host with CUDA 13.0. The tests use
less than 1 GiB of GPU memory and only private Unix sockets.

```bash
g++ -std=c++20 -O2 -Wall -Wextra -Wpedantic -Werror -I/usr/local/cuda/include \
    tests/mixed.cpp -L.build/lib -Wl,--enable-new-dtags -Wl,-rpath,"$PWD/.build/lib" \
    -l:libcublas.so.13 -l:libcudart.so.13 -l:libcuda.so.1 -o .build/mixed
LD_LIBRARY_PATH=/usr/local/cuda/lib64 .build/mixed --output .build/mixed-native.bin
python3 tests/run_backend.py .build/virtax-gpud \
    .build/mixed --guest --output .build/mixed-guest.bin
cmp .build/mixed-native.bin .build/mixed-guest.bin
python3 tests/mixed_wire.py .build/virtax-gpud
```

`mixed` compares exact integer products with a CPU reference, checks FP32
accumulation and, with `--guest`, rejected requests. Its output files hold
inexact products in both math modes. Those from NVIDIA's library and from the
guest must be identical. `mixed_wire.py` checks malformed requests, unused
inputs, replay, and that a branch copies only the shared pages that C occupies.

For PyTorch, use the same Python interpreter as in [torch.md](torch.md).

```sh
make test-mixed
make test-lt test-torch TORCH_PYTHON=/path/to/venv/bin/python
```

`test-lt` covers biased linear layers, scaled addition, descriptor lifetime,
bounds, replay and write isolation. `test-torch` runs a two-layer transformer in FP16 and BF16, then trains it for one step
under autocast, and compares the output, loss and every gradient with FP64 on
the CPU.
