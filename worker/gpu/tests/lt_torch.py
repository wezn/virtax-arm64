"""Run with virtax-gpu-run --torch under tests/run_backend.py."""

import ctypes
import os
import warnings
from pathlib import Path

from torch_cuda import check_guest

directory = Path(os.environ["LD_LIBRARY_PATH"].split(":")[0])
check_guest(directory)
lt = ctypes.CDLL(directory / "libcublasLt.so.13", mode=os.RTLD_NOLOAD)
assert ctypes.cast(lt.cublasLtMatmul, ctypes.c_void_p).value == ctypes.cast(
    ctypes.CDLL(None).cublasLtMatmul, ctypes.c_void_p
).value

# Rejected layout changes and stale descriptor tokens must stay in the guest.
lt.cublasLtMatrixLayoutCreate.argtypes = [
    ctypes.POINTER(ctypes.c_void_p), ctypes.c_int, ctypes.c_uint64, ctypes.c_uint64, ctypes.c_int64
]
lt.cublasLtMatrixLayoutSetAttribute.argtypes = [
    ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, ctypes.c_size_t
]
layout = ctypes.c_void_p()
assert lt.cublasLtMatrixLayoutCreate(ctypes.byref(layout), 0, 2, 2, 2) == 0
order = ctypes.c_int(1)  # CUBLASLT_ORDER_ROW
assert lt.cublasLtMatrixLayoutSetAttribute(layout, 1, ctypes.byref(order), 4) == 15
assert lt.cublasLtMatrixLayoutDestroy(layout) == 0
assert lt.cublasLtMatrixLayoutDestroy(layout) == 7

import torch

warnings.filterwarnings("error", message="gemm_and_bias error.*")

torch.manual_seed(42)
for dtype in (torch.float32, torch.float16, torch.bfloat16):
    layer = torch.nn.Linear(32, 16, dtype=dtype)
    x = torch.randn(8, 32, dtype=dtype)
    with torch.no_grad(), torch.cuda.stream(torch.cuda.Stream()):
        w, bias = layer.weight.clone(), layer.bias.clone()
        expected = layer(x)
        gpu = layer.cuda()
        torch.testing.assert_close(gpu(x.cuda()).cpu(), expected)
        for matrix in (w.t(), w.t().contiguous()):
            for source in (bias, bias.expand(8, 16).contiguous()):
                for alpha, beta in ((1, 1), (0.5, -2)):
                    args = dict(alpha=alpha, beta=beta)
                    expected = torch.addmm(source, x, matrix, **args)
                    actual = torch.addmm(source.cuda(), x.cuda(), matrix.cuda(), **args)
                    torch.testing.assert_close(actual.cpu(), expected)

    layer = torch.nn.Linear(7, 5, dtype=dtype)
    x = torch.randn(3, 7, dtype=dtype, requires_grad=True)
    y = layer(x)
    y.sum().backward()
    grads = [t.grad.clone() for t in (x, layer.weight, layer.bias)]
    layer.zero_grad()
    gpu_x = x.detach().cuda().requires_grad_()
    gpu_y = layer.cuda()(gpu_x)
    gpu_y.sum().backward()
    torch.testing.assert_close(gpu_y.cpu(), y)
    for actual, expected in zip((gpu_x.grad, layer.weight.grad, layer.bias.grad), grads):
        torch.testing.assert_close(actual.cpu(), expected)
    torch.cuda.synchronize()
    print(torch.__version__, dtype, "OK")
