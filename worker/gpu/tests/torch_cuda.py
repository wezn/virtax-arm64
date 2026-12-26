"""Check eager FP32 forward and backward passes on CUDA. See torch.md."""

import argparse
import ctypes
import json
import os
import secrets
import time
from pathlib import Path


def check_guest(directory):
    # Check the global bindings before importing torch. A wheel can also dlopen
    # private copies of cudart and cuBLAS by absolute path during import.
    process = ctypes.CDLL(None)
    for library, symbol in (
        ("libcuda.so.1", "vxGpuCall"),
        ("libcuda.so.1", "cuInit"),
        ("libcudart.so.13", "__cudaLaunchKernel"),
        ("libcublas.so.13", "cublasGemmEx"),
    ):
        try:
            guest = ctypes.CDLL(directory / library, mode=os.RTLD_NOLOAD)
        except OSError as error:
            raise RuntimeError(f"Preload {directory / library} before Python starts") from error
        expected = ctypes.cast(getattr(guest, symbol), ctypes.c_void_p).value
        actual = ctypes.cast(getattr(process, symbol), ctypes.c_void_p).value
        if actual != expected:
            raise RuntimeError(f"{symbol} did not resolve to {directory / library}")


def publish(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data) + "\n")
    temporary.replace(path)


def run(branch=None):
    import torch

    def check(tensor, expected):
        if not tensor.is_cuda or tensor.dtype != torch.float32:
            raise AssertionError((tensor.device, tensor.dtype))
        # All values are small, exactly representable integers. Transfer only
        # the finished tensors for comparison against hand-computed answers.
        actual = tensor.tolist()
        if actual != expected:
            raise AssertionError(f"expected {expected}, got {actual}")

    x = torch.arange(12, device="cuda", dtype=torch.float32).reshape(4, 3)
    w = torch.arange(6, device="cuda", dtype=torch.float32).reshape(2, 3)
    x = (2 * x - 11).requires_grad_()
    w = (w - 2).requires_grad_()
    scores = x @ w.T
    loss = torch.relu(scores).sum()
    check(scores, [[31, -50], [13, -14], [-5, 22], [-23, 58]])
    check(loss, 124)
    scale = 1
    if branch:
        # The guest retains the autograd graph. A clone must continue it
        # without constructing a new model or uploading its tensors again.
        branch.mkdir()
        tensors = (x, w, scores, loss)
        point = {
            "pid": os.getpid(),
            "nonce": secrets.token_hex(16),
            "pointers": [t.data_ptr() for t in tensors],
            "loss": loss.item(),
        }
        publish(branch / "ready.json", point)
        deadline = time.monotonic() + 900
        while not (branch / "scale").is_file():
            if time.monotonic() >= deadline:
                raise TimeoutError(f"no scale provided in {branch}")
            time.sleep(0.05)
        scale = int((branch / "scale").read_text())
        if scale not in (-1, 1, 2):
            raise ValueError("choose a scale of -1, 1 or 2")
        if point["pointers"] != [t.data_ptr() for t in tensors]:
            raise AssertionError("device pointers changed")
        check(scores, [[31, -50], [13, -14], [-5, 22], [-23, 58]])

    (loss if scale == 1 else loss * scale).backward()
    torch.cuda.synchronize()
    dx = [[-2, -1, 0], [-2, -1, 0], [1, 2, 3], [1, 2, 3]]
    dw = [[-16, -12, -8], [8, 12, 16]]
    check(x.grad, [[value * scale for value in row] for row in dx])
    check(w.grad, [[value * scale for value in row] for row in dw])
    if branch:
        with torch.no_grad():
            w.add_(w.grad, alpha=-1 / 16)
        expected = [
            [3 * i + j - 2 - scale * grad / 16 for j, grad in enumerate(row)]
            for i, row in enumerate(dw)
        ]
        check(w, expected)
        publish(branch / "done.json", dict(point, scale=scale, weights=w.tolist()))
    print(f"PyTorch {torch.__version__} on {torch.cuda.get_device_name()}")
    print("Verified FP32 matrix product, ReLU sum 124 and both gradients")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--guest", type=Path, help="require preloaded Virtax libraries from this directory"
    )
    parser.add_argument(
        "--branch", type=Path, help="create a new directory and wait for a scale before backward"
    )
    args = parser.parse_args()
    if args.guest:
        check_guest(args.guest)
    run(args.branch)
