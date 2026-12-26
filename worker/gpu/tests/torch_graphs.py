"""Exercise the public PyTorch capture context and graph-private allocator."""
import argparse
import os
import secrets
import time
from pathlib import Path

import torch_cuda

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--branch", type=Path, help="wait here after capture for a branch-specific scale")
parser.add_argument("--guest", type=Path, help="check guest library bindings before loading PyTorch")
args = parser.parse_args()
if args.guest:
    torch_cuda.check_guest(args.guest)

import torch  # noqa: E402

s = torch.cuda.Stream()
x = torch.ones((16, 16), device="cuda")
s.wait_stream(torch.cuda.current_stream())
with torch.cuda.stream(s):
    for _ in range(3):
        y = x @ x
        y.add_(3)
torch.cuda.current_stream().wait_stream(s)
result = torch.full_like(x, -1)
g = torch.cuda.CUDAGraph()
with torch.cuda.graph(g, stream=s):
    assert torch.cuda.is_current_stream_capturing()
    x.add_(1)
    torch.mm(x, x, out=result)
    y = result + 3
assert x[0, 0].item() == 1
assert result.cpu().eq(-1).all()


def pointers():
    return [t.data_ptr() for t in (x, result, y)]


scale = 1
if args.branch:
    point = {"pid": os.getpid(), "nonce": secrets.token_hex(16), "pointers": pointers()}
    args.branch.mkdir()
    torch_cuda.publish(args.branch / "ready.json", point)
    deadline = time.monotonic() + 900
    while not (args.branch / "scale").is_file():
        if time.monotonic() >= deadline:
            raise TimeoutError("no graph input supplied")
        time.sleep(0.05)
    scale = int((args.branch / "scale").read_text())
    if scale not in (-1, 1, 2):
        raise ValueError("choose a scale of -1, 1 or 2")
    x.fill_(scale)

for value in (scale + 1, scale + 2):
    g.replay()
    assert x.cpu().eq(value).all()
    assert result.cpu().eq(16 * value**2).all()
    assert y.cpu().eq(16 * value**2 + 3).all()
if args.branch:
    if pointers() != point["pointers"]:
        raise AssertionError("graph tensor addresses changed")
    torch_cuda.publish(args.branch / "done.json", dict(point, scale=scale, output=y[0, 0].item()))
print(torch.__version__, "CUDA graph replay passed")
