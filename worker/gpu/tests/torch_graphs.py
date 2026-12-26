"""Exercise the public PyTorch capture context and graph-private allocator."""
import torch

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
for value in (2, 3):
    g.replay()
    assert x[0, 0].item() == value
    assert y.cpu().eq(16 * value**2 + 3).all()
print(torch.__version__, "CUDA graph replay passed")
