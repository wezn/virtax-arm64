"""Check FP16 and BF16 PyTorch inference and training on CUDA. See mixed.md."""

import argparse
import math
from pathlib import Path

import torch_cuda


def build(torch):
    from torch import nn
    from torch.nn import functional as F

    class Linear(nn.Linear):
        # nn.Linear with a bias uses cuBLASLt, which guests do not support.
        def forward(self, x):
            return x @ self.weight.T + self.bias

    class Block(nn.Module):
        def __init__(self, width, heads):
            super().__init__()
            self.heads = heads
            self.norms = nn.ModuleList(nn.LayerNorm(width) for _ in range(2))
            self.qkv = nn.Linear(width, 3 * width, bias=False)
            self.out = nn.Linear(width, width, bias=False)
            self.up, self.down = Linear(width, 4 * width), Linear(4 * width, width)

        def attention(self, x):
            q, k, v = self.qkv(x).unflatten(-1, (3, self.heads, -1)).permute(2, 0, 3, 1, 4)
            scores = q @ k.transpose(-1, -2) / math.sqrt(q.shape[-1])
            return self.out((scores.softmax(-1) @ v).transpose(1, 2).flatten(2))

        def forward(self, x):
            x = x + self.attention(self.norms[0](x))
            return x + self.down(F.gelu(self.up(self.norms[1](x))))

    torch.manual_seed(5)
    return nn.Sequential(Block(256, 4), Block(256, 4), nn.LayerNorm(256), Linear(256, 32))


def run():
    import copy

    import torch
    from torch.nn import functional as F

    def error(actual, expected):
        if not actual.is_cuda:
            raise AssertionError(actual.device)
        actual = actual.detach().cpu().double()
        return float((actual - expected).norm() / expected.norm())

    def close(name, actual, expected, bound):
        value = error(actual, expected)
        if not value < bound:  # also catches NaN
            raise AssertionError(f"{name} has relative error {value}, above {bound}")
        return value

    model = build(torch)
    x = torch.randn(4, 64, 256)
    labels = torch.arange(4 * 64) % 32
    reference = copy.deepcopy(model).double()
    expected = reference(x.double())
    expected_loss = F.cross_entropy(expected.flatten(0, 1), labels)
    expected_loss.backward()
    expected = expected.detach()

    # The unit roundoffs are 2^-11 and 2^-8.
    for dtype, bound in ((torch.float16, 0.004), (torch.bfloat16, 0.03)):
        with torch.inference_mode():
            network = copy.deepcopy(model).to("cuda", dtype)
            result = network(x.to("cuda", dtype))
        if result.dtype != dtype:
            raise AssertionError(result.dtype)
        inference = close("inference", result, expected, bound)

        network = copy.deepcopy(model).cuda()
        with torch.autocast("cuda", dtype=dtype):
            result = network(x.cuda())
            loss = F.cross_entropy(result.float().flatten(0, 1), labels.cuda())
        # A fixed loss scale keeps small FP16 gradients from underflowing.
        (loss * 1024).backward()
        close("loss", loss, expected_loss.detach(), bound)
        gradients = max(
            close(name, p.grad / 1024, q.grad, 5 * bound)
            for (name, p), q in zip(network.named_parameters(), reference.parameters())
        )
        print(f"{dtype} relative errors: inference {inference:.2g}, worst gradient {gradients:.2g}")
    print(f"PyTorch {torch.__version__} on {torch.cuda.get_device_name()}")
    print("Verified FP16 and BF16 transformer inference and autocast gradients")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--guest", type=Path, help="require preloaded Virtax libraries from this directory"
    )
    args = parser.parse_args()
    if args.guest:
        torch_cuda.check_guest(args.guest)
    run()
