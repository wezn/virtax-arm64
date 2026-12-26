"""Check convolutions and a small CNN on CUDA against FP64 on the CPU. See conv.md."""

import argparse
import copy
import os
import secrets
import time
from pathlib import Path

import torch_cuda


def network(torch):
    from torch import nn

    # Batch normalization cancels a bias before it, whose gradient would be only rounding.
    return nn.Sequential(
        nn.Conv2d(3, 16, 3, padding=1, bias=False), nn.BatchNorm2d(16), nn.ReLU(), nn.MaxPool2d(2),
        nn.Conv2d(16, 32, 3, stride=2, padding=1, groups=2), nn.ReLU(),
        nn.Conv2d(32, 32, 1), nn.ReLU(), nn.AdaptiveAvgPool2d(2), nn.Flatten(), nn.Linear(128, 10),
    )  # fmt: skip


def close(name, actual, expected, bound):
    if not actual.is_cuda:
        raise AssertionError(f"{name} is on {actual.device}")
    actual, expected = actual.detach().cpu().double(), expected.detach()
    error = float((actual - expected).norm() / expected.norm())
    if not error < bound:  # also catches NaN
        raise AssertionError(f"{name} has relative error {error}, above {bound}")
    return error


def layers(torch):
    """Compare each output, input gradient and parameter gradient."""
    from torch import nn

    single, half, brain = (torch.float32, 1e-5), (torch.float16, 0.004), (torch.bfloat16, 0.03)
    image = (3, 4, 17, 14)
    cases = (
        ("bias", nn.Conv2d(4, 8, 3, padding=1), image, (single, half, brain)),
        ("no bias", nn.Conv2d(4, 8, 3, bias=False), image, (single, half, brain)),
        ("1x1", nn.Conv2d(4, 8, 1), image, (single, half, brain)),
        ("stride", nn.Conv2d(4, 8, (5, 3), stride=(2, 3), padding=(2, 0)), image, (single,)),
        ("dilation", nn.Conv2d(4, 8, 3, dilation=2), image, (single,)),
        ("groups", nn.Conv2d(4, 8, 3, groups=2), image, (single,)),
        ("depthwise", nn.Conv2d(4, 8, 3, groups=4), image, (single,)),
        ("reflect", nn.Conv2d(4, 8, 3, padding=1, padding_mode="reflect"), image, (single,)),
        ("unbatched", nn.Conv2d(4, 8, 3), image[1:], (single,)),
        ("transposed", nn.ConvTranspose2d(4, 8, 3, stride=2), image, (single,)),
        ("1D", nn.Conv1d(4, 8, 3), image[:3], (single,)),
        ("3D", nn.Conv3d(4, 6, 3), (2, 4, 6, 7, 5), (single,)),
    )
    for name, layer, shape, types in cases:
        x = torch.randn(shape, dtype=torch.float64, requires_grad=True)
        reference = copy.deepcopy(layer).double()
        y = reference(x)
        seed = torch.randn_like(y)
        y.backward(seed)
        for dtype, bound in types:
            for layout in (torch.contiguous_format, torch.channels_last):
                if layout == torch.channels_last and len(shape) != 4:
                    continue
                gpu = copy.deepcopy(layer).to("cuda", dtype, memory_format=layout)
                gx = x.detach().to("cuda", dtype, memory_format=layout).requires_grad_()
                gy = gpu(gx)
                gy.backward(seed.to("cuda", dtype))
                label = f"{name} {dtype} {layout}"
                close(label + " output", gy, y, bound)
                close(label + " input gradient", gx.grad, x.grad, bound)
                for (key, p), q in zip(gpu.named_parameters(), reference.parameters()):
                    close(f"{label} {key} gradient", p.grad, q.grad, bound)
    empty = nn.Conv2d(4, 8, 3).cuda()(torch.empty(0, 4, 9, 9, device="cuda"))
    if empty.shape != (0, 8, 7, 7):
        raise AssertionError(empty.shape)
    print(f"Verified {len(cases)} convolution layers and their gradients")


def train(torch):
    """Momentum SGD on the GPU must follow the same steps in FP64."""
    from torch.nn import functional as F

    reference = network(torch).double()
    x, labels = torch.randn(16, 3, 24, 24), torch.arange(16) % 10
    for dtype, bound in ((None, 1e-4), (torch.float16, 0.04), (torch.bfloat16, 0.1)):
        models = copy.deepcopy(reference), copy.deepcopy(reference).float().cuda()
        optimizers = [torch.optim.SGD(m.parameters(), lr=0.05, momentum=0.9) for m in models]
        losses = []
        for _ in range(5):
            for optimizer in optimizers:
                optimizer.zero_grad()
            expected = F.cross_entropy(models[0](x.double()), labels)
            expected.backward()
            with torch.autocast("cuda", dtype=dtype, enabled=dtype is not None):
                loss = F.cross_entropy(models[1](x.cuda()), labels.cuda())
            # A fixed loss scale keeps small FP16 gradients from underflowing.
            (loss * 1024).backward()
            for p in models[1].parameters():
                p.grad /= 1024
            for optimizer in optimizers:
                optimizer.step()
            close("loss", loss, expected, bound)
            losses.append(loss.item())
        if losses[-1] >= losses[0]:
            raise AssertionError(f"the loss did not fall: {losses}")
        # Compare what training changed. The running statistics change far more than the
        # parameters, so a joint error would hide the latter.
        errors = []
        for name in ("parameters", "buffers"):
            initial, expected, actual = (
                torch.cat([v.detach().flatten().double() for v in getattr(m, name)() if v.is_floating_point()])
                for m in (reference, *models)
            )
            errors.append(close(name, actual - initial.cuda(), expected - initial, bound))
        print(f"{dtype or torch.float32} CNN: loss {losses[0]:.4f} to {losses[-1]:.4f}, "
              f"update errors {errors[0]:.2g} (parameters) and {errors[1]:.2g} (running statistics)")


def branch(torch, directory):
    """Wait between forward and backward, so that the machine can be cloned."""
    model = network(torch)
    reference = copy.deepcopy(model).double()
    x = torch.randn(8, 3, 24, 24)
    expected = reference(x.double()).square().mean()
    expected.backward()
    model.cuda()
    loss = model(x.cuda()).square().mean()
    close("loss", loss, expected, 1e-5)
    pointers = lambda: [t.data_ptr() for t in (*model.state_dict().values(), loss)]  # noqa: E731
    point = {"pid": os.getpid(), "nonce": secrets.token_hex(16), "pointers": pointers(), "loss": loss.item()}
    directory.mkdir()
    torch_cuda.publish(directory / "ready.json", point)
    deadline = time.monotonic() + 900
    while not (directory / "scale").is_file():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"no scale provided in {directory}")
        time.sleep(0.05)
    scale = int((directory / "scale").read_text())
    if scale not in (-1, 1, 2):
        raise ValueError("choose a scale of -1, 1 or 2")
    (loss * scale).backward()
    worst = max(
        close(f"{name} gradient", p.grad, scale * q.grad, 1e-5)
        for (name, p), q in zip(model.named_parameters(), reference.parameters())
    )
    # The graph must have used the captured buffers, not reallocated ones.
    if point["pointers"] != pointers():
        raise AssertionError("device pointers changed")
    torch_cuda.publish(directory / "done.json", dict(point, scale=scale, worst_gradient_error=worst))


def run(guest, directory):
    import torch

    torch.manual_seed(7)
    # Training scripts often set these. Neither may select cuDNN in the guest.
    torch.backends.cudnn.enabled = True
    torch.backends.cudnn.benchmark = True
    # Only for a native run. cuDNN otherwise rounds some FP32 inputs to TF32.
    torch.backends.cudnn.allow_tf32 = False
    if guest and torch.backends.cudnn.enabled:
        raise AssertionError("this wheel did not use libvirtax_torch.so.1")
    if directory:
        return branch(torch, directory)
    layers(torch)
    train(torch)
    if guest:
        # A direct request for cuDNN must fail rather than appear to work.
        x, w = torch.ones(1, 1, 3, 3, device="cuda"), torch.ones(1, 1, 3, 3, device="cuda")
        try:
            torch.cudnn_convolution(x, w, (0, 0), (1, 1), (1, 1), 1, False, False, False)
        except RuntimeError as error:
            if "cuDNN" not in str(error):
                raise
        else:
            raise AssertionError("cuDNN unexpectedly ran in the guest")
    print(f"PyTorch {torch.__version__} on {torch.cuda.get_device_name()}, "
          f"{torch.cuda.max_memory_reserved() >> 20} MiB reserved")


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
        torch_cuda.check_guest(args.guest)
    run(args.guest, args.branch)
