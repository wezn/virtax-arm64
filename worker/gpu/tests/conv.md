# Convolutions in PyTorch

`virtax-gpu-run --torch` runs unmodified `torch.nn.Conv2d` models on the GPU,
forward and backward. It uses the convolution kernels in the PyTorch wheel. It
does not virtualize cuDNN.

## How it works

A CUDA wheel has two GPU implementations of convolution, cuDNN and ATen's own
CUDA kernels with cuBLAS products. It picks cuDNN whenever
`torch.backends.cudnn.enabled` is true and does not fall back if cuDNN fails.
In the guest cuDNN fails with `CUDNN_STATUS_NOT_INITIALIZED`. With the setting
off, every layer below runs correctly with the operations that the backend
already has.

The wrapper therefore preloads `libvirtax_torch.so.1`. It defines one public
ATen function, `at::Context::userEnabledCuDNN()`, which returns false. This is
the same as setting `torch.backends.cudnn.enabled = False` in the script. That
property reads false in the guest, even after a script sets it to true. Batch
normalization and RNNs use ATen's kernels for the same reason.

Nothing runs on the CPU in place of the GPU. The backend needs no cuDNN, there
is no new protocol operation, and a checkpoint holds only the allocations and
modules it already did. An explicit call such as `torch.cudnn_convolution`
still fails with cuDNN's error.

## Test

Run in `worker/gpu` on a host with the GPU. The tests use less than 1 GiB of
GPU memory and private Unix sockets.

```sh
python=/path/to/venv/bin/python
make test-conv TORCH_PYTHON="$python"
"$python" -B tests/conv_torch.py   # the same checks on native cuDNN
```

`conv_torch.py` compares outputs, input gradients and parameter gradients with
FP64 on the CPU. It covers bias, 1x1, stride, dilation, groups, depthwise,
reflection padding, unbatched and empty inputs, channels-last tensors,
transposed, 1D and 3D convolutions in FP32, and three Conv2d layers in FP16 and
BF16. It then trains a CNN with batch normalization for five steps in FP32 and
under FP16 and BF16 autocast, and compares the updates.

`conv_restore.py` captures the backend after a CNN's forward pass, stops it,
starts another from the saved file and runs backward there. It checks every
gradient, the device pointers and that the new backend launched the kernels.

For a real fork in a VM, follow [torch.md](torch.md) with `conv_torch.py` in
place of `torch_cuda.py`. Copy both files to the same directory in the guest.
`--branch` writes `ready.json`, waits for `scale` and writes `done.json`.

## Limits

* This is slower than cuDNN. ATen sends one product and one or more kernels per
  image and layer, and each is a round trip to the backend. A training step of a
  two-layer CNN on 32x32 images took the following times on a GB10, over a Unix
  socket. A VM adds the cost of vsock.

  | Batch | Native cuDNN | Native ATen | Guest |
  | --- | --- | --- | --- |
  | 8 | 1.4 ms | 1.4 ms | 21 ms |
  | 32 | 1.3 ms | 4.4 ms | 47 ms |
  | 128 | 3.6 ms | 21 ms | 133 ms |

* FP64 convolutions fail, because the guest cuBLAS has no FP64 products.
* The preload relies on the wheel resolving `userEnabledCuDNN` dynamically, as
  PyTorch 2.15.0+cu132 for ARM64 does. The test checks this. With a wheel that
  does not, convolutions fail with cuDNN's error as before. Set
  `torch.backends.cudnn.enabled = False` in the script there.
* Programs that embed libtorch need the same `--torch` wrapper. Statically
  linked builds are not covered.
