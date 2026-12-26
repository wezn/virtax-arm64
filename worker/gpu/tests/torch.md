# Eager PyTorch CUDA and a fork during training

The test covers eager FP32 on Linux ARM64 with Python 3.12, PyTorch
2.15.0+cu132, the CUDA 13.0 guest ABI and an NVIDIA GB10. Use a CUDA wheel
with all its normal dependencies, including cuBLASLt. The guest bundle does
not include Python, PyTorch or those dependencies.

## Check the build on the host

Run these commands in `worker/gpu`. Set `python` to a CUDA wheel's interpreter.
The backend tests include `torch_abi`, which checks optional symbols, stream
priorities, capture modes and error handling without a Python environment.
`test-torch` starts a private GPU daemon and uses the guest libraries over
a Unix socket. The final command checks the same arithmetic on native CUDA.

```sh
python=/path/to/venv/bin/python
make -j4 test-backend
make test-torch TORCH_PYTHON="$python"
"$python" -B tests/torch_cuda.py
```

The program creates CUDA tensors with `arange`, computes a matrix product,
applies ReLU and sums the outputs. It checks the scores, a loss of 124 and
both gradients against exact integer values. It also checks the global
driver, launch and GEMM bindings when passed `--guest`.

## Fork after the forward pass in a VM

Use a running Ubuntu 24.04 ARM64 guest named `train` on a trusted
`--vgpu` network. Install the CUDA wheel in that guest first and set the
interpreter path below. Allow several GiB of disk for the wheel. This
example expects a root shell with coreutils and a new `/tmp/graph` directory
created by the program. Run the commands on the host. The machine's main
process must stay alive, as in the [guest setup](../BUILD.md).

```sh
vx-gpu guest install train --test
vx-gpu machine fs write train /tmp/torch_cuda.py --input tests/torch_cuda.py
vx-gpu exec --no-terminal train -- /bin/sh -ec '
  nohup /opt/virtax-gpu/bin/virtax-gpu-run --torch /opt/venv/bin/python \
    -Bu /tmp/torch_cuda.py --guest /opt/virtax-gpu/lib --branch /tmp/graph \
    </dev/null >/tmp/train.log 2>&1 &
  pid=$!
  until test -f /tmp/graph/ready.json; do
    kill -0 "$pid" || { cat /tmp/train.log; exit 1; }
    sleep .1
  done
  cat /tmp/graph/ready.json'
vx-gpu machine capture train --name forward
vx-gpu clone forward other
vx-gpu device other
```

Both copies now have a live Python interpreter, the autograd graph, the
input tensors and the product on the GPU. Neither branch has run backward.
Choose different multipliers for the loss. Supply one of -1, 1 or 2 within
15 minutes. Use rename to publish each file atomically.

```sh
vx-gpu exec --no-terminal train -- /bin/sh -ec 'cd /tmp/graph; echo 2 > next; mv next scale'
vx-gpu exec --no-terminal other -- /bin/sh -ec 'cd /tmp/graph; echo -1 > next; mv next scale'
for vm in train other; do
  vx-gpu exec --no-terminal "$vm" -- /bin/sh -ec '
    for i in $(seq 1 300); do
      if test -s /tmp/graph/done.json; then cat /tmp/graph/done.json; exit 0; fi
      sleep .1
    done
    cat /tmp/train.log; exit 1'
done
```

The JSON results must have the same PID, process nonce, device pointers and
loss. Each branch checks both gradients and updates the weights with a step
size of 1/16. The first row becomes `[0, 0.5, 1]` with scale 2 and
`[-3, -1.75, -0.5]` with scale -1. The example leaves the original machine,
snapshot and clone in the catalog.

## Limits

* `virtax-gpu-run --torch` preloads the guest driver, runtime, cuBLAS and cuBLASLt in
  the target process, and a library that [replaces cuDNN with ATen's kernels](conv.md). A wheel's DT_RPATH can otherwise select its own
  libraries. The wrapper sets `CUBLAS_WORKSPACE_CONFIG=:0:0` because the
  host backend manages its own cuBLAS scratch space.
* The driver reports the GPU's priority range and each stream's effective
  priority. The backend still completes requests synchronously.
* This check covers eager FP32 with default math. It does not exercise
  convolutions (see [conv.md](conv.md)), TF32, mixed precision, graph capture, cross-process handles or
  runtime library loading. Optional unsupported imports return errors.
  Other wheels may require additional APIs or kernel images.
