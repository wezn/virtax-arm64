// Preloaded only by virtax-gpu-run --torch. The guest has no cuDNN backend, but
// a CUDA wheel selects cuDNN for convolutions, batch normalization and RNNs
// whenever this ATen setting is on, and does not fall back when it fails.
// Report the setting as off, exactly as torch.backends.cudnn.enabled = False
// does. ATen then uses the wheel's own CUDA kernels and cuBLAS, which run on
// the GPU through the other guest libraries. Scripts that turn the setting on
// keep working. Explicit cuDNN calls still return cuDNN's error.
//
// The wheel resolves this public ATen symbol through its GOT, so a preloaded
// definition wins. Nothing here depends on PyTorch's headers or object layout.
namespace at {
class Context {
public:
  __attribute__((visibility("default"))) bool userEnabledCuDNN() const;
};
bool Context::userEnabledCuDNN() const { return false; }
} // namespace at
