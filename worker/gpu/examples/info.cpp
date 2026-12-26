// Check that the guest libraries load together, then describe the GPU.
// Usage: virtax-gpu-info [--load-only]
#include <cuda.h>
#include <dlfcn.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <initializer_list>

#define NAME(fn) #fn
// CUDA's header maps public names to versioned symbols. Expand those first.
#define CALL(fn, ...) check(symbol<decltype(&fn)>(driver, NAME(fn))(__VA_ARGS__), NAME(fn))

namespace {
void check(CUresult status, const char *name) {
  if (status != CUDA_SUCCESS) {
    std::fprintf(stderr, "%s returned %d\n", name, int(status));
    if (status == CUDA_ERROR_NO_DEVICE)
      std::fprintf(stderr, "No GPU backend answered. Is this machine on a --vgpu network?\n");
    std::exit(1);
  }
}

template <class T> T symbol(void *library, const char *name) {
  auto address = dlsym(library, name);
  if (!address) {
    std::fprintf(stderr, "%s\n", dlerror());
    std::exit(1);
  }
  return reinterpret_cast<T>(address);
}
} // namespace

int main(int argc, char **argv) {
  const bool loadOnly = argc == 2 && !std::strcmp(argv[1], "--load-only");
  if (argc > 1 && !loadOnly) {
    std::fprintf(stderr, "usage: virtax-gpu-info [--load-only]\n");
    return 2;
  }
  void *driver = nullptr;
  for (auto name : {"libvirtax_torch.so.1", "libEGL.so.1", "libGLESv2.so.2", "libcublasLt.so.13", "libcublas.so.13",
                    "libcudart.so.13", "libcuda.so.1"}) {
    driver = dlopen(name, RTLD_NOW | RTLD_LOCAL);
    if (!driver) {
      std::fprintf(stderr, "%s\n", dlerror());
      return 1;
    }
  }
  // NVIDIA's own driver has no such symbol.
  symbol<void *>(driver, "vxGpuCall");
  if (loadOnly)
    return 0;

  CUdevice device;
  char name[256];
  size_t bytes;
  int version;
  CALL(cuInit, 0);
  CALL(cuDeviceGet, &device, 0);
  CALL(cuDeviceGetName, name, sizeof name, device);
  CALL(cuDeviceTotalMem, &bytes, device);
  CALL(cuDriverGetVersion, &version);
  std::printf("%s, %.1f GiB available to this machine, CUDA %d.%d\n", name, bytes / 1073741824.0,
              version / 1000, version % 1000 / 10);
}
