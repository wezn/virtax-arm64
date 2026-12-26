// Test-only vxGpuCall transport. Decode the protocol independently and submit
// the operations to NVIDIA's cuBLAS on the real driver context of this thread.
// Build this file as libtest-vx.so with -std=c++20 -fPIC -shared -ldl. In a
// separate test directory, link the guest runtime with the native -lcuda
// and the guest cuBLAS with -l:libcudart.so.13 -ltest-vx -lcuda. Run the
// native NVCC binaries with LD_LIBRARY_PATH set to that directory.
// Never link the bridge into a VM image.
#include "../wire.hpp"
#include <cuda.h>
#include <cublas_v2.h>
#include <dlfcn.h>
#include <cstdio>

namespace {
using namespace vx;

template <class T> T symbol(const char *name) {
  // An absolute path is essential: the executable already has the guest
  // libcublas.so.13 in its link map.
  static void *library = dlopen("/usr/local/cuda/lib64/libcublas.so.13",
                                RTLD_NOW | RTLD_LOCAL | RTLD_DEEPBIND);
  auto fn = library ? dlsym(library, name) : nullptr;
  if (!fn) {
    std::fprintf(stderr, "cuBLAS bridge cannot resolve %s (%s)\n", name, dlerror());
    throw CUDA_ERROR_NOT_INITIALIZED;
  }
  return reinterpret_cast<T>(fn);
}

#define NATIVE(name) symbol<decltype(&name)>(#name)

void check(cublasStatus_t status) {
  if (status != CUBLAS_STATUS_SUCCESS) {
    std::fprintf(stderr, "native cuBLAS returned status %d\n", int(status));
    throw CUDA_ERROR_LAUNCH_FAILED;
  }
}

struct Handle {
  cublasHandle_t h;
  Handle() { check(NATIVE(cublasCreate_v2)(&h)); }
  ~Handle() { NATIVE(cublasDestroy_v2)(h); }
};

void dispatch(Op op, Reader r, void *reply, size_t *size) {
  const bool dot = op == Op::BlasDot;
  valid(dot ? reply && size && *size >= sizeof(float) : !reply && !size);
  Handle handle;
  auto h = handle.h;
  auto number = [&] { return r.value<int>(); };
  auto ptr = [&] { return reinterpret_cast<float *>(r.get()); };
  auto setStream = [&] {
    auto stream = reinterpret_cast<cudaStream_t>(r.get());
    valid(!stream || reinterpret_cast<uintptr_t>(stream) > 2);
    check(NATIVE(cublasSetStream_v2)(h, stream));
  };
  if (op == Op::BlasScale || op == Op::BlasAxpy || dot) {
    int n = number();
    float alpha = dot ? 0.0f : r.f();
    auto x = ptr();
    int dx = number();
    auto y = op == Op::BlasScale ? nullptr : ptr();
    int dy = op == Op::BlasScale ? 0 : number();
    setStream();
    r.end();
    if (dot) {
      float value;
      check(NATIVE(cublasSdot_v2)(h, n, x, dx, y, dy, &value));
      memcpy(reply, &value, sizeof(value));
      *size = sizeof(value);
    } else if (op == Op::BlasScale) {
      check(NATIVE(cublasSscal_v2)(h, n, &alpha, x, dx));
    } else {
      check(NATIVE(cublasSaxpy_v2)(h, n, &alpha, x, dx, y, dy));
    }
  } else if (op == Op::BlasGemm || op == Op::BlasGemmBatched) {
    auto ta = static_cast<cublasOperation_t>(r.u());
    auto tb = static_cast<cublasOperation_t>(r.u());
    int m = number(), n = number(), k = number();
    float alpha = r.f();
    auto a = ptr();
    int lda = number();
    auto b = ptr();
    int ldb = number();
    float beta = r.f();
    auto c = ptr();
    int ldc = number();
    setStream();
    if (op == Op::BlasGemm) {
      r.end();
      check(NATIVE(cublasSgemm_v2)(h, ta, tb, m, n, k, &alpha, a, lda, b, ldb, &beta, c, ldc));
    } else {
      auto sa = r.get(), sb = r.get(), sc = r.get();
      int count = number();
      r.end();
      check(NATIVE(cublasSgemmStridedBatched)(h, ta, tb, m, n, k, &alpha, a, lda, sa, b, ldb,
                                               sb, &beta, c, ldc, sc, count));
    }
  } else {
    throw CUDA_ERROR_NOT_SUPPORTED;
  }
}
} // namespace

extern "C" __attribute__((visibility("default")))
int vxGpuCall(unsigned op, const void *request, size_t bytes, void *reply, size_t *size) {
  try {
    dispatch(static_cast<vx::Op>(op), vx::Reader({static_cast<const vx::Byte *>(request), bytes}),
             reply, size);
    return CUDA_SUCCESS;
  } catch (CUresult error) {
    return error;
  } catch (...) {
    return CUDA_ERROR_INVALID_VALUE;
  }
}
