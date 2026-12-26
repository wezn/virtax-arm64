#include "blas.hpp"

#include <map>
#include <mutex>
#include <sys/uio.h>
#include <unistd.h>

#if __has_include("client.hpp")
#include "client.hpp"
#else
extern "C" int vxGpuCall(unsigned op, const void *request, size_t requestSize,
                          void *reply, size_t *replySize);
#endif

namespace vx::blas {
namespace {
std::mutex mutex;
std::map<cublasHandle_t, State> handles;
// Never dereference an application-supplied opaque token or recycle a stale one.
uintptr_t nextHandle = 0xB1A500000000ULL;

State &lookup(cublasHandle_t h) {
  auto it = handles.find(h);
  require(it != handles.end(), CUBLAS_STATUS_NOT_INITIALIZED);
  unsigned long long id;
  check(cuCtxGetId(it->second.context, &id));
  require(id == it->second.contextId, CUBLAS_STATUS_NOT_INITIALIZED);
  return it->second;
}

CUcontext current() {
  // Use the same primary-context retain as the runtime, including when
  // cublasCreate is the application's first CUDA call.
  check(cudaFree(nullptr));
  CUcontext ctx;
  check(cuCtxGetCurrent(&ctx));
  require(ctx, CUBLAS_STATUS_NOT_INITIALIZED);
  return ctx;
}

template <class Fn> cublasStatus_t access(cublasHandle_t h, Fn fn) {
  return guarded([&] {
    std::lock_guard guard(mutex);
    fn(lookup(h));
  });
}

// A host-mode scalar must actually be accessible in the guest. As in the
// driver copy path, an invalid address yields an error instead of a SIGSEGV.
void hostScalar(void *host, float &value, bool write) {
  require(host);
  iovec local{&value, sizeof(value)}, remote{host, sizeof(value)};
  ssize_t n;
  do {
    n = write ? process_vm_writev(getpid(), &local, 1, &remote, 1, 0)
              : process_vm_readv(getpid(), &local, 1, &remote, 1, 0);
  } while (n < 0 && errno == EINTR);
  require(n == sizeof(value));
}
} // namespace

void check(CUresult result) {
  switch (result) {
  case CUDA_SUCCESS: return;
  case CUDA_ERROR_OUT_OF_MEMORY: throw CUBLAS_STATUS_ALLOC_FAILED;
  case CUDA_ERROR_NOT_INITIALIZED:
  case CUDA_ERROR_DEINITIALIZED:
  case CUDA_ERROR_NO_DEVICE:
  case CUDA_ERROR_INVALID_CONTEXT:
  case CUDA_ERROR_CONTEXT_IS_DESTROYED: throw CUBLAS_STATUS_NOT_INITIALIZED;
  case CUDA_ERROR_INVALID_VALUE:
  case CUDA_ERROR_INVALID_DEVICE:
  case CUDA_ERROR_NOT_FOUND:
  case CUDA_ERROR_INVALID_HANDLE: throw CUBLAS_STATUS_INVALID_VALUE;
  case CUDA_ERROR_NOT_SUPPORTED: throw CUBLAS_STATUS_NOT_SUPPORTED;
  case CUDA_ERROR_NO_BINARY_FOR_GPU: throw CUBLAS_STATUS_ARCH_MISMATCH;
  case CUDA_ERROR_MAP_FAILED:
  case CUDA_ERROR_NOT_MAPPED: throw CUBLAS_STATUS_MAPPING_ERROR;
  case CUDA_ERROR_UNKNOWN: throw CUBLAS_STATUS_INTERNAL_ERROR;
  default: throw CUBLAS_STATUS_EXECUTION_FAILED;
  }
}

State state(cublasHandle_t h) {
  State s;
  {
    std::lock_guard guard(mutex);
    s = lookup(h);
  }
  require(current() == s.context, CUBLAS_STATUS_NOT_INITIALIZED);
  s.validateStream(s.stream);
  return s;
}

void State::validateStream(cudaStream_t s) const {
  if (address(s) > 2) {
    CUcontext owner;
    check(cuStreamGetCtx(s, &owner));
    require(owner == context);
  }
}

u64 State::streamId() const {
  // The driver maps both CUDA stream sentinels to the wire default.
  return address(stream) <= 2 ? 0 : address(stream);
}

void deviceRange(const void *p, size_t bytes) {
  require(p);
  // Some drivers also return address ranges for registered host allocations.
  // Such a buffer cannot be used as a v1 device pointer.
  CUmemorytype type;
  check(cuPointerGetAttribute(&type, CU_POINTER_ATTRIBUTE_MEMORY_TYPE, address(p)));
  require(type == CU_MEMORYTYPE_DEVICE);
  CUdeviceptr base;
  size_t size;
  check(cuMemGetAddressRange(&base, &size, address(p)));
  require(address(p) >= base && bytes <= size && address(p) - base <= size - bytes);
}

float State::scalar(const void *p) const {
  float value;
  if (mode == CUBLAS_POINTER_MODE_DEVICE) {
    deviceRange(p, sizeof(value));
    check(cudaMemcpyAsync(&value, p, sizeof(value), cudaMemcpyDeviceToHost, stream));
    check(cudaStreamSynchronize(stream));
  } else {
    hostScalar(const_cast<void *>(p), value, false);
  }
  return value;
}

void State::result(void *p, float value) const {
  if (mode == CUBLAS_POINTER_MODE_DEVICE) {
    deviceRange(p, sizeof(value));
    check(cudaMemcpyAsync(p, &value, sizeof(value), cudaMemcpyHostToDevice, stream));
    check(cudaStreamSynchronize(stream));
  } else {
    hostScalar(p, value, true);
  }
}

void send(Op op, const Packet &packet, float *reply) {
  size_t bytes = reply ? sizeof(*reply) : 0;
  check(static_cast<CUresult>(vxGpuCall(static_cast<unsigned>(op), packet.data.data(),
                                        packet.data.size(), reply, reply ? &bytes : nullptr)));
  require(!reply || bytes == sizeof(*reply), CUBLAS_STATUS_INTERNAL_ERROR);
}
} // namespace vx::blas

using namespace vx::blas;
#pragma GCC visibility push(default)
extern "C" {
cublasStatus_t cublasCreate(cublasHandle_t *out) {
  return guarded([&] {
    require(out);
    *out = nullptr;
    State s{current()};
    check(cuCtxGetId(s.context, &s.contextId));
    std::lock_guard guard(mutex);
    auto handle = reinterpret_cast<cublasHandle_t>(nextHandle++);
    handles.emplace(handle, s);
    *out = handle;
  });
}

cublasStatus_t cublasDestroy(cublasHandle_t h) {
  return guarded([&] {
    std::lock_guard guard(mutex);
    require(handles.erase(h), CUBLAS_STATUS_NOT_INITIALIZED);
  });
}

cublasStatus_t cublasGetVersion(cublasHandle_t h, int *version) {
  return access(h, [&](State &) {
    require(version);
    *version = CUBLAS_VERSION;
  });
}

cublasStatus_t cublasGetProperty(libraryPropertyType property, int *value) {
  if (!value)
    return CUBLAS_STATUS_INVALID_VALUE;
  switch (property) {
  case MAJOR_VERSION: *value = CUBLAS_VER_MAJOR; break;
  case MINOR_VERSION: *value = CUBLAS_VER_MINOR; break;
  case PATCH_LEVEL: *value = CUBLAS_VER_PATCH; break;
  default: return CUBLAS_STATUS_INVALID_VALUE;
  }
  return CUBLAS_STATUS_SUCCESS;
}

size_t cublasGetCudartVersion() { return CUDART_VERSION; }

const char *cublasGetStatusName(cublasStatus_t status) {
  switch (status) {
#define STATUS(name) case CUBLAS_STATUS_##name: return "CUBLAS_STATUS_" #name
    STATUS(SUCCESS);
    STATUS(NOT_INITIALIZED);
    STATUS(ALLOC_FAILED);
    STATUS(INVALID_VALUE);
    STATUS(ARCH_MISMATCH);
    STATUS(MAPPING_ERROR);
    STATUS(EXECUTION_FAILED);
    STATUS(INTERNAL_ERROR);
    STATUS(NOT_SUPPORTED);
    STATUS(LICENSE_ERROR);
#undef STATUS
  default: return "CUBLAS_STATUS_UNKNOWN";
  }
}

const char *cublasGetStatusString(cublasStatus_t status) {
  switch (status) {
  case CUBLAS_STATUS_SUCCESS: return "success";
  case CUBLAS_STATUS_NOT_INITIALIZED: return "invalid handle or context";
  case CUBLAS_STATUS_ALLOC_FAILED: return "resource allocation failed";
  case CUBLAS_STATUS_INVALID_VALUE: return "invalid argument";
  case CUBLAS_STATUS_ARCH_MISMATCH: return "unsupported GPU architecture";
  case CUBLAS_STATUS_MAPPING_ERROR: return "memory mapping failed";
  case CUBLAS_STATUS_EXECUTION_FAILED: return "GPU execution failed";
  case CUBLAS_STATUS_INTERNAL_ERROR: return "internal error";
  case CUBLAS_STATUS_NOT_SUPPORTED: return "operation not supported";
  case CUBLAS_STATUS_LICENSE_ERROR: return "license error";
  default: return "unknown cuBLAS status";
  }
}

cublasStatus_t cublasSetStream(cublasHandle_t h, cudaStream_t stream) {
  return access(h, [&](State &s) {
    s.validateStream(stream);
    s.stream = stream;
  });
}

cublasStatus_t cublasGetStream(cublasHandle_t h, cudaStream_t *stream) {
  return access(h, [&](State &s) {
    require(stream);
    *stream = s.stream;
  });
}

cublasStatus_t cublasSetPointerMode(cublasHandle_t h, cublasPointerMode_t mode) {
  return access(h, [&](State &s) {
    require(mode == CUBLAS_POINTER_MODE_HOST || mode == CUBLAS_POINTER_MODE_DEVICE);
    s.mode = mode;
  });
}

cublasStatus_t cublasGetPointerMode(cublasHandle_t h, cublasPointerMode_t *mode) {
  return access(h, [&](State &s) {
    require(mode);
    *mode = s.mode;
  });
}

cublasStatus_t cublasGetMathMode(cublasHandle_t h, cublasMath_t *mode) {
  return access(h, [&](State &s) {
    require(mode);
    *mode = s.math;
  });
}

cublasStatus_t cublasSetMathMode(cublasHandle_t h, cublasMath_t mode) {
  // The one flag concerns products with 16-bit outputs, which carry it to the
  // host. It cannot affect the FP32 routines. Other modes change their results.
  return access(h, [&](State &s) {
    require(mode == CUBLAS_DEFAULT_MATH ||
                mode == CUBLAS_MATH_DISALLOW_REDUCED_PRECISION_REDUCTION,
            CUBLAS_STATUS_NOT_SUPPORTED);
    s.math = mode;
  });
}

cublasStatus_t cublasGetAtomicsMode(cublasHandle_t h, cublasAtomicsMode_t *mode) {
  return access(h, [&](State &) {
    require(mode);
    *mode = CUBLAS_ATOMICS_NOT_ALLOWED;
  });
}

cublasStatus_t cublasSetAtomicsMode(cublasHandle_t h, cublasAtomicsMode_t mode) {
  return access(h, [&](State &) {
    require(mode == CUBLAS_ATOMICS_NOT_ALLOWED, CUBLAS_STATUS_NOT_SUPPORTED);
  });
}

cublasStatus_t cublasSetWorkspace(cublasHandle_t h, void *workspace, size_t bytes) {
  return access(h, [&](State &) {
    require(!workspace && !bytes, CUBLAS_STATUS_NOT_SUPPORTED);
  });
}
} // extern "C"
#pragma GCC visibility pop
