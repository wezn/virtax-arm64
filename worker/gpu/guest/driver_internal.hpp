#pragma once
#include "../wire.hpp"
#include <cuda.h>
#include <mutex>
#include <new>
#include <sys/uio.h>
#include <unistd.h>

namespace vx::guest {
// Serialize driver bookkeeping and RPCs together, including multi-chunk
// transfers. The runtime, BLAS and graphics enter the same lock via vxGpuCall.
__attribute__((visibility("hidden"))) std::mutex &gate();
__attribute__((visibility("hidden"))) void prepare();
__attribute__((visibility("hidden"))) bool captureBlas(Op op, View bytes);
__attribute__((visibility("hidden"))) Bytes request(Op op, View data = {});

inline void require(bool ok, CUresult error = CUDA_ERROR_INVALID_VALUE) {
  if (!ok)
    throw error;
}

// The guest kernel enables CROSS_MEMORY_ATTACH. Copying from our own address
// space lets the kernel report inaccessible host memory as EFAULT instead of
// turning a bad unified address into a guest process crash.
inline void copyHost(void *dst, const void *src, size_t bytes, CUresult error = CUDA_ERROR_INVALID_VALUE) {
  iovec local{dst, bytes}, remote{const_cast<void *>(src), bytes};
  ssize_t n;
  do {
    n = process_vm_readv(getpid(), &local, 1, &remote, 1, 0);
  } while (n < 0 && errno == EINTR);
  require(n >= 0 && static_cast<size_t>(n) == bytes, error);
}

template <class F> CUresult guarded(F fn) noexcept {
  try {
    std::lock_guard lock(gate());
    prepare();
    fn();
    return CUDA_SUCCESS;
  } catch (CUresult error) {
    return error;
  } catch (const std::bad_alloc &) {
    return CUDA_ERROR_OUT_OF_MEMORY;
  } catch (const std::invalid_argument &) {
    return CUDA_ERROR_INVALID_VALUE;
  } catch (...) {
    return CUDA_ERROR_UNKNOWN;
  }
}
} // namespace vx::guest
