#pragma once
#include "../wire.hpp"
#include <cuda.h>
#include <mutex>
#include <new>

namespace vx::guest {
// Serialize driver bookkeeping and RPCs together, including multi-chunk
// transfers. The runtime, BLAS and graphics enter the same lock via vxGpuCall.
__attribute__((visibility("hidden"))) std::mutex &gate();
__attribute__((visibility("hidden"))) void prepare();
__attribute__((visibility("hidden"))) Bytes request(Op op, View data = {});

inline void require(bool ok, CUresult error = CUDA_ERROR_INVALID_VALUE) {
  if (!ok)
    throw error;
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
