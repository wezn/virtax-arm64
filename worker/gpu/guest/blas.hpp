#pragma once

#include "../wire.hpp"
#include <cuda.h>
#include <cuda_runtime_api.h>
#include <cublas_v2.h>

#include <climits>
#include <new>

namespace vx::blas {
inline void require(bool ok, cublasStatus_t status = CUBLAS_STATUS_INVALID_VALUE) {
  if (!ok)
    throw status;
}

void check(CUresult result);
inline void check(cudaError_t error) { check(static_cast<CUresult>(error)); }

// Never propagate a C++ exception through a cuBLAS entry point.
template <class Fn> cublasStatus_t guarded(Fn fn) noexcept {
  try {
    fn();
    return CUBLAS_STATUS_SUCCESS;
  } catch (cublasStatus_t status) {
    return status;
  } catch (const std::bad_alloc &) {
    return CUBLAS_STATUS_ALLOC_FAILED;
  } catch (...) {
    return CUBLAS_STATUS_INTERNAL_ERROR;
  }
}

inline u64 address(const void *p) { return reinterpret_cast<uintptr_t>(p); }

// v1 carries signed 32-bit dimensions, including for _64 callers.
inline int dimension(int64_t n) {
  require(n >= 0);
  require(n <= INT_MAX, CUBLAS_STATUS_NOT_SUPPORTED);
  return static_cast<int>(n);
}

struct State {
  CUcontext context;
  unsigned long long contextId{};
  cudaStream_t stream{};
  cublasPointerMode_t mode{CUBLAS_POINTER_MODE_HOST};
  cublasMath_t math{CUBLAS_DEFAULT_MATH};

  void validateStream(cudaStream_t s) const;
  u64 streamId() const;
  float scalar(const void *p) const;
  void result(void *p, float value) const;
};

State state(cublasHandle_t handle);
void deviceRange(const void *p, size_t bytes);
void send(Op op, const Packet &packet, float *reply = nullptr);
void scale(const State &s, int n, float alpha, const void *x, int incx);
} // namespace vx::blas
