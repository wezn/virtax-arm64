#include "blas.hpp"

// libtorch_cuda imports all four precisions together. Only FP32 operations and
// products of 16-bit floating-point matrices have a wire representation. Never pass a guest
// handle or device address to a different implementation of these routines.
#pragma GCC visibility push(default)
extern "C" {
#define UNSUPPORTED(name, ...) \
  cublasStatus_t name(cublasHandle_t, __VA_ARGS__) { return CUBLAS_STATUS_NOT_SUPPORTED; }

UNSUPPORTED(cublasSetSmCountTarget, int)

#define DOT(name, T) UNSUPPORTED(name, int, const T *, int, const T *, int, T *)
DOT(cublasDdot, double)
DOT(cublasCdotu, cuComplex)
DOT(cublasCdotc, cuComplex)
DOT(cublasZdotu, cuDoubleComplex)
DOT(cublasZdotc, cuDoubleComplex)
#undef DOT

#define PRODUCTS(P, T) \
  UNSUPPORTED(cublas##P##gemv, cublasOperation_t, int, int, const T *, const T *, int, \
              const T *, int, const T *, T *, int) \
  UNSUPPORTED(cublas##P##gemm, cublasOperation_t, cublasOperation_t, int, int, int, \
              const T *, const T *, int, const T *, int, const T *, T *, int) \
  UNSUPPORTED(cublas##P##gemmStridedBatched, cublasOperation_t, cublasOperation_t, \
              int, int, int, const T *, const T *, int, long long, const T *, int, \
              long long, const T *, T *, int, long long, int)
PRODUCTS(D, double)
PRODUCTS(C, cuComplex)
PRODUCTS(Z, cuDoubleComplex)
#undef PRODUCTS

#define SOLVERS(P, T) \
  UNSUPPORTED(cublas##P##trsm, cublasSideMode_t, cublasFillMode_t, cublasOperation_t, \
              cublasDiagType_t, int, int, const T *, const T *, int, T *, int) \
  UNSUPPORTED(cublas##P##trsmBatched, cublasSideMode_t, cublasFillMode_t, cublasOperation_t, \
              cublasDiagType_t, int, int, const T *, const T *const *, int, T *const *, int, int) \
  UNSUPPORTED(cublas##P##gelsBatched, cublasOperation_t, int, int, int, T *const *, int, \
              T *const *, int, int *, int *, int) \
  UNSUPPORTED(cublas##P##geqrfBatched, int, int, T *const *, int, T *const *, int *, int) \
  UNSUPPORTED(cublas##P##getrfBatched, int, T *const *, int, int *, int *, int) \
  UNSUPPORTED(cublas##P##getrsBatched, cublasOperation_t, int, int, const T *const *, \
              int, const int *, T *const *, int, int *, int)
SOLVERS(S, float)
SOLVERS(D, double)
SOLVERS(C, cuComplex)
SOLVERS(Z, cuDoubleComplex)
#undef SOLVERS
#undef UNSUPPORTED
} // extern "C"
#pragma GCC visibility pop
