#pragma once
#include "blas.hpp"

// Private guest ABI between the two DSOs. cuBLAS owns the shared handle table.
struct LtProduct {
  int ta, tb, m, n, k, lda, ldb, ldc;
  cudaDataType type;
  const void *bias;
};

extern "C" __attribute__((visibility("default"))) cublasStatus_t
cublasVxLtProduct(cublasHandle_t handle, const LtProduct *product, const void *alpha,
                  const void *a, const void *b, const void *beta, const void *source,
                  void *c, cudaStream_t stream);
