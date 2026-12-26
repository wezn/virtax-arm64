#include "blas.hpp"

#include <algorithm>

namespace {
using namespace vx;
using namespace vx::blas;

struct Matrix {
  const void *ptr;
  int64_t ld;
  int64_t stride = 0;
};

enum class Batch { Single, Strided, Pointers };

struct Product {
  cublasOperation_t ta, tb;
  int64_t m, n, k;
  const void *alpha;
  Matrix a, b;
  const void *beta;
  Matrix c;
  Batch batch = Batch::Single;
  int64_t count = 1;
  cudaDataType in = CUDA_R_32F, out = CUDA_R_32F; // A and B share a type

  bool mixed() const { return in != CUDA_R_32F; }
};

size_t width(cudaDataType type) { return type == CUDA_R_32F ? 4 : 2; }

cublasOperation_t transpose(cublasOperation_t op) {
  // For real numbers conjugate transpose and ordinary transpose coincide.
  if (op == CUBLAS_OP_C)
    return CUBLAS_OP_T;
  require(op == CUBLAS_OP_N || op == CUBLAS_OP_T);
  return op;
}

// Strides and leading dimensions are in elements. Bounds include the last
// active row of the final column, without requiring trailing column padding.
void validate(const Matrix &mat, int64_t rows, int64_t cols, int64_t count,
              cudaDataType type) {
  require(mat.stride >= 0, CUBLAS_STATUS_NOT_SUPPORTED);
  u64 elements = (cols - 1) * mat.ld + rows;
  u64 extra, bytes;
  require(!__builtin_mul_overflow(count - 1, mat.stride, &extra));
  require(!__builtin_add_overflow(elements, extra, &elements));
  require(!__builtin_mul_overflow(elements, width(type), &bytes));
  deviceRange(mat.ptr, bytes);
}

void validate(const Product &p, bool multiply) {
  if (multiply) {
    const bool a = p.ta == CUBLAS_OP_N, b = p.tb == CUBLAS_OP_N;
    validate(p.a, a ? p.m : p.k, a ? p.k : p.m, p.count, p.in);
    validate(p.b, b ? p.k : p.n, b ? p.n : p.k, p.count, p.in);
  }
  require(p.count == 1 || p.c.stride != 0);
  validate(p.c, p.m, p.n, p.count, p.out);
}

void execute(const State &s, Product p, float alpha, float beta) {
  if (!alpha && p.mixed()) {
    // There is no 16-bit scale operation. The host scales C as a product with
    // an empty inner dimension, for which A and B need not be valid.
    p.k = 0;
    p.a.ptr = p.b.ptr = nullptr;
  } else if (!alpha) {
    // BLAS does not read A or B when alpha or k is zero. In particular,
    // clearing C for beta == 0 must not propagate an old NaN from C.
    for (int64_t i = 0; i < p.count; ++i) {
      auto c = address(p.c.ptr) + sizeof(float) * u64(i) * p.c.stride;
      if (!beta) {
        check(cudaMemset2DAsync(reinterpret_cast<void *>(c), p.c.ld * sizeof(float), 0,
                                p.m * sizeof(float), p.n, s.stream));
      } else {
        for (int64_t j = 0; j < p.n; ++j) {
          auto column = reinterpret_cast<void *>(c + sizeof(float) * j * p.c.ld);
          scale(s, p.m, beta, column, 1);
        }
      }
    }
    return;
  }
  Packet packet;
  packet.u(p.ta).u(p.tb).u(p.m).u(p.n).u(p.k).f(alpha)
      .put(address(p.a.ptr)).u(p.a.ld).put(address(p.b.ptr)).u(p.b.ld)
      .f(beta).put(address(p.c.ptr)).u(p.c.ld).put(s.streamId());
  const bool strided = p.batch == Batch::Strided;
  if (strided)
    packet.put(p.a.stride).put(p.b.stride).put(p.c.stride).u(p.count);
  if (p.mixed()) {
    packet.u(p.in).u(p.out).u(s.math);
    send(strided ? Op::BlasGemmStridedBatchedEx : Op::BlasGemmEx, packet);
  } else {
    send(strided ? Op::BlasGemmBatched : Op::BlasGemm, packet);
  }
}

// Pointer-array batches need not be evenly spaced. Fetch the device pointer
// lists on the handle's stream and validate every product before launching any.
std::vector<const void *> pointers(const State &s, const Matrix &mat, size_t count) {
  const size_t bytes = count * sizeof(void *);
  deviceRange(mat.ptr, bytes);
  std::vector<const void *> out(count);
  check(cudaMemcpyAsync(out.data(), mat.ptr, bytes, cudaMemcpyDeviceToHost, s.stream));
  check(cudaStreamSynchronize(s.stream));
  return out;
}

cublasStatus_t gemm(cublasHandle_t h, Product p) {
  return guarded([&] {
    auto s = state(h);
    p.ta = transpose(p.ta);
    p.tb = transpose(p.tb);
    dimension(p.m);
    dimension(p.n);
    dimension(p.k);
    dimension(p.count);
    require(dimension(p.a.ld) >= std::max<int64_t>(1, p.ta == CUBLAS_OP_N ? p.m : p.k));
    require(dimension(p.b.ld) >= std::max<int64_t>(1, p.tb == CUBLAS_OP_N ? p.k : p.n));
    require(dimension(p.c.ld) >= std::max<int64_t>(1, p.m));
    if (!p.m || !p.n || !p.count)
      return;
    float alpha = p.k ? s.scalar(p.alpha) : 0.0f;
    float beta = s.scalar(p.beta);
    if (!alpha && beta == 1.0f)
      return;
    if (p.batch != Batch::Pointers) {
      validate(p, alpha != 0);
      execute(s, p, alpha, beta);
      return;
    }
    std::vector<const void *> a, b;
    if (alpha) {
      a = pointers(s, p.a, p.count);
      b = pointers(s, p.b, p.count);
    }
    auto c = pointers(s, p.c, p.count);
    auto item = [&](size_t i) {
      Product one = p;
      one.batch = Batch::Single;
      one.count = 1;
      one.a.ptr = alpha ? a[i] : nullptr;
      one.b.ptr = alpha ? b[i] : nullptr;
      one.c.ptr = c[i];
      return one;
    };
    for (size_t i = 0; i < c.size(); ++i)
      validate(item(i), alpha != 0);
    for (size_t i = 0; i < c.size(); ++i)
      execute(s, item(i), alpha, beta);
  });
}

cublasStatus_t gemmEx(cublasHandle_t h, Product p, cudaDataType at, cudaDataType bt,
                      cudaDataType ct, cublasComputeType_t compute, cublasGemmAlgo_t algo) {
  // The tensor-op default permits algorithm selection. Keep FP32 compute
  // mandatory, including for this hint from PyTorch. Its scalars are FP32 for
  // every matrix type. FP16 and BF16 inputs allow outputs of their own type
  // or FP32, as in cuBLAS.
  if ((at != CUDA_R_32F && at != CUDA_R_16F && at != CUDA_R_16BF) || bt != at ||
      (ct != at && ct != CUDA_R_32F) || compute != CUBLAS_COMPUTE_32F ||
      (algo != CUBLAS_GEMM_DEFAULT && algo != CUBLAS_GEMM_DEFAULT_TENSOR_OP))
    return CUBLAS_STATUS_NOT_SUPPORTED;
  p.in = at;
  p.out = ct;
  return gemm(h, p);
}

cublasStatus_t gemv(cublasHandle_t h, cublasOperation_t op, int64_t m, int64_t n,
                    const float *alpha, const float *a, int64_t lda, const float *x,
                    int64_t dx, const float *beta, float *y, int64_t dy) {
  if (dx < 0 || dy < 0)
    return CUBLAS_STATUS_NOT_SUPPORTED;
  if (!dx || !dy || m < 0 || n < 0 || lda < std::max<int64_t>(1, m) ||
      (op != CUBLAS_OP_N && op != CUBLAS_OP_T && op != CUBLAS_OP_C))
    return CUBLAS_STATUS_INVALID_VALUE;
  if (!m || !n)
    return guarded([&] { state(h); });
  // y^T = alpha x^T op(A)^T + beta y^T. One-row matrices make both
  // non-unit increments ordinary leading dimensions.
  const bool normal = op == CUBLAS_OP_N;
  return gemm(h, {CUBLAS_OP_N, normal ? CUBLAS_OP_T : CUBLAS_OP_N, 1, normal ? m : n,
                  normal ? n : m, alpha, {x, dx}, {a, lda}, beta, {y, dy}});
}
} // namespace

#pragma GCC visibility push(default)
extern "C" {
cublasStatus_t cublasSgemm_v2(cublasHandle_t h, cublasOperation_t ta, cublasOperation_t tb,
    int m, int n, int k, const float *alpha, const float *a, int lda, const float *b, int ldb,
    const float *beta, float *c, int ldc) {
  Product p{ta, tb, m, n, k, alpha, {a, lda}, {b, ldb}, beta, {c, ldc}};
  return gemm(h, p);
}

cublasStatus_t cublasSgemmStridedBatched(cublasHandle_t h, cublasOperation_t ta,
    cublasOperation_t tb, int m, int n, int k, const float *alpha, const float *a, int lda,
    long long sa, const float *b, int ldb, long long sb, const float *beta, float *c, int ldc,
    long long sc, int count) {
  Product p{ta, tb, m, n, k, alpha, {a, lda, sa}, {b, ldb, sb}, beta, {c, ldc, sc},
            Batch::Strided, count};
  return gemm(h, p);
}

cublasStatus_t cublasSgemmBatched(cublasHandle_t h, cublasOperation_t ta, cublasOperation_t tb,
    int m, int n, int k, const float *alpha, const float *const *a, int lda,
    const float *const *b, int ldb, const float *beta, float *const *c, int ldc, int count) {
  Product p{ta, tb, m, n, k, alpha, {a, lda}, {b, ldb}, beta, {c, ldc},
            Batch::Pointers, count};
  return gemm(h, p);
}

cublasStatus_t cublasSgemmEx(cublasHandle_t h, cublasOperation_t ta, cublasOperation_t tb, int m,
    int n, int k, const float *alpha, const void *a, cudaDataType at, int lda, const void *b,
    cudaDataType bt, int ldb, const float *beta, void *c, cudaDataType ct, int ldc) {
  Product p{ta, tb, m, n, k, alpha, {a, lda}, {b, ldb}, beta, {c, ldc}};
  return gemmEx(h, p, at, bt, ct, CUBLAS_COMPUTE_32F, CUBLAS_GEMM_DEFAULT);
}

cublasStatus_t cublasGemmEx(cublasHandle_t h, cublasOperation_t ta, cublasOperation_t tb, int m,
    int n, int k, const void *alpha, const void *a, cudaDataType at, int lda, const void *b,
    cudaDataType bt, int ldb, const void *beta, void *c, cudaDataType ct, int ldc,
    cublasComputeType_t compute, cublasGemmAlgo_t algo) {
  Product p{ta, tb, m, n, k, alpha, {a, lda}, {b, ldb}, beta, {c, ldc}};
  return gemmEx(h, p, at, bt, ct, compute, algo);
}

cublasStatus_t cublasGemmStridedBatchedEx(cublasHandle_t h, cublasOperation_t ta,
    cublasOperation_t tb, int m, int n, int k, const void *alpha, const void *a, cudaDataType at,
    int lda, long long sa, const void *b, cudaDataType bt, int ldb, long long sb,
    const void *beta, void *c, cudaDataType ct, int ldc, long long sc, int count,
    cublasComputeType_t compute, cublasGemmAlgo_t algo) {
  Product p{ta, tb, m, n, k, alpha, {a, lda, sa}, {b, ldb, sb}, beta, {c, ldc, sc},
            Batch::Strided, count};
  return gemmEx(h, p, at, bt, ct, compute, algo);
}

cublasStatus_t cublasGemmBatchedEx(cublasHandle_t h, cublasOperation_t ta, cublasOperation_t tb,
    int m, int n, int k, const void *alpha, const void *const *a, cudaDataType at, int lda,
    const void *const *b, cudaDataType bt, int ldb, const void *beta, void *const *c,
    cudaDataType ct, int ldc, int count, cublasComputeType_t compute, cublasGemmAlgo_t algo) {
  Product p{ta, tb, m, n, k, alpha, {a, lda}, {b, ldb}, beta, {c, ldc},
            Batch::Pointers, count};
  return gemmEx(h, p, at, bt, ct, compute, algo);
}

cublasStatus_t cublasSgemv_v2(cublasHandle_t h, cublasOperation_t op, int m, int n,
    const float *alpha, const float *a, int lda, const float *x, int dx, const float *beta,
    float *y, int dy) {
  return gemv(h, op, m, n, alpha, a, lda, x, dx, beta, y, dy);
}

cublasStatus_t cublasSgemm_v2_64(cublasHandle_t h, cublasOperation_t ta, cublasOperation_t tb,
    int64_t m, int64_t n, int64_t k, const float *alpha, const float *a, int64_t lda,
    const float *b, int64_t ldb, const float *beta, float *c, int64_t ldc) {
  Product p{ta, tb, m, n, k, alpha, {a, lda}, {b, ldb}, beta, {c, ldc}};
  return gemm(h, p);
}

cublasStatus_t cublasSgemmStridedBatched_64(cublasHandle_t h, cublasOperation_t ta,
    cublasOperation_t tb, int64_t m, int64_t n, int64_t k, const float *alpha, const float *a,
    int64_t lda, long long sa, const float *b, int64_t ldb, long long sb, const float *beta,
    float *c, int64_t ldc, long long sc, int64_t count) {
  Product p{ta, tb, m, n, k, alpha, {a, lda, sa}, {b, ldb, sb}, beta, {c, ldc, sc},
            Batch::Strided, count};
  return gemm(h, p);
}

cublasStatus_t cublasSgemmBatched_64(cublasHandle_t h, cublasOperation_t ta,
    cublasOperation_t tb, int64_t m, int64_t n, int64_t k, const float *alpha,
    const float *const *a, int64_t lda, const float *const *b, int64_t ldb, const float *beta,
    float *const *c, int64_t ldc, int64_t count) {
  Product p{ta, tb, m, n, k, alpha, {a, lda}, {b, ldb}, beta, {c, ldc},
            Batch::Pointers, count};
  return gemm(h, p);
}

cublasStatus_t cublasSgemmEx_64(cublasHandle_t h, cublasOperation_t ta, cublasOperation_t tb,
    int64_t m, int64_t n, int64_t k, const float *alpha, const void *a, cudaDataType at,
    int64_t lda, const void *b, cudaDataType bt, int64_t ldb, const float *beta, void *c,
    cudaDataType ct, int64_t ldc) {
  Product p{ta, tb, m, n, k, alpha, {a, lda}, {b, ldb}, beta, {c, ldc}};
  return gemmEx(h, p, at, bt, ct, CUBLAS_COMPUTE_32F, CUBLAS_GEMM_DEFAULT);
}

cublasStatus_t cublasGemmEx_64(cublasHandle_t h, cublasOperation_t ta, cublasOperation_t tb,
    int64_t m, int64_t n, int64_t k, const void *alpha, const void *a, cudaDataType at,
    int64_t lda, const void *b, cudaDataType bt, int64_t ldb, const void *beta, void *c,
    cudaDataType ct, int64_t ldc, cublasComputeType_t compute, cublasGemmAlgo_t algo) {
  Product p{ta, tb, m, n, k, alpha, {a, lda}, {b, ldb}, beta, {c, ldc}};
  return gemmEx(h, p, at, bt, ct, compute, algo);
}

cublasStatus_t cublasGemmStridedBatchedEx_64(cublasHandle_t h, cublasOperation_t ta,
    cublasOperation_t tb, int64_t m, int64_t n, int64_t k, const void *alpha, const void *a,
    cudaDataType at, int64_t lda, long long sa, const void *b, cudaDataType bt, int64_t ldb,
    long long sb, const void *beta, void *c, cudaDataType ct, int64_t ldc, long long sc,
    int64_t count, cublasComputeType_t compute, cublasGemmAlgo_t algo) {
  Product p{ta, tb, m, n, k, alpha, {a, lda, sa}, {b, ldb, sb}, beta, {c, ldc, sc},
            Batch::Strided, count};
  return gemmEx(h, p, at, bt, ct, compute, algo);
}

cublasStatus_t cublasGemmBatchedEx_64(cublasHandle_t h, cublasOperation_t ta,
    cublasOperation_t tb, int64_t m, int64_t n, int64_t k, const void *alpha,
    const void *const *a, cudaDataType at, int64_t lda, const void *const *b, cudaDataType bt,
    int64_t ldb, const void *beta, void *const *c, cudaDataType ct, int64_t ldc, int64_t count,
    cublasComputeType_t compute, cublasGemmAlgo_t algo) {
  Product p{ta, tb, m, n, k, alpha, {a, lda}, {b, ldb}, beta, {c, ldc},
            Batch::Pointers, count};
  return gemmEx(h, p, at, bt, ct, compute, algo);
}

cublasStatus_t cublasSgemv_v2_64(cublasHandle_t h, cublasOperation_t op, int64_t m, int64_t n,
    const float *alpha, const float *a, int64_t lda, const float *x, int64_t dx, const float *beta,
    float *y, int64_t dy) {
  return gemv(h, op, m, n, alpha, a, lda, x, dx, beta, y, dy);
}
} // extern "C"
#pragma GCC visibility pop
