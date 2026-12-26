#include "blas.hpp"

#include <cstdlib>

namespace vx::blas {
namespace {
int increment(int64_t inc) {
  require(inc != 0);
  require(inc >= INT_MIN && inc <= INT_MAX, CUBLAS_STATUS_NOT_SUPPORTED);
  return static_cast<int>(inc);
}

void vectorRange(const void *p, int n, int inc) {
  // BLAS passes the low address even for negative increments.
  size_t stride = std::abs(static_cast<int64_t>(inc));
  deviceRange(p, (1 + (n - 1) * stride) * sizeof(float));
}

enum class Operation { Scale, Axpy, Dot };

cublasStatus_t vectorOp(cublasHandle_t h, Operation op, int64_t length, const void *alpha,
                        const void *x, int64_t dx, const void *y, int64_t dy, void *result) {
  return guarded([&] {
    auto s = state(h);
    if (length <= 0) {
      if (op == Operation::Dot)
        s.result(result, 0.0f);
      return;
    }
    int n = dimension(length);
    if (op == Operation::Scale) {
      // SCAL is defined to leave the vector alone for nonpositive incx.
      if (dx > 0)
        scale(s, n, s.scalar(alpha), x, increment(dx));
      return;
    }
    int incx = increment(dx), incy = increment(dy);
    vectorRange(x, n, incx);
    vectorRange(y, n, incy);
    Packet p;
    p.u(n);
    if (op == Operation::Axpy)
      p.f(s.scalar(alpha));
    p.put(address(x)).u(incx).put(address(y)).u(incy).put(s.streamId());
    if (op == Operation::Axpy) {
      send(Op::BlasAxpy, p);
    } else {
      require(result);
      float value;
      send(Op::BlasDot, p, &value);
      s.result(result, value);
    }
  });
}

size_t bytes(int64_t n, int64_t element) {
  size_t size;
  require(!__builtin_mul_overflow(n, element, &size));
  return size;
}

// A strided vector is a matrix with one row. Keep contiguous transfers
// together so the driver chunks by the wire limit, not one float at a time.
void transfer(int64_t rows, int64_t cols, int64_t element, const void *src, int64_t lda,
              void *dst, int64_t ldb, cudaMemcpyKind kind, bool async, cudaStream_t stream) {
  require(rows >= 0 && cols >= 0 && element > 0 && lda > 0 && ldb > 0);
  if (!rows || !cols)
    return;
  require(src && dst && lda >= rows && ldb >= rows);
  size_t width = bytes(rows, element), sp = bytes(lda, element), dp = bytes(ldb, element);
  if (width == sp && width == dp) {
    size_t size;
    require(!__builtin_mul_overflow(width, cols, &size));
    check(async ? cudaMemcpyAsync(dst, src, size, kind, stream)
                : cudaMemcpy(dst, src, size, kind));
  } else {
    check(async ? cudaMemcpy2DAsync(dst, dp, src, sp, width, cols, kind, stream)
                : cudaMemcpy2D(dst, dp, src, sp, width, cols, kind));
  }
}

cublasStatus_t copy(cublasHandle_t h, int64_t n, const void *x, int64_t dx, void *y, int64_t dy) {
  return guarded([&] {
    auto s = state(h);
    if (n <= 0)
      return;
    require(dx >= 0 && dy >= 0, CUBLAS_STATUS_NOT_SUPPORTED);
    transfer(1, n, sizeof(float), x, dx, y, dy, cudaMemcpyDeviceToDevice, true, s.stream);
  });
}
} // namespace

void scale(const State &s, int n, float alpha, const void *x, int incx) {
  vectorRange(x, n, incx);
  send(Op::BlasScale, Packet{}.u(n).f(alpha).put(address(x)).u(incx).put(s.streamId()));
}
} // namespace vx::blas

using namespace vx::blas;
#pragma GCC visibility push(default)
extern "C" {
#define DEFINE_VECTOR_API(I, suffix)                                                           \
cublasStatus_t cublasSscal_v2##suffix(cublasHandle_t h, I n, const float *a, float *x, I dx) {    \
  return vectorOp(h, Operation::Scale, n, a, x, dx, nullptr, 0, nullptr);                         \
}                                                                                                 \
                                                                                                  \
cublasStatus_t cublasSaxpy_v2##suffix(cublasHandle_t h, I n, const float *a, const float *x,      \
                                     I dx, float *y, I dy) {                                      \
  return vectorOp(h, Operation::Axpy, n, a, x, dx, y, dy, nullptr);                               \
}                                                                                                 \
                                                                                                  \
cublasStatus_t cublasSdot_v2##suffix(cublasHandle_t h, I n, const float *x, I dx,                 \
                                    const float *y, I dy, float *out) {                           \
  return vectorOp(h, Operation::Dot, n, nullptr, x, dx, y, dy, out);                              \
}                                                                                                 \
                                                                                                  \
cublasStatus_t cublasScopy_v2##suffix(cublasHandle_t h, I n, const float *x, I dx, float *y, I dy) {\
  return copy(h, n, x, dx, y, dy);                                                                \
}                                                                                                 \
                                                                                                  \
cublasStatus_t cublasScalEx##suffix(cublasHandle_t h, I n, const void *a, cudaDataType at,        \
                                    void *x, cudaDataType xt, I dx, cudaDataType compute) {       \
  if (at != CUDA_R_32F || xt != CUDA_R_32F || compute != CUDA_R_32F)                              \
    return CUBLAS_STATUS_NOT_SUPPORTED;                                                           \
  return vectorOp(h, Operation::Scale, n, a, x, dx, nullptr, 0, nullptr);                         \
}                                                                                                 \
                                                                                                  \
cublasStatus_t cublasAxpyEx##suffix(cublasHandle_t h, I n, const void *a, cudaDataType at,        \
                                    const void *x, cudaDataType xt, I dx, void *y,                \
                                    cudaDataType yt, I dy, cudaDataType compute) {                \
  if (at != CUDA_R_32F || xt != CUDA_R_32F || yt != CUDA_R_32F || compute != CUDA_R_32F)          \
    return CUBLAS_STATUS_NOT_SUPPORTED;                                                           \
  return vectorOp(h, Operation::Axpy, n, a, x, dx, y, dy, nullptr);                               \
}                                                                                                 \
                                                                                                  \
cublasStatus_t cublasDotEx##suffix(cublasHandle_t h, I n, const void *x, cudaDataType xt, I dx,   \
                                   const void *y, cudaDataType yt, I dy, void *out,               \
                                   cudaDataType rt, cudaDataType compute) {                       \
  if (xt != CUDA_R_32F || yt != CUDA_R_32F || rt != CUDA_R_32F || compute != CUDA_R_32F)          \
    return CUBLAS_STATUS_NOT_SUPPORTED;                                                           \
  return vectorOp(h, Operation::Dot, n, nullptr, x, dx, y, dy, out);                              \
}                                                                                                 \
                                                                                                  \
cublasStatus_t cublasDotcEx##suffix(cublasHandle_t h, I n, const void *x, cudaDataType xt, I dx,  \
                                    const void *y, cudaDataType yt, I dy, void *out,              \
                                    cudaDataType rt, cudaDataType compute) {                      \
  return cublasDotEx##suffix(h, n, x, xt, dx, y, yt, dy, out, rt, compute);                       \
}                                                                                                 \
                                                                                                  \
cublasStatus_t cublasCopyEx##suffix(cublasHandle_t h, I n, const void *x, cudaDataType xt, I dx,  \
                                    void *y, cudaDataType yt, I dy) {                             \
  if (xt != CUDA_R_32F || yt != CUDA_R_32F)                                                       \
    return CUBLAS_STATUS_NOT_SUPPORTED;                                                           \
  return copy(h, n, x, dx, y, dy);                                                                \
}
DEFINE_VECTOR_API(int, )
DEFINE_VECTOR_API(int64_t, _64)
#undef DEFINE_VECTOR_API

#define DEFINE_TRANSFER_API(op, kind, I, suffix)                                               \
cublasStatus_t cublas##op##Vector##suffix(I n, I size, const void *x, I dx, void *y, I dy) {      \
  return guarded([&] { transfer(1, n, size, x, dx, y, dy, kind, false, nullptr); });              \
}                                                                                                 \
                                                                                                  \
cublasStatus_t cublas##op##VectorAsync##suffix(I n, I size, const void *x, I dx,                  \
                                              void *y, I dy, cudaStream_t stream) {               \
  return guarded([&] { transfer(1, n, size, x, dx, y, dy, kind, true, stream); });                \
}                                                                                                 \
                                                                                                  \
cublasStatus_t cublas##op##Matrix##suffix(I rows, I cols, I size, const void *a, I lda,           \
                                         void *b, I ldb) {                                        \
  return guarded([&] { transfer(rows, cols, size, a, lda, b, ldb, kind, false, nullptr); });      \
}                                                                                                 \
                                                                                                  \
cublasStatus_t cublas##op##MatrixAsync##suffix(I rows, I cols, I size, const void *a, I lda,      \
                                              void *b, I ldb, cudaStream_t stream) {              \
  return guarded([&] { transfer(rows, cols, size, a, lda, b, ldb, kind, true, stream); });        \
}
DEFINE_TRANSFER_API(Set, cudaMemcpyHostToDevice, int, )
DEFINE_TRANSFER_API(Get, cudaMemcpyDeviceToHost, int, )
DEFINE_TRANSFER_API(Set, cudaMemcpyHostToDevice, int64_t, _64)
DEFINE_TRANSFER_API(Get, cudaMemcpyDeviceToHost, int64_t, _64)
#undef DEFINE_TRANSFER_API
} // extern "C"
#pragma GCC visibility pop
