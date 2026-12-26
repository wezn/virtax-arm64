// Build once with nvcc -arch=sm_121 --cudart shared blas.cu -lcublas.
// Pass --guest for the validation and unsupported-mode cases specific to v1.
#include <cublas_v2.h>
#include <cuda_runtime.h>

#include <climits>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#define EXPECT(expr) do { if (!(expr)) { \
  std::fprintf(stderr, "line %d failed %s\n", __LINE__, #expr); std::exit(1); \
} } while (0)
#define CHECK(expr) do { auto rc = (expr); if (rc != 0) { \
  std::fprintf(stderr, "line %d failed %s (%d)\n", __LINE__, #expr, int(rc)); std::exit(1); \
} } while (0)

static void vectors(cublasHandle_t h, cudaStream_t stream, float *x, float *y, float *scalars) {
  float in[] = {1, 2, 3}, out[3], two = 2;
  CHECK(cublasSetVectorAsync_64(3, sizeof(float), in, 1, x, 2, stream));
  CHECK(cublasScopy_64(h, 3, x, 2, y, 2));
  CHECK(cublasSetVectorAsync(1, sizeof(float), &two, 1, scalars, 1, stream));
  CHECK(cublasSetPointerMode(h, CUBLAS_POINTER_MODE_DEVICE));
  cublasPointerMode_t mode;
  CHECK(cublasGetPointerMode(h, &mode));
  EXPECT(mode == CUBLAS_POINTER_MODE_DEVICE);
  CHECK(cublasScalEx(h, 3, scalars, CUDA_R_32F, x, CUDA_R_32F, 2, CUDA_R_32F));
  CHECK(cublasAxpyEx_64(h, 3, scalars, CUDA_R_32F, x, CUDA_R_32F, -2, y, CUDA_R_32F, 2,
                        CUDA_R_32F));
  CHECK(cublasDotEx(h, 3, x, CUDA_R_32F, -2, y, CUDA_R_32F, 2, scalars + 1, CUDA_R_32F,
                    CUDA_R_32F));
  float dot;
  CHECK(cublasGetVectorAsync(1, sizeof(float), scalars + 1, 1, &dot, 1, stream));
  CHECK(cublasGetVectorAsync_64(3, sizeof(float), y, 2, out, 1, stream));
  CHECK(cudaStreamSynchronize(stream));
  EXPECT(out[0] == 13 && out[1] == 10 && out[2] == 7 && dot == 132);

  CHECK(cublasSetPointerMode(h, CUBLAS_POINTER_MODE_HOST));
  CHECK(cublasSscal(h, 3, &two, x, -2)); // Nonpositive stride leaves x alone.
  CHECK(cublasSdot_64(h, 3, x, 2, y, -2, &dot));
  EXPECT(dot == 132);
  CHECK(cublasSdot(h, 0, nullptr, 1, nullptr, 1, &dot));
  EXPECT(dot == 0);
  CHECK(cublasSaxpy(h, 0, nullptr, nullptr, 1, nullptr, 1));
}

static void gemv(cublasHandle_t h, cudaStream_t stream, float *a, float *x, float *y) {
  // [1 3 5; 2 4 6] has a padded leading dimension on the device.
  float matrix[] = {1, 2, 3, 4, 5, 6}, v[] = {2, 1, 3}, w[] = {4, 7, 9};
  float alpha = 2, beta = -1, out[3];
  CHECK(cublasSetMatrixAsync_64(2, 3, sizeof(float), matrix, 2, a, 4, stream));
  CHECK(cublasSetVectorAsync(3, sizeof(float), v, 1, x, 2, stream));
  CHECK(cublasSetVectorAsync(3, sizeof(float), w, 1, y, 3, stream));
  CHECK(cublasSgemv(h, CUBLAS_OP_N, 2, 3, &alpha, a, 4, x, 2, &beta, y, 3));
  CHECK(cublasGetVectorAsync(3, sizeof(float), y, 3, out, 1, stream));
  CHECK(cudaStreamSynchronize(stream));
  EXPECT(out[0] == 36 && out[1] == 45 && out[2] == 9);
  CHECK(cublasSgemv_64(h, CUBLAS_OP_T, 2, 3, &alpha, a, 4, x, 2, &beta, y, 3));
  CHECK(cublasGetVectorAsync(3, sizeof(float), y, 3, out, 1, stream));
  CHECK(cudaStreamSynchronize(stream));
  EXPECT(out[0] == -28 && out[1] == -25 && out[2] == 23);
}

static void products(cublasHandle_t h, cudaStream_t stream, float *a, float *b, float *c,
                     bool guest) {
  constexpr int ld = 3;
  float in[] = {1, 2, 3, 4, 5, 6, 7, 8}, identity[] = {1, 0, 0, 1};
  float out[8], one = 1, zero = 0, two = 2;
  CHECK(cublasSetMatrixAsync(2, 4, sizeof(float), in, 2, a, ld, stream));
  CHECK(cublasSetMatrixAsync(2, 2, sizeof(float), identity, 2, b, ld, stream));
  float **p;
  CHECK(cudaMalloc(&p, 6 * sizeof(float *)));
  float *ptrs[] = {a + 6, a, b, b, c, c + 6};
  CHECK(cudaMemcpyAsync(p, ptrs, sizeof(ptrs), cudaMemcpyHostToDevice, stream));
  CHECK(cublasSgemmBatched(h, CUBLAS_OP_C, CUBLAS_OP_N, 2, 2, 2, &one, p, ld, p + 2, ld,
                           &zero, p + 4, ld, 2));
  CHECK(cublasGemmEx_64(h, CUBLAS_OP_N, CUBLAS_OP_N, 2, 2, 2, &two, a, CUDA_R_32F, ld,
                        b, CUDA_R_32F, ld, &one, c, CUDA_R_32F, ld, CUBLAS_COMPUTE_32F,
                        CUBLAS_GEMM_DEFAULT));
  CHECK(cublasGetMatrixAsync_64(2, 4, sizeof(float), c, ld, out, 2, stream));
  CHECK(cudaStreamSynchronize(stream));
  const float expected[] = {7, 11, 12, 16, 1, 3, 2, 4};
  for (int i = 0; i < 8; ++i)
    EXPECT(out[i] == expected[i]);
  if (guest) {
    // The second input is out of range. The first product must not execute.
    ptrs[1] = a + 31;
    CHECK(cudaMemcpyAsync(p, ptrs, sizeof(ptrs), cudaMemcpyHostToDevice, stream));
    EXPECT(cublasSgemmBatched(h, CUBLAS_OP_N, CUBLAS_OP_N, 2, 2, 2, &one, p, ld, p + 2,
                              ld, &zero, p + 4, ld, 2) == CUBLAS_STATUS_INVALID_VALUE);
    CHECK(cublasGetMatrixAsync(2, 4, sizeof(float), c, ld, out, 2, stream));
    CHECK(cudaStreamSynchronize(stream));
    for (int i = 0; i < 8; ++i)
      EXPECT(out[i] == expected[i]);
  }
  CHECK(cudaFree(p));

  // alpha == 0 scales C only. beta == 0 must clear NaNs without reading C.
  CHECK(cublasSgemm(h, CUBLAS_OP_N, CUBLAS_OP_N, 2, 2, 2, &zero, a, ld, b, ld, &two, c, ld));
  CHECK(cublasGetMatrixAsync(2, 2, sizeof(float), c, ld, out, 2, stream));
  CHECK(cudaStreamSynchronize(stream));
  for (int i = 0; i < 4; ++i)
    EXPECT(out[i] == 2 * expected[i]);
  CHECK(cudaMemsetAsync(c, 0xff, 6 * sizeof(float), stream));
  CHECK(cublasSgemm(h, CUBLAS_OP_N, CUBLAS_OP_N, 2, 2, 0, &one, a, ld, b, ld, &zero, c, ld));
  CHECK(cublasGetMatrixAsync(2, 2, sizeof(float), c, ld, out, 2, stream));
  CHECK(cudaStreamSynchronize(stream));
  for (int i = 0; i < 4; ++i)
    EXPECT(out[i] == 0);
}

static void errors(cublasHandle_t h, float *x, float *y, float *z) {
  float one = 1, dot;
  EXPECT(cublasCreate(nullptr) == CUBLAS_STATUS_INVALID_VALUE);
  EXPECT(cublasSetMathMode(h, CUBLAS_PEDANTIC_MATH) == CUBLAS_STATUS_NOT_SUPPORTED);
  EXPECT(cublasSetAtomicsMode(h, CUBLAS_ATOMICS_ALLOWED) == CUBLAS_STATUS_NOT_SUPPORTED);
  EXPECT(cublasSetWorkspace(h, x, 64) == CUBLAS_STATUS_NOT_SUPPORTED);
  EXPECT(cublasSscal(h, 2, &one, x + 31, 1) == CUBLAS_STATUS_INVALID_VALUE);
  EXPECT(cublasSdot(h, 2, x, -1, y + 31, -1, &dot) == CUBLAS_STATUS_INVALID_VALUE);
  EXPECT(cublasSaxpy(h, 2, &one, x, 1, y, 0) == CUBLAS_STATUS_INVALID_VALUE);
  EXPECT(cublasSdot_64(h, INT_MAX + 1LL, x, 1, y, 1, &dot) == CUBLAS_STATUS_NOT_SUPPORTED);
  EXPECT(cublasScalEx(h, 1, &one, CUDA_R_32F, x, CUDA_R_16F, 1, CUDA_R_32F) ==
         CUBLAS_STATUS_NOT_SUPPORTED);
  EXPECT(cublasGemmEx(h, CUBLAS_OP_N, CUBLAS_OP_N, 2, 2, 2, &one, x, CUDA_R_32F, 2,
                      y, CUDA_R_32F, 2, &one, z, CUDA_R_32F, 2, CUBLAS_COMPUTE_32F_FAST_TF32,
                      CUBLAS_GEMM_DEFAULT) == CUBLAS_STATUS_NOT_SUPPORTED);
  EXPECT(cublasSgemm(h, CUBLAS_OP_N, CUBLAS_OP_N, 2, 2, 2, &one, x, 1, y, 2, &one, z, 2) ==
         CUBLAS_STATUS_INVALID_VALUE);
  EXPECT(cublasSgemmStridedBatched(h, CUBLAS_OP_N, CUBLAS_OP_N, 2, 2, 2, &one, x, 2, LLONG_MAX,
                                   y, 2, 4, &one, z, 2, 4, 4) == CUBLAS_STATUS_INVALID_VALUE);
  CHECK(cublasSetPointerMode(h, CUBLAS_POINTER_MODE_DEVICE));
  EXPECT(cublasSscal(h, 1, &one, x, 1) == CUBLAS_STATUS_INVALID_VALUE);
  float *host;
  CHECK(cudaMallocHost(&host, sizeof(float)));
  *host = 2;
  EXPECT(cublasSscal(h, 1, host, x, 1) == CUBLAS_STATUS_INVALID_VALUE);
  CHECK(cudaFreeHost(host));
  CHECK(cublasSetPointerMode(h, CUBLAS_POINTER_MODE_HOST));
}

int main(int argc, char **argv) {
  const bool guest = argc == 2 && !std::strcmp(argv[1], "--guest");
  cublasHandle_t h;
  CHECK(cublasCreate(&h));
  int version;
  CHECK(cublasGetVersion(h, &version));
  EXPECT(version == CUBLAS_VERSION);
  cudaStream_t stream, selected;
  CHECK(cudaStreamCreateWithFlags(&stream, cudaStreamNonBlocking));
  CHECK(cublasSetStream(h, stream));
  CHECK(cublasGetStream(h, &selected));
  EXPECT(selected == stream);
  float *x, *y, *z;
  CHECK(cudaMalloc(&x, 32 * sizeof(float)));
  CHECK(cudaMalloc(&y, 32 * sizeof(float)));
  CHECK(cudaMalloc(&z, 32 * sizeof(float)));
  vectors(h, stream, x, y, z);
  gemv(h, stream, x, y, z);
  products(h, stream, x, y, z, guest);
  if (guest)
    errors(h, x, y, z);
  CHECK(cublasDestroy(h));
  if (guest)
    EXPECT(cublasGetVersion(h, &version) == CUBLAS_STATUS_NOT_INITIALIZED);
  CHECK(cudaStreamDestroy(stream));
  CHECK(cudaFree(x));
  CHECK(cudaFree(y));
  CHECK(cudaFree(z));
  if (guest) {
    // A reset can reactivate the same context address with a new lifetime.
    CHECK(cublasCreate(&h));
    CHECK(cudaDeviceReset());
    CHECK(cudaFree(nullptr));
    EXPECT(cublasGetVersion(h, &version) == CUBLAS_STATUS_NOT_INITIALIZED);
    EXPECT(cublasSscal(h, 0, nullptr, nullptr, 1) == CUBLAS_STATUS_NOT_INITIALIZED);
    CHECK(cublasDestroy(h));
    CHECK(cublasCreate(&h));
    CHECK(cublasGetVersion(h, &version));
    CHECK(cublasDestroy(h));
  }
  std::puts("Verified cuBLAS scalar modes, vector strides, GEMV and batched GEMM");
}
