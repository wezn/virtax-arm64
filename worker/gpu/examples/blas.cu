// nvcc -arch=sm_121 --cudart shared blas.cu -lcublas -o blas
#include <cublas_v2.h>
#include <cuda_runtime.h>

#include <cstdio>
#include <cstdlib>

static void check(cudaError_t status, const char *op) {
  if (status != cudaSuccess) {
    std::fprintf(stderr, "%s failed with %s\n", op, cudaGetErrorName(status));
    std::exit(1);
  }
}

static void check(cublasStatus_t status, const char *op) {
  if (status != CUBLAS_STATUS_SUCCESS) {
    std::fprintf(stderr, "%s failed with %s\n", op, cublasGetStatusName(status));
    std::exit(1);
  }
}
#define CHECK(expr) check((expr), #expr)

int main() {
  cublasHandle_t handle;
  CHECK(cublasCreate(&handle));
  cudaStream_t stream;
  CHECK(cudaStreamCreateWithFlags(&stream, cudaStreamNonBlocking));
  CHECK(cublasSetStream(handle, stream));

  float *x, *y, *z;
  CHECK(cudaMalloc(&x, 12 * sizeof(float)));
  CHECK(cudaMalloc(&y, 12 * sizeof(float)));
  CHECK(cudaMalloc(&z, 8 * sizeof(float)));
  const float v[] = {1, 2, 3, 4}, w[] = {5, 6, 7, 8};
  CHECK(cublasSetVectorAsync(4, sizeof(float), v, 1, x, 1, stream));
  CHECK(cublasSetVectorAsync(4, sizeof(float), w, 1, y, 1, stream));
  float two = 2, half = 0.5f, dot;
  CHECK(cublasSscal(handle, 4, &two, x, 1));
  CHECK(cublasSaxpy(handle, 4, &half, x, 1, y, 1));
  CHECK(cublasSdot(handle, 4, x, 1, y, 1, &dot));
  if (dot != 200) {
    std::fprintf(stderr, "dot returned %g, expected 200\n", dot);
    return 2;
  }

  // Two column-major 2x3 matrices per input. Form both 2x2 products
  // A * transpose(B) and then accumulate the first product a second time.
  const float a[] = {1, 2, 3, 4, 5, 6, 6, 1, 2, 4, 7, 3};
  const float b[] = {3, 4, 0, 2, 5, 1, 4, 3, 2, 1, 1, 0};
  float result[8], one = 1, zero = 0;
  CHECK(cublasSetMatrixAsync(2, 6, sizeof(float), a, 2, x, 2, stream));
  CHECK(cublasSetMatrixAsync(2, 6, sizeof(float), b, 2, y, 2, stream));
  CHECK(cublasSgemmStridedBatched(handle, CUBLAS_OP_N, CUBLAS_OP_T, 2, 2, 3, &one,
                                  x, 2, 6, y, 2, 6, &zero, z, 2, 4, 2));
  CHECK(cublasSgemm(handle, CUBLAS_OP_N, CUBLAS_OP_T, 2, 2, 3, &one,
                    x, 2, y, 2, &one, z, 2));
  CHECK(cublasGetMatrixAsync(2, 4, sizeof(float), z, 2, result, 2, stream));
  CHECK(cudaStreamSynchronize(stream));
  for (int batch = 0; batch < 2; ++batch) {
    for (int col = 0; col < 2; ++col) {
      for (int row = 0; row < 2; ++row) {
        float expected = 0;
        for (int k = 0; k < 3; ++k)
          expected += a[batch * 6 + 2 * k + row] * b[batch * 6 + 2 * k + col];
        if (!batch)
          expected *= 2;
        int i = batch * 4 + 2 * col + row;
        if (result[i] != expected) {
          std::fprintf(stderr, "element %d returned %g, expected %g\n", i, result[i], expected);
          return 3;
        }
      }
    }
  }
  CHECK(cublasDestroy(handle));
  CHECK(cudaStreamDestroy(stream));
  CHECK(cudaFree(x));
  CHECK(cudaFree(y));
  CHECK(cudaFree(z));
  std::printf("Verified dot %g and both 2x2 matrix products\n", dot);
}
