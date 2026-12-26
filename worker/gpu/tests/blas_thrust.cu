// nvcc -arch=sm_121 --cudart shared blas_thrust.cu -lcublas -o blas_thrust
// Thrust kernels and cuBLAS must see the same device pointers and stream.
#include <cublas_v2.h>
#include <cuda_runtime.h>
#include <thrust/device_vector.h>
#include <thrust/host_vector.h>
#include <thrust/scan.h>
#include <thrust/sequence.h>
#include <thrust/sort.h>
#include <thrust/transform.h>

#include <cstdio>

#define CHECK(expr) do { auto rc = (expr); if (rc != 0) { \
  std::fprintf(stderr, "line %d failed %s (%d)\n", __LINE__, #expr, int(rc)); return 1; \
} } while (0)

struct Sample {
  __host__ __device__ float operator()(float x) const { return (int(x) * 7) % 103; }
};

int main() {
  constexpr int n = 12345;
  thrust::device_vector<float> x(n), y(n, 1);
  cudaStream_t stream;
  CHECK(cudaStreamCreate(&stream));
  auto policy = thrust::cuda::par.on(stream);
  thrust::sequence(policy, x.begin(), x.end());
  thrust::transform(policy, x.begin(), x.end(), x.begin(), Sample{});
  thrust::sort(policy, x.begin(), x.end());

  cublasHandle_t h;
  CHECK(cublasCreate(&h));
  CHECK(cublasSetStream(h, stream));
  float two = 2;
  CHECK(cublasSaxpy(h, n, &two, thrust::raw_pointer_cast(x.data()), 1,
                    thrust::raw_pointer_cast(y.data()), 1));
  thrust::inclusive_scan(policy, y.begin(), y.end(), y.begin());
  CHECK(cudaStreamSynchronize(stream));
  CHECK(cublasDestroy(h));
  CHECK(cudaStreamDestroy(stream));

  // All intermediate sums fit exactly in FP32. Check every prefix, including
  // runs of equal keys spanning sort and scan block boundaries.
  int counts[103]{};
  for (int i = 0; i < n; ++i)
    ++counts[(i * 7) % 103];
  int expected = 0, index = 0;
  thrust::host_vector<float> results(y);
  for (int key = 0; key < 103; ++key) {
    for (int i = 0; i < counts[key]; ++i) {
      expected += 2 * key + 1;
      if (results[index] != expected) {
        std::fprintf(stderr, "prefix %d returned %g, expected %d\n", index, results[index], expected);
        return 2;
      }
      ++index;
    }
  }
  std::printf("Verified %d Thrust and cuBLAS prefix sums, total %d\n", index, expected);
}
