// nvcc -arch=sm_121 --cudart shared runtime.cu -o runtime
#include <cuda_runtime.h>

#include <cstdio>
#include <cstdlib>
#include <vector>

static void check(cudaError_t result, const char *operation) {
  if (result != cudaSuccess) {
    std::fprintf(stderr, "%s failed with %s (%s)\n", operation, cudaGetErrorName(result),
                 cudaGetErrorString(result));
    std::exit(1);
  }
}
#define CUDA(expr) check((expr), #expr)

__constant__ int bias[2];
__device__ int processed;

// Mixed argument widths exercise the offsets and padding reported by the
// driver. The neighbouring lane reads the value through dynamic shared memory.
__global__ void transform(const int *src, char shift, double scale, int *dst, int n) {
  extern __shared__ int tile[];
  int i = blockIdx.x * blockDim.x + threadIdx.x;
  tile[threadIdx.x] = i < n ? src[i] : 0;
  __syncthreads();
  if (i < n) {
    dst[i] = int(scale * tile[threadIdx.x ^ 1]) + shift + bias[1];
    atomicAdd(&processed, 1);
  }
}

int main() {
  int count, device;
  CUDA(cudaGetDeviceCount(&count));
  if (!count)
    return 1;
  CUDA(cudaSetDevice(0));
  CUDA(cudaGetDevice(&device));
  cudaDeviceProp prop{};
  CUDA(cudaGetDeviceProperties(&prop, device));
  size_t available, total;
  CUDA(cudaMemGetInfo(&available, &total));
  if (!total || available > total || !prop.multiProcessorCount)
    return 2;

  constexpr int threads = 128, n = 4099;
  constexpr size_t shared = threads * sizeof(int), bytes = n * sizeof(int);
  int blocks;
  CUDA(cudaOccupancyMaxActiveBlocksPerMultiprocessor(&blocks, transform, threads, shared));
  cudaFuncAttributes fn{};
  CUDA(cudaFuncGetAttributes(&fn, transform));
  if (blocks < 1 || fn.maxThreadsPerBlock < threads)
    return 3;

  std::vector<int> input(n), output(n);
  for (int i = 0; i < n; ++i)
    input[i] = i % 91;
  int *src, *dst;
  CUDA(cudaMalloc(&src, bytes));
  CUDA(cudaMalloc(&dst, bytes));
  cudaStream_t compute, download;
  CUDA(cudaStreamCreateWithFlags(&compute, cudaStreamNonBlocking));
  CUDA(cudaStreamCreate(&download));
  cudaEvent_t begin, done;
  CUDA(cudaEventCreate(&begin));
  CUDA(cudaEventCreate(&done));

  int b = 17, actual = 0;
  size_t length;
  CUDA(cudaGetSymbolSize(&length, bias));
  if (length != 2 * sizeof(int))
    return 4;
  CUDA(cudaMemcpyToSymbol(bias, &b, sizeof(b), sizeof(b)));
  CUDA(cudaMemcpyAsync(src, input.data(), bytes, cudaMemcpyHostToDevice, compute));
  CUDA(cudaMemsetAsync(dst, 0, bytes, compute));
  CUDA(cudaEventRecord(begin, compute));
  transform<<<(n + threads - 1) / threads, threads, shared, compute>>>(src, 3, 2.0, dst, n);
  CUDA(cudaGetLastError());
  CUDA(cudaEventRecord(done, compute));
  CUDA(cudaStreamWaitEvent(download, done, 0));
  CUDA(cudaMemcpyAsync(output.data(), dst, bytes, cudaMemcpyDefault, download));
  CUDA(cudaStreamSynchronize(download));
  CUDA(cudaMemcpyFromSymbol(&actual, processed, sizeof(actual)));
  float ms;
  CUDA(cudaEventElapsedTime(&ms, begin, done));
  if (actual != n || !(ms >= 0))
    return 5;
  for (int i = 0; i < n; ++i) {
    int expected = 2 * ((i ^ 1) < n ? input[i ^ 1] : 0) + 3 + b;
    if (output[i] != expected) {
      std::fprintf(stderr, "element %d returned %d, expected %d\n", i, output[i], expected);
      return 6;
    }
  }
  CUDA(cudaEventDestroy(begin));
  CUDA(cudaEventDestroy(done));
  CUDA(cudaStreamDestroy(compute));
  CUDA(cudaStreamDestroy(download));
  CUDA(cudaFree(src));
  CUDA(cudaFree(dst));
  std::printf("%s sm_%d%d verified %d elements in %.3f ms\n", prop.name, prop.major,
              prop.minor, actual, ms);
}
