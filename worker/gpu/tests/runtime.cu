// Run this binary against NVIDIA's libraries and the guest DSOs. The
// --guest flag enables checks specific to protocol v1's unsupported modes.
#include <cuda.h>
#include <cuda_runtime.h>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>

#define EXPECT(expr) do { if (!(expr)) { \
  std::fprintf(stderr, "line %d failed %s\n", __LINE__, #expr); std::exit(1); \
} } while (0)
#define CUDA(expr) do { auto rc = (expr); if (rc != cudaSuccess) { \
  std::fprintf(stderr, "line %d failed %s (%s)\n", __LINE__, #expr, cudaGetErrorName(rc)); \
  std::exit(1); \
} } while (0)

__device__ int value;
__global__ void add(char a, double b, int c) { atomicAdd(&value, a + int(b) + c); }
__global__ void noArgs() { atomicAdd(&value, 1); }

static int readValue() {
  int result;
  CUDA(cudaMemcpyFromSymbol(&result, value, sizeof(result)));
  return result;
}

static void driverLookup() {
  void *fn;
  cudaDriverEntryPointQueryResult status;
  CUDA(cudaGetDriverEntryPointByVersion("cuDeviceGetCount", &fn, CUDART_VERSION,
                                          cudaEnableDefault, &status));
  EXPECT(fn && status == cudaDriverEntryPointSuccess);
  int count;
  EXPECT(reinterpret_cast<decltype(&cuDeviceGetCount)>(fn)(&count) == CUDA_SUCCESS && count > 0);
  CUDA(cudaGetDriverEntryPointByVersion("cuCtxGetId", &fn, 11000, cudaEnableLegacyStream, &status));
  EXPECT(!fn && status == cudaDriverEntryPointVersionNotSufficent);
  CUDA(cudaGetDriverEntryPointByVersion("cuMissingSymbol", &fn, CUDART_VERSION,
                                          cudaEnablePerThreadDefaultStream, &status));
  EXPECT(!fn && status == cudaDriverEntryPointSymbolNotFound);
  int ordinal = 0;
  CUDA(cudaSetValidDevices(&ordinal, 1));
  int access;
  CUDA(cudaDeviceCanAccessPeer(&access, 0, 0));
  EXPECT(!access);
  // A driver application can be the original owner of the primary context.
  CUcontext installed, current;
  EXPECT(cuDevicePrimaryCtxRetain(&installed, 0) == CUDA_SUCCESS);
  EXPECT(cuCtxSetCurrent(installed) == CUDA_SUCCESS);
  CUDA(cudaFree(nullptr));
  CUDA(cudaDeviceReset());
  EXPECT(cuCtxGetCurrent(&current) == CUDA_SUCCESS && current == installed);
  cudaStreamCaptureStatus capture;
  CUDA(cudaStreamGetCaptureInfo(nullptr, &capture));
  EXPECT(capture == cudaStreamCaptureStatusNone);
  EXPECT(cuDevicePrimaryCtxRelease(0) == CUDA_SUCCESS);
}

static void launches() {
  cudaKernel_t kernel;
  cudaFunction_t fn;
  CUDA(cudaGetKernel(&kernel, add));
  CUDA(cudaGetFuncBySymbol(&fn, reinterpret_cast<const void *>(add)));
  EXPECT(kernel && fn);
  const char *name;
  CUDA(cudaFuncGetName(&name, kernel));
  EXPECT(std::strstr(name, "add"));
  size_t offset, size;
  CUDA(cudaFuncGetParamInfo(kernel, 1, &offset, &size));
  EXPECT(offset == 8 && size == sizeof(double));

  char a = 1;
  double b = 2;
  int c = 3;
  void *args[] = {&a, &b, &c};
  CUDA(cudaLaunchKernel(kernel, 1, 1, args, 0, nullptr));
  cudaLaunchConfig_t config{};
  config.gridDim = config.blockDim = dim3(1);
  CUDA(cudaLaunchKernelExC(&config, reinterpret_cast<const void *>(add), args));
  int cooperative;
  CUDA(cudaDeviceGetAttribute(&cooperative, cudaDevAttrCooperativeLaunch, 0));
  if (cooperative)
    CUDA(cudaLaunchCooperativeKernel(reinterpret_cast<const void *>(add), 1, 1, args, 0, nullptr));
  noArgs<<<1, 1>>>();
  CUDA(cudaGetLastError());
  CUDA(cudaDeviceSynchronize());
  EXPECT(readValue() == 13 + 6 * cooperative);

  // Driver context addresses can be reused. Each must get fresh globals.
  CUcontext primary, other;
  EXPECT(cuCtxGetCurrent(&primary) == CUDA_SUCCESS && primary);
  for (int i = 1; i <= 6; ++i) {
    EXPECT(cuCtxCreate(&other, nullptr, 0, 0) == CUDA_SUCCESS);
    add<<<1, i>>>(a, b, c);
    CUDA(cudaGetLastError());
    EXPECT(readValue() == 6 * i);
    if (i == 1) {
      CUDA(cudaDeviceReset());
      EXPECT(readValue() == 6);
    }
    EXPECT(cuCtxDestroy(other) == CUDA_SUCCESS);
    CUcontext restored;
    EXPECT(cuCtxGetCurrent(&restored) == CUDA_SUCCESS && restored == primary);
  }
  EXPECT(readValue() == 13 + 6 * cooperative);

  CUDA(cudaDeviceReset());
  CUcontext current;
  EXPECT(cuCtxGetCurrent(&current) == CUDA_SUCCESS && current == primary);
  // NVCC caches a token for each kernel. It must resolve to a fresh module.
  noArgs<<<1, 1>>>();
  CUDA(cudaGetLastError());
  EXPECT(readValue() == 1);
}

static void threads() {
  noArgs<<<0, 1>>>();
  EXPECT(cudaPeekAtLastError() == cudaErrorInvalidValue);
  std::vector<std::thread> workers;
  for (int i = 1; i <= 4; ++i) {
    workers.emplace_back([i] {
      CUDA(cudaPeekAtLastError());
      int device;
      CUDA(cudaGetDevice(&device));
      EXPECT(device == 0);
      add<<<1, i>>>(1, 2, 3);
      CUDA(cudaGetLastError());
      CUDA(cudaDeviceSynchronize());
    });
  }
  for (auto &worker : workers)
    worker.join();
  EXPECT(cudaGetLastError() == cudaErrorInvalidValue);
  CUDA(cudaPeekAtLastError());
  EXPECT(readValue() == 61);
}

static void memory() {
  constexpr size_t bytes = 8 * 1024 * 1024 + 37; // Cross a wire chunk boundary.
  std::vector<unsigned char> input(bytes), output(bytes);
  for (size_t i = 0; i < bytes; ++i)
    input[i] = (i * 13 + 23) % 251;
  unsigned char *a, *b;
  CUDA(cudaMalloc(&a, bytes));
  CUDA(cudaMalloc(&b, bytes));
  cudaPointerAttributes info{};
  CUDA(cudaPointerGetAttributes(&info, a + 5));
  EXPECT(info.type == cudaMemoryTypeDevice && info.devicePointer == a + 5);
  CUDA(cudaMemcpy(a, input.data(), bytes, cudaMemcpyDefault));
  CUDA(cudaMemcpy(b, a, bytes, cudaMemcpyDeviceToDevice));
  CUDA(cudaMemcpy(output.data(), b, bytes, cudaMemcpyDefault));
  EXPECT(input == output);
  CUDA(cudaFree(a));
  CUDA(cudaFree(b));

  unsigned char *host;
  CUDA(cudaMallocHost(&host, 1024));
  CUDA(cudaPointerGetAttributes(&info, host + 3));
  EXPECT(info.type == cudaMemoryTypeHost && info.hostPointer == host + 3);
  cudaStream_t stream;
  CUDA(cudaStreamCreate(&stream));
  CUDA(cudaMallocAsync(&a, 1024, stream));
  CUDA(cudaMemsetAsync(a, 0xab, 1024, stream));
  CUDA(cudaMemcpyAsync(host, a, 1024, cudaMemcpyDeviceToHost, stream));
  CUDA(cudaFreeAsync(a, stream));
  CUDA(cudaStreamSynchronize(stream));
  for (int i = 0; i < 1024; ++i)
    EXPECT(host[i] == 0xab);
  CUDA(cudaStreamDestroy(stream));
  CUDA(cudaFreeHost(host));

  cudaExtent extent = make_cudaExtent(15, 4, 3);
  cudaPitchedPtr dev;
  CUDA(cudaMalloc3D(&dev, extent));
  CUDA(cudaMemset3D(dev, 9, extent));
  unsigned char in[12], out[180];
  std::memset(in, 3, sizeof(in));
  cudaMemcpy3DParms p{};
  p.srcPtr = make_cudaPitchedPtr(in, 3, 3, 2);
  p.dstPtr = dev;
  p.dstPos = make_cudaPos(4, 1, 1);
  p.extent = make_cudaExtent(3, 2, 2);
  p.kind = cudaMemcpyHostToDevice;
  CUDA(cudaMemcpy3D(&p));
  p = {};
  p.srcPtr = dev;
  p.dstPtr = make_cudaPitchedPtr(out, 15, 15, 4);
  p.extent = extent;
  p.kind = cudaMemcpyDeviceToHost;
  CUDA(cudaMemcpy3D(&p));
  for (int i = 0; i < 180; ++i) {
    int x = i % 15, y = i / 15 % 4, z = i / 60;
    EXPECT(out[i] == ((x >= 4 && x < 7 && y >= 1 && y < 3 && z > 0) ? 3 : 9));
  }
  CUDA(cudaFree(dev.ptr));
}

static void guestErrors() {
  void *ptr = nullptr;
  EXPECT(cudaMallocManaged(&ptr, 32) == cudaErrorNotSupported);
  EXPECT(cudaPeekAtLastError() == cudaErrorNotSupported);
  EXPECT(cudaGetLastError() == cudaErrorNotSupported);
  CUDA(cudaPeekAtLastError());
  EXPECT(cudaHostAlloc(&ptr, 32, cudaHostAllocMapped) == cudaErrorNotSupported);
  cudaMemLocation location{cudaMemLocationTypeDevice, 0};
  int host = 0;
  EXPECT(cudaMemAdvise(&host, sizeof(host), cudaMemAdviseSetPreferredLocation, location) ==
         cudaErrorNotSupported);
  EXPECT(cudaMemPrefetchAsync(&host, sizeof(host), location, 0) == cudaErrorNotSupported);
  cudaMemPool_t pool = nullptr;
  EXPECT(cudaDeviceGetDefaultMemPool(&pool, 0) == cudaErrorNotSupported);
  EXPECT(cudaMallocFromPoolAsync(&ptr, 32, pool, nullptr) == cudaErrorNotSupported);
  EXPECT(!ptr);
  size_t limit;
  EXPECT(cudaDeviceGetLimit(&limit, cudaLimitStackSize) == cudaErrorUnsupportedLimit);
  EXPECT(cudaStreamBeginCapture(nullptr, cudaStreamCaptureModeGlobal) ==
         cudaErrorStreamCaptureUnsupported);
  EXPECT(cudaEventCreateWithFlags(nullptr, 0) == cudaErrorInvalidValue);
  int v;
  EXPECT(cudaMemcpyFromSymbol(&v, value, sizeof(v), 1) == cudaErrorInvalidValue);
  EXPECT(cudaMemcpyToSymbol(value, &v, sizeof(v), 0, cudaMemcpyDeviceToHost) ==
         cudaErrorInvalidMemcpyDirection);
  EXPECT(cudaStreamDestroy(nullptr) == cudaErrorInvalidResourceHandle);
  EXPECT(cudaGetLastError() == cudaErrorInvalidResourceHandle);
  int managed;
  CUDA(cudaDeviceGetAttribute(&managed, cudaDevAttrManagedMemory, 0));
  EXPECT(!managed);
}

int main(int argc, char **argv) {
  driverLookup();
  launches();
  threads();
  memory();
  if (argc == 2 && !std::strcmp(argv[1], "--guest"))
    guestErrors();
  CUDA(cudaDeviceReset());
  std::puts("Verified launch ABI, context isolation, threads, transfers and device reset");
}
