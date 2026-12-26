// Exercise the CUDA 13 imports used by eager CUDA clients without installing PyTorch.
#include <cublas_v2.h>
#include <cuda_runtime_api.h>

#include <algorithm>
#include <cassert>
#include <climits>
#include <initializer_list>
#include <thread>

int main() {
  int least = 1, greatest = -1, supported = 1;
  assert(cudaDeviceGetAttribute(&supported, cudaDevAttrStreamPrioritiesSupported, 0) == cudaSuccess);
  assert(cudaDeviceGetStreamPriorityRange(&least, &greatest) == cudaSuccess);
  assert(greatest <= 0 && least >= 0);
  assert(supported || (least == 0 && greatest == 0));
  for (int requested : {INT_MIN, -1, 0, 1, INT_MAX}) {
    cudaStream_t stream;
    assert(cudaStreamCreateWithPriority(&stream, cudaStreamNonBlocking, requested) == cudaSuccess);
    int actual = requested;
    assert(cudaStreamGetPriority(stream, &actual) == cudaSuccess);
    assert(actual == std::clamp(requested, greatest, least));
    assert(cudaStreamDestroy(stream) == cudaSuccess);
  }

  auto mode = cudaStreamCaptureModeRelaxed;
  assert(cudaThreadExchangeStreamCaptureMode(&mode) == cudaSuccess);
  assert(mode == cudaStreamCaptureModeGlobal);
  std::thread([] {
    auto other = cudaStreamCaptureModeThreadLocal;
    assert(cudaThreadExchangeStreamCaptureMode(&other) == cudaSuccess);
    assert(other == cudaStreamCaptureModeGlobal);
  }).join();
  assert(cudaThreadExchangeStreamCaptureMode(&mode) == cudaSuccess);
  assert(mode == cudaStreamCaptureModeRelaxed);
  assert(cudaThreadExchangeStreamCaptureMode(nullptr) == cudaErrorInvalidValue);
  assert(cudaGetLastError() == cudaErrorInvalidValue);

  assert(cudaStreamBeginCaptureToGraph(nullptr, nullptr, nullptr, nullptr, 0,
                                      cudaStreamCaptureModeGlobal) ==
         cudaErrorStreamCaptureUnsupported);
  assert(cudaGetLastError() == cudaErrorStreamCaptureUnsupported);
  size_t count = 42;
  assert(cudaGraphGetNodes(nullptr, nullptr, &count) == cudaErrorInvalidResourceHandle);
  assert(count == 42 && cudaGetLastError() == cudaErrorInvalidResourceHandle);
  assert(cudaGetLastError() == cudaSuccess);

  cublasHandle_t handle;
  assert(cublasCreate(&handle) == CUBLAS_STATUS_SUCCESS);
  assert(cublasSetSmCountTarget(handle, 1) == CUBLAS_STATUS_NOT_SUPPORTED);
  double dot = 42;
  assert(cublasDdot(handle, 1, nullptr, 1, nullptr, 1, &dot) == CUBLAS_STATUS_NOT_SUPPORTED);
  assert(dot == 42);
  assert(cublasDestroy(handle) == CUBLAS_STATUS_SUCCESS);
}
