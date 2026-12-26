#pragma once

#include <cuda.h>
#include <cuda_runtime_api.h>

namespace vx::rt {
// The driver and runtime share error numbers in CUDA 13. Successful calls
// leave a pending launch error available to cudaGetLastError on this thread.
cudaError_t finish(cudaError_t error);
inline cudaError_t finish(CUresult result) {
  return finish(static_cast<cudaError_t>(result));
}

CUresult context(CUcontext *current = nullptr, unsigned long long *id = nullptr);
void forgetModules(CUcontext current);
void clearBindings(CUcontext current);

template <class Fn, class... Args>
cudaError_t call(Fn fn, Args... args) {
  if (auto status = context())
    return finish(status);
  return finish(fn(args...));
}

inline cudaStream_t perThread(cudaStream_t stream) {
  return stream ? stream : cudaStreamPerThread;
}
} // namespace vx::rt
