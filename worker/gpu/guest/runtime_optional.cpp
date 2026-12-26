#include "runtime.hpp"

#include <cuda_profiler_api.h>

// Shared CUDA clients (including libtorch_cuda) resolve these imports even
// for eager execution. Keep the prototypes checked against the CUDA headers
// and report failures through both the return value and cudaGetLastError.
#pragma GCC visibility push(default)
extern "C" {
using vx::rt::finish;

#define UNSUPPORTED(name, ...) \
  cudaError_t name(__VA_ARGS__) { return finish(cudaErrorNotSupported); }

UNSUPPORTED(cudaDeviceGetGraphMemAttribute, int, cudaGraphMemAttributeType, void *)
UNSUPPORTED(cudaDeviceSetGraphMemAttribute, int, cudaGraphMemAttributeType, void *)
UNSUPPORTED(cudaGraphAddNode, cudaGraphNode_t *, cudaGraph_t, const cudaGraphNode_t *,
            const cudaGraphEdgeData *, size_t, cudaGraphNodeParams *)
UNSUPPORTED(cudaGraphConditionalHandleCreate, cudaGraphConditionalHandle *, cudaGraph_t,
            unsigned, unsigned)
UNSUPPORTED(cudaGraphDestroy, cudaGraph_t)
UNSUPPORTED(cudaGraphExecDestroy, cudaGraphExec_t)
UNSUPPORTED(cudaGraphGetNodes, cudaGraph_t, cudaGraphNode_t *, size_t *)
UNSUPPORTED(cudaGraphInstantiate, cudaGraphExec_t *, cudaGraph_t, unsigned long long)
UNSUPPORTED(cudaGraphInstantiateWithFlags, cudaGraphExec_t *, cudaGraph_t, unsigned long long)
UNSUPPORTED(cudaGraphLaunch, cudaGraphExec_t, cudaStream_t)
UNSUPPORTED(cudaGraphNodeGetDependencies, cudaGraphNode_t, cudaGraphNode_t *,
            cudaGraphEdgeData *, size_t *)
UNSUPPORTED(cudaGraphRetainUserObject, cudaGraph_t, cudaUserObject_t, unsigned, unsigned)
UNSUPPORTED(cudaUserObjectCreate, cudaUserObject_t *, void *, cudaHostFn_t, unsigned, unsigned)
UNSUPPORTED(cudaUserObjectRelease, cudaUserObject_t, unsigned)
UNSUPPORTED(cudaStreamAddCallback, cudaStream_t, cudaStreamCallback_t, void *, unsigned)
UNSUPPORTED(cudaLaunchHostFunc, cudaStream_t, cudaHostFn_t, void *)
UNSUPPORTED(cudaStreamUpdateCaptureDependencies, cudaStream_t, cudaGraphNode_t *,
            const cudaGraphEdgeData *, size_t, unsigned)

UNSUPPORTED(cudaIpcCloseMemHandle, void *)
UNSUPPORTED(cudaIpcGetEventHandle, cudaIpcEventHandle_t *, cudaEvent_t)
UNSUPPORTED(cudaIpcGetMemHandle, cudaIpcMemHandle_t *, void *)
UNSUPPORTED(cudaIpcOpenEventHandle, cudaEvent_t *, cudaIpcEventHandle_t)
UNSUPPORTED(cudaIpcOpenMemHandle, void **, cudaIpcMemHandle_t, unsigned)
UNSUPPORTED(cudaMemPoolSetAccess, cudaMemPool_t, const cudaMemAccessDesc *, size_t)
UNSUPPORTED(cudaMemcpyPeerAsync, void *, int, const void *, int, size_t, cudaStream_t)

UNSUPPORTED(cudaKernelSetAttributeForDevice, cudaKernel_t, cudaFuncAttribute, int, int)
UNSUPPORTED(cudaLibraryGetGlobal, void **, size_t *, cudaLibrary_t, const char *)
UNSUPPORTED(cudaLibraryGetKernel, cudaKernel_t *, cudaLibrary_t, const char *)
UNSUPPORTED(cudaLibraryGetKernelCount, unsigned *, cudaLibrary_t)
UNSUPPORTED(cudaLibraryGetManaged, void **, size_t *, cudaLibrary_t, const char *)
UNSUPPORTED(cudaLibraryGetUnifiedFunction, void **, cudaLibrary_t, const char *)
UNSUPPORTED(cudaLibraryLoadData, cudaLibrary_t *, const void *, cudaJitOption *, void **,
            unsigned, cudaLibraryOption *, void **, unsigned)
UNSUPPORTED(cudaLibraryLoadFromFile, cudaLibrary_t *, const char *, cudaJitOption *, void **,
            unsigned, cudaLibraryOption *, void **, unsigned)
UNSUPPORTED(cudaLibraryUnload, cudaLibrary_t)
UNSUPPORTED(cudaProfilerStart)
UNSUPPORTED(cudaProfilerStop)
#undef UNSUPPORTED

cudaError_t cudaStreamBeginCaptureToGraph(cudaStream_t, cudaGraph_t, const cudaGraphNode_t *,
                                          const cudaGraphEdgeData *, size_t, cudaStreamCaptureMode) {
  return finish(cudaErrorStreamCaptureUnsupported);
}

// Capture mode belongs to the calling thread, independent of whether a
// capture is in progress. Exchanging it does not enable graph capture.
cudaError_t cudaThreadExchangeStreamCaptureMode(cudaStreamCaptureMode *mode) {
  static thread_local cudaStreamCaptureMode current = cudaStreamCaptureModeGlobal;
  if (!mode || (*mode != cudaStreamCaptureModeGlobal && *mode != cudaStreamCaptureModeThreadLocal &&
                *mode != cudaStreamCaptureModeRelaxed))
    return finish(cudaErrorInvalidValue);
  auto previous = current;
  current = *mode;
  *mode = previous;
  return cudaSuccess;
}
} // extern "C"
#pragma GCC visibility pop
