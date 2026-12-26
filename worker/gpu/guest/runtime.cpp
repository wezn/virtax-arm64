#include "runtime.hpp"

#include <map>
#include <mutex>
#include <new>
#include <utility>

namespace {
using namespace vx::rt;
thread_local cudaError_t lastError = cudaSuccess;

// A primary context has one retain per device, shared by all runtime threads.
// When a driver user has already installed a context, use that context as-is.
struct Primaries {
  std::mutex lock;
  std::map<CUdevice, CUcontext> contexts;

  ~Primaries() {
    for (auto [device, ctx] : contexts) {
      forgetModules(ctx);
      cuDevicePrimaryCtxRelease(device);
    }
  }
};

Primaries &primaries() {
  static Primaries state;
  return state;
}

CUresult retain(CUdevice device, CUcontext &current) try {
  auto &state = primaries();
  std::lock_guard guard(state.lock);
  auto &ctx = state.contexts[device];
  if (!ctx) {
    if (auto status = cuDevicePrimaryCtxRetain(&ctx, device)) {
      state.contexts.erase(device);
      return status;
    }
  }
  current = ctx;
  return CUDA_SUCCESS;
} catch (const std::bad_alloc &) {
  return CUDA_ERROR_OUT_OF_MEMORY;
}

CUresult activate(CUdevice device, CUcontext &current) {
  if (auto status = retain(device, current))
    return status;
  return cuCtxSetCurrent(current);
}

CUresult lookup(CUdevice &device, int ordinal) {
  if (auto status = cuInit(0))
    return status;
  return cuDeviceGet(&device, ordinal);
}

// These features require the GPU to access guest CPU addresses, resources
// outside the session or operations absent from protocol v1.
CUresult attribute(int *out, cudaDeviceAttr attr, CUdevice dev) {
  switch (attr) {
  case cudaDevAttrManagedMemory:
  case cudaDevAttrConcurrentManagedAccess:
  case cudaDevAttrDirectManagedMemAccessFromHost:
  case cudaDevAttrCanMapHostMemory:
  case cudaDevAttrCanUseHostPointerForRegisteredMem:
  case cudaDevAttrHostNativeAtomicSupported:
  case cudaDevAttrPageableMemoryAccess:
  case cudaDevAttrPageableMemoryAccessUsesHostPageTables:
  case cudaDevAttrIpcEventSupport:
  case cudaDevAttrClusterLaunch:
  case cudaDevAttrMemoryPoolsSupported:
  case cudaDevAttrMemoryPoolSupportedHandleTypes:
  case cudaDevAttrHostMemoryPoolsSupported:
  case cudaDevAttrHostNumaMemoryPoolsSupported:
  case cudaDevAttrHostNumaMultinodeIpcSupported:
  case cudaDevAttrGPUDirectRDMASupported:
  case cudaDevAttrGPUDirectRDMAFlushWritesOptions:
  case cudaDevAttrGPUDirectRDMAWritesOrdering:
  case cudaDevAttrTimelineSemaphoreInteropSupported:
  case cudaDevAttrSparseCudaArraySupported:
  case cudaDevAttrDeferredMappingCudaArraySupported:
    *out = 0;
    return CUDA_SUCCESS;
  default:
    return cuDeviceGetAttribute(out, static_cast<CUdevice_attribute>(attr), dev);
  }
}
} // namespace

cudaError_t vx::rt::finish(cudaError_t error) {
  if (error != cudaSuccess)
    lastError = error;
  return error;
}

CUresult vx::rt::context(CUcontext *current) {
  if (auto status = cuInit(0))
    return status;
  CUcontext ctx;
  if (auto status = cuCtxGetCurrent(&ctx))
    return status;
  if (!ctx) {
    CUdevice device;
    if (auto status = cuDeviceGet(&device, 0))
      return status;
    if (auto status = activate(device, ctx))
      return status;
  }
  if (current)
    *current = ctx;
  return CUDA_SUCCESS;
}

extern "C" {
cudaError_t cudaGetLastError() {
  return std::exchange(lastError, cudaSuccess);
}

cudaError_t cudaPeekAtLastError() { return lastError; }

const char *cudaGetErrorName(cudaError_t error) {
  switch (error) {
#define ERROR_NAME(name) case name: return #name
    ERROR_NAME(cudaSuccess);
    ERROR_NAME(cudaErrorInvalidValue);
    ERROR_NAME(cudaErrorMemoryAllocation);
    ERROR_NAME(cudaErrorInitializationError);
    ERROR_NAME(cudaErrorCudartUnloading);
    ERROR_NAME(cudaErrorInvalidConfiguration);
    ERROR_NAME(cudaErrorInvalidPitchValue);
    ERROR_NAME(cudaErrorInvalidSymbol);
    ERROR_NAME(cudaErrorInvalidHostPointer);
    ERROR_NAME(cudaErrorInvalidDevicePointer);
    ERROR_NAME(cudaErrorInvalidMemcpyDirection);
    ERROR_NAME(cudaErrorInsufficientDriver);
    ERROR_NAME(cudaErrorIncompatibleDriverContext);
    ERROR_NAME(cudaErrorMissingConfiguration);
    ERROR_NAME(cudaErrorInvalidDeviceFunction);
    ERROR_NAME(cudaErrorNoDevice);
    ERROR_NAME(cudaErrorInvalidDevice);
    ERROR_NAME(cudaErrorInvalidKernelImage);
    ERROR_NAME(cudaErrorDeviceUninitialized);
    ERROR_NAME(cudaErrorNoKernelImageForDevice);
    ERROR_NAME(cudaErrorInvalidPtx);
    ERROR_NAME(cudaErrorUnsupportedPtxVersion);
    ERROR_NAME(cudaErrorUnsupportedLimit);
    ERROR_NAME(cudaErrorOperatingSystem);
    ERROR_NAME(cudaErrorInvalidResourceHandle);
    ERROR_NAME(cudaErrorIllegalState);
    ERROR_NAME(cudaErrorSymbolNotFound);
    ERROR_NAME(cudaErrorNotReady);
    ERROR_NAME(cudaErrorIllegalAddress);
    ERROR_NAME(cudaErrorLaunchOutOfResources);
    ERROR_NAME(cudaErrorLaunchTimeout);
    ERROR_NAME(cudaErrorSetOnActiveProcess);
    ERROR_NAME(cudaErrorContextIsDestroyed);
    ERROR_NAME(cudaErrorAssert);
    ERROR_NAME(cudaErrorHostMemoryAlreadyRegistered);
    ERROR_NAME(cudaErrorHostMemoryNotRegistered);
    ERROR_NAME(cudaErrorMisalignedAddress);
    ERROR_NAME(cudaErrorIllegalInstruction);
    ERROR_NAME(cudaErrorLaunchFailure);
    ERROR_NAME(cudaErrorCooperativeLaunchTooLarge);
    ERROR_NAME(cudaErrorNotPermitted);
    ERROR_NAME(cudaErrorNotSupported);
    ERROR_NAME(cudaErrorSystemNotReady);
    ERROR_NAME(cudaErrorSystemDriverMismatch);
    ERROR_NAME(cudaErrorStreamCaptureUnsupported);
    ERROR_NAME(cudaErrorInvalidClusterSize);
    ERROR_NAME(cudaErrorUnknown);
#undef ERROR_NAME
  default:
    const char *name = nullptr;
    cuGetErrorName(static_cast<CUresult>(error), &name);
    return name ? name : "cudaErrorUnknown";
  }
}

const char *cudaGetErrorString(cudaError_t error) {
  switch (error) {
  case cudaSuccess: return "no error";
  case cudaErrorInvalidConfiguration: return "invalid configuration argument";
  case cudaErrorInvalidPitchValue: return "invalid pitch argument";
  case cudaErrorInvalidSymbol: return "invalid device symbol";
  case cudaErrorInvalidHostPointer: return "invalid host pointer";
  case cudaErrorInvalidDevicePointer: return "invalid device pointer";
  case cudaErrorInvalidMemcpyDirection: return "invalid memcpy direction";
  case cudaErrorMissingConfiguration: return "missing launch configuration";
  case cudaErrorInvalidDeviceFunction: return "invalid device function";
  default:
    const char *message = nullptr;
    cuGetErrorString(static_cast<CUresult>(error), &message);
    return message ? message : cudaGetErrorName(error);
  }
}

cudaError_t cudaRuntimeGetVersion(int *version) {
  if (!version)
    return finish(cudaErrorInvalidValue);
  *version = CUDART_VERSION;
  return cudaSuccess;
}

cudaError_t cudaDriverGetVersion(int *version) {
  if (!version)
    return finish(cudaErrorInvalidValue);
  return finish(cuDriverGetVersion(version));
}

cudaError_t cudaGetDeviceCount(int *count) {
  if (!count)
    return finish(cudaErrorInvalidValue);
  if (auto status = cuInit(0))
    return finish(status);
  return finish(cuDeviceGetCount(count));
}

cudaError_t cudaGetDevice(int *device) {
  if (!device)
    return finish(cudaErrorInvalidValue);
  return call(cuCtxGetDevice, device);
}

cudaError_t cudaInitDevice(int ordinal, unsigned deviceFlags, unsigned flags) {
  if (flags & ~cudaInitDeviceFlagsAreValid)
    return finish(cudaErrorInvalidValue);
  CUdevice device;
  if (auto status = lookup(device, ordinal))
    return finish(status);
  if (flags & cudaInitDeviceFlagsAreValid) {
    if (deviceFlags & cudaDeviceMapHost)
      return finish(cudaErrorNotSupported);
    if (auto status = cuDevicePrimaryCtxSetFlags(device, deviceFlags))
      return finish(status);
  }
  CUcontext ctx;
  return finish(retain(device, ctx));
}

cudaError_t cudaSetDevice(int ordinal) {
  CUdevice device;
  if (auto status = lookup(device, ordinal))
    return finish(status);
  CUcontext ctx;
  return finish(activate(device, ctx));
}

cudaError_t cudaDeviceReset() {
  CUcontext ctx;
  if (auto status = context(&ctx))
    return finish(status);
  CUdevice device;
  if (auto status = cuCtxGetDevice(&device))
    return finish(status);
  auto &state = primaries();
  std::lock_guard guard(state.lock);
  auto it = state.contexts.find(device);
  if (it == state.contexts.end() || it->second != ctx)
    return finish(cudaErrorIncompatibleDriverContext);
  if (auto status = cuDevicePrimaryCtxReset(device))
    return finish(status);
  forgetModules(ctx);
  state.contexts.erase(it);
  // Reset destroys resources but leaves the runtime's retain outstanding.
  if (auto status = cuDevicePrimaryCtxRelease(device))
    return finish(status);
  return finish(cuCtxSetCurrent(nullptr));
}

cudaError_t cudaDeviceSynchronize() { return call(cuCtxSynchronize); }

cudaError_t cudaGetDeviceFlags(unsigned *flags) {
  return call(cuCtxGetFlags, flags);
}

cudaError_t cudaSetDeviceFlags(unsigned flags) {
  if (flags & cudaDeviceMapHost)
    return finish(cudaErrorNotSupported);
  return call(cuCtxSetFlags, flags);
}

cudaError_t cudaDeviceGetStreamPriorityRange(int *least, int *greatest) {
  return call(cuCtxGetStreamPriorityRange, least, greatest);
}

cudaError_t cudaDeviceGetAttribute(int *out, cudaDeviceAttr attr, int ordinal) {
  if (!out)
    return finish(cudaErrorInvalidValue);
  CUdevice device;
  if (auto status = lookup(device, ordinal))
    return finish(status);
  return finish(attribute(out, attr, device));
}

cudaError_t cudaDeviceGetPCIBusId(char *id, int len, int ordinal) {
  CUdevice device;
  if (auto status = lookup(device, ordinal))
    return finish(status);
  return finish(cuDeviceGetPCIBusId(id, len, device));
}

cudaError_t cudaDeviceGetByPCIBusId(int *device, const char *id) {
  if (auto status = cuInit(0))
    return finish(status);
  return finish(cuDeviceGetByPCIBusId(device, id));
}

cudaError_t cudaGetDeviceProperties(cudaDeviceProp *out, int ordinal) {
  if (!out)
    return finish(cudaErrorInvalidValue);
  CUdevice device;
  if (auto status = lookup(device, ordinal))
    return finish(status);
  cudaDeviceProp p{};
  if (auto status = cuDeviceGetName(p.name, sizeof(p.name), device))
    return finish(status);
  if (auto status = cuDeviceGetUuid(&p.uuid, device))
    return finish(status);
  if (auto status = cuDeviceTotalMem(&p.totalGlobalMem, device))
    return finish(status);

  CUresult error = CUDA_SUCCESS;
  auto get = [&](cudaDeviceAttr attr, auto &field) {
    if (error)
      return;
    int value;
    if (auto status = attribute(&value, attr, device)) {
      // Some newer attributes are unavailable on older driver revisions.
      if (status != CUDA_ERROR_INVALID_VALUE && status != CUDA_ERROR_NOT_SUPPORTED)
        error = status;
    } else {
      field = value;
    }
  };
  get(cudaDevAttrComputeCapabilityMajor, p.major);
  get(cudaDevAttrComputeCapabilityMinor, p.minor);
  get(cudaDevAttrMaxThreadsPerBlock, p.maxThreadsPerBlock);
  get(cudaDevAttrMultiProcessorCount, p.multiProcessorCount);
  get(cudaDevAttrMaxThreadsPerMultiProcessor, p.maxThreadsPerMultiProcessor);
  get(cudaDevAttrWarpSize, p.warpSize);
  get(cudaDevAttrMaxBlockDimX, p.maxThreadsDim[0]);
  get(cudaDevAttrMaxBlockDimY, p.maxThreadsDim[1]);
  get(cudaDevAttrMaxBlockDimZ, p.maxThreadsDim[2]);
  get(cudaDevAttrMaxGridDimX, p.maxGridSize[0]);
  get(cudaDevAttrMaxGridDimY, p.maxGridSize[1]);
  get(cudaDevAttrMaxGridDimZ, p.maxGridSize[2]);
  get(cudaDevAttrTotalConstantMemory, p.totalConstMem);
  get(cudaDevAttrMaxSharedMemoryPerBlock, p.sharedMemPerBlock);
  get(cudaDevAttrMaxRegistersPerBlock, p.regsPerBlock);
  get(cudaDevAttrMaxPitch, p.memPitch);
  get(cudaDevAttrTextureAlignment, p.textureAlignment);
  get(cudaDevAttrTexturePitchAlignment, p.texturePitchAlignment);
  get(cudaDevAttrSurfaceAlignment, p.surfaceAlignment);
  get(cudaDevAttrIntegrated, p.integrated);
  get(cudaDevAttrConcurrentKernels, p.concurrentKernels);
  get(cudaDevAttrEccEnabled, p.ECCEnabled);
  get(cudaDevAttrPciBusId, p.pciBusID);
  get(cudaDevAttrPciDeviceId, p.pciDeviceID);
  get(cudaDevAttrPciDomainId, p.pciDomainID);
  get(cudaDevAttrTccDriver, p.tccDriver);
  get(cudaDevAttrAsyncEngineCount, p.asyncEngineCount);
  get(cudaDevAttrUnifiedAddressing, p.unifiedAddressing);
  get(cudaDevAttrGlobalMemoryBusWidth, p.memoryBusWidth);
  get(cudaDevAttrL2CacheSize, p.l2CacheSize);
  get(cudaDevAttrMaxPersistingL2CacheSize, p.persistingL2CacheMaxSize);
  get(cudaDevAttrStreamPrioritiesSupported, p.streamPrioritiesSupported);
  get(cudaDevAttrGlobalL1CacheSupported, p.globalL1CacheSupported);
  get(cudaDevAttrLocalL1CacheSupported, p.localL1CacheSupported);
  get(cudaDevAttrMaxSharedMemoryPerMultiprocessor, p.sharedMemPerMultiprocessor);
  get(cudaDevAttrMaxRegistersPerMultiprocessor, p.regsPerMultiprocessor);
  get(cudaDevAttrIsMultiGpuBoard, p.isMultiGpuBoard);
  get(cudaDevAttrMultiGpuBoardGroupID, p.multiGpuBoardGroupID);
  get(cudaDevAttrComputePreemptionSupported, p.computePreemptionSupported);
  get(cudaDevAttrCooperativeLaunch, p.cooperativeLaunch);
  get(cudaDevAttrMaxSharedMemoryPerBlockOptin, p.sharedMemPerBlockOptin);
  get(cudaDevAttrMaxBlocksPerMultiprocessor, p.maxBlocksPerMultiProcessor);
  get(cudaDevAttrMaxAccessPolicyWindowSize, p.accessPolicyMaxWindowSize);
  get(cudaDevAttrReservedSharedMemoryPerBlock, p.reservedSharedMemPerBlock);
  get(cudaDevAttrHostRegisterSupported, p.hostRegisterSupported);
  get(cudaDevAttrHostRegisterReadOnlySupported, p.hostRegisterReadOnlySupported);
  get(cudaDevAttrNumaConfig, p.deviceNumaConfig);
  get(cudaDevAttrNumaId, p.deviceNumaId);
  get(cudaDevAttrMpsEnabled, p.mpsEnabled);
  get(cudaDevAttrHostNumaId, p.hostNumaId);
  get(cudaDevAttrGpuPciDeviceId, p.gpuPciDeviceID);
  get(cudaDevAttrGpuPciSubsystemId, p.gpuPciSubsystemID);
  if (error)
    return finish(error);
  *out = p;
  return cudaSuccess;
}

// The protocol presents one device per session.
cudaError_t cudaChooseDevice(int *device, const cudaDeviceProp *properties) {
  if (!properties || !device)
    return finish(cudaErrorInvalidValue);
  return finish(lookup(*device, 0));
}
} // extern "C"

extern "C" {
cudaError_t cudaStreamCreateWithPriority(cudaStream_t *stream, unsigned flags, int priority) {
  if (!stream || (flags & ~cudaStreamNonBlocking))
    return finish(cudaErrorInvalidValue);
  return call(cuStreamCreateWithPriority, stream, flags, priority);
}

cudaError_t cudaStreamCreateWithFlags(cudaStream_t *stream, unsigned flags) {
  return cudaStreamCreateWithPriority(stream, flags, 0);
}

cudaError_t cudaStreamCreate(cudaStream_t *stream) {
  return cudaStreamCreateWithFlags(stream, cudaStreamDefault);
}

cudaError_t cudaStreamGetFlags(cudaStream_t stream, unsigned *flags) {
  return call(cuStreamGetFlags, stream, flags);
}

cudaError_t cudaStreamGetPriority(cudaStream_t stream, int *priority) {
  return call(cuStreamGetPriority, stream, priority);
}

cudaError_t cudaStreamGetId(cudaStream_t stream, unsigned long long *id) {
  return call(cuStreamGetId, stream, id);
}

cudaError_t cudaStreamGetDevice(cudaStream_t stream, int *device) {
  return call(cuStreamGetDevice, stream, device);
}

cudaError_t cudaStreamSynchronize(cudaStream_t stream) {
  return call(cuStreamSynchronize, stream);
}

cudaError_t cudaStreamQuery(cudaStream_t stream) {
  return call(cuStreamQuery, stream);
}

cudaError_t cudaStreamDestroy(cudaStream_t stream) {
  if (!stream || stream == cudaStreamLegacy || stream == cudaStreamPerThread)
    return finish(cudaErrorInvalidResourceHandle);
  return call(cuStreamDestroy, stream);
}

cudaError_t cudaEventCreateWithFlags(cudaEvent_t *event, unsigned flags) {
  if (!event || (flags & ~(cudaEventBlockingSync | cudaEventDisableTiming | cudaEventInterprocess)))
    return finish(cudaErrorInvalidValue);
  if (flags & cudaEventInterprocess)
    return finish(cudaErrorNotSupported);
  return call(cuEventCreate, event, flags);
}

cudaError_t cudaEventCreate(cudaEvent_t *event) {
  return cudaEventCreateWithFlags(event, cudaEventDefault);
}

cudaError_t cudaEventRecord(cudaEvent_t event, cudaStream_t stream) {
  return call(cuEventRecord, event, stream);
}

cudaError_t cudaEventRecordWithFlags(cudaEvent_t event, cudaStream_t stream, unsigned flags) {
  if (flags)
    return finish(flags == cudaEventRecordExternal ? cudaErrorNotSupported : cudaErrorInvalidValue);
  return cudaEventRecord(event, stream);
}

cudaError_t cudaEventQuery(cudaEvent_t event) {
  return call(cuEventQuery, event);
}

cudaError_t cudaEventSynchronize(cudaEvent_t event) {
  return call(cuEventSynchronize, event);
}

cudaError_t cudaEventDestroy(cudaEvent_t event) {
  return call(cuEventDestroy, event);
}

cudaError_t cudaEventElapsedTime(float *ms, cudaEvent_t start, cudaEvent_t end) {
  return call(cuEventElapsedTime, ms, start, end);
}

cudaError_t cudaStreamWaitEvent(cudaStream_t stream, cudaEvent_t event, unsigned flags) {
  if (flags)
    return finish(flags == cudaEventWaitExternal ? cudaErrorNotSupported : cudaErrorInvalidValue);
  return call(cuStreamWaitEvent, stream, event, flags);
}

cudaError_t cudaStreamIsCapturing(cudaStream_t stream, cudaStreamCaptureStatus *status) {
  if (!status)
    return finish(cudaErrorInvalidValue);
  CUstreamCaptureStatus capture;
  if (auto error = call(cuStreamIsCapturing, stream, &capture))
    return error;
  *status = static_cast<cudaStreamCaptureStatus>(capture);
  return cudaSuccess;
}

cudaError_t cudaStreamBeginCapture(cudaStream_t, cudaStreamCaptureMode) {
  return finish(cudaErrorStreamCaptureUnsupported);
}

cudaError_t cudaStreamEndCapture(cudaStream_t, cudaGraph_t *) {
  return finish(cudaErrorStreamCaptureUnsupported);
}

cudaError_t cudaStreamSynchronize_ptsz(cudaStream_t stream) {
  return cudaStreamSynchronize(perThread(stream));
}

cudaError_t cudaStreamQuery_ptsz(cudaStream_t stream) {
  return cudaStreamQuery(perThread(stream));
}

cudaError_t cudaStreamGetFlags_ptsz(cudaStream_t stream, unsigned *flags) {
  return cudaStreamGetFlags(perThread(stream), flags);
}

cudaError_t cudaStreamGetPriority_ptsz(cudaStream_t stream, int *priority) {
  return cudaStreamGetPriority(perThread(stream), priority);
}

cudaError_t cudaStreamGetId_ptsz(cudaStream_t stream, unsigned long long *id) {
  return cudaStreamGetId(perThread(stream), id);
}

cudaError_t cudaStreamGetDevice_ptsz(cudaStream_t stream, int *device) {
  return cudaStreamGetDevice(perThread(stream), device);
}

cudaError_t cudaEventRecord_ptsz(cudaEvent_t event, cudaStream_t stream) {
  return cudaEventRecord(event, perThread(stream));
}

cudaError_t cudaEventRecordWithFlags_ptsz(cudaEvent_t event, cudaStream_t stream, unsigned flags) {
  return cudaEventRecordWithFlags(event, perThread(stream), flags);
}

cudaError_t cudaStreamWaitEvent_ptsz(cudaStream_t stream, cudaEvent_t event, unsigned flags) {
  return cudaStreamWaitEvent(perThread(stream), event, flags);
}

cudaError_t cudaStreamIsCapturing_ptsz(cudaStream_t stream, cudaStreamCaptureStatus *status) {
  return cudaStreamIsCapturing(perThread(stream), status);
}

cudaError_t cudaStreamBeginCapture_ptsz(cudaStream_t stream, cudaStreamCaptureMode mode) {
  return cudaStreamBeginCapture(perThread(stream), mode);
}

cudaError_t cudaStreamEndCapture_ptsz(cudaStream_t stream, cudaGraph_t *graph) {
  return cudaStreamEndCapture(perThread(stream), graph);
}
} // extern "C"
