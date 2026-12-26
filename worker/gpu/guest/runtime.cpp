#include "runtime.hpp"

#include <climits>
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
  if (ctx) {
    unsigned long long id;
    auto status = cuCtxGetId(ctx, &id);
    if (status == CUDA_ERROR_CONTEXT_IS_DESTROYED || status == CUDA_ERROR_INVALID_CONTEXT) {
      // A driver application can explicitly reset the primary context.
      forgetModules(ctx);
      if (auto error = cuDevicePrimaryCtxRelease(device))
        return error;
      ctx = nullptr;
    } else if (status) {
      return status;
    }
  }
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

CUresult vx::rt::context(CUcontext *current, unsigned long long *id) {
  if (auto status = cuInit(0))
    return status;
  CUcontext ctx;
  if (auto status = cuCtxGetCurrent(&ctx))
    return status;
  unsigned long long unused;
  auto status = ctx ? cuCtxGetId(ctx, id ? id : &unused) : CUDA_SUCCESS;
  if (!ctx || status == CUDA_ERROR_CONTEXT_IS_DESTROYED) {
    // A reset deactivates the primary context without taking it off any
    // thread's stack. The driver can still identify its device. A destroyed
    // non-primary context has no such device and must remain an error.
    CUdevice device;
    if (auto error = ctx ? cuCtxGetDevice(&device) : cuDeviceGet(&device, 0))
      return ctx ? status : error;
    if (auto error = activate(device, ctx))
      return error;
    status = id ? cuCtxGetId(ctx, id) : CUDA_SUCCESS;
  }
  if (!status && current)
    *current = ctx;
  return status;
}

#pragma GCC visibility push(default)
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
    ERROR_NAME(cudaErrorProfilerDisabled);
    ERROR_NAME(cudaErrorProfilerNotInitialized);
    ERROR_NAME(cudaErrorProfilerAlreadyStarted);
    ERROR_NAME(cudaErrorProfilerAlreadyStopped);
    ERROR_NAME(cudaErrorInvalidConfiguration);
    ERROR_NAME(cudaErrorInvalidPitchValue);
    ERROR_NAME(cudaErrorInvalidSymbol);
    ERROR_NAME(cudaErrorInvalidHostPointer);
    ERROR_NAME(cudaErrorInvalidDevicePointer);
    ERROR_NAME(cudaErrorInvalidTexture);
    ERROR_NAME(cudaErrorInvalidTextureBinding);
    ERROR_NAME(cudaErrorInvalidChannelDescriptor);
    ERROR_NAME(cudaErrorInvalidMemcpyDirection);
    ERROR_NAME(cudaErrorAddressOfConstant);
    ERROR_NAME(cudaErrorTextureFetchFailed);
    ERROR_NAME(cudaErrorTextureNotBound);
    ERROR_NAME(cudaErrorSynchronizationError);
    ERROR_NAME(cudaErrorInvalidFilterSetting);
    ERROR_NAME(cudaErrorInvalidNormSetting);
    ERROR_NAME(cudaErrorMixedDeviceExecution);
    ERROR_NAME(cudaErrorNotYetImplemented);
    ERROR_NAME(cudaErrorMemoryValueTooLarge);
    ERROR_NAME(cudaErrorStubLibrary);
    ERROR_NAME(cudaErrorInsufficientDriver);
    ERROR_NAME(cudaErrorCallRequiresNewerDriver);
    ERROR_NAME(cudaErrorInvalidSurface);
    ERROR_NAME(cudaErrorDuplicateVariableName);
    ERROR_NAME(cudaErrorDuplicateTextureName);
    ERROR_NAME(cudaErrorDuplicateSurfaceName);
    ERROR_NAME(cudaErrorDevicesUnavailable);
    ERROR_NAME(cudaErrorIncompatibleDriverContext);
    ERROR_NAME(cudaErrorMissingConfiguration);
    ERROR_NAME(cudaErrorPriorLaunchFailure);
    ERROR_NAME(cudaErrorLaunchMaxDepthExceeded);
    ERROR_NAME(cudaErrorLaunchFileScopedTex);
    ERROR_NAME(cudaErrorLaunchFileScopedSurf);
    ERROR_NAME(cudaErrorSyncDepthExceeded);
    ERROR_NAME(cudaErrorLaunchPendingCountExceeded);
    ERROR_NAME(cudaErrorInvalidDeviceFunction);
    ERROR_NAME(cudaErrorNoDevice);
    ERROR_NAME(cudaErrorInvalidDevice);
    ERROR_NAME(cudaErrorDeviceNotLicensed);
    ERROR_NAME(cudaErrorSoftwareValidityNotEstablished);
    ERROR_NAME(cudaErrorStartupFailure);
    ERROR_NAME(cudaErrorInvalidKernelImage);
    ERROR_NAME(cudaErrorDeviceUninitialized);
    ERROR_NAME(cudaErrorMapBufferObjectFailed);
    ERROR_NAME(cudaErrorUnmapBufferObjectFailed);
    ERROR_NAME(cudaErrorArrayIsMapped);
    ERROR_NAME(cudaErrorAlreadyMapped);
    ERROR_NAME(cudaErrorNoKernelImageForDevice);
    ERROR_NAME(cudaErrorAlreadyAcquired);
    ERROR_NAME(cudaErrorNotMapped);
    ERROR_NAME(cudaErrorNotMappedAsArray);
    ERROR_NAME(cudaErrorNotMappedAsPointer);
    ERROR_NAME(cudaErrorECCUncorrectable);
    ERROR_NAME(cudaErrorUnsupportedLimit);
    ERROR_NAME(cudaErrorDeviceAlreadyInUse);
    ERROR_NAME(cudaErrorPeerAccessUnsupported);
    ERROR_NAME(cudaErrorInvalidPtx);
    ERROR_NAME(cudaErrorInvalidGraphicsContext);
    ERROR_NAME(cudaErrorNvlinkUncorrectable);
    ERROR_NAME(cudaErrorJitCompilerNotFound);
    ERROR_NAME(cudaErrorUnsupportedPtxVersion);
    ERROR_NAME(cudaErrorJitCompilationDisabled);
    ERROR_NAME(cudaErrorUnsupportedExecAffinity);
    ERROR_NAME(cudaErrorUnsupportedDevSideSync);
    ERROR_NAME(cudaErrorContained);
    ERROR_NAME(cudaErrorInvalidSource);
    ERROR_NAME(cudaErrorFileNotFound);
    ERROR_NAME(cudaErrorSharedObjectSymbolNotFound);
    ERROR_NAME(cudaErrorSharedObjectInitFailed);
    ERROR_NAME(cudaErrorOperatingSystem);
    ERROR_NAME(cudaErrorInvalidResourceHandle);
    ERROR_NAME(cudaErrorIllegalState);
    ERROR_NAME(cudaErrorLossyQuery);
    ERROR_NAME(cudaErrorSymbolNotFound);
    ERROR_NAME(cudaErrorNotReady);
    ERROR_NAME(cudaErrorIllegalAddress);
    ERROR_NAME(cudaErrorLaunchOutOfResources);
    ERROR_NAME(cudaErrorLaunchTimeout);
    ERROR_NAME(cudaErrorLaunchIncompatibleTexturing);
    ERROR_NAME(cudaErrorPeerAccessAlreadyEnabled);
    ERROR_NAME(cudaErrorPeerAccessNotEnabled);
    ERROR_NAME(cudaErrorSetOnActiveProcess);
    ERROR_NAME(cudaErrorContextIsDestroyed);
    ERROR_NAME(cudaErrorAssert);
    ERROR_NAME(cudaErrorTooManyPeers);
    ERROR_NAME(cudaErrorHostMemoryAlreadyRegistered);
    ERROR_NAME(cudaErrorHostMemoryNotRegistered);
    ERROR_NAME(cudaErrorHardwareStackError);
    ERROR_NAME(cudaErrorIllegalInstruction);
    ERROR_NAME(cudaErrorMisalignedAddress);
    ERROR_NAME(cudaErrorInvalidAddressSpace);
    ERROR_NAME(cudaErrorInvalidPc);
    ERROR_NAME(cudaErrorLaunchFailure);
    ERROR_NAME(cudaErrorCooperativeLaunchTooLarge);
    ERROR_NAME(cudaErrorTensorMemoryLeak);
    ERROR_NAME(cudaErrorNotPermitted);
    ERROR_NAME(cudaErrorNotSupported);
    ERROR_NAME(cudaErrorSystemNotReady);
    ERROR_NAME(cudaErrorSystemDriverMismatch);
    ERROR_NAME(cudaErrorCompatNotSupportedOnDevice);
    ERROR_NAME(cudaErrorMpsConnectionFailed);
    ERROR_NAME(cudaErrorMpsRpcFailure);
    ERROR_NAME(cudaErrorMpsServerNotReady);
    ERROR_NAME(cudaErrorMpsMaxClientsReached);
    ERROR_NAME(cudaErrorMpsMaxConnectionsReached);
    ERROR_NAME(cudaErrorMpsClientTerminated);
    ERROR_NAME(cudaErrorCdpNotSupported);
    ERROR_NAME(cudaErrorCdpVersionMismatch);
    ERROR_NAME(cudaErrorStreamCaptureUnsupported);
    ERROR_NAME(cudaErrorStreamCaptureInvalidated);
    ERROR_NAME(cudaErrorStreamCaptureMerge);
    ERROR_NAME(cudaErrorStreamCaptureUnmatched);
    ERROR_NAME(cudaErrorStreamCaptureUnjoined);
    ERROR_NAME(cudaErrorStreamCaptureIsolation);
    ERROR_NAME(cudaErrorStreamCaptureImplicit);
    ERROR_NAME(cudaErrorCapturedEvent);
    ERROR_NAME(cudaErrorStreamCaptureWrongThread);
    ERROR_NAME(cudaErrorTimeout);
    ERROR_NAME(cudaErrorGraphExecUpdateFailure);
    ERROR_NAME(cudaErrorExternalDevice);
    ERROR_NAME(cudaErrorInvalidClusterSize);
    ERROR_NAME(cudaErrorFunctionNotLoaded);
    ERROR_NAME(cudaErrorInvalidResourceType);
    ERROR_NAME(cudaErrorInvalidResourceConfiguration);
    ERROR_NAME(cudaErrorUnknown);
#undef ERROR_NAME
  default:
    return "cudaErrorUnknown";
  }
}

const char *cudaGetErrorString(cudaError_t error) {
  switch (error) {
  case cudaSuccess: return "no error";
  case cudaErrorInvalidValue: return "invalid argument";
  case cudaErrorMemoryAllocation: return "out of memory";
  case cudaErrorInvalidResourceHandle: return "invalid resource handle";
  case cudaErrorNotSupported: return "operation not supported";
  case cudaErrorStreamCaptureUnsupported: return "stream capture not supported";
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

cudaError_t cudaGetDriverEntryPointByVersion(const char *name, void **out, unsigned version,
                                             unsigned long long flags,
                                             cudaDriverEntryPointQueryResult *status) {
  if (!name || !out || version > INT_MAX)
    return finish(cudaErrorInvalidValue);
  if (auto error = cuInit(0))
    return finish(error);
  CUdriverProcAddressQueryResult result;
  if (auto error = cuGetProcAddress(name, out, version, flags, &result))
    return finish(error);
  if (status)
    *status = static_cast<cudaDriverEntryPointQueryResult>(result);
  return cudaSuccess;
}

cudaError_t cudaGetDriverEntryPointByVersion_ptsz(const char *name, void **out, unsigned version,
                                                  unsigned long long flags,
                                                  cudaDriverEntryPointQueryResult *status) {
  if (flags == cudaEnableDefault)
    flags = cudaEnablePerThreadDefaultStream;
  return cudaGetDriverEntryPointByVersion(name, out, version, flags, status);
}

cudaError_t cudaGetDriverEntryPoint(const char *name, void **out, unsigned long long flags,
                                    cudaDriverEntryPointQueryResult *status) {
  return cudaGetDriverEntryPointByVersion(name, out, CUDART_VERSION, flags, status);
}

cudaError_t cudaGetDriverEntryPoint_ptsz(const char *name, void **out, unsigned long long flags,
                                         cudaDriverEntryPointQueryResult *status) {
  return cudaGetDriverEntryPointByVersion_ptsz(name, out, CUDART_VERSION, flags, status);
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

cudaError_t cudaSetValidDevices(int *list, int count) {
  // The only possible nonempty preference list is our single device.
  if (count < 0 || count > 1 || (count && !list))
    return finish(cudaErrorInvalidValue);
  CUdevice device;
  return finish(lookup(device, count ? list[0] : 0));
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
  CUcontext primary = nullptr;
  if (it != state.contexts.end()) {
    primary = it->second;
  } else {
    // A driver caller may have retained and installed the primary itself.
    unsigned flags;
    int active;
    if (auto status = cuDevicePrimaryCtxGetState(device, &flags, &active))
      return finish(status);
    if (active) {
      if (auto status = cuDevicePrimaryCtxRetain(&primary, device))
        return finish(status);
      if (auto status = cuDevicePrimaryCtxRelease(device))
        return finish(status);
    }
  }
  if (ctx != primary) {
    // Driver-owned contexts keep their allocations and module globals.
    clearBindings(ctx);
    return cudaSuccess;
  }
  if (auto status = cuDevicePrimaryCtxReset(device))
    return finish(status);
  forgetModules(ctx);
  if (it != state.contexts.end()) {
    // Reset destroys resources but leaves the runtime's retain outstanding.
    if (auto status = cuDevicePrimaryCtxRelease(device))
      return finish(status);
    state.contexts.erase(it);
  }
  return cudaSuccess;
}

cudaError_t cudaDeviceSynchronize() { return call(cuCtxSynchronize); }

cudaError_t cudaDeviceGetLimit(size_t *out, cudaLimit) {
  return finish(out ? cudaErrorUnsupportedLimit : cudaErrorInvalidValue);
}

cudaError_t cudaDeviceSetLimit(cudaLimit, size_t) {
  return finish(cudaErrorUnsupportedLimit);
}

cudaError_t cudaDeviceGetCacheConfig(cudaFuncCache *out) {
  return finish(out ? cudaErrorNotSupported : cudaErrorInvalidValue);
}

cudaError_t cudaDeviceSetCacheConfig(cudaFuncCache) {
  return finish(cudaErrorNotSupported);
}

cudaError_t cudaGetDeviceFlags(unsigned *flags) {
  if (!flags)
    return finish(cudaErrorInvalidValue);
  if (auto error = call(cuCtxGetFlags, flags))
    return error;
  *flags &= ~cudaDeviceMapHost;
  return cudaSuccess;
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

cudaError_t cudaDeviceCanAccessPeer(int *out, int ordinal, int peer) {
  if (!out)
    return finish(cudaErrorInvalidValue);
  CUdevice device;
  if (auto status = lookup(device, ordinal))
    return finish(status);
  CUdevice other;
  if (auto status = cuDeviceGet(&other, peer))
    return finish(status);
  return finish(cuDeviceCanAccessPeer(out, device, other));
}

cudaError_t cudaDeviceEnablePeerAccess(int peer, unsigned flags) {
  if (flags)
    return finish(cudaErrorInvalidValue);
  CUdevice device;
  if (auto status = lookup(device, peer))
    return finish(status);
  return finish(cudaErrorPeerAccessUnsupported);
}

cudaError_t cudaDeviceDisablePeerAccess(int peer) {
  CUdevice device;
  if (auto status = lookup(device, peer))
    return finish(status);
  return finish(cudaErrorPeerAccessNotEnabled);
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
#pragma GCC visibility pop

#pragma GCC visibility push(default)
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
  return call(cuEventRecordWithFlags, event, stream, flags);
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

cudaError_t cudaStreamGetCaptureInfo(cudaStream_t stream, cudaStreamCaptureStatus *status,
                                     unsigned long long *id, cudaGraph_t *graph,
                                     const cudaGraphNode_t **deps,
                                     const cudaGraphEdgeData **edges, size_t *count) {
  if (!status) return finish(cudaErrorInvalidValue);
  CUstreamCaptureStatus capture;
  cuuint64_t token = 0;
  const CUgraphEdgeData *data = nullptr;
  if (auto err = call(cuStreamGetCaptureInfo, stream, &capture, &token, graph, deps,
                      edges ? &data : nullptr, count))
    return err;
  *status = static_cast<cudaStreamCaptureStatus>(capture);
  if (id && capture != CU_STREAM_CAPTURE_STATUS_NONE) *id = token;
  if (edges && capture != CU_STREAM_CAPTURE_STATUS_NONE)
    *edges = reinterpret_cast<const cudaGraphEdgeData *>(data);
  return cudaSuccess;
}

cudaError_t cudaStreamBeginCapture(cudaStream_t stream, cudaStreamCaptureMode mode) {
  return call(cuStreamBeginCapture, stream, static_cast<CUstreamCaptureMode>(mode));
}

cudaError_t cudaStreamEndCapture(cudaStream_t stream, cudaGraph_t *out) {
  return call(cuStreamEndCapture, stream, out);
}

cudaError_t cudaGraphInstantiate(cudaGraphExec_t *out, cudaGraph_t graph, unsigned long long flags) {
  return call(cuGraphInstantiateWithFlags, out, graph, flags);
}

cudaError_t cudaGraphInstantiateWithFlags(cudaGraphExec_t *out, cudaGraph_t graph,
                                          unsigned long long flags) {
  return cudaGraphInstantiate(out, graph, flags);
}

cudaError_t cudaGraphGetNodes(cudaGraph_t graph, cudaGraphNode_t *nodes, size_t *count) {
  return call(cuGraphGetNodes, graph, nodes, count);
}

cudaError_t cudaGraphLaunch(cudaGraphExec_t exec, cudaStream_t stream) {
  return call(cuGraphLaunch, exec, stream);
}

cudaError_t cudaGraphLaunch_ptsz(cudaGraphExec_t exec, cudaStream_t stream) {
  return cudaGraphLaunch(exec, perThread(stream));
}

cudaError_t cudaGraphDestroy(cudaGraph_t graph) { return call(cuGraphDestroy, graph); }
cudaError_t cudaGraphExecDestroy(cudaGraphExec_t exec) { return call(cuGraphExecDestroy, exec); }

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

cudaError_t cudaStreamGetCaptureInfo_ptsz(cudaStream_t stream, cudaStreamCaptureStatus *status,
                                          unsigned long long *id, cudaGraph_t *graph,
                                          const cudaGraphNode_t **deps,
                                          const cudaGraphEdgeData **edges, size_t *count) {
  return cudaStreamGetCaptureInfo(perThread(stream), status, id, graph, deps, edges, count);
}

cudaError_t cudaStreamBeginCapture_ptsz(cudaStream_t stream, cudaStreamCaptureMode mode) {
  return cudaStreamBeginCapture(perThread(stream), mode);
}

cudaError_t cudaStreamEndCapture_ptsz(cudaStream_t stream, cudaGraph_t *graph) {
  return cudaStreamEndCapture(perThread(stream), graph);
}
} // extern "C"
#pragma GCC visibility pop
