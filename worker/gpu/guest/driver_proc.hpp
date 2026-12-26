#pragma once
#include <cuda.h>
#include <string_view>

namespace vx::guest {
// ABI transition versions come from CUDA 13's cudaTypedefs.h. The query
// takes a base name (never "_v2", "_ptsz", etc.). Resolve only our own
// entry points, even if another library exports CUDA symbols or uses dlopen.
inline CUdriverProcAddressQueryResult lookupProcedure(std::string_view name, void *&out,
                                                        int version, bool perThread) {
  struct Binding {
    std::string_view name;
    int since;
    void *fn;
    bool streamVariant;
  };
#define BIND(base, symbol, since, stream) {#base, since, reinterpret_cast<void *>(symbol), stream}
#define API(name, since) BIND(name, name, since, false)
#define V2(name, since) BIND(name, name##_v2, since, false)
#define STREAM(name, since) BIND(name, name, since, true)
#define STREAM_V2(name, since) BIND(name, name##_v2, since, true)
  static const Binding bindings[] = {
      API(cuInit, 2000),
      API(cuDriverGetVersion, 2020),
      API(cuGetErrorName, 6000),
      API(cuGetErrorString, 6000),
      API(cuGetProcAddress, 11030), V2(cuGetProcAddress, 12000),
      API(cuDeviceGet, 2000),
      API(cuDeviceCanAccessPeer, 4000),
      API(cuDeviceGetP2PAttribute, 8000),
      API(cuDeviceGetCount, 2000),
      API(cuDeviceGetName, 2000),
      API(cuDeviceGetAttribute, 2000),
      API(cuDeviceTotalMem, 2000), V2(cuDeviceTotalMem, 3020),
      API(cuDeviceGetUuid, 9020), V2(cuDeviceGetUuid, 11040),
      API(cuDeviceGetPCIBusId, 4010),
      API(cuDeviceGetByPCIBusId, 4010),
      API(cuDeviceComputeCapability, 2000),
      API(cuDeviceGetProperties, 2000),
      API(cuDevicePrimaryCtxGetState, 7000),
      API(cuDevicePrimaryCtxRetain, 7000),
      API(cuDevicePrimaryCtxRelease, 7000), V2(cuDevicePrimaryCtxRelease, 11000),
      API(cuDevicePrimaryCtxReset, 7000), V2(cuDevicePrimaryCtxReset, 11000),
      API(cuDevicePrimaryCtxSetFlags, 7000), V2(cuDevicePrimaryCtxSetFlags, 11000),
      API(cuCtxCreate, 2000), V2(cuCtxCreate, 3020),
      BIND(cuCtxCreate, cuCtxCreate_v3, 11040, false),
      BIND(cuCtxCreate, cuCtxCreate_v4, 12050, false),
      API(cuCtxDestroy, 2000), V2(cuCtxDestroy, 4000),
      API(cuCtxPushCurrent, 2000), V2(cuCtxPushCurrent, 4000),
      API(cuCtxPopCurrent, 2000), V2(cuCtxPopCurrent, 4000),
      API(cuCtxGetCurrent, 4000),
      API(cuCtxSetCurrent, 4000),
      API(cuCtxGetApiVersion, 3020),
      API(cuCtxGetDevice, 2000), V2(cuCtxGetDevice, 13000),
      API(cuCtxGetFlags, 7000),
      API(cuCtxGetStreamPriorityRange, 5050),
      API(cuCtxSetFlags, 12010),
      API(cuCtxGetId, 12000),
      API(cuCtxSynchronize, 2000), V2(cuCtxSynchronize, 13000),
      API(cuCtxRecordEvent, 12050),
      API(cuCtxWaitEvent, 12050),
      API(cuCtxEnablePeerAccess, 4000),
      API(cuCtxDisablePeerAccess, 4000),
      API(cuMemGetInfo, 2000), V2(cuMemGetInfo, 3020),
      V2(cuMemAlloc, 3020),
      V2(cuMemAllocPitch, 3020),
      V2(cuMemFree, 3020),
      V2(cuMemGetAddressRange, 3020),
      STREAM(cuMemAllocAsync, 11020),
      STREAM(cuMemFreeAsync, 11020),
      API(cuMemAllocHost, 2000), V2(cuMemAllocHost, 3020),
      API(cuMemFreeHost, 2000),
      API(cuMemHostAlloc, 2020),
      API(cuMemHostGetFlags, 2030),
      API(cuMemHostRegister, 4000), V2(cuMemHostRegister, 6050),
      API(cuMemHostUnregister, 4000),
      API(cuPointerGetAttribute, 4000),
      API(cuPointerSetAttribute, 6000),
      API(cuPointerGetAttributes, 7000),
      STREAM(cuMemcpy, 4000),
      STREAM(cuMemcpyAsync, 4000),
      STREAM(cuMemcpyPeer, 4000),
      STREAM(cuMemcpyPeerAsync, 4000),
      STREAM(cuMemcpy3DPeer, 4000),
      STREAM(cuMemcpy3DPeerAsync, 4000),
      STREAM_V2(cuMemcpyHtoD, 3020),
      STREAM_V2(cuMemcpyDtoH, 3020),
      STREAM_V2(cuMemcpyDtoD, 3020),
      STREAM_V2(cuMemcpyHtoDAsync, 3020),
      STREAM_V2(cuMemcpyDtoHAsync, 3020),
      STREAM_V2(cuMemcpyDtoDAsync, 3020),
      STREAM_V2(cuMemcpy2D, 3020),
      STREAM_V2(cuMemcpy2DUnaligned, 3020),
      STREAM_V2(cuMemcpy2DAsync, 3020),
      STREAM_V2(cuMemcpy3D, 3020),
      STREAM_V2(cuMemcpy3DAsync, 3020),
      STREAM_V2(cuMemsetD8, 3020),
      STREAM_V2(cuMemsetD16, 3020),
      STREAM_V2(cuMemsetD32, 3020),
      STREAM_V2(cuMemsetD2D8, 3020),
      STREAM_V2(cuMemsetD2D16, 3020),
      STREAM_V2(cuMemsetD2D32, 3020),
      STREAM(cuMemsetD8Async, 3020),
      STREAM(cuMemsetD16Async, 3020),
      STREAM(cuMemsetD32Async, 3020),
      STREAM(cuMemsetD2D8Async, 3020),
      STREAM(cuMemsetD2D16Async, 3020),
      STREAM(cuMemsetD2D32Async, 3020),
      API(cuModuleLoad, 2000),
      API(cuModuleLoadData, 2000),
      API(cuModuleLoadDataEx, 2010),
      API(cuModuleLoadFatBinary, 2000),
      API(cuModuleUnload, 2000),
      API(cuModuleGetLoadingMode, 11070),
      API(cuModuleGetFunction, 2000),
      V2(cuModuleGetGlobal, 3020),
      API(cuFuncGetAttribute, 2020),
      API(cuFuncGetModule, 11000),
      API(cuFuncGetName, 12030),
      API(cuFuncGetParamInfo, 12040),
      API(cuFuncIsLoaded, 12040),
      API(cuFuncLoad, 12040),
      STREAM(cuLaunchKernel, 4000),
      STREAM(cuLaunchKernelEx, 11060),
      STREAM(cuLaunchCooperativeKernel, 9000),
      API(cuOccupancyMaxActiveBlocksPerMultiprocessor, 6050),
      API(cuOccupancyMaxActiveBlocksPerMultiprocessorWithFlags, 7000),
      API(cuOccupancyMaxPotentialBlockSize, 6050),
      API(cuOccupancyMaxPotentialBlockSizeWithFlags, 7000),
      API(cuStreamCreate, 2000),
      API(cuStreamCreateWithPriority, 5050),
      API(cuStreamDestroy, 2000), V2(cuStreamDestroy, 4000),
      STREAM(cuStreamGetCtx, 9020), STREAM_V2(cuStreamGetCtx, 12050),
      API(cuStreamGetGreenCtx, 12040),
      STREAM(cuStreamGetDevice, 12080),
      STREAM(cuStreamGetPriority, 5050),
      STREAM(cuStreamGetFlags, 5050),
      STREAM(cuStreamGetId, 12000),
      STREAM(cuStreamBeginCapture, 10000), STREAM_V2(cuStreamBeginCapture, 10010),
      STREAM(cuStreamEndCapture, 10000),
      STREAM(cuStreamGetCaptureInfo, 10010), STREAM_V2(cuStreamGetCaptureInfo, 11030),
      BIND(cuStreamGetCaptureInfo, cuStreamGetCaptureInfo_v3, 12030, true),
      API(cuGraphGetNodes, 10000), API(cuGraphDestroy, 10000),
      API(cuGraphInstantiateWithFlags, 11040), STREAM(cuGraphLaunch, 10000),
      API(cuGraphExecDestroy, 10000),
      STREAM(cuStreamIsCapturing, 10000),
      STREAM(cuStreamWaitEvent, 3020),
      STREAM(cuStreamQuery, 2000),
      STREAM(cuStreamSynchronize, 2000),
      API(cuEventCreate, 2000),
      API(cuEventDestroy, 2000), V2(cuEventDestroy, 4000),
      API(cuEventElapsedTime, 2000), V2(cuEventElapsedTime, 12080),
      API(cuEventQuery, 2000),
      API(cuEventSynchronize, 2000),
      STREAM(cuEventRecord, 2000),
      STREAM(cuEventRecordWithFlags, 11010),
  };
#undef STREAM_V2
#undef STREAM
#undef V2
#undef API
#undef BIND
  out = nullptr;
  auto status = CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND;
  int selected = 0;
  for (auto &b : bindings) {
    if (b.name != name)
      continue;
    status = CU_GET_PROC_ADDRESS_VERSION_NOT_SUFFICIENT;
    if (b.since <= version && b.since > selected &&
        !(perThread && b.streamVariant && version < 7000)) {
      selected = b.since;
      out = b.fn; // The per-thread symbols are aliases of the same functions.
    }
  }
  return out ? CU_GET_PROC_ADDRESS_SUCCESS : status;
}
} // namespace vx::guest
