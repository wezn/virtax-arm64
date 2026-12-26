#pragma once
#include <cuda.h>

namespace vx::guest {
struct ErrorText {
  const char *name, *description;
};

// These APIs must work before cuInit and after a failed connection. Return
// strings with static lifetime for every CUresult in the CUDA 13.0 header.
inline ErrorText errorText(CUresult error) {
  switch (error) {
  case CUDA_SUCCESS: return {"CUDA_SUCCESS", "no error"};
#define ERROR_TEXT(code, message) case CUDA_ERROR_##code: return {"CUDA_ERROR_" #code, message}
  ERROR_TEXT(INVALID_VALUE, "invalid argument");
  ERROR_TEXT(OUT_OF_MEMORY, "out of memory");
  ERROR_TEXT(NOT_INITIALIZED, "initialization error");
  ERROR_TEXT(DEINITIALIZED, "driver shutting down");
  ERROR_TEXT(PROFILER_DISABLED, "profiler disabled");
  ERROR_TEXT(PROFILER_NOT_INITIALIZED, "profiler not initialized");
  ERROR_TEXT(PROFILER_ALREADY_STARTED, "profiler already started");
  ERROR_TEXT(PROFILER_ALREADY_STOPPED, "profiler already stopped");
  ERROR_TEXT(STUB_LIBRARY, "CUDA stub library loaded");
  ERROR_TEXT(CALL_REQUIRES_NEWER_DRIVER, "the operation requires a newer CUDA driver");
  ERROR_TEXT(DEVICE_UNAVAILABLE, "CUDA device or GPU session unavailable");
  ERROR_TEXT(NO_DEVICE, "no CUDA-capable device is detected");
  ERROR_TEXT(INVALID_DEVICE, "invalid device ordinal");
  ERROR_TEXT(DEVICE_NOT_LICENSED, "CUDA device is not licensed");
  ERROR_TEXT(INVALID_IMAGE, "invalid device kernel image");
  ERROR_TEXT(INVALID_CONTEXT, "invalid device context");
  ERROR_TEXT(CONTEXT_ALREADY_CURRENT, "context is already current");
  ERROR_TEXT(MAP_FAILED, "memory mapping failed");
  ERROR_TEXT(UNMAP_FAILED, "memory unmapping failed");
  ERROR_TEXT(ARRAY_IS_MAPPED, "array is mapped");
  ERROR_TEXT(ALREADY_MAPPED, "already mapped");
  ERROR_TEXT(NO_BINARY_FOR_GPU, "no kernel image is available for this device");
  ERROR_TEXT(ALREADY_ACQUIRED, "already acquired");
  ERROR_TEXT(NOT_MAPPED, "not mapped");
  ERROR_TEXT(NOT_MAPPED_AS_ARRAY, "resource is not mapped as an array");
  ERROR_TEXT(NOT_MAPPED_AS_POINTER, "resource is not mapped as a pointer");
  ERROR_TEXT(ECC_UNCORRECTABLE, "uncorrectable ECC error");
  ERROR_TEXT(UNSUPPORTED_LIMIT, "unsupported limit");
  ERROR_TEXT(CONTEXT_ALREADY_IN_USE, "context already in use");
  ERROR_TEXT(PEER_ACCESS_UNSUPPORTED, "peer access unsupported");
  ERROR_TEXT(INVALID_PTX, "invalid PTX");
  ERROR_TEXT(INVALID_GRAPHICS_CONTEXT, "invalid graphics context");
  ERROR_TEXT(NVLINK_UNCORRECTABLE, "uncorrectable NVLink error");
  ERROR_TEXT(JIT_COMPILER_NOT_FOUND, "PTX JIT compiler was not found");
  ERROR_TEXT(UNSUPPORTED_PTX_VERSION, "unsupported PTX version");
  ERROR_TEXT(JIT_COMPILATION_DISABLED, "PTX JIT compilation is disabled");
  ERROR_TEXT(UNSUPPORTED_EXEC_AFFINITY, "unsupported exec affinity");
  ERROR_TEXT(UNSUPPORTED_DEVSIDE_SYNC, "device-side synchronization is unsupported");
  ERROR_TEXT(CONTAINED, "contained hardware fault");
  ERROR_TEXT(INVALID_SOURCE, "invalid CUDA source");
  ERROR_TEXT(FILE_NOT_FOUND, "file not found");
  ERROR_TEXT(SHARED_OBJECT_SYMBOL_NOT_FOUND, "shared object symbol not found");
  ERROR_TEXT(SHARED_OBJECT_INIT_FAILED, "shared object initialization failed");
  ERROR_TEXT(OPERATING_SYSTEM, "operating system error");
  ERROR_TEXT(INVALID_HANDLE, "invalid resource handle");
  ERROR_TEXT(ILLEGAL_STATE, "operation is invalid in the current state");
  ERROR_TEXT(LOSSY_QUERY, "the result cannot be represented by this query");
  ERROR_TEXT(NOT_FOUND, "named symbol not found");
  ERROR_TEXT(NOT_READY, "operation not ready");
  ERROR_TEXT(ILLEGAL_ADDRESS, "an illegal memory access was encountered");
  ERROR_TEXT(LAUNCH_OUT_OF_RESOURCES, "too many resources requested for launch");
  ERROR_TEXT(LAUNCH_TIMEOUT, "kernel launch timed out");
  ERROR_TEXT(LAUNCH_INCOMPATIBLE_TEXTURING, "launch incompatible texturing");
  ERROR_TEXT(PEER_ACCESS_ALREADY_ENABLED, "peer access already enabled");
  ERROR_TEXT(PEER_ACCESS_NOT_ENABLED, "peer access not enabled");
  ERROR_TEXT(PRIMARY_CONTEXT_ACTIVE, "primary context is already active");
  ERROR_TEXT(CONTEXT_IS_DESTROYED, "context has been destroyed");
  ERROR_TEXT(ASSERT, "device-side assertion failed");
  ERROR_TEXT(TOO_MANY_PEERS, "too many peers");
  ERROR_TEXT(HOST_MEMORY_ALREADY_REGISTERED, "host memory is already registered");
  ERROR_TEXT(HOST_MEMORY_NOT_REGISTERED, "host memory is not registered");
  ERROR_TEXT(HARDWARE_STACK_ERROR, "hardware stack error");
  ERROR_TEXT(ILLEGAL_INSTRUCTION, "illegal instruction");
  ERROR_TEXT(MISALIGNED_ADDRESS, "misaligned address");
  ERROR_TEXT(INVALID_ADDRESS_SPACE, "invalid address space");
  ERROR_TEXT(INVALID_PC, "invalid program counter");
  ERROR_TEXT(LAUNCH_FAILED, "kernel launch failed");
  ERROR_TEXT(COOPERATIVE_LAUNCH_TOO_LARGE, "cooperative launch is too large");
  ERROR_TEXT(TENSOR_MEMORY_LEAK, "tensor memory leak");
  ERROR_TEXT(NOT_PERMITTED, "operation not permitted");
  ERROR_TEXT(NOT_SUPPORTED, "operation not supported");
  ERROR_TEXT(SYSTEM_NOT_READY, "system not ready");
  ERROR_TEXT(SYSTEM_DRIVER_MISMATCH, "system and driver versions do not match");
  ERROR_TEXT(COMPAT_NOT_SUPPORTED_ON_DEVICE, "CUDA compatibility is unsupported on this device");
  ERROR_TEXT(MPS_CONNECTION_FAILED, "MPS connection failed");
  ERROR_TEXT(MPS_RPC_FAILURE, "MPS rpc failure");
  ERROR_TEXT(MPS_SERVER_NOT_READY, "MPS server not ready");
  ERROR_TEXT(MPS_MAX_CLIENTS_REACHED, "MPS max clients reached");
  ERROR_TEXT(MPS_MAX_CONNECTIONS_REACHED, "MPS max connections reached");
  ERROR_TEXT(MPS_CLIENT_TERMINATED, "MPS client terminated");
  ERROR_TEXT(CDP_NOT_SUPPORTED, "CUDA dynamic parallelism is unsupported");
  ERROR_TEXT(CDP_VERSION_MISMATCH, "CUDA dynamic parallelism version mismatch");
  ERROR_TEXT(STREAM_CAPTURE_UNSUPPORTED, "stream capture unsupported");
  ERROR_TEXT(STREAM_CAPTURE_INVALIDATED, "stream capture invalidated");
  ERROR_TEXT(STREAM_CAPTURE_MERGE, "stream capture merge");
  ERROR_TEXT(STREAM_CAPTURE_UNMATCHED, "stream capture unmatched");
  ERROR_TEXT(STREAM_CAPTURE_UNJOINED, "stream capture unjoined");
  ERROR_TEXT(STREAM_CAPTURE_ISOLATION, "stream capture isolation");
  ERROR_TEXT(STREAM_CAPTURE_IMPLICIT, "stream capture implicit");
  ERROR_TEXT(CAPTURED_EVENT, "captured event");
  ERROR_TEXT(STREAM_CAPTURE_WRONG_THREAD, "stream capture ended on the wrong thread");
  ERROR_TEXT(TIMEOUT, "operation timed out");
  ERROR_TEXT(GRAPH_EXEC_UPDATE_FAILURE, "graph executable update failed");
  ERROR_TEXT(EXTERNAL_DEVICE, "external device error");
  ERROR_TEXT(INVALID_CLUSTER_SIZE, "invalid cluster size");
  ERROR_TEXT(FUNCTION_NOT_LOADED, "function is not loaded");
  ERROR_TEXT(INVALID_RESOURCE_TYPE, "invalid resource type");
  ERROR_TEXT(INVALID_RESOURCE_CONFIGURATION, "invalid resource configuration");
  ERROR_TEXT(KEY_ROTATION, "key rotation failed");
  ERROR_TEXT(UNKNOWN, "unknown error");
#undef ERROR_TEXT
  default: return {nullptr, nullptr};
  }
}
} // namespace vx::guest
