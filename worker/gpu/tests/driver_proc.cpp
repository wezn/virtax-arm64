// Link this against the guest driver with -ldl. No GPU or socket is needed.
// It can also run against native CUDA 13 to compare ABI selection.
#ifdef NDEBUG
#undef NDEBUG
#endif
#define __CUDA_API_VERSION_INTERNAL
#include <cuda.h>
#include <cassert>
#include <dlfcn.h>

namespace {
void expect(const char *name, int version, const char *symbol, cuuint64_t flags = 0) {
  CUdriverProcAddressQueryResult status = CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND;
  void *out = nullptr;
  assert(cuGetProcAddress_v2(name, &out, version, flags, &status) == CUDA_SUCCESS);
  assert(status == CU_GET_PROC_ADDRESS_SUCCESS && out);
  assert(dlsym(RTLD_DEFAULT, symbol) == out);
}
} // namespace

int main() {
  expect("cuInit", 2000, "cuInit");
  expect("cuMemAlloc", 3020, "cuMemAlloc_v2");
  expect("cuMemcpyHtoD", 13000, "cuMemcpyHtoD_v2");
  expect("cuMemcpyHtoD", 13000, "cuMemcpyHtoD_v2_ptds", 2);
  expect("cuMemcpyPeer", 4000, "cuMemcpyPeer");
  expect("cuMemcpyPeerAsync", 13000, "cuMemcpyPeerAsync_ptsz", 2);
  expect("cuMemcpy3DPeer", 13000, "cuMemcpy3DPeer_ptds", 2);
  expect("cuMemcpy3DPeerAsync", 13000, "cuMemcpy3DPeerAsync");
  expect("cuGetProcAddress", 11030, "cuGetProcAddress");
  expect("cuGetProcAddress", 12000, "cuGetProcAddress_v2");
  expect("cuDeviceGetUuid", 11030, "cuDeviceGetUuid");
  expect("cuDeviceGetUuid", 11040, "cuDeviceGetUuid_v2");
  expect("cuDeviceCanAccessPeer", 4000, "cuDeviceCanAccessPeer");
  expect("cuCtxCreate", 11030, "cuCtxCreate_v2");
  expect("cuCtxCreate", 11040, "cuCtxCreate_v3");
  expect("cuCtxCreate", 12050, "cuCtxCreate_v4");
  expect("cuCtxGetDevice", 12080, "cuCtxGetDevice");
  expect("cuCtxGetDevice", 13000, "cuCtxGetDevice_v2");
  expect("cuCtxSynchronize", 13000, "cuCtxSynchronize_v2");
  expect("cuCtxGetStreamPriorityRange", 5050, "cuCtxGetStreamPriorityRange");
  expect("cuCtxRecordEvent", 12050, "cuCtxRecordEvent");
  expect("cuCtxWaitEvent", 12050, "cuCtxWaitEvent");
  expect("cuStreamGetGreenCtx", 12040, "cuStreamGetGreenCtx", 2);
  expect("cuStreamGetCtx", 12040, "cuStreamGetCtx_ptsz", 2);
  expect("cuStreamGetCtx", 12050, "cuStreamGetCtx_v2_ptsz", 2);
  expect("cuEventElapsedTime", 12080, "cuEventElapsedTime_v2");
  expect("cuLaunchKernel", 13000, "cuLaunchKernel", 1);
  expect("cuLaunchKernel", 13000, "cuLaunchKernel_ptsz", 2);
  expect("cuLaunchKernelEx", 13000, "cuLaunchKernelEx_ptsz", 2);
  expect("cuModuleGetGlobal", 13000, "cuModuleGetGlobal_v2");
  void *out = reinterpret_cast<void *>(1);
  CUdriverProcAddressQueryResult status;
  assert(cuGetProcAddress_v2("cuFuncGetParamInfo", &out, 12030, 0, &status) == 0);
  assert(!out && status == CU_GET_PROC_ADDRESS_VERSION_NOT_SUFFICIENT);
  assert(cuGetProcAddress_v2("cuMemcpyHtoD_v2", &out, 13000, 0, &status) == 0);
  assert(!out && status == CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND);
  assert(cuGetProcAddress_v2("malloc", &out, 13000, 0, &status) == 0);
  assert(!out && status == CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND);
  assert(cuGetProcAddress("cuMissing", &out, 11040, 0) == CUDA_ERROR_NOT_FOUND);
  assert(cuGetProcAddress_v2("cuInit", &out, 13010, 0, nullptr) == CUDA_ERROR_INVALID_VALUE);
  assert(cuGetProcAddress_v2("cuInit", &out, 13000, 4, nullptr) == CUDA_ERROR_INVALID_VALUE);
}
