#include "runtime.hpp"

#include <fatbinary_section.h>

#include <climits>
#include <map>
#include <mutex>
#include <new>
#include <vector>

namespace {
using namespace vx::rt;

// NVCC's constructors run even in processes which never touch a GPU. Record
// the image and names here, and load them only in the caller's current context.
// NVCC 13 caches the kernel token in a static variable in each launch stub.
// Use the registered host stub as that token: it survives a device reset,
// whereas the CUfunction is valid only for one instance of the module.
struct Global {
  CUdeviceptr address{};
  size_t size{};
};

struct Module {
  CUmodule handle{};
  unsigned long long contextId{};
  std::map<const void *, CUfunction> functions;
  std::map<const void *, Global> globals;
};

struct Binary {
  const void *image{};
  cudaError_t error{};
  std::map<const void *, const char *> kernels, variables;
  std::map<CUcontext, Module> modules;
};

std::mutex registryLock;
std::map<void **, Binary> binaries;

void registerSymbol(void **handle, const void *host, const char *name, bool kernel) {
  std::lock_guard guard(registryLock);
  auto it = binaries.find(handle);
  if (it == binaries.end() || !host || !name) {
    finish(cudaErrorInvalidKernelImage);
    return;
  }
  auto &binary = it->second;
  try {
    (kernel ? binary.kernels : binary.variables)[host] = name;
  } catch (const std::bad_alloc &) {
    binary.error = finish(cudaErrorMemoryAllocation);
  }
}

cudaError_t unsupported(void **handle) {
  std::lock_guard guard(registryLock);
  auto it = binaries.find(handle);
  if (it != binaries.end())
    it->second.error = cudaErrorNotSupported;
  return finish(cudaErrorNotSupported);
}

// Resolve functions and globals under one lock so two threads cannot upload
// the same module twice or cache handles from different module instances.
template <class Resolve>
cudaError_t resolve(const void *host, bool kernel, Resolve action) try {
  CUcontext ctx;
  unsigned long long contextId;
  if (auto status = context(&ctx, &contextId))
    return finish(status);
  std::lock_guard guard(registryLock);
  for (auto &[_, binary] : binaries) {
    auto &names = kernel ? binary.kernels : binary.variables;
    auto it = names.find(host);
    if (it == names.end())
      continue;
    if (binary.error)
      return finish(binary.error);
    auto &module = binary.modules[ctx];
    // A driver user may have destroyed the context behind our back and
    // received the very same pointer for the next context.
    if (module.handle && module.contextId != contextId)
      module = {};
    if (!module.handle) {
      // Reap bookkeeping for other retired contexts on cache misses only.
      std::erase_if(binary.modules, [ctx](const auto &entry) {
        if (entry.first == ctx)
          return false;
        unsigned long long id;
        auto status = cuCtxGetId(entry.first, &id);
        return status == CUDA_ERROR_INVALID_CONTEXT || status == CUDA_ERROR_CONTEXT_IS_DESTROYED ||
               (status == CUDA_SUCCESS && id != entry.second.contextId);
      });
      CUmodule loaded;
      if (auto status = cuModuleLoadData(&loaded, binary.image))
        return finish(status);
      module.handle = loaded;
      module.contextId = contextId;
    }
    auto status = action(module, it->second);
    if (status != CUDA_ERROR_NOT_FOUND)
      return finish(status);
  }
  return finish(kernel ? cudaErrorInvalidDeviceFunction : cudaErrorInvalidSymbol);
} catch (const std::bad_alloc &) {
  return finish(cudaErrorMemoryAllocation);
}

cudaError_t function(const void *host, CUfunction &out) {
  return resolve(host, true, [&](Module &module, const char *name) {
    auto &fn = module.functions[host];
    if (!fn) {
      CUfunction loaded;
      if (auto status = cuModuleGetFunction(&loaded, module.handle, name))
        return status;
      fn = loaded;
    }
    out = fn;
    return CUDA_SUCCESS;
  });
}

cudaError_t variable(const void *host, Global &out) {
  return resolve(host, false, [&](Module &module, const char *name) {
    auto &global = module.globals[host];
    if (!global.address) {
      Global loaded;
      if (auto status = cuModuleGetGlobal(&loaded.address, &loaded.size, module.handle, name))
        return status;
      global = loaded;
    }
    out = global;
    return CUDA_SUCCESS;
  });
}

struct Configuration {
  dim3 grid, block;
  size_t shared;
  cudaStream_t stream;
};

thread_local std::vector<Configuration> configurations;

cudaError_t launch(const void *host, dim3 grid, dim3 block, void **args, size_t shared,
                   cudaStream_t stream, bool cooperative) {
  if (!grid.x || !grid.y || !grid.z || !block.x || !block.y || !block.z ||
      shared > UINT_MAX)
    return finish(cudaErrorInvalidValue);
  CUfunction fn;
  if (auto error = function(host, fn))
    return error;
  if (cooperative)
    return finish(cuLaunchCooperativeKernel(fn, grid.x, grid.y, grid.z, block.x, block.y,
                                            block.z, shared, stream, args));
  return finish(cuLaunchKernel(fn, grid.x, grid.y, grid.z, block.x, block.y, block.z,
                               shared, stream, args, nullptr));
}

cudaError_t launchEx(const cudaLaunchConfig_t *config, const void *host, void **args,
                     bool ptds) {
  if (!config || (config->numAttrs && !config->attrs))
    return finish(cudaErrorInvalidValue);
  bool cooperative = false;
  for (unsigned i = 0; i < config->numAttrs; ++i) {
    const auto &attr = config->attrs[i];
    if (attr.id == cudaLaunchAttributeCooperative)
      cooperative = attr.val.cooperative;
    else if (attr.id != cudaLaunchAttributeIgnore)
      return finish(cudaErrorNotSupported);
  }
  return launch(host, config->gridDim, config->blockDim, args, config->dynamicSmemBytes,
                ptds ? perThread(config->stream) : config->stream, cooperative);
}
} // namespace

void vx::rt::forgetModules(CUcontext ctx) {
  std::lock_guard guard(registryLock);
  for (auto &[_, binary] : binaries)
    binary.modules.erase(ctx);
}

void vx::rt::clearBindings(CUcontext ctx) {
  std::lock_guard guard(registryLock);
  for (auto &[_, binary] : binaries) {
    auto it = binary.modules.find(ctx);
    if (it != binary.modules.end()) {
      it->second.functions.clear();
      it->second.globals.clear();
    }
  }
}

#pragma GCC visibility push(default)
extern "C" {
void **__cudaRegisterFatBinary(void *wrapper) try {
  auto *fatbin = static_cast<const __fatBinC_Wrapper_t *>(wrapper);
  if (!fatbin || fatbin->magic != FATBINC_MAGIC || !fatbin->data ||
      (fatbin->version != FATBINC_VERSION && fatbin->version != FATBINC_LINK_VERSION)) {
    finish(cudaErrorInvalidKernelImage);
    return nullptr;
  }
  std::lock_guard guard(registryLock);
  auto handle = static_cast<void **>(wrapper);
  binaries[handle].image = fatbin->data;
  return handle;
} catch (const std::bad_alloc &) {
  finish(cudaErrorMemoryAllocation);
  return nullptr;
}

void __cudaRegisterFunction(void **handle, const char *host, char *, const char *name,
                            int, uint3 *, uint3 *, dim3 *, dim3 *, int *) {
  registerSymbol(handle, host, name, true);
}

void __cudaRegisterVar(void **handle, char *host, char *, const char *name,
                       int, size_t, int, int) {
  registerSymbol(handle, host, name, false);
}

void __cudaRegisterManagedVar(void **handle, void **, char *, const char *,
                              int, size_t, int, int) {
  unsupported(handle);
}

void __cudaRegisterTexture(void **handle, const struct textureReference *, const void **,
                           const char *, int, int, int) {
  unsupported(handle);
}

void __cudaRegisterSurface(void **handle, const struct surfaceReference *, const void **,
                           const char *, int, int, int) {
  unsupported(handle);
}

void __cudaRegisterFatBinaryEnd(void **) {}

char __cudaInitModule(void **handle) {
  std::lock_guard guard(registryLock);
  auto it = binaries.find(handle);
  return it != binaries.end() && !it->second.error;
}

void __cudaUnregisterFatBinary(void **handle) {
  std::lock_guard guard(registryLock);
  auto it = binaries.find(handle);
  if (it == binaries.end())
    return;
  for (auto &[ctx, module] : it->second.modules) {
    unsigned long long id;
    if (!module.handle || cuCtxGetId(ctx, &id) != CUDA_SUCCESS || id != module.contextId ||
        cuCtxPushCurrent(ctx) != CUDA_SUCCESS)
      continue;
    cuModuleUnload(module.handle);
    CUcontext previous;
    cuCtxPopCurrent(&previous);
  }
  binaries.erase(it);
}

unsigned __cudaPushCallConfiguration(dim3 grid, dim3 block, size_t shared,
                                     cudaStream_t stream) try {
  configurations.push_back({grid, block, shared, stream});
  return cudaSuccess;
} catch (const std::bad_alloc &) {
  return finish(cudaErrorMemoryAllocation);
}

cudaError_t __cudaPopCallConfiguration(dim3 *grid, dim3 *block, size_t *shared, void *stream) {
  if (!grid || !block || !shared || !stream)
    return finish(cudaErrorInvalidValue);
  if (configurations.empty())
    return finish(cudaErrorMissingConfiguration);
  auto &config = configurations.back();
  *grid = config.grid;
  *block = config.block;
  *shared = config.shared;
  *static_cast<cudaStream_t *>(stream) = config.stream;
  configurations.pop_back();
  return cudaSuccess;
}

cudaError_t cudaFuncGetName(const char **out, const void *host) {
  if (!out)
    return finish(cudaErrorInvalidValue);
  std::lock_guard guard(registryLock);
  for (auto &[_, binary] : binaries) {
    auto it = binary.kernels.find(host);
    if (it != binary.kernels.end()) {
      if (binary.error)
        return finish(binary.error);
      *out = it->second;
      return cudaSuccess;
    }
  }
  return finish(cudaErrorInvalidDeviceFunction);
}

cudaError_t cudaGetKernel(cudaKernel_t *out, const void *host) {
  if (!out)
    return finish(cudaErrorInvalidValue);
  const char *name;
  if (auto error = cudaFuncGetName(&name, host))
    return error;
  *out = reinterpret_cast<cudaKernel_t>(const_cast<void *>(host));
  return cudaSuccess;
}

cudaError_t __cudaGetKernel(cudaKernel_t *out, const void *host) {
  return cudaGetKernel(out, host);
}

cudaError_t cudaGetFuncBySymbol(cudaFunction_t *out, const void *host) {
  if (!out)
    return finish(cudaErrorInvalidValue);
  return function(host, *out);
}

cudaError_t __cudaLaunchKernel(cudaKernel_t kernel, dim3 grid, dim3 block, void **args,
                               size_t shared, cudaStream_t stream) {
  return launch(kernel, grid, block, args, shared, stream, false);
}

cudaError_t __cudaLaunchKernel_ptsz(cudaKernel_t kernel, dim3 grid, dim3 block, void **args,
                                    size_t shared, cudaStream_t stream) {
  return __cudaLaunchKernel(kernel, grid, block, args, shared, perThread(stream));
}

cudaError_t cudaLaunchKernel(const void *host, dim3 grid, dim3 block, void **args,
                             size_t shared, cudaStream_t stream) {
  return launch(host, grid, block, args, shared, stream, false);
}

cudaError_t cudaLaunchKernel_ptsz(const void *host, dim3 grid, dim3 block, void **args,
                                  size_t shared, cudaStream_t stream) {
  return cudaLaunchKernel(host, grid, block, args, shared, perThread(stream));
}

cudaError_t cudaLaunchCooperativeKernel(const void *host, dim3 grid, dim3 block, void **args,
                                        size_t shared, cudaStream_t stream) {
  return launch(host, grid, block, args, shared, stream, true);
}

cudaError_t cudaLaunchCooperativeKernel_ptsz(const void *host, dim3 grid, dim3 block, void **args,
                                             size_t shared, cudaStream_t stream) {
  return cudaLaunchCooperativeKernel(host, grid, block, args, shared, perThread(stream));
}

cudaError_t cudaLaunchKernelExC(const cudaLaunchConfig_t *config, const void *host, void **args) {
  return launchEx(config, host, args, false);
}

cudaError_t cudaLaunchKernelExC_ptsz(const cudaLaunchConfig_t *config, const void *host,
                                    void **args) {
  return launchEx(config, host, args, true);
}

cudaError_t cudaGetSymbolAddress(void **out, const void *symbol) {
  if (!out)
    return finish(cudaErrorInvalidValue);
  Global global;
  if (auto error = variable(symbol, global))
    return error;
  *out = reinterpret_cast<void *>(global.address);
  return cudaSuccess;
}

cudaError_t cudaGetSymbolSize(size_t *out, const void *symbol) {
  if (!out)
    return finish(cudaErrorInvalidValue);
  Global global;
  if (auto error = variable(symbol, global))
    return error;
  *out = global.size;
  return cudaSuccess;
}

cudaError_t cudaFuncGetParamInfo(const void *host, size_t index, size_t *offset, size_t *size) {
  CUfunction fn;
  if (auto error = function(host, fn))
    return error;
  return finish(cuFuncGetParamInfo(fn, index, offset, size));
}

cudaError_t cudaFuncGetAttributes(cudaFuncAttributes *out, const void *host) {
  if (!out)
    return finish(cudaErrorInvalidValue);
  CUfunction fn;
  if (auto error = function(host, fn))
    return error;
  cudaFuncAttributes a{};
  CUresult status = CUDA_SUCCESS;
  auto get = [&](CUfunction_attribute attr, auto &field) {
    if (status)
      return;
    int value;
    status = cuFuncGetAttribute(&value, attr, fn);
    if (!status)
      field = value;
  };
  get(CU_FUNC_ATTRIBUTE_MAX_THREADS_PER_BLOCK, a.maxThreadsPerBlock);
  get(CU_FUNC_ATTRIBUTE_SHARED_SIZE_BYTES, a.sharedSizeBytes);
  get(CU_FUNC_ATTRIBUTE_CONST_SIZE_BYTES, a.constSizeBytes);
  get(CU_FUNC_ATTRIBUTE_LOCAL_SIZE_BYTES, a.localSizeBytes);
  get(CU_FUNC_ATTRIBUTE_NUM_REGS, a.numRegs);
  get(CU_FUNC_ATTRIBUTE_PTX_VERSION, a.ptxVersion);
  get(CU_FUNC_ATTRIBUTE_BINARY_VERSION, a.binaryVersion);
  get(CU_FUNC_ATTRIBUTE_CACHE_MODE_CA, a.cacheModeCA);
  get(CU_FUNC_ATTRIBUTE_MAX_DYNAMIC_SHARED_SIZE_BYTES, a.maxDynamicSharedSizeBytes);
  get(CU_FUNC_ATTRIBUTE_PREFERRED_SHARED_MEMORY_CARVEOUT, a.preferredShmemCarveout);
  get(CU_FUNC_ATTRIBUTE_CLUSTER_SIZE_MUST_BE_SET, a.clusterDimMustBeSet);
  get(CU_FUNC_ATTRIBUTE_REQUIRED_CLUSTER_WIDTH, a.requiredClusterWidth);
  get(CU_FUNC_ATTRIBUTE_REQUIRED_CLUSTER_HEIGHT, a.requiredClusterHeight);
  get(CU_FUNC_ATTRIBUTE_REQUIRED_CLUSTER_DEPTH, a.requiredClusterDepth);
  get(CU_FUNC_ATTRIBUTE_NON_PORTABLE_CLUSTER_SIZE_ALLOWED, a.nonPortableClusterSizeAllowed);
  get(CU_FUNC_ATTRIBUTE_CLUSTER_SCHEDULING_POLICY_PREFERENCE, a.clusterSchedulingPolicyPreference);
  if (status)
    return finish(status);
  *out = a;
  return cudaSuccess;
}

cudaError_t cudaFuncSetAttribute(const void *, cudaFuncAttribute, int) {
  return finish(cudaErrorNotSupported);
}

cudaError_t cudaFuncSetCacheConfig(const void *, cudaFuncCache) {
  return finish(cudaErrorNotSupported);
}

cudaError_t cudaOccupancyMaxActiveBlocksPerMultiprocessor(int *out, const void *host,
                                                          int threads, size_t shared) {
  if (!out || threads <= 0)
    return finish(cudaErrorInvalidValue);
  CUfunction fn;
  if (auto error = function(host, fn))
    return error;
  return finish(cuOccupancyMaxActiveBlocksPerMultiprocessor(out, fn, threads, shared));
}

cudaError_t cudaOccupancyMaxActiveBlocksPerMultiprocessorWithFlags(
    int *out, const void *host, int threads, size_t shared, unsigned flags) {
  if (flags)
    return finish(flags == cudaOccupancyDisableCachingOverride ? cudaErrorNotSupported
                                                               : cudaErrorInvalidValue);
  return cudaOccupancyMaxActiveBlocksPerMultiprocessor(out, host, threads, shared);
}
} // extern "C"
#pragma GCC visibility pop
