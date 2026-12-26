#include "runtime.hpp"

#include <cstdint>

namespace {
using namespace vx::rt;

CUdeviceptr address(const void *ptr) { return reinterpret_cast<CUdeviceptr>(ptr); }

// CUDA exposes separate entry points for synchronous copies on the legacy and
// per-thread default streams. For the latter, enqueue on the explicit stream
// and wait for it. A plain synchronous driver call targets the legacy stream.
struct Transfer {
  cudaStream_t stream{};
  bool async{};

  cudaError_t complete(CUresult status) const {
    if (!status && stream && !async)
      status = cuStreamSynchronize(stream);
    return finish(status);
  }

  cudaError_t copy(void *dst, const void *src, size_t bytes, cudaMemcpyKind kind) const {
    if (!bytes)
      return cudaSuccess;
    if (!src || !dst || bytes - 1 > UINTPTR_MAX - address(src) ||
        bytes - 1 > UINTPTR_MAX - address(dst))
      return finish(cudaErrorInvalidValue);
    if (auto status = context())
      return finish(status);
    const bool enqueue = async || stream;
    switch (kind) {
    case cudaMemcpyHostToDevice:
      return complete(enqueue ? cuMemcpyHtoDAsync(address(dst), src, bytes, stream)
                              : cuMemcpyHtoD(address(dst), src, bytes));
    case cudaMemcpyDeviceToHost:
      return complete(enqueue ? cuMemcpyDtoHAsync(dst, address(src), bytes, stream)
                              : cuMemcpyDtoH(dst, address(src), bytes));
    case cudaMemcpyDeviceToDevice:
      return complete(enqueue ? cuMemcpyDtoDAsync(address(dst), address(src), bytes, stream)
                              : cuMemcpyDtoD(address(dst), address(src), bytes));
    case cudaMemcpyHostToHost:
    case cudaMemcpyDefault:
      return complete(enqueue ? cuMemcpyAsync(address(dst), address(src), bytes, stream)
                              : cuMemcpy(address(dst), address(src), bytes));
    default:
      return finish(cudaErrorInvalidMemcpyDirection);
    }
  }

  cudaError_t fill(void *ptr, int value, size_t bytes) const {
    if (!bytes)
      return cudaSuccess;
    if (!ptr || bytes - 1 > UINTPTR_MAX - address(ptr))
      return finish(cudaErrorInvalidValue);
    if (auto status = context())
      return finish(status);
    return complete(async || stream ? cuMemsetD8Async(address(ptr), value, bytes, stream)
                                    : cuMemsetD8(address(ptr), value, bytes));
  }

  cudaError_t symbol(const void *symbol, void *data, size_t bytes, size_t offset,
                     cudaMemcpyKind kind, bool upload) const {
    if (kind != cudaMemcpyDefault && kind != cudaMemcpyDeviceToDevice &&
        kind != (upload ? cudaMemcpyHostToDevice : cudaMemcpyDeviceToHost))
      return finish(cudaErrorInvalidMemcpyDirection);
    size_t size;
    if (auto error = cudaGetSymbolSize(&size, symbol))
      return error;
    if (offset > size || bytes > size - offset)
      return finish(cudaErrorInvalidValue);
    void *ptr;
    if (auto error = cudaGetSymbolAddress(&ptr, symbol))
      return error;
    auto start = reinterpret_cast<void *>(address(ptr) + offset);
    return upload ? copy(start, data, bytes, kind) : copy(data, start, bytes, kind);
  }
};

const Transfer legacy{}, threadDefault{cudaStreamPerThread, false};

// Submit the full footprint to the driver so it can reject an out-of-bounds
// last row before mutating any of the earlier rows.
cudaError_t copy3D(Transfer transfer, const cudaMemcpy3DParms *p) {
  if (!p)
    return finish(cudaErrorInvalidValue);
  if (p->srcArray || p->dstArray)
    return finish(cudaErrorNotSupported);
  const auto [width, height, depth] = p->extent;
  if (!width || !height || !depth)
    return cudaSuccess;
  if (p->srcPos.x > p->srcPtr.pitch || width > p->srcPtr.pitch - p->srcPos.x ||
      p->dstPos.x > p->dstPtr.pitch || width > p->dstPtr.pitch - p->dstPos.x)
    return finish(cudaErrorInvalidPitchValue);
  if (!p->srcPtr.ptr || !p->dstPtr.ptr)
    return finish(cudaErrorInvalidValue);
  if (p->kind < cudaMemcpyHostToHost || p->kind > cudaMemcpyDefault)
    return finish(cudaErrorInvalidMemcpyDirection);
  if (auto status = context())
    return finish(status);
  CUDA_MEMCPY3D args{};
  args.srcXInBytes = p->srcPos.x;
  args.srcY = p->srcPos.y;
  args.srcZ = p->srcPos.z;
  args.srcPitch = p->srcPtr.pitch;
  args.srcHeight = p->srcPtr.ysize;
  args.srcMemoryType = p->kind == cudaMemcpyDefault ? CU_MEMORYTYPE_UNIFIED :
                       p->kind == cudaMemcpyDeviceToHost || p->kind == cudaMemcpyDeviceToDevice
                           ? CU_MEMORYTYPE_DEVICE : CU_MEMORYTYPE_HOST;
  if (args.srcMemoryType == CU_MEMORYTYPE_HOST)
    args.srcHost = p->srcPtr.ptr;
  else
    args.srcDevice = address(p->srcPtr.ptr);
  args.dstXInBytes = p->dstPos.x;
  args.dstY = p->dstPos.y;
  args.dstZ = p->dstPos.z;
  args.dstPitch = p->dstPtr.pitch;
  args.dstHeight = p->dstPtr.ysize;
  args.dstMemoryType = p->kind == cudaMemcpyDefault ? CU_MEMORYTYPE_UNIFIED :
                       p->kind == cudaMemcpyHostToDevice || p->kind == cudaMemcpyDeviceToDevice
                           ? CU_MEMORYTYPE_DEVICE : CU_MEMORYTYPE_HOST;
  if (args.dstMemoryType == CU_MEMORYTYPE_HOST)
    args.dstHost = p->dstPtr.ptr;
  else
    args.dstDevice = address(p->dstPtr.ptr);
  args.WidthInBytes = width;
  args.Height = height;
  args.Depth = depth;
  return transfer.complete(transfer.async || transfer.stream
                               ? cuMemcpy3DAsync(&args, transfer.stream)
                               : cuMemcpy3D(&args));
}

cudaError_t copy2D(Transfer transfer, void *dst, size_t dpitch, const void *src, size_t spitch,
                   size_t width, size_t height, cudaMemcpyKind kind) {
  cudaMemcpy3DParms p{};
  p.srcPtr = {const_cast<void *>(src), spitch, width, height};
  p.dstPtr = {dst, dpitch, width, height};
  p.extent = {width, height, 1};
  p.kind = kind;
  return copy3D(transfer, &p);
}

cudaError_t fill3D(Transfer transfer, cudaPitchedPtr ptr, int value, cudaExtent extent) {
  const auto [width, height, depth] = extent;
  if (!width || !height || !depth)
    return cudaSuccess;
  if (!ptr.ptr || height > ptr.ysize)
    return finish(cudaErrorInvalidValue);
  if (width > ptr.pitch)
    return finish(cudaErrorInvalidPitchValue);
  if (auto status = context())
    return finish(status);
  size_t slice;
  if (__builtin_mul_overflow(ptr.pitch, ptr.ysize, &slice))
    return finish(cudaErrorInvalidValue);
  const auto base = address(ptr.ptr);
  if (depth > 1) {
    size_t offset, span, bytes;
    CUdeviceptr start;
    if (__builtin_mul_overflow(slice, depth - 1, &offset) ||
        __builtin_add_overflow(offset, (height - 1) * ptr.pitch + width, &span))
      return finish(cudaErrorInvalidValue);
    if (auto status = cuMemGetAddressRange(&start, &bytes, base))
      return finish(status);
    if (base < start || span > bytes || base - start > bytes - span)
      return finish(cudaErrorInvalidValue);
  }
  for (size_t z = 0; z < depth; ++z) {
    const auto dst = base + z * slice;
    auto status = transfer.async || transfer.stream
                      ? cuMemsetD2D8Async(dst, ptr.pitch, value, width, height, transfer.stream)
                      : cuMemsetD2D8(dst, ptr.pitch, value, width, height);
    if (auto error = transfer.complete(status))
      return error;
  }
  return cudaSuccess;
}
} // namespace

#pragma GCC visibility push(default)
extern "C" {
cudaError_t cudaMemGetInfo(size_t *free, size_t *total) {
  size_t unused;
  return call(cuMemGetInfo, free ? free : &unused, total ? total : &unused);
}

cudaError_t cudaMalloc(void **out, size_t bytes) {
  if (!out)
    return finish(cudaErrorInvalidValue);
  *out = nullptr;
  if (!bytes)
    return cudaSuccess;
  CUdeviceptr ptr;
  if (auto error = call(cuMemAlloc, &ptr, bytes))
    return error;
  *out = reinterpret_cast<void *>(ptr);
  return cudaSuccess;
}

cudaError_t cudaMallocPitch(void **out, size_t *pitch, size_t width, size_t height) {
  if (!out || !pitch)
    return finish(cudaErrorInvalidValue);
  *out = nullptr;
  *pitch = 0;
  if (!width || !height)
    return cudaSuccess;
  CUdeviceptr ptr;
  if (auto error = call(cuMemAllocPitch, &ptr, pitch, width, height, 16u))
    return error;
  *out = reinterpret_cast<void *>(ptr);
  return cudaSuccess;
}

cudaError_t cudaMalloc3D(cudaPitchedPtr *out, cudaExtent extent) {
  size_t rows;
  if (!out || __builtin_mul_overflow(extent.height, extent.depth, &rows))
    return finish(cudaErrorInvalidValue);
  cudaPitchedPtr ptr{nullptr, 0, extent.width, extent.height};
  if (auto error = cudaMallocPitch(&ptr.ptr, &ptr.pitch, extent.width, rows))
    return error;
  *out = ptr;
  return cudaSuccess;
}

cudaError_t cudaFree(void *ptr) {
  // cudaFree(0) is commonly used to initialize the primary context.
  return ptr ? call(cuMemFree, address(ptr)) : finish(context());
}

cudaError_t cudaMallocManaged(void **, size_t, unsigned) {
  return finish(cudaErrorNotSupported);
}

// Keep conditional managed-memory and pool paths loadable with eager ELF
// binding. Protocol v1 has neither guest-page migration nor named pools.
cudaError_t cudaMemAdvise(const void *, size_t, cudaMemoryAdvise, cudaMemLocation) {
  return finish(cudaErrorNotSupported);
}

cudaError_t cudaMemPrefetchAsync(const void *, size_t, cudaMemLocation, unsigned, cudaStream_t) {
  return finish(cudaErrorNotSupported);
}

cudaError_t cudaMemPrefetchAsync_ptsz(const void *p, size_t bytes, cudaMemLocation where,
                                      unsigned flags, cudaStream_t stream) {
  return cudaMemPrefetchAsync(p, bytes, where, flags, perThread(stream));
}

cudaError_t cudaStreamAttachMemAsync(cudaStream_t, void *, size_t, unsigned) {
  return finish(cudaErrorNotSupported);
}

cudaError_t cudaStreamAttachMemAsync_ptsz(cudaStream_t stream, void *p, size_t bytes,
                                         unsigned flags) {
  return cudaStreamAttachMemAsync(perThread(stream), p, bytes, flags);
}

cudaError_t cudaDeviceGetDefaultMemPool(cudaMemPool_t *, int) {
  return finish(cudaErrorNotSupported);
}

cudaError_t cudaDeviceGetMemPool(cudaMemPool_t *, int) {
  return finish(cudaErrorNotSupported);
}

cudaError_t cudaDeviceSetMemPool(int, cudaMemPool_t) {
  return finish(cudaErrorNotSupported);
}

cudaError_t cudaMemPoolCreate(cudaMemPool_t *, const cudaMemPoolProps *) {
  return finish(cudaErrorNotSupported);
}

cudaError_t cudaMemPoolDestroy(cudaMemPool_t) { return finish(cudaErrorNotSupported); }

cudaError_t cudaMemPoolTrimTo(cudaMemPool_t, size_t) { return finish(cudaErrorNotSupported); }

cudaError_t cudaMemPoolGetAttribute(cudaMemPool_t, cudaMemPoolAttr, void *) {
  return finish(cudaErrorNotSupported);
}

cudaError_t cudaMemPoolSetAttribute(cudaMemPool_t, cudaMemPoolAttr, void *) {
  return finish(cudaErrorNotSupported);
}

cudaError_t cudaMallocFromPoolAsync(void **, size_t, cudaMemPool_t, cudaStream_t) {
  return finish(cudaErrorNotSupported);
}

cudaError_t cudaMallocFromPoolAsync_ptsz(void **p, size_t bytes, cudaMemPool_t pool,
                                         cudaStream_t stream) {
  return cudaMallocFromPoolAsync(p, bytes, pool, perThread(stream));
}

cudaError_t cudaMallocAsync(void **out, size_t size, cudaStream_t stream) {
  if (!out)
    return finish(cudaErrorInvalidValue);
  *out = nullptr;
  if (!size)
    return cudaSuccess;
  CUdeviceptr ptr;
  if (auto error = call(cuMemAllocAsync, &ptr, size, stream))
    return error;
  *out = reinterpret_cast<void *>(ptr);
  return cudaSuccess;
}

cudaError_t cudaMallocAsync_ptsz(void **out, size_t size, cudaStream_t stream) {
  return cudaMallocAsync(out, size, perThread(stream));
}

cudaError_t cudaFreeAsync(void *ptr, cudaStream_t stream) {
  return call(cuMemFreeAsync, address(ptr), stream);
}

cudaError_t cudaFreeAsync_ptsz(void *ptr, cudaStream_t stream) {
  return cudaFreeAsync(ptr, perThread(stream));
}

cudaError_t cudaHostAlloc(void **out, size_t bytes, unsigned flags) {
  if (!out || (flags & ~(cudaHostAllocPortable | cudaHostAllocMapped | cudaHostAllocWriteCombined)))
    return finish(cudaErrorInvalidValue);
  if (flags & cudaHostAllocMapped)
    return finish(cudaErrorNotSupported);
  return call(cuMemHostAlloc, out, bytes, flags);
}

cudaError_t cudaMallocHost(void **out, size_t bytes) {
  return cudaHostAlloc(out, bytes, cudaHostAllocDefault);
}

cudaError_t cudaFreeHost(void *ptr) {
  if (!ptr)
    return cudaSuccess;
  return call(cuMemFreeHost, ptr);
}

cudaError_t cudaHostRegister(void *ptr, size_t bytes, unsigned flags) {
  if (!ptr || !bytes || (flags & ~(cudaHostRegisterPortable | cudaHostRegisterMapped |
                                    cudaHostRegisterIoMemory | cudaHostRegisterReadOnly)))
    return finish(cudaErrorInvalidValue);
  if (flags & (cudaHostRegisterMapped | cudaHostRegisterIoMemory))
    return finish(cudaErrorNotSupported);
  return call(cuMemHostRegister, ptr, bytes, flags);
}

cudaError_t cudaHostUnregister(void *ptr) {
  return call(cuMemHostUnregister, ptr);
}

cudaError_t cudaHostGetDevicePointer(void **, void *, unsigned) {
  return finish(cudaErrorNotSupported);
}

cudaError_t cudaHostGetFlags(unsigned *flags, void *ptr) {
  return call(cuMemHostGetFlags, flags, ptr);
}

cudaError_t cudaPointerGetAttributes(cudaPointerAttributes *out, const void *ptr) {
  if (!out)
    return finish(cudaErrorInvalidValue);
  if (auto status = context())
    return finish(status);
  cudaPointerAttributes info{};
  info.device = -1;
  CUmemorytype type{};
  auto status = cuPointerGetAttribute(&type, CU_POINTER_ATTRIBUTE_MEMORY_TYPE, address(ptr));
  if (status && status != CUDA_ERROR_INVALID_VALUE)
    return finish(status);
  if (status == CUDA_ERROR_INVALID_VALUE || !type) {
    info.type = cudaMemoryTypeUnregistered;
    info.hostPointer = const_cast<void *>(ptr);
  } else {
    if (auto error = cuCtxGetDevice(&info.device))
      return finish(error);
    if (type == CU_MEMORYTYPE_DEVICE) {
      info.type = cudaMemoryTypeDevice;
      info.devicePointer = const_cast<void *>(ptr);
    } else if (type == CU_MEMORYTYPE_HOST) {
      info.type = cudaMemoryTypeHost;
      info.hostPointer = const_cast<void *>(ptr);
    } else {
      return finish(cudaErrorNotSupported);
    }
  }
  *out = info;
  return cudaSuccess;
}

cudaError_t cudaMemcpy(void *dst, const void *src, size_t bytes, cudaMemcpyKind kind) {
  return legacy.copy(dst, src, bytes, kind);
}

cudaError_t cudaMemcpy_ptds(void *dst, const void *src, size_t bytes, cudaMemcpyKind kind) {
  return threadDefault.copy(dst, src, bytes, kind);
}

cudaError_t cudaMemcpyAsync(void *dst, const void *src, size_t bytes, cudaMemcpyKind kind,
                            cudaStream_t stream) {
  return Transfer{stream, true}.copy(dst, src, bytes, kind);
}

cudaError_t cudaMemcpyAsync_ptsz(void *dst, const void *src, size_t bytes, cudaMemcpyKind kind,
                                 cudaStream_t stream) {
  return cudaMemcpyAsync(dst, src, bytes, kind, perThread(stream));
}

cudaError_t cudaMemcpy2D(void *dst, size_t dp, const void *src, size_t sp, size_t width,
                         size_t height, cudaMemcpyKind kind) {
  return copy2D(legacy, dst, dp, src, sp, width, height, kind);
}

cudaError_t cudaMemcpy2D_ptds(void *dst, size_t dp, const void *src, size_t sp, size_t width,
                              size_t height, cudaMemcpyKind kind) {
  return copy2D(threadDefault, dst, dp, src, sp, width, height, kind);
}

cudaError_t cudaMemcpy2DAsync(void *dst, size_t dp, const void *src, size_t sp, size_t width,
                              size_t height, cudaMemcpyKind kind, cudaStream_t stream) {
  return copy2D({stream, true}, dst, dp, src, sp, width, height, kind);
}

cudaError_t cudaMemcpy2DAsync_ptsz(void *dst, size_t dp, const void *src, size_t sp, size_t width,
                                   size_t height, cudaMemcpyKind kind, cudaStream_t stream) {
  return cudaMemcpy2DAsync(dst, dp, src, sp, width, height, kind, perThread(stream));
}

cudaError_t cudaMemcpy3D(const cudaMemcpy3DParms *p) {
  return copy3D(legacy, p);
}

cudaError_t cudaMemcpy3D_ptds(const cudaMemcpy3DParms *p) {
  return copy3D(threadDefault, p);
}

cudaError_t cudaMemcpy3DAsync(const cudaMemcpy3DParms *p, cudaStream_t stream) {
  return copy3D({stream, true}, p);
}

cudaError_t cudaMemcpy3DAsync_ptsz(const cudaMemcpy3DParms *p, cudaStream_t stream) {
  return cudaMemcpy3DAsync(p, perThread(stream));
}

cudaError_t cudaMemset(void *ptr, int value, size_t bytes) {
  return legacy.fill(ptr, value, bytes);
}

cudaError_t cudaMemset_ptds(void *ptr, int value, size_t bytes) {
  return threadDefault.fill(ptr, value, bytes);
}

cudaError_t cudaMemsetAsync(void *ptr, int value, size_t bytes, cudaStream_t stream) {
  return Transfer{stream, true}.fill(ptr, value, bytes);
}

cudaError_t cudaMemsetAsync_ptsz(void *ptr, int value, size_t bytes, cudaStream_t stream) {
  return cudaMemsetAsync(ptr, value, bytes, perThread(stream));
}

cudaError_t cudaMemset2D(void *ptr, size_t pitch, int value, size_t width, size_t height) {
  return fill3D(legacy, {ptr, pitch, width, height}, value, {width, height, 1});
}

cudaError_t cudaMemset2D_ptds(void *ptr, size_t pitch, int value, size_t width, size_t height) {
  return fill3D(threadDefault, {ptr, pitch, width, height}, value, {width, height, 1});
}

cudaError_t cudaMemset2DAsync(void *ptr, size_t pitch, int value, size_t width, size_t height,
                              cudaStream_t stream) {
  return fill3D({stream, true}, {ptr, pitch, width, height}, value, {width, height, 1});
}

cudaError_t cudaMemset2DAsync_ptsz(void *ptr, size_t pitch, int value, size_t width, size_t height,
                                   cudaStream_t stream) {
  return cudaMemset2DAsync(ptr, pitch, value, width, height, perThread(stream));
}

cudaError_t cudaMemset3D(cudaPitchedPtr ptr, int value, cudaExtent extent) {
  return fill3D(legacy, ptr, value, extent);
}

cudaError_t cudaMemset3D_ptds(cudaPitchedPtr ptr, int value, cudaExtent extent) {
  return fill3D(threadDefault, ptr, value, extent);
}

cudaError_t cudaMemset3DAsync(cudaPitchedPtr ptr, int value, cudaExtent extent, cudaStream_t stream) {
  return fill3D({stream, true}, ptr, value, extent);
}

cudaError_t cudaMemset3DAsync_ptsz(cudaPitchedPtr ptr, int value, cudaExtent extent,
                                   cudaStream_t stream) {
  return cudaMemset3DAsync(ptr, value, extent, perThread(stream));
}

cudaError_t cudaMemcpyToSymbol(const void *symbol, const void *src, size_t bytes, size_t offset,
                               cudaMemcpyKind kind) {
  return legacy.symbol(symbol, const_cast<void *>(src), bytes, offset, kind, true);
}

cudaError_t cudaMemcpyToSymbol_ptds(const void *symbol, const void *src, size_t bytes,
                                    size_t offset, cudaMemcpyKind kind) {
  return threadDefault.symbol(symbol, const_cast<void *>(src), bytes, offset, kind, true);
}

cudaError_t cudaMemcpyToSymbolAsync(const void *symbol, const void *src, size_t bytes,
                                    size_t offset, cudaMemcpyKind kind, cudaStream_t stream) {
  return Transfer{stream, true}.symbol(symbol, const_cast<void *>(src), bytes, offset, kind, true);
}

cudaError_t cudaMemcpyToSymbolAsync_ptsz(const void *symbol, const void *src, size_t bytes,
                                         size_t offset, cudaMemcpyKind kind, cudaStream_t stream) {
  return cudaMemcpyToSymbolAsync(symbol, src, bytes, offset, kind, perThread(stream));
}

cudaError_t cudaMemcpyFromSymbol(void *dst, const void *symbol, size_t bytes, size_t offset,
                                 cudaMemcpyKind kind) {
  return legacy.symbol(symbol, dst, bytes, offset, kind, false);
}

cudaError_t cudaMemcpyFromSymbol_ptds(void *dst, const void *symbol, size_t bytes, size_t offset,
                                      cudaMemcpyKind kind) {
  return threadDefault.symbol(symbol, dst, bytes, offset, kind, false);
}

cudaError_t cudaMemcpyFromSymbolAsync(void *dst, const void *symbol, size_t bytes, size_t offset,
                                      cudaMemcpyKind kind, cudaStream_t stream) {
  return Transfer{stream, true}.symbol(symbol, dst, bytes, offset, kind, false);
}

cudaError_t cudaMemcpyFromSymbolAsync_ptsz(void *dst, const void *symbol, size_t bytes, size_t offset,
                                           cudaMemcpyKind kind, cudaStream_t stream) {
  return cudaMemcpyFromSymbolAsync(dst, symbol, bytes, offset, kind, perThread(stream));
}
} // extern "C"
#pragma GCC visibility pop
