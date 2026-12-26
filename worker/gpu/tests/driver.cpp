// Exercise the public CUDA header against the guest DSO and an independent
// protocol peer. This test requires CUDA headers, but no GPU or host driver.
#ifdef NDEBUG
#undef NDEBUG
#endif
#include "../guest/client.hpp"
#include "../wire.hpp"
#include <cuda.h>
#include <cassert>
#include <cstdlib>
#include <sys/mman.h>
#include <sys/un.h>
#include <thread>
#include <unistd.h>

using namespace vx;

namespace {
constexpr u64 memoryLimit = 8ULL << 30;
constexpr char uuid[] = "0123456789abcdef";
constexpr u64 streamId = 41, startId = 42, endId = 43;
constexpr u64 address = Base + 256;
constexpr u64 global = Base + (1ULL << 28), moduleId = 128, functionId = 129;
constexpr char ptx[] =
    ".version 8.0\n.target sm_80\n.address_size 64\n"
    ".visible .global .align 8 .u64 state = 7;\n"
    ".visible .entry test(.param .u32 a, .param .u64 b, .param .u16 c) {ret;}\n";

struct Server {
  unsigned streams = 0, events = 0;
  unsigned uploads = 0, downloads = 0, copies = 0;
  unsigned launches = 0, cooperatives = 0;
  bool loaded = false;
  std::array<Byte, 8> state{};
  Bytes memory;
  bool synced = false;
  Byte *at(u64 ptr, size_t n) {
    if (ptr >= global) {
      assert(loaded && n <= state.size() && ptr - global <= state.size() - n);
      return state.data() + (ptr - global);
    }
    assert(ptr >= address && n <= memory.size() && ptr - address <= memory.size() - n);
    return memory.data() + (ptr - address);
  }
  Packet process(Op op, Reader &r) {
    Packet out;
    switch (op) {
    case Op::Open:
    case Op::Close:
      break;
    case Op::DriverVersion:
      out.u(13000);
      break;
    case Op::Info:
      out.text("Test GPU").put(memoryLimit).u(12).u(1).u(48).u(1024).u(32).u(2100000)
          .u(49152).u(65536).u(1536).u(8388608).u(256).u(123000).raw(uuid, 16);
      break;
    case Op::Attribute:
      switch (r.u()) {
      case CU_DEVICE_ATTRIBUTE_PCI_DOMAIN_ID: out.u(0); break;
      case CU_DEVICE_ATTRIBUTE_PCI_BUS_ID: out.u(10); break;
      case CU_DEVICE_ATTRIBUTE_PCI_DEVICE_ID: out.u(2); break;
      case CU_DEVICE_ATTRIBUTE_MAX_THREADS_PER_BLOCK: out.u(1024); break;
      default: throw CUDA_ERROR_INVALID_VALUE;
      }
      break;
    case Op::Sync:
      synced = true;
      break;
    case Op::Memory:
      out.put(memoryLimit - memory.size()).put(memoryLimit);
      break;
    case Op::New: {
      auto n = r.get();
      if (n > MaxMessage)
        throw CUDA_ERROR_OUT_OF_MEMORY;
      assert(memory.empty() && n);
      memory.resize(n);
      out.put(address);
      break;
    }
    case Op::Free:
      assert(!memory.empty() && r.get() == address);
      memory.clear();
      break;
    case Op::Fill: {
      auto ptr = r.get(), count = r.get();
      auto width = r.u(), value = r.u();
      assert((width == 1 || width == 2 || width == 4) && count <= memory.size() / width);
      Byte *p = at(ptr, count * width);
      for (size_t i = 0; i < count; ++i)
        memcpy(p + i * width, &value, width);
      break;
    }
    case Op::Upload: {
      ++uploads;
      auto ptr = r.get();
      auto src = r.take(r.data.size());
      assert(src.size() <= Transfer);
      memcpy(at(ptr, src.size()), src.data(), src.size());
      break;
    }
    case Op::Download: {
      ++downloads;
      auto ptr = r.get(), n = r.get();
      assert(n <= Transfer);
      out.raw(at(ptr, n), n);
      break;
    }
    case Op::Copy: {
      ++copies;
      auto dst = r.get(), src = r.get(), n = r.get();
      assert(n <= Transfer);
      memmove(at(dst, n), at(src, n), n);
      break;
    }
    case Op::Load:
      assert(!loaded && r.data.size() == sizeof ptx && !memcmp(r.take(sizeof ptx).data(), ptx, sizeof ptx));
      loaded = true;
      out.put(moduleId);
      break;
    case Op::Unload:
      assert(loaded && r.get() == moduleId);
      loaded = false;
      break;
    case Op::Global:
      assert(loaded && r.get() == moduleId && r.text() == "state");
      out.put(global).put(state.size());
      break;
    case Op::Function: {
      assert(loaded && r.get() == moduleId);
      auto name = r.text();
      if (name == "test")
        out.put(functionId).u(3).u(0).u(4).u(8).u(8).u(16).u(2);
      else if (name == "bad")
        out.put(functionId + 1).u(1).u(MaxParams - 1).u(2);
      else if (name == "overlap")
        out.put(functionId + 2).u(2).u(0).u(4).u(3).u(2);
      else
        throw CUDA_ERROR_NOT_FOUND;
      break;
    }
    case Op::FuncAttribute:
      assert(r.get() == functionId && r.u() == CU_FUNC_ATTRIBUTE_MAX_THREADS_PER_BLOCK);
      out.u(1024);
      break;
    case Op::Occupancy: {
      assert(r.get() == functionId);
      unsigned n = r.u();
      assert(n && n <= 1024 && r.get() == 2 * n);
      out.u(1536 / n);
      break;
    }
    case Op::Launch:
    case Op::Cooperative:
      if (op == Op::Launch)
        ++launches;
      else
        ++cooperatives;
      assert(loaded && r.get() == functionId);
      for (u32 value : {2, 3, 4, 16, 2, 1, 64})
        assert(r.u() == value);
      assert(r.get() == streamId);
      assert(r.u() == 9 && !r.u() && r.get() == global && r.value<uint16_t>() == 2);
      break;
    case Op::StreamNew:
      assert(!streams && r.u() == CU_STREAM_NON_BLOCKING && r.u() == u32(-2));
      ++streams;
      out.put(streamId);
      break;
    case Op::StreamSync:
      assert(streams && r.get() == streamId);
      break;
    case Op::PriorityRange:
      out.u(0).u(-1);
      break;
    case Op::StreamPriority:
      assert(streams && r.get() == streamId);
      out.u(-1);
      break;
    case Op::StreamDrop:
      assert(streams && r.get() == streamId);
      --streams;
      break;
    case Op::EventNew:
      assert(events < 2 && r.u() == 0);
      out.put(events++ ? endId : startId);
      break;
    case Op::Record: {
      u64 event = r.get();
      assert((event == startId || event == endId) && r.get() == (event == startId ? 0 : streamId));
      break;
    }
    case Op::Wait:
      if (auto s = r.get(); s == streamId)
        assert(r.get() == startId);
      else
        assert(!s && r.get() == endId);
      break;
    case Op::EventSync:
      assert(r.get() == endId);
      break;
    case Op::Elapsed:
      assert(r.get() == startId && r.get() == endId);
      out.f(3.25f);
      break;
    case Op::EventDrop: {
      auto event = r.get();
      assert(events && (event == startId || event == endId));
      --events;
      break;
    }
    default:
      assert(false && "unexpected GPU operation");
    }
    return out;
  }

  void serve(int listener) {
    int fd = accept(listener, nullptr, nullptr);
    assert(fd >= 0);
    u64 session = 0;
    for (u64 seq = 1;; ++seq) {
      Header h{};
      assert(receiveAll(fd, &h, sizeof h));
      if (seq == 1) {
        assert(h.op == Op::Open);
        session = h.session;
      } else {
        assert(h.op != Op::Open);
      }
      assert(h.magic == Magic && h.session == session && session && !h.reserved);
      assert(h.sequence == seq && h.size <= MaxMessage);
      Bytes bytes(h.size);
      assert(receiveAll(fd, bytes.data(), bytes.size()));
      Reader r(bytes);
      Packet reply;
      u32 status = 0;
      try {
        reply = process(h.op, r);
      } catch (CUresult error) {
        status = error;
      }
      r.end();
      Reply header{Magic, status, seq, static_cast<u32>(reply.data.size()), 0};
      assert(sendAll(fd, &header, sizeof header) && sendAll(fd, reply.data.data(), reply.data.size()));
      if (h.op == Op::Close)
        break;
    }
    assert(!streams && !events && synced && memory.empty());
    assert(uploads >= 2 && downloads >= 2 && copies == 4);
    assert(!loaded && launches == 2 && cooperatives == 2);
    close(fd);
  }
};

void devices() {
  const char *text = nullptr;
  assert(cuGetErrorName(CUDA_ERROR_INVALID_CONTEXT, &text) == 0);
  assert(!strcmp(text, "CUDA_ERROR_INVALID_CONTEXT"));
  assert(cuGetErrorString(CUDA_ERROR_INVALID_CONTEXT, &text) == 0 && *text);
  assert(cuGetErrorString(static_cast<CUresult>(17), &text) == CUDA_ERROR_INVALID_VALUE && !text);
  int count = 0;
  CUdevice device = -1;
  assert(cuDeviceGetCount(&count) == CUDA_ERROR_NOT_INITIALIZED);
  assert(cuInit(1) == CUDA_ERROR_INVALID_VALUE);
  assert(cuDriverGetVersion(&count) == 0 && count == 13000);
  assert(cuInit(0) == 0 && cuInit(0) == 0);
  assert(cuDeviceGetCount(&count) == 0 && count == 1);
  assert(cuDeviceGet(&device, 1) == CUDA_ERROR_INVALID_DEVICE);
  assert(cuDeviceGet(&device, 0) == 0 && device == 0);
  assert(cuDeviceCanAccessPeer(&count, 0, 0) == 0 && !count);
  assert(cuDeviceCanAccessPeer(&count, 0, 1) == CUDA_ERROR_INVALID_DEVICE);
  assert(cuDeviceGetAttribute(&count, CU_DEVICE_ATTRIBUTE_MAX_THREADS_PER_BLOCK, 0) == 0);
  assert(count == 1024);
  assert(cuDeviceGetAttribute(&count, CU_DEVICE_ATTRIBUTE_MAX, 0) == CUDA_ERROR_INVALID_VALUE);
  CUuuid value;
  assert(cuDeviceGetUuid(&value, 0) == 0 && !memcmp(value.bytes, uuid, 16));
  size_t bytes;
  assert(cuDeviceTotalMem(&bytes, 0) == 0 && bytes == memoryLimit);
  char name[24]{};
  assert(cuDeviceGetName(name, 5, 0) == 0 && !strcmp(name, "Test"));
  assert(cuDeviceGetPCIBusId(name, sizeof name, 0) == 0 && !strcmp(name, "0000:0a:02.0"));
  assert(cuDeviceGetByPCIBusId(&device, name) == 0 && !device);
  assert(cuDeviceGetByPCIBusId(&device, "0a:02") == 0);
  assert(cuDeviceGetByPCIBusId(&device, "0a:03") == CUDA_ERROR_INVALID_DEVICE);
}

CUcontext contexts() {
  CUcontext ctx, primary, other;
  int active;
  unsigned flags;
  assert(cuCtxGetCurrent(&ctx) == 0 && !ctx);
  assert(cuCtxSynchronize() == CUDA_ERROR_INVALID_CONTEXT);
  assert(cuDevicePrimaryCtxSetFlags(0, CU_CTX_SCHED_SPIN | CU_CTX_SCHED_YIELD) ==
         CUDA_ERROR_INVALID_VALUE);
  assert(cuDevicePrimaryCtxRetain(&primary, 0) == 0 && primary);
  unsigned long long first, second;
  assert(cuCtxGetId(primary, &first) == 0 && first);
  assert(cuDevicePrimaryCtxRetain(&ctx, 0) == 0 && primary == ctx);
  assert(cuCtxGetId(ctx, &second) == 0 && second == first);
  assert(cuDevicePrimaryCtxRelease(0) == 0);
  assert(cuDevicePrimaryCtxReset(0) == 0);
  assert(cuCtxGetId(primary, &second) == CUDA_ERROR_CONTEXT_IS_DESTROYED);
  assert(cuDevicePrimaryCtxRetain(&ctx, 0) == 0 && primary == ctx);
  assert(cuCtxGetId(primary, &second) == 0 && second != first);
  assert(cuDevicePrimaryCtxRelease(0) == 0);
  assert(cuDevicePrimaryCtxGetState(0, &flags, &active) == 0 && active);
  assert(cuCtxGetCurrent(&ctx) == 0 && !ctx);
  assert(cuCtxSetCurrent(primary) == 0);
  assert(cuCtxCreate(&other, nullptr, CU_CTX_SCHED_SPIN, 0) == 0 && other != primary);
  assert(cuCtxEnablePeerAccess(primary, 0) == CUDA_ERROR_PEER_ACCESS_UNSUPPORTED);
  assert(cuCtxDisablePeerAccess(primary) == CUDA_ERROR_PEER_ACCESS_NOT_ENABLED);
  assert(cuCtxGetCurrent(&ctx) == 0 && ctx == other);
  assert(cuCtxGetFlags(&flags) == 0 && flags == CU_CTX_SCHED_SPIN);
  std::thread worker([=] {
    CUcontext value;
    assert(cuCtxGetCurrent(&value) == 0 && value == nullptr);
    assert(cuCtxPushCurrent(primary) == 0);
    assert(cuCtxPushCurrent(other) == 0);
    assert(cuCtxPopCurrent(&value) == 0 && value == other);
    assert(cuCtxGetCurrent(&value) == 0 && value == primary);
    assert(cuCtxSynchronize_v2(primary) == 0);
  });
  worker.join();
  assert(cuCtxGetCurrent(&ctx) == 0 && ctx == other);
  assert(cuCtxDestroy(other) == 0);
  assert(cuCtxSetCurrent(other) == CUDA_ERROR_INVALID_CONTEXT);
  assert(cuCtxGetCurrent(&ctx) == 0 && ctx == primary);
  assert(cuCtxDestroy(primary) == CUDA_ERROR_INVALID_CONTEXT);
  return primary;
}

void pinned() {
  void *ptr = nullptr;
  unsigned flags = 0;
  size_t bytes = sysconf(_SC_PAGESIZE);
  assert(cuMemHostAlloc(&ptr, bytes, CU_MEMHOSTALLOC_DEVICEMAP) == CUDA_ERROR_NOT_SUPPORTED);
  auto status = cuMemHostAlloc(&ptr, bytes, CU_MEMHOSTALLOC_PORTABLE);
  if (status == CUDA_ERROR_NOT_PERMITTED || status == CUDA_ERROR_OUT_OF_MEMORY)
    return; // Test processes may have a zero RLIMIT_MEMLOCK.
  assert(status == 0 && ptr);
  assert(cuMemHostGetFlags(&flags, ptr) == 0 && flags == CU_MEMHOSTALLOC_PORTABLE);
  CUdeviceptr p = reinterpret_cast<CUdeviceptr>(ptr);
  CUmemorytype type;
  assert(cuPointerGetAttribute(&type, CU_POINTER_ATTRIBUTE_MEMORY_TYPE, p + 7) == 0);
  assert(type == CU_MEMORYTYPE_HOST);
  assert(cuMemHostRegister(ptr, 128, 0) == CUDA_ERROR_HOST_MEMORY_ALREADY_REGISTERED);
  assert(cuMemHostUnregister(ptr) == CUDA_ERROR_HOST_MEMORY_NOT_REGISTERED);
  assert(cuMemFreeHost(ptr) == 0 && cuMemFreeHost(ptr) == CUDA_ERROR_INVALID_VALUE);
  ptr = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  assert(ptr != MAP_FAILED);
  assert(cuMemHostRegister(ptr, bytes, 0) == 0);
  assert(cuMemFreeHost(ptr) == CUDA_ERROR_INVALID_VALUE);
  assert(cuMemHostUnregister(ptr) == 0);
  assert(munmap(ptr, bytes) == 0);
}

void transfers() {
  size_t available = 0, total = 0;
  CUdeviceptr ptr = 0, base = 0;
  assert(cuMemGetInfo(&available, &total) == 0 && total == memoryLimit && available == total);
  assert(cuMemAlloc(&ptr, 0) == CUDA_ERROR_INVALID_VALUE);
  assert(cuMemAlloc(&ptr, memoryLimit) == CUDA_ERROR_OUT_OF_MEMORY);
  assert(cuMemFree(0) == 0 && cuMemcpyHtoD(0, nullptr, 0) == 0);
  constexpr size_t count = Transfer + 17, bytes = 2 * count + 64;
  assert(cuMemAlloc(&ptr, bytes) == 0 && ptr == address);
  assert(cuMemGetInfo(&available, nullptr) == 0 && available == total - bytes);
  assert(cuMemGetAddressRange(&base, &total, ptr + 37) == 0 && base == ptr && total == bytes);
  assert(cuMemGetAddressRange(&base, &total, ptr + bytes) == CUDA_ERROR_INVALID_VALUE);
  unsigned value = 0;
  assert(cuPointerGetAttribute(&value, CU_POINTER_ATTRIBUTE_MEMORY_TYPE, ptr + 7) == 0);
  assert(value == CU_MEMORYTYPE_DEVICE);
  u64 handles = UINT64_MAX;
  unsigned sync = 1;
  CUDA_POINTER_ATTRIBUTE_ACCESS_FLAGS access{};
  CUpointer_attribute attrs[] = {CU_POINTER_ATTRIBUTE_ALLOWED_HANDLE_TYPES,
                                 CU_POINTER_ATTRIBUTE_SYNC_MEMOPS,
                                 CU_POINTER_ATTRIBUTE_ACCESS_FLAGS};
  void *outputs[] = {&handles, &sync, &access};
  assert(cuPointerGetAttributes(3, attrs, outputs, ptr) == 0);
  assert(!handles && !sync && access == CU_POINTER_ATTRIBUTE_ACCESS_FLAG_READWRITE);
  sync = 1;
  assert(cuPointerSetAttribute(&sync, CU_POINTER_ATTRIBUTE_SYNC_MEMOPS, ptr + 2) == 0);
  assert(cuPointerGetAttribute(&sync, CU_POINTER_ATTRIBUTE_SYNC_MEMOPS, ptr) == 0 && sync == 1);
  sync = 0;
  assert(cuPointerSetAttribute(&sync, CU_POINTER_ATTRIBUTE_SYNC_MEMOPS, ptr) == 0);
  assert(cuPointerGetAttribute(&sync, CU_POINTER_ATTRIBUTE_SYNC_MEMOPS, ptr + 2) == 0 && !sync);
  Bytes src(count), dst(count);
  for (size_t i = 0; i < count; ++i)
    src[i] = Byte(i * 7 + i / 256);
  assert(cuMemcpyHtoD(ptr + 3, src.data(), count) == 0);
  assert(cuMemcpyDtoD(ptr + count + 9, ptr + 3, count) == 0);
  assert(cuMemcpy(reinterpret_cast<CUdeviceptr>(dst.data()), ptr + count + 9, count) == 0);
  assert(src == dst);
  assert(cuMemcpyHtoD(ptr + bytes - count + 1, src.data(), count) == CUDA_ERROR_INVALID_VALUE);
  assert(cuMemcpyDtoH(dst.data(), ptr + bytes - 3, 4) == CUDA_ERROR_INVALID_VALUE);
  assert(cuMemcpyHtoD(ptr, reinterpret_cast<void *>(1), 4) == CUDA_ERROR_INVALID_VALUE);
  assert(cuMemcpyDtoH(reinterpret_cast<void *>(1), ptr, 4) == CUDA_ERROR_INVALID_VALUE);
  assert(cuMemFree(ptr + 1) == CUDA_ERROR_INVALID_VALUE);
  assert(cuMemsetD32(ptr + 1, 1, 1) == CUDA_ERROR_INVALID_VALUE);
  assert(cuMemsetD16(ptr, 1, SIZE_MAX) == CUDA_ERROR_INVALID_VALUE);
  assert(cuMemsetD8(ptr, 0x1a, 2) == 0);
  assert(cuMemsetD16Async(ptr + 2, 0x2b3c, 1, CU_STREAM_PER_THREAD) == 0);
  assert(cuMemsetD32(ptr + 4, 0x4d5e6f70, 1) == 0);
  u64 word = 0;
  assert(cuMemcpyDtoH(&word, ptr, sizeof word) == 0 && word == 0x4d5e6f702b3c1a1aULL);
  assert(cuMemFree(ptr) == 0 && cuMemFree(ptr) == CUDA_ERROR_INVALID_VALUE);
  assert(cuMemcpy(ptr, reinterpret_cast<CUdeviceptr>(src.data()), 1) == CUDA_ERROR_INVALID_VALUE);

  size_t pitch = 0;
  assert(cuMemAllocPitch(&ptr, &pitch, 53, 6, 4) == 0 && pitch >= 53);
  assert(cuMemsetD2D32(ptr, pitch, 0x11223344, 4, 6) == 0);
  CUDA_MEMCPY2D rows{};
  rows.srcMemoryType = CU_MEMORYTYPE_DEVICE;
  rows.srcDevice = ptr;
  rows.srcPitch = pitch;
  rows.srcXInBytes = 4;
  rows.srcY = 2;
  rows.dstMemoryType = CU_MEMORYTYPE_HOST;
  rows.dstHost = dst.data();
  rows.dstPitch = 16;
  rows.WidthInBytes = 4;
  rows.Height = 4;
  assert(cuMemcpy2D(&rows) == 0 && dst[48] == 0x44 && dst[51] == 0x11);
  rows.Height = 5;
  assert(cuMemcpy2D(&rows) == CUDA_ERROR_INVALID_VALUE);
  CUDA_MEMCPY3D cube{};
  cube.srcMemoryType = CU_MEMORYTYPE_HOST;
  cube.srcHost = src.data();
  cube.srcPitch = 8;
  cube.srcHeight = 3;
  cube.dstMemoryType = CU_MEMORYTYPE_DEVICE;
  cube.dstDevice = ptr;
  cube.dstPitch = pitch;
  cube.dstHeight = 3;
  cube.WidthInBytes = 8;
  cube.Height = 3;
  cube.Depth = 2;
  assert(cuMemcpy3D(&cube) == 0);
  assert(cuMemcpyDtoH(dst.data(), ptr + 5 * pitch, 8) == 0);
  assert(!memcmp(src.data() + 40, dst.data(), 8));
  cube.dstZ = SIZE_MAX;
  assert(cuMemcpy3D(&cube) == CUDA_ERROR_INVALID_VALUE);
  assert(cuMemFreeAsync(ptr, nullptr) == 0);
}

void crossContext(CUdeviceptr symbol, CUstream stream) {
  CUcontext owner, other, reported;
  assert(cuCtxGetCurrent(&owner) == 0);
  assert(cuCtxCreate(&other, nullptr, 0, 0) == 0);
  CUdeviceptr copy;
  assert(cuMemAlloc(&copy, 64) == 0);
  assert(cuPointerGetAttribute(&reported, CU_POINTER_ATTRIBUTE_CONTEXT, symbol + 4) == 0);
  assert(reported == owner);
  assert(cuMemcpyPeerAsync(copy + 8, other, symbol + 4, owner, 4, stream) == 0);
  CUDA_MEMCPY3D_PEER peer{};
  peer.srcMemoryType = peer.dstMemoryType = CU_MEMORYTYPE_DEVICE;
  peer.srcDevice = copy;
  peer.srcContext = other;
  peer.srcPitch = 16;
  peer.srcXInBytes = 8;
  peer.dstDevice = symbol;
  peer.dstContext = owner;
  peer.dstPitch = 8;
  peer.WidthInBytes = 4;
  peer.Height = peer.Depth = 1;
  assert(cuMemcpy3DPeer(&peer) == 0);
  peer.dstXInBytes = 5;
  assert(cuMemcpy3DPeerAsync(&peer, stream) == CUDA_ERROR_INVALID_VALUE);
  assert(cuCtxDestroy(other) == 0);
  assert(cuMemGetAddressRange(nullptr, nullptr, copy) == CUDA_ERROR_INVALID_VALUE);
  assert(cuMemcpyPeer(copy, other, symbol, owner, 4) == CUDA_ERROR_INVALID_CONTEXT);
  int value = 0;
  assert(cuMemcpyDtoH(&value, symbol, sizeof value) == 0 && value == 23);
  assert(cuCtxSetCurrent(nullptr) == 0);
  assert(cuPointerGetAttribute(&reported, CU_POINTER_ATTRIBUTE_CONTEXT, symbol) == 0);
  assert(reported == owner);
  assert(cuPointerGetAttribute(&copy, CU_POINTER_ATTRIBUTE_DEVICE_POINTER, symbol) ==
         CUDA_ERROR_INVALID_CONTEXT);
  assert(cuCtxSetCurrent(owner) == 0);
}

void modules(CUstream stream) {
  CUmodule mod{}, owner{};
  CUfunction fn{}, duplicate{};
  CUdeviceptr ptr{};
  size_t offset = 0, bytes = 0;
  CUjit_option option = CU_JIT_MAX_REGISTERS;
  void *value = nullptr;
  assert(cuModuleLoadDataEx(&mod, ptx, 1, &option, &value) == CUDA_ERROR_NOT_SUPPORTED);
  assert(cuModuleLoadData(&mod, ptx) == 0);
  assert(cuModuleGetGlobal(&ptr, &bytes, mod, "state") == 0 && ptr == global && bytes == 8);
  assert(cuModuleGetGlobal(nullptr, &bytes, mod, "state") == 0 && bytes == 8);
  assert(cuMemFree(ptr) == CUDA_ERROR_INVALID_VALUE);
  int data = 23, result = 0;
  assert(cuMemcpyHtoD(ptr + 4, &data, 4) == 0 && cuMemcpyDtoH(&result, ptr + 4, 4) == 0);
  assert(data == result);
  crossContext(ptr, stream);
  assert(cuModuleGetFunction(&fn, mod, "bad") == CUDA_ERROR_INVALID_IMAGE);
  assert(cuModuleGetFunction(&fn, mod, "overlap") == CUDA_ERROR_INVALID_IMAGE);
  assert(cuModuleGetFunction(&fn, mod, "missing") == CUDA_ERROR_NOT_FOUND);
  assert(cuModuleGetFunction(&fn, mod, "test") == 0 && fn);
  assert(cuModuleGetFunction(&duplicate, mod, "test") == 0 && duplicate == fn);
  const char *name;
  assert(cuFuncGetModule(&owner, fn) == 0 && owner == mod);
  assert(cuFuncGetName(&name, fn) == 0 && !strcmp(name, "test"));
  assert(cuFuncGetParamInfo(fn, 1, &offset, &bytes) == 0 && offset == 8 && bytes == 8);
  assert(cuFuncGetParamInfo(fn, 2, &offset, nullptr) == 0 && offset == 16);
  assert(cuFuncGetParamInfo(fn, 3, &offset, &bytes) == CUDA_ERROR_INVALID_VALUE);
  int block = 0, grid = 0;
  assert(cuFuncGetAttribute(&block, CU_FUNC_ATTRIBUTE_MAX_THREADS_PER_BLOCK, fn) == 0);
  assert(block == 1024);
  auto shared = [](int n) -> size_t {
    CUcontext current;
    assert(cuCtxGetCurrent(&current) == 0 && current);
    return n * 2;
  };
  assert(cuOccupancyMaxPotentialBlockSize(&grid, &block, fn, shared, 0, 0) == 0);
  assert(grid == 96 && block == 768);
  int a = 9;
  short b = 2;
  void *params[] = {&a, &ptr, &b};
  assert(cuLaunchKernel(fn, 2, 3, 4, 16, 2, 1, 64, stream, params, nullptr) == 0);
  assert(cuLaunchCooperativeKernel(fn, 2, 3, 4, 16, 2, 1, 64, stream, params) == 0);
  Byte packed[18]{};
  memcpy(packed, &a, 4);
  memcpy(packed + 8, &ptr, 8);
  memcpy(packed + 16, &b, 2);
  bytes = sizeof packed;
  void *extra[] = {CU_LAUNCH_PARAM_BUFFER_SIZE, &bytes, CU_LAUNCH_PARAM_BUFFER_POINTER, packed,
                   CU_LAUNCH_PARAM_END};
  assert(cuLaunchKernel(fn, 2, 3, 4, 16, 2, 1, 64, stream, nullptr, extra) == 0);
  CUlaunchAttribute attr{};
  attr.id = CU_LAUNCH_ATTRIBUTE_COOPERATIVE;
  attr.value.cooperative = 1;
  CUlaunchConfig cfg{2, 3, 4, 16, 2, 1, 64, stream, &attr, 1};
  assert(cuLaunchKernelEx(&cfg, fn, nullptr, extra) == 0);
  assert(cuLaunchKernelEx(&cfg, fn, params, extra) == CUDA_ERROR_INVALID_VALUE);
  --bytes;
  assert(cuLaunchKernelEx(&cfg, fn, nullptr, extra) == CUDA_ERROR_INVALID_VALUE);
  assert(cuLaunchKernelEx(&cfg, fn, nullptr, nullptr) == CUDA_ERROR_INVALID_VALUE);
  assert(cuModuleUnload(mod) == 0);
  assert(cuLaunchKernelEx(&cfg, fn, params, nullptr) == CUDA_ERROR_INVALID_HANDLE);
  assert(cuMemcpyDtoH(&result, ptr, 4) == CUDA_ERROR_INVALID_VALUE);
  assert(cuModuleUnload(mod) == CUDA_ERROR_INVALID_HANDLE);
}

void events(CUcontext primary) {
  CUstream stream;
  CUevent start, end;
  assert(cuStreamCreateWithPriority(&stream, CU_STREAM_NON_BLOCKING, -2) == 0);
  modules(stream);
  assert(cuEventCreate(&start, 0) == 0 && cuEventCreate(&end, 0) == 0);
  unsigned flags = 0;
  int priority = 0;
  CUcontext ctx;
  assert(cuStreamGetFlags(stream, &flags) == 0 && flags == CU_STREAM_NON_BLOCKING);
  int least = 5, greatest = 5;
  assert(cuCtxGetStreamPriorityRange(&least, &greatest) == 0 && least == 0 && greatest == -1);
  assert(cuCtxGetStreamPriorityRange(nullptr, &greatest) == 0 && greatest == -1);
  assert(cuCtxGetStreamPriorityRange(&least, nullptr) == 0 && least == 0);
  assert(cuStreamGetPriority(stream, &priority) == 0 && priority == -1);
  CUgreenCtx green = reinterpret_cast<CUgreenCtx>(1);
  assert(cuStreamGetGreenCtx(stream, &green) == 0 && !green);
  assert(cuCtxRecordEvent(nullptr, start) == CUDA_ERROR_INVALID_CONTEXT);
  assert(cuCtxWaitEvent(nullptr, end) == CUDA_ERROR_INVALID_CONTEXT);
  assert(cuCtxSetCurrent(nullptr) == 0);
  assert(cuStreamGetCtx(stream, &ctx) == 0 && ctx == primary);
  assert(cuCtxRecordEvent(primary, start) == 0);
  assert(cuStreamWaitEvent(stream, start, 0) == 0);
  assert(cuEventRecord(end, stream) == 0);
  assert(cuEventQuery(end) == 0 && cuStreamSynchronize(stream) == 0);
  CUcontext other;
  assert(cuCtxCreate(&other, nullptr, 0, 0) == 0);
  assert(cuCtxRecordEvent(other, start) == CUDA_ERROR_INVALID_HANDLE);
  assert(cuEventRecord(start, nullptr) == CUDA_ERROR_INVALID_HANDLE);
  assert(cuCtxWaitEvent(other, end) == 0);
  assert(cuStreamWaitEvent(CU_STREAM_PER_THREAD, end, 0) == 0);
  float ms = 0;
  assert(cuEventElapsedTime(&ms, start, end) == 0 && ms == 3.25f);
  assert(cuStreamDestroy(reinterpret_cast<CUstream>(end)) == CUDA_ERROR_INVALID_HANDLE);
  assert(cuEventDestroy(end) == 0 && cuEventRecord(end, stream) == CUDA_ERROR_INVALID_HANDLE);
  assert(cuCtxDestroy(other) == 0);
  assert(cuCtxSetCurrent(primary) == 0);
  assert(cuEventRecord(start, CU_STREAM_LEGACY) == 0);
  // Leave the other two resources alive to test context cleanup.
}
} // namespace

int main() {
  alarm(30);
  char dir[] = "/tmp/vx-driver-XXXXXX";
  assert(mkdtemp(dir));
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  strcpy(address.sun_path, (std::string(dir) + "/gpu").c_str());
  int listener = socket(AF_UNIX, SOCK_STREAM, 0);
  assert(listener >= 0 && !bind(listener, reinterpret_cast<sockaddr *>(&address), sizeof address));
  assert(!listen(listener, 1) && !setenv("VIRTAX_GPU_SOCKET", address.sun_path, 1));
  std::thread server([&] { Server{}.serve(listener); });
  devices();
  auto primary = contexts();
  pinned();
  transfers();
  events(primary);
  assert(cuDevicePrimaryCtxRelease(0) == 0);
  assert(cuCtxSynchronize() == CUDA_ERROR_CONTEXT_IS_DESTROYED);
  assert(cuDevicePrimaryCtxRelease(0) == CUDA_ERROR_INVALID_CONTEXT);
  assert(vxGpuCall(static_cast<unsigned>(Op::Close), nullptr, 0, nullptr, nullptr) == 0);
  server.join();
  close(listener);
  unlink(address.sun_path);
  rmdir(dir);
}
