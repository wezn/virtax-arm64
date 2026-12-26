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
#include <sys/un.h>
#include <thread>
#include <unistd.h>

using namespace vx;

namespace {
constexpr u64 memoryLimit = 8ULL << 30;
constexpr char uuid[] = "0123456789abcdef";
constexpr u64 streamId = 41, startId = 42, endId = 43;

struct Server {
  unsigned streams = 0, events = 0;
  bool synced = false;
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
    case Op::StreamNew:
      assert(!streams && r.u() == CU_STREAM_NON_BLOCKING && r.u() == u32(-2));
      ++streams;
      out.put(streamId);
      break;
    case Op::StreamSync:
      assert(streams && r.get() == streamId);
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
      assert(r.get() == streamId && r.get() == startId);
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
    assert(!streams && !events && synced);
    close(fd);
  }
};

void devices() {
  int count = 0;
  CUdevice device = -1;
  assert(cuDeviceGetCount(&count) == CUDA_ERROR_NOT_INITIALIZED);
  assert(cuInit(1) == CUDA_ERROR_INVALID_VALUE);
  assert(cuDriverGetVersion(&count) == 0 && count == 13000);
  assert(cuInit(0) == 0 && cuInit(0) == 0);
  assert(cuDeviceGetCount(&count) == 0 && count == 1);
  assert(cuDeviceGet(&device, 1) == CUDA_ERROR_INVALID_DEVICE);
  assert(cuDeviceGet(&device, 0) == 0 && device == 0);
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
  assert(cuDevicePrimaryCtxRetain(&ctx, 0) == 0 && primary == ctx);
  assert(cuDevicePrimaryCtxRelease(0) == 0);
  assert(cuDevicePrimaryCtxGetState(0, &flags, &active) == 0 && active);
  assert(cuCtxGetCurrent(&ctx) == 0 && !ctx);
  assert(cuCtxSetCurrent(primary) == 0);
  assert(cuCtxCreate(&other, nullptr, CU_CTX_SCHED_SPIN, 0) == 0 && other != primary);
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

void events(CUcontext primary) {
  CUstream stream;
  CUevent start, end;
  assert(cuStreamCreateWithPriority(&stream, CU_STREAM_NON_BLOCKING, -2) == 0);
  assert(cuEventCreate(&start, 0) == 0 && cuEventCreate(&end, 0) == 0);
  unsigned flags = 0;
  int priority = 0;
  CUcontext ctx;
  assert(cuStreamGetFlags(stream, &flags) == 0 && flags == CU_STREAM_NON_BLOCKING);
  assert(cuStreamGetPriority(stream, &priority) == 0 && priority == -2);
  assert(cuCtxSetCurrent(nullptr) == 0);
  assert(cuStreamGetCtx(stream, &ctx) == 0 && ctx == primary);
  assert(cuCtxSetCurrent(primary) == 0);
  assert(cuEventRecord(start, CU_STREAM_LEGACY) == 0);
  assert(cuStreamWaitEvent(stream, start, 0) == 0);
  assert(cuEventRecord(end, stream) == 0);
  assert(cuEventQuery(end) == 0 && cuStreamSynchronize(stream) == 0);
  float ms = 0;
  assert(cuEventElapsedTime(&ms, start, end) == 0 && ms == 3.25f);
  assert(cuStreamDestroy(reinterpret_cast<CUstream>(end)) == CUDA_ERROR_INVALID_HANDLE);
  assert(cuEventDestroy(end) == 0 && cuEventRecord(end, stream) == CUDA_ERROR_INVALID_HANDLE);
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
