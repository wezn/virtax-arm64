// Request all ABI versions from the installed CUDA 13 header, including the
// pre-13 context entry points and per-thread default-stream variants.
#define __CUDA_API_VERSION_INTERNAL
#pragma GCC visibility push(default)
#include <cuda.h>
#pragma GCC visibility pop
#include "driver_internal.hpp"
#include <algorithm>
#include <charconv>
#include <climits>
#include <cstdio>
#include <map>
#include <optional>
#include <set>
#include <unistd.h>

using namespace vx;
using namespace vx::guest;

namespace {
static_assert(sizeof(CUdeviceptr) == 8 && sizeof(void *) == 8);

u64 id(const void *handle) { return reinterpret_cast<uintptr_t>(handle); }

void command(Op op, const Packet &packet = {}) {
  require(request(op, packet.data).empty(), CUDA_ERROR_UNKNOWN);
}

template <class T> T scalar(Op op, const Packet &packet = {}) {
  Bytes out = request(op, packet.data);
  require(out.size() == sizeof(T), CUDA_ERROR_UNKNOWN);
  return Reader(out).value<T>();
}

template <class T> T handle(Op op, const Packet &packet) {
  u64 value = scalar<u64>(op, packet);
  require(value, CUDA_ERROR_UNKNOWN);
  return reinterpret_cast<T>(value);
}

struct DeviceInfo {
  std::string name;
  size_t memory;
  int major, minor, sms, threads, warp, clock, shared, regs, threadsPerSM;
  int l2, bus, memoryClock;
  CUuuid uuid;
};

struct Range {
  size_t bytes;
  CUmodule module; // Module globals are released by Unload, never Free.
  u64 bufferId;
};

struct Parameter {
  u32 offset, size;
};

struct Function {
  CUmodule module;
  std::string name;
  std::vector<Parameter> params;
  size_t bytes = 0;
};

struct Stream {
  unsigned flags;
  int priority;
};

// The wire has one address space per process. Keep per-context ownership
// here so a pop, destroy, or reset cannot silently reuse another context's
// objects. Streams and event handles remain usable by the other guest DSOs.
struct Context {
  unsigned flags = 0;
  std::map<CUdeviceptr, Range> memory;
  std::set<CUmodule> modules;
  std::map<CUfunction, Function> functions;
  std::map<CUstream, Stream> streams;
  std::map<CUevent, unsigned> events;

  void unload(CUmodule module) {
    require(modules.contains(module), CUDA_ERROR_INVALID_HANDLE);
    command(Op::Unload, Packet{}.put(id(module)));
    modules.erase(module);
    std::erase_if(functions, [=](const auto &f) { return f.second.module == module; });
    std::erase_if(memory, [=](const auto &m) { return m.second.module == module; });
  }

  void release() {
    // Erase only after acknowledgment. A failed cleanup can be retried.
    while (!events.empty()) {
      command(Op::EventDrop, Packet{}.put(id(events.begin()->first)));
      events.erase(events.begin());
    }
    while (!streams.empty()) {
      command(Op::StreamDrop, Packet{}.put(id(streams.begin()->first)));
      streams.erase(streams.begin());
    }
    while (!modules.empty())
      unload(*modules.begin());
    while (!memory.empty()) {
      command(Op::Free, Packet{}.put(memory.begin()->first));
      memory.erase(memory.begin());
    }
  }

  const Stream &stream(CUstream s) const {
    static constexpr Stream defaultStream{};
    if (!s || s == CU_STREAM_LEGACY || s == CU_STREAM_PER_THREAD)
      return defaultStream;
    auto it = streams.find(s);
    require(it != streams.end(), CUDA_ERROR_INVALID_HANDLE);
    return it->second;
  }

  u64 streamId(CUstream s) const {
    stream(s);
    // All v1 operations may complete synchronously. Neither special CUDA
    // stream sentinel denotes a host object.
    return id(s) <= 2 ? 0 : id(s);
  }

  u64 eventId(CUevent event) const {
    require(events.contains(event), CUDA_ERROR_INVALID_HANDLE);
    return id(event);
  }

  const Function &function(CUfunction f) const {
    auto it = functions.find(f);
    require(it != functions.end(), CUDA_ERROR_INVALID_HANDLE);
    return it->second;
  }
};

struct Driver {
  pid_t pid = getpid();
  bool initialized = false;
  std::optional<DeviceInfo> info;
  std::map<CUcontext, Context> contexts;
  // Contexts are local opaque tokens, never guest or host addresses.
  u64 nextContext = 0x100000000ULL;
  u64 nextBuffer = 1;
  CUcontext primary = nullptr;
  unsigned primaryRefs = 0, primaryFlags = 0;
};

thread_local std::vector<CUcontext> stack;

Driver &driver() {
  static Driver d;
  // The transport reset its descriptor in pthread_atfork. Drop inherited
  // bookkeeping outside the signal-sensitive fork handler.
  if (d.pid != getpid()) {
    d = Driver{};
    stack.clear();
  }
  return d;
}

Driver &initialized() {
  auto &d = driver();
  require(d.initialized, CUDA_ERROR_NOT_INITIALIZED);
  return d;
}

Driver &device(CUdevice dev) {
  auto &d = initialized();
  require(!dev, CUDA_ERROR_INVALID_DEVICE);
  return d;
}

const DeviceInfo &info(CUdevice dev = 0) {
  auto &cached = device(dev).info;
  if (!cached) {
    Bytes out = request(Op::Info);
    Reader r(out);
    auto integer = [&] { return r.value<int>(); };
    DeviceInfo data{r.text(), r.get(), integer(), integer(), integer(), integer(),
                    integer(), integer(), integer(), integer(), integer(), integer(),
                    integer(), integer(), r.value<CUuuid>()};
    r.end();
    cached.emplace(std::move(data));
  }
  return *cached;
}

int attribute(CUdevice_attribute attr) {
  return scalar<int>(Op::Attribute, Packet{}.u(attr));
}

CUcontext current() { return stack.empty() ? nullptr : stack.back(); }

Context &context(CUcontext ctx = nullptr) {
  auto &d = initialized();
  if (!ctx)
    ctx = current();
  require(ctx, CUDA_ERROR_INVALID_CONTEXT);
  auto it = d.contexts.find(ctx);
  require(it != d.contexts.end(),
          ctx == current() ? CUDA_ERROR_CONTEXT_IS_DESTROYED : CUDA_ERROR_INVALID_CONTEXT);
  return it->second;
}

void checkFlags(unsigned flags) {
  unsigned sched = flags & CU_CTX_SCHED_MASK;
  require(!(flags & ~CU_CTX_FLAGS_MASK) && !(sched & (sched - 1)));
  require(!(flags & (CU_CTX_COREDUMP_ENABLE | CU_CTX_USER_COREDUMP_ENABLE)),
          CUDA_ERROR_NOT_SUPPORTED);
}

void resetPrimary(Driver &d) {
  if (auto it = d.contexts.find(d.primary); it != d.contexts.end()) {
    it->second.release();
    d.contexts.erase(it);
  }
  d.primaryFlags = 0;
}

void copyName(char *dst, int length, const std::string &name) {
  require(dst && length > 0);
  size_t n = std::min<size_t>(length - 1, name.size());
  memcpy(dst, name.data(), n);
  dst[n] = 0;
}

std::array<unsigned, 3> pci() {
  return {static_cast<unsigned>(attribute(CU_DEVICE_ATTRIBUTE_PCI_DOMAIN_ID)),
          static_cast<unsigned>(attribute(CU_DEVICE_ATTRIBUTE_PCI_BUS_ID)),
          static_cast<unsigned>(attribute(CU_DEVICE_ATTRIBUTE_PCI_DEVICE_ID))};
}
} // namespace

extern "C" {
CUresult cuInit(unsigned flags) {
  return guarded([&] {
    require(!flags);
    command(Op::Open);
    driver().initialized = true;
  });
}

CUresult cuDriverGetVersion(int *version) {
  return guarded([&] {
    require(version);
    *version = scalar<int>(Op::DriverVersion);
  });
}

CUresult cuDeviceGetCount(int *count) {
  return guarded([&] {
    initialized();
    require(count);
    *count = 1;
  });
}

CUresult cuDeviceGet(CUdevice *out, int ordinal) {
  return guarded([&] {
    device(ordinal);
    require(out);
    *out = 0;
  });
}

CUresult cuDeviceGetName(char *name, int len, CUdevice dev) {
  return guarded([&] { copyName(name, len, info(dev).name); });
}

CUresult cuDeviceTotalMem_v2(size_t *bytes, CUdevice dev) {
  return guarded([&] {
    require(bytes);
    *bytes = info(dev).memory;
  });
}

CUresult cuDeviceGetUuid_v2(CUuuid *uuid, CUdevice dev) {
  return guarded([&] {
    require(uuid);
    *uuid = info(dev).uuid;
  });
}

CUresult cuDeviceGetUuid(CUuuid *uuid, CUdevice dev) { return cuDeviceGetUuid_v2(uuid, dev); }

CUresult cuDeviceGetAttribute(int *value, CUdevice_attribute attr, CUdevice dev) {
  return guarded([&] {
    device(dev);
    require(value);
    *value = attribute(attr);
  });
}

CUresult cuDeviceComputeCapability(int *major, int *minor, CUdevice dev) {
  return guarded([&] {
    require(major && minor);
    auto &i = info(dev);
    *major = i.major;
    *minor = i.minor;
  });
}

CUresult cuDeviceGetProperties(CUdevprop *prop, CUdevice dev) {
  return guarded([&] {
    require(prop);
    auto &i = info(dev);
    *prop = {i.threads,
             {attribute(CU_DEVICE_ATTRIBUTE_MAX_BLOCK_DIM_X),
              attribute(CU_DEVICE_ATTRIBUTE_MAX_BLOCK_DIM_Y),
              attribute(CU_DEVICE_ATTRIBUTE_MAX_BLOCK_DIM_Z)},
             {attribute(CU_DEVICE_ATTRIBUTE_MAX_GRID_DIM_X),
              attribute(CU_DEVICE_ATTRIBUTE_MAX_GRID_DIM_Y),
              attribute(CU_DEVICE_ATTRIBUTE_MAX_GRID_DIM_Z)},
             i.shared, attribute(CU_DEVICE_ATTRIBUTE_TOTAL_CONSTANT_MEMORY), i.warp,
             attribute(CU_DEVICE_ATTRIBUTE_MAX_PITCH), i.regs, i.clock,
             attribute(CU_DEVICE_ATTRIBUTE_TEXTURE_ALIGNMENT)};
  });
}

CUresult cuDeviceGetPCIBusId(char *busId, int len, CUdevice dev) {
  return guarded([&] {
    device(dev);
    require(busId && len > 0);
    auto [domain, bus, slot] = pci();
    snprintf(busId, len, "%04x:%02x:%02x.0", domain, bus, slot);
  });
}

CUresult cuDeviceGetByPCIBusId(CUdevice *out, const char *busId) {
  return guarded([&] {
    initialized();
    require(out && busId);
    std::string_view text(busId);
    auto consume = [&](char delimiter) {
      unsigned value;
      const char *end = text.data() + text.size();
      auto [p, ec] = std::from_chars(text.data(), end, value, 16);
      require(ec == std::errc{} && (delimiter ? p != end && *p == delimiter : p == end));
      text.remove_prefix(p - text.data() + !!delimiter);
      return value;
    };
    unsigned domain = std::count(text.begin(), text.end(), ':') == 2 ? consume(':') : 0;
    unsigned bus = consume(':');
    bool hasFunction = text.find('.') != text.npos;
    unsigned slot = consume(hasFunction ? '.' : 0);
    require((!hasFunction || consume(0) == 0) && pci() == std::array{domain, bus, slot},
            CUDA_ERROR_INVALID_DEVICE);
    *out = 0;
  });
}

CUresult cuDevicePrimaryCtxRetain(CUcontext *out, CUdevice dev) {
  return guarded([&] {
    auto &d = device(dev);
    require(out && d.primaryRefs != UINT_MAX);
    if (!d.primary)
      d.primary = reinterpret_cast<CUcontext>(d.nextContext++);
    auto [it, inserted] = d.contexts.try_emplace(d.primary);
    if (inserted)
      it->second.flags = d.primaryFlags | CU_CTX_MAP_HOST;
    ++d.primaryRefs;
    *out = d.primary;
  });
}

CUresult cuDevicePrimaryCtxRelease_v2(CUdevice dev) {
  return guarded([&] {
    auto &d = device(dev);
    require(d.primaryRefs, CUDA_ERROR_INVALID_CONTEXT);
    if (d.primaryRefs == 1)
      resetPrimary(d);
    --d.primaryRefs;
  });
}

CUresult cuDevicePrimaryCtxReset_v2(CUdevice dev) {
  return guarded([&] { resetPrimary(device(dev)); });
}

CUresult cuDevicePrimaryCtxGetState(CUdevice dev, unsigned *flags, int *active) {
  return guarded([&] {
    auto &d = device(dev);
    require(flags && active);
    *flags = d.primaryFlags;
    *active = d.contexts.contains(d.primary);
  });
}

CUresult cuDevicePrimaryCtxSetFlags_v2(CUdevice dev, unsigned flags) {
  return guarded([&] {
    auto &d = device(dev);
    checkFlags(flags);
    d.primaryFlags = flags;
    if (auto it = d.contexts.find(d.primary); it != d.contexts.end())
      it->second.flags = flags | CU_CTX_MAP_HOST;
  });
}

CUresult cuCtxCreate_v4(CUcontext *out, CUctxCreateParams *params, unsigned flags, CUdevice dev) {
  return guarded([&] {
    auto &d = device(dev);
    require(out);
    checkFlags(flags);
    require(!params || (!params->execAffinityParams && !params->numExecAffinityParams &&
                        !params->cigParams), CUDA_ERROR_NOT_SUPPORTED);
    require(d.contexts.size() < MaxObjects, CUDA_ERROR_OUT_OF_MEMORY);
    CUcontext ctx = reinterpret_cast<CUcontext>(d.nextContext++);
    stack.reserve(stack.size() + 1);
    d.contexts[ctx].flags = flags;
    stack.push_back(ctx);
    *out = ctx;
  });
}

CUresult cuCtxCreate_v3(CUcontext *out, CUexecAffinityParam *params, int count,
                        unsigned flags, CUdevice dev) {
  CUctxCreateParams create{params, count, nullptr};
  return cuCtxCreate_v4(out, &create, flags, dev);
}

CUresult cuCtxCreate_v2(CUcontext *out, unsigned flags, CUdevice dev) {
  return cuCtxCreate_v4(out, nullptr, flags, dev);
}

CUresult cuCtxDestroy_v2(CUcontext ctx) {
  return guarded([&] {
    auto &d = initialized();
    require(ctx && ctx != d.primary, CUDA_ERROR_INVALID_CONTEXT);
    context(ctx).release();
    d.contexts.erase(ctx);
    if (ctx == current())
      stack.pop_back();
  });
}

CUresult cuCtxGetCurrent(CUcontext *out) {
  return guarded([&] {
    initialized();
    require(out);
    *out = current();
  });
}

CUresult cuCtxSetCurrent(CUcontext ctx) {
  return guarded([&] {
    initialized();
    if (ctx) {
      context(ctx);
      if (stack.empty())
        stack.push_back(ctx);
      else
        stack.back() = ctx;
    } else if (!stack.empty()) {
      stack.pop_back();
    }
  });
}

CUresult cuCtxPushCurrent_v2(CUcontext ctx) {
  return guarded([&] {
    require(ctx);
    context(ctx);
    stack.push_back(ctx);
  });
}

CUresult cuCtxPopCurrent_v2(CUcontext *out) {
  return guarded([&] {
    initialized();
    require(!stack.empty(), CUDA_ERROR_INVALID_CONTEXT);
    if (out)
      *out = stack.back();
    stack.pop_back();
  });
}

CUresult cuCtxGetDevice_v2(CUdevice *dev, CUcontext ctx) {
  return guarded([&] {
    auto &d = initialized();
    require(dev);
    if (!ctx)
      ctx = current();
    require(ctx && (d.contexts.contains(ctx) || ctx == d.primary), CUDA_ERROR_INVALID_CONTEXT);
    *dev = 0;
  });
}

CUresult cuCtxGetDevice(CUdevice *dev) { return cuCtxGetDevice_v2(dev, nullptr); }

CUresult cuCtxGetId(CUcontext ctx, unsigned long long *out) {
  return guarded([&] {
    context(ctx);
    require(out);
    *out = id(ctx ? ctx : current());
  });
}

CUresult cuCtxGetApiVersion(CUcontext ctx, unsigned *version) {
  return guarded([&] {
    context(ctx);
    require(version);
    *version = 3020; // CUDA's 64-bit device-pointer ABI.
  });
}

CUresult cuCtxGetFlags(unsigned *flags) {
  return guarded([&] {
    require(flags);
    *flags = context().flags;
  });
}

CUresult cuCtxSetFlags(unsigned flags) {
  return guarded([&] {
    auto &ctx = context();
    checkFlags(flags);
    if (current() == driver().primary) {
      driver().primaryFlags = flags;
      flags |= CU_CTX_MAP_HOST;
    }
    ctx.flags = flags;
  });
}

CUresult cuCtxSynchronize_v2(CUcontext ctx) {
  return guarded([&] {
    context(ctx);
    command(Op::Sync);
  });
}

CUresult cuCtxSynchronize() { return cuCtxSynchronize_v2(nullptr); }
} // extern "C"

namespace {
// A successful remote creation must not leak if local bookkeeping runs out
// of memory. The session Close is the last resort if rollback also fails.
template <class F> void remember(Op drop, u64 value, F insert) {
  try {
    require(insert(), CUDA_ERROR_UNKNOWN);
  } catch (const std::bad_alloc &) {
    try {
      command(drop, Packet{}.put(value));
    } catch (...) {
    }
    throw;
  }
}

CUcontext streamOwner(CUstream stream) {
  auto &d = initialized();
  if (id(stream) <= 2) {
    context();
    return current();
  }
  for (auto &[owner, ctx] : d.contexts)
    if (ctx.streams.contains(stream))
      return owner;
  throw CUDA_ERROR_INVALID_HANDLE;
}
} // namespace

extern "C" {
CUresult cuStreamCreateWithPriority(CUstream *out, unsigned flags, int priority) {
  return guarded([&] {
    auto &ctx = context();
    require(out && !(flags & ~CU_STREAM_NON_BLOCKING));
    auto s = handle<CUstream>(Op::StreamNew, Packet{}.u(flags).u(priority));
    require(id(s) > 2, CUDA_ERROR_UNKNOWN);
    remember(Op::StreamDrop, id(s), [&] {
      return ctx.streams.emplace(s, Stream{flags, priority}).second;
    });
    *out = s;
  });
}

CUresult cuStreamCreate(CUstream *out, unsigned flags) {
  return cuStreamCreateWithPriority(out, flags, 0);
}

CUresult cuStreamGetFlags(CUstream stream, unsigned *flags) {
  return guarded([&] {
    require(flags);
    *flags = context(streamOwner(stream)).stream(stream).flags;
  });
}

CUresult cuStreamGetPriority(CUstream stream, int *priority) {
  return guarded([&] {
    require(priority);
    *priority = context(streamOwner(stream)).stream(stream).priority;
  });
}

CUresult cuStreamGetId(CUstream stream, unsigned long long *out) {
  return guarded([&] {
    require(out);
    auto owner = streamOwner(stream);
    *out = id(stream) <= 2 ? id(owner) : id(stream);
  });
}

CUresult cuStreamGetCtx_v2(CUstream stream, CUcontext *out, CUgreenCtx *green) {
  return guarded([&] {
    require(out || green);
    auto owner = streamOwner(stream);
    if (out)
      *out = owner;
    if (green)
      *green = nullptr;
  });
}

CUresult cuStreamGetCtx(CUstream stream, CUcontext *out) {
  return cuStreamGetCtx_v2(stream, out, nullptr);
}

CUresult cuStreamGetDevice(CUstream stream, CUdevice *dev) {
  return guarded([&] {
    require(dev);
    streamOwner(stream);
    *dev = 0;
  });
}

CUresult cuStreamIsCapturing(CUstream stream, CUstreamCaptureStatus *status) {
  return guarded([&] {
    require(status);
    streamOwner(stream);
    *status = CU_STREAM_CAPTURE_STATUS_NONE;
  });
}

CUresult cuStreamSynchronize(CUstream stream) {
  return guarded([&] {
    command(Op::StreamSync, Packet{}.put(context().streamId(stream)));
  });
}

// There is no asynchronous query on this wire. A synchronization also
// surfaces deferred launch errors instead of reporting premature success.
CUresult cuStreamQuery(CUstream stream) { return cuStreamSynchronize(stream); }

CUresult cuStreamDestroy_v2(CUstream stream) {
  return guarded([&] {
    auto &ctx = context();
    require(ctx.streams.contains(stream), CUDA_ERROR_INVALID_HANDLE);
    command(Op::StreamDrop, Packet{}.put(id(stream)));
    ctx.streams.erase(stream);
  });
}

CUresult cuEventCreate(CUevent *out, unsigned flags) {
  return guarded([&] {
    auto &ctx = context();
    require(out && !(flags & ~(CU_EVENT_BLOCKING_SYNC | CU_EVENT_DISABLE_TIMING |
                               CU_EVENT_INTERPROCESS)));
    require(!(flags & CU_EVENT_INTERPROCESS), CUDA_ERROR_NOT_SUPPORTED);
    auto event = handle<CUevent>(Op::EventNew, Packet{}.u(flags));
    remember(Op::EventDrop, id(event), [&] { return ctx.events.emplace(event, flags).second; });
    *out = event;
  });
}

CUresult cuEventRecordWithFlags(CUevent event, CUstream stream, unsigned flags) {
  return guarded([&] {
    auto &ctx = context();
    require(!flags);
    command(Op::Record, Packet{}.put(ctx.eventId(event)).put(ctx.streamId(stream)));
  });
}

CUresult cuEventRecord(CUevent event, CUstream stream) {
  return cuEventRecordWithFlags(event, stream, 0);
}

CUresult cuStreamWaitEvent(CUstream stream, CUevent event, unsigned flags) {
  return guarded([&] {
    auto &ctx = context();
    require(!flags);
    command(Op::Wait, Packet{}.put(ctx.streamId(stream)).put(ctx.eventId(event)));
  });
}

CUresult cuEventSynchronize(CUevent event) {
  return guarded([&] {
    command(Op::EventSync, Packet{}.put(context().eventId(event)));
  });
}

CUresult cuEventQuery(CUevent event) { return cuEventSynchronize(event); }

CUresult cuEventElapsedTime_v2(float *ms, CUevent start, CUevent end) {
  return guarded([&] {
    auto &ctx = context();
    require(ms);
    Packet p;
    p.put(ctx.eventId(start)).put(ctx.eventId(end));
    require(!((ctx.events.at(start) | ctx.events.at(end)) & CU_EVENT_DISABLE_TIMING),
            CUDA_ERROR_INVALID_HANDLE);
    *ms = scalar<float>(Op::Elapsed, p);
  });
}

CUresult cuEventDestroy_v2(CUevent event) {
  return guarded([&] {
    auto &ctx = context();
    command(Op::EventDrop, Packet{}.put(ctx.eventId(event)));
    ctx.events.erase(event);
  });
}
} // extern "C"
