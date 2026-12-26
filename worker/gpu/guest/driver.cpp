// Request all ABI versions from the installed CUDA 13 header, including the
// pre-13 context entry points and per-thread default-stream variants.
#define __CUDA_API_VERSION_INTERNAL
#pragma GCC visibility push(default)
#include <cuda.h>
#pragma GCC visibility pop
#include "driver_internal.hpp"
#include "driver_errors.hpp"
#include "driver_images.hpp"
#include <algorithm>
#include <bitset>
#include <charconv>
#include <climits>
#include <cstdio>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <sys/mman.h>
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
  CUcontext owner;
  std::optional<unsigned> hostFlags = std::nullopt;
  bool registered = false;
  bool syncMemops = false;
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
};

// Graph nodes own their packed arguments. Only the replay stream changes.
struct Node {
  Op op;
  Packet packet;
  size_t streamOffset;
  CUgraphNode handle;
};
using Nodes = std::vector<Node>;
struct Capture {
  CUstream stream;
  CUstreamCaptureMode mode;
  pid_t thread;
  CUgraph graph;
  std::shared_ptr<Nodes> nodes = std::make_shared<Nodes>();
  bool invalid = false;
};

struct Context {
  std::optional<Capture> capture;
  std::map<CUgraph, std::shared_ptr<const Nodes>> graphs;
  std::map<CUgraphExec, std::shared_ptr<const Nodes>> execs;

  bool capturing(CUstream s) const {
    if (!capture) return false;
    // A legacy-stream submission would implicitly join a blocking stream.
    if ((!s || s == CU_STREAM_LEGACY) && !(stream(capture->stream).flags & CU_STREAM_NON_BLOCKING))
      throw CUDA_ERROR_STREAM_CAPTURE_IMPLICIT;
    return capture->stream == s;
  }

  void reject(CUstream s) {
    if (capturing(s)) {
      require(!capture->invalid, CUDA_ERROR_STREAM_CAPTURE_INVALIDATED);
      capture->invalid = true;
      throw CUDA_ERROR_STREAM_CAPTURE_UNSUPPORTED;
    }
  }

  void rejectCapture() {
    if (capture) reject(capture->stream);
  }

  u64 generation = 0;
  unsigned flags = 0;
  std::set<CUmodule> modules;
  std::map<CUfunction, Function> functions;
  std::map<CUstream, Stream> streams;
  std::map<CUevent, unsigned> events;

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
  // CUDA unified addresses are process-wide. A transfer can refer to a
  // different context's allocation, but only its owner releases it on reset.
  std::map<CUdeviceptr, Range> memory, pinned;
  // Contexts are local opaque tokens, never guest or host addresses.
  u64 nextContext = 0x100000000ULL;
  // A reset preserves the primary token. A new lifetime needs a new ID
  // so runtime module caches and cuBLAS handles cannot outlive their owner.
  u64 nextGeneration = 1;
  u64 nextGraph = 0x200000000ULL;
  u64 nextBuffer = 1;
  CUcontext primary = nullptr;
  unsigned primaryRefs = 0, primaryFlags = 0;

  void unload(Context &ctx, CUmodule module) {
    require(ctx.modules.contains(module), CUDA_ERROR_INVALID_HANDLE);
    command(Op::Unload, Packet{}.put(id(module)));
    ctx.modules.erase(module);
    std::erase_if(ctx.functions, [=](const auto &f) { return f.second.module == module; });
    std::erase_if(memory, [=](const auto &m) { return m.second.module == module; });
  }

  void release(CUcontext owner) {
    auto &ctx = contexts.at(owner);
    // Erase only after acknowledgment. A failed cleanup can be retried.
    while (!ctx.events.empty()) {
      command(Op::EventDrop, Packet{}.put(id(ctx.events.begin()->first)));
      ctx.events.erase(ctx.events.begin());
    }
    while (!ctx.streams.empty()) {
      command(Op::StreamDrop, Packet{}.put(id(ctx.streams.begin()->first)));
      ctx.streams.erase(ctx.streams.begin());
    }
    while (!ctx.modules.empty())
      unload(ctx, *ctx.modules.begin());
    std::erase_if(memory, [=](const auto &entry) {
      if (entry.second.owner != owner)
        return false;
      command(Op::Free, Packet{}.put(entry.first));
      return true;
    });
    std::erase_if(pinned, [=](const auto &entry) {
      auto &[ptr, r] = entry;
      if (r.owner != owner)
        return false;
      if (r.registered)
        munlock(reinterpret_cast<void *>(ptr), r.bytes);
      else
        munmap(reinterpret_cast<void *>(ptr), r.bytes);
      return true;
    });
    contexts.erase(owner);
  }
};

// Construct before dependent DSOs so their finalizers can release contexts.
Driver state;
thread_local bool stackRetired = false;
struct ContextStack : std::vector<CUcontext> {
  ~ContextStack() { stackRetired = true; }
};
thread_local ContextStack stack;

Driver &driver() {
  auto &d = state;
  // The initial thread's TLS destructors may run ahead of CUDA unregister
  // callbacks. Leave remaining resources for session Close at that point.
  require(!stackRetired, CUDA_ERROR_DEINITIALIZED);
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
  require(it != d.contexts.end(), ctx == current() || ctx == d.primary
                                    ? CUDA_ERROR_CONTEXT_IS_DESTROYED
                                    : CUDA_ERROR_INVALID_CONTEXT);
  return it->second;
}

void checkFlags(unsigned flags) {
  unsigned sched = flags & CU_CTX_SCHED_MASK;
  require(!(flags & ~CU_CTX_FLAGS_MASK) && !(sched & (sched - 1)));
  require(!(flags & (CU_CTX_COREDUMP_ENABLE | CU_CTX_USER_COREDUMP_ENABLE)),
          CUDA_ERROR_NOT_SUPPORTED);
}

void resetPrimary(Driver &d) {
  if (d.contexts.contains(d.primary))
    d.release(d.primary);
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

CUresult cuDeviceCanAccessPeer(int *out, CUdevice dev, CUdevice peer) {
  return guarded([&] {
    device(dev);
    device(peer);
    require(out);
    *out = 0; // A session exposes a single device, with no peer devices.
  });
}

CUresult cuDeviceGetP2PAttribute(int *, CUdevice_P2PAttribute, CUdevice, CUdevice) {
  return guarded([] {
    initialized();
    // This API requires two distinct, valid devices.
    throw CUDA_ERROR_INVALID_DEVICE;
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
    if (inserted) {
      it->second.generation = d.nextGeneration++;
      it->second.flags = d.primaryFlags | CU_CTX_MAP_HOST;
    }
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
    auto &created = d.contexts[ctx];
    created.generation = d.nextGeneration++;
    created.flags = flags;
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
    context(ctx);
    d.release(ctx);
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
    require(out);
    *out = context(ctx).generation;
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
    context(ctx).rejectCapture();
    command(Op::Sync);
  });
}

CUresult cuCtxSynchronize() { return cuCtxSynchronize_v2(nullptr); }

CUresult cuCtxEnablePeerAccess(CUcontext peer, unsigned flags) {
  return guarded([&] {
    context();
    require(!flags);
    require(peer, CUDA_ERROR_INVALID_CONTEXT);
    context(peer);
    throw CUDA_ERROR_PEER_ACCESS_UNSUPPORTED;
  });
}

CUresult cuCtxDisablePeerAccess(CUcontext peer) {
  return guarded([&] {
    context();
    require(peer, CUDA_ERROR_INVALID_CONTEXT);
    context(peer);
    throw CUDA_ERROR_PEER_ACCESS_NOT_ENABLED;
  });
}

CUresult cuCtxGetStreamPriorityRange(int *least, int *greatest) {
  return guarded([&] {
    context();
    auto data = request(Op::PriorityRange);
    Reader r(data);
    int low = r.value<int>(), high = r.value<int>();
    r.end();
    if (least)
      *least = low;
    if (greatest)
      *greatest = high;
  });
}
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

Context &eventOwner(CUevent event) {
  for (auto &[owner, ctx] : initialized().contexts)
    if (ctx.events.contains(event))
      return ctx;
  throw CUDA_ERROR_INVALID_HANDLE;
}
} // namespace

#include "driver_graphs.hpp"

extern "C" {
CUresult cuStreamCreateWithPriority(CUstream *out, unsigned flags, int priority) {
  return guarded([&] {
    auto &ctx = context();
    require(out && !(flags & ~CU_STREAM_NON_BLOCKING));
    auto s = handle<CUstream>(Op::StreamNew, Packet{}.u(flags).u(priority));
    require(id(s) > 2, CUDA_ERROR_UNKNOWN);
    remember(Op::StreamDrop, id(s), [&] {
      return ctx.streams.emplace(s, Stream{flags}).second;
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
    // CUDA clamps requests to the supported range. Report the priority the
    // host actually assigned, including after reconstruction from a point.
    auto handle = context(streamOwner(stream)).streamId(stream);
    *priority = scalar<int>(Op::StreamPriority, Packet{}.put(handle));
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

CUresult cuStreamGetGreenCtx(CUstream stream, CUgreenCtx *out) {
  return cuStreamGetCtx_v2(stream, nullptr, out);
}

CUresult cuStreamGetDevice(CUstream stream, CUdevice *dev) {
  return guarded([&] {
    require(dev);
    streamOwner(stream);
    *dev = 0;
  });
}

CUresult cuStreamIsCapturing(CUstream stream, CUstreamCaptureStatus *status) {
  return cuStreamGetCaptureInfo(stream, status, nullptr);
}

CUresult cuStreamSynchronize(CUstream stream) {
  return guarded([&] {
    auto &ctx = context(streamOwner(stream));
    ctx.reject(stream);
    command(Op::StreamSync, Packet{}.put(ctx.streamId(stream)));
  });
}

// There is no asynchronous query on this wire. A synchronization also
// surfaces deferred launch errors instead of reporting premature success.
CUresult cuStreamQuery(CUstream stream) { return cuStreamSynchronize(stream); }

CUresult cuStreamDestroy_v2(CUstream stream) {
  return guarded([&] {
    require(id(stream) > 2, CUDA_ERROR_INVALID_HANDLE);
    auto &ctx = context(streamOwner(stream));
    ctx.reject(stream);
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
    auto &ctx = context(streamOwner(stream));
    require(!flags || flags == CU_EVENT_RECORD_EXTERNAL);
    auto recorded = ctx.eventId(event);
    ctx.reject(stream);
    require(!flags, CUDA_ERROR_NOT_SUPPORTED);
    command(Op::Record, Packet{}.put(recorded).put(ctx.streamId(stream)));
  });
}

CUresult cuEventRecord(CUevent event, CUstream stream) {
  return cuEventRecordWithFlags(event, stream, 0);
}

CUresult cuStreamWaitEvent(CUstream stream, CUevent event, unsigned flags) {
  return guarded([&] {
    auto &ctx = context(streamOwner(stream));
    require(!flags || flags == CU_EVENT_WAIT_EXTERNAL);
    eventOwner(event); // Waiting across contexts is legal.
    ctx.reject(stream);
    require(!flags, CUDA_ERROR_NOT_SUPPORTED);
    command(Op::Wait, Packet{}.put(ctx.streamId(stream)).put(id(event)));
  });
}

CUresult cuEventSynchronize(CUevent event) {
  return guarded([&] {
    eventOwner(event);
    command(Op::EventSync, Packet{}.put(id(event)));
  });
}

CUresult cuCtxRecordEvent(CUcontext ctx, CUevent event) {
  return guarded([&] {
    require(ctx, CUDA_ERROR_INVALID_CONTEXT);
    auto recorded = context(ctx).eventId(event);
    context(ctx).rejectCapture();
    // A default-stream record alone would miss nonblocking streams.
    command(Op::Sync);
    command(Op::Record, Packet{}.put(recorded).put(0));
  });
}

CUresult cuCtxWaitEvent(CUcontext ctx, CUevent event) {
  return guarded([&] {
    require(ctx, CUDA_ERROR_INVALID_CONTEXT);
    context(ctx);
    eventOwner(event);
    // Wait while holding the session lock so every later stream observes it.
    command(Op::EventSync, Packet{}.put(id(event)));
  });
}

CUresult cuEventQuery(CUevent event) { return cuEventSynchronize(event); }

CUresult cuEventElapsedTime_v2(float *ms, CUevent start, CUevent end) {
  return guarded([&] {
    auto &ctx = eventOwner(start);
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
    auto &ctx = eventOwner(event);
    command(Op::EventDrop, Packet{}.put(id(event)));
    ctx.events.erase(event);
  });
}
} // extern "C"

namespace {
using Allocation = std::pair<const CUdeviceptr, Range>;

Allocation *findRange(std::map<CUdeviceptr, Range> &ranges, CUdeviceptr ptr) {
  auto it = ranges.upper_bound(ptr);
  if (it == ranges.begin())
    return nullptr;
  --it;
  return ptr - it->first < it->second.bytes ? &*it : nullptr;
}

Allocation *allocation(CUdeviceptr ptr) {
  return findRange(driver().memory, ptr);
}

Allocation *pointerRange(CUdeviceptr ptr) {
  initialized();
  if (auto *a = allocation(ptr))
    return a;
  return findRange(driver().pinned, ptr);
}

size_t add(size_t a, size_t b) {
  require(b <= SIZE_MAX - a);
  return a + b;
}

size_t multiply(size_t a, size_t b) {
  require(!b || a <= SIZE_MAX / b);
  return a * b;
}

void checkRange(CUdeviceptr ptr, size_t bytes) {
  const auto *a = allocation(ptr);
  require(a && bytes <= a->second.bytes - (ptr - a->first));
}

CUdeviceptr allocate(CUcontext owner, size_t bytes) {
  require(bytes);
  auto &d = driver();
  auto ptr = scalar<u64>(Op::New, Packet{}.put(bytes));
  require(ptr && bytes <= UINT64_MAX - ptr, CUDA_ERROR_UNKNOWN);
  remember(Op::Free, ptr, [&] {
    return d.memory.emplace(ptr, Range{bytes, nullptr, d.nextBuffer++, owner}).second;
  });
  return ptr;
}

void freeDevice(CUdeviceptr ptr) {
  auto &ranges = initialized().memory;
  if (!ptr)
    return;
  auto it = ranges.find(ptr);
  require(it != ranges.end() && !it->second.module);
  command(Op::Free, Packet{}.put(ptr));
  ranges.erase(it);
}

struct Address {
  CUdeviceptr ptr;
  CUmemorytype type;

  void validate(size_t bytes) {
    require(ptr && bytes <= UINT64_MAX - ptr);
    if (type == CU_MEMORYTYPE_UNIFIED) {
      // Never interpret a stale or just-out-of-range GPU address
      // as a CPU pointer. Module globals are tracked like other allocations.
      bool gpu = (ptr >= Base && ptr - Base < Arena * MaxSessions) || allocation(ptr);
      type = gpu ? CU_MEMORYTYPE_DEVICE : CU_MEMORYTYPE_HOST;
    }
    if (type == CU_MEMORYTYPE_DEVICE)
      checkRange(ptr, bytes);
    else
      require(type == CU_MEMORYTYPE_HOST, CUDA_ERROR_NOT_SUPPORTED);
  }
};

void copyRows(Address dst, Address src, size_t bytes, CUstream stream) {
  auto &ctx = context(streamOwner(stream));
  if (src.type == CU_MEMORYTYPE_HOST || dst.type == CU_MEMORYTYPE_HOST)
    ctx.reject(stream);
  while (bytes) {
    size_t n = std::min<size_t>(bytes, Transfer);
    if (src.type == CU_MEMORYTYPE_HOST) {
      if (dst.type == CU_MEMORYTYPE_HOST) {
        copyHost(reinterpret_cast<void *>(dst.ptr), reinterpret_cast<const void *>(src.ptr), n);
      } else {
        Packet p;
        p.put(dst.ptr);
        p.data.resize(sizeof(u64) + n);
        copyHost(p.data.data() + sizeof(u64), reinterpret_cast<const void *>(src.ptr), n);
        command(Op::Upload, p);
      }
    } else if (dst.type == CU_MEMORYTYPE_HOST) {
      Bytes data = request(Op::Download, Packet{}.put(src.ptr).put(n).data);
      require(data.size() == n, CUDA_ERROR_UNKNOWN);
      copyHost(reinterpret_cast<void *>(dst.ptr), data.data(), n);
    } else {
      enqueue(ctx, stream, Op::Copy, Packet{}.put(dst.ptr).put(src.ptr).put(n));
    }
    dst.ptr += n;
    src.ptr += n;
    bytes -= n;
  }
}

CUresult copy(Address dst, Address src, size_t bytes, CUstream stream,
              CUcontext dstCtx = nullptr, CUcontext srcCtx = nullptr) {
  return guarded([&] {
    streamOwner(stream);
    if (dstCtx)
      context(dstCtx);
    if (srcCtx)
      context(srcCtx);
    if (!bytes)
      return;
    dst.validate(bytes);
    src.validate(bytes);
    copyRows(dst, src, bytes, stream);
  });
}

struct Volume {
  Address start;
  size_t pitch, slice;

  Address row(size_t z, size_t y) const {
    return {start.ptr + slice * z + pitch * y, start.type};
  }
};

Volume volume(Address start, size_t pitch, size_t rows, size_t x,
              size_t y, size_t z, size_t width, size_t height, size_t depth) {
  require(start.ptr && add(x, width) <= pitch);
  require((!z && depth == 1) || add(y, height) <= rows);
  size_t slice = multiply(pitch, rows);
  size_t offset = add(add(x, multiply(pitch, y)), multiply(slice, z));
  size_t span = add(add(width, multiply(pitch, height - 1)), multiply(slice, depth - 1));
  start.validate(add(offset, span));
  start.ptr += offset;
  return {start, pitch, slice};
}

template <class Copy> CUresult copyVolume(const Copy *p, CUstream stream) {
  return guarded([&] {
    streamOwner(stream);
    require(p);
    size_t depth = 1, srcRows = 0, dstRows = 0, srcZ = 0, dstZ = 0;
    if constexpr (!std::is_same_v<Copy, CUDA_MEMCPY2D>) {
      require(!p->srcLOD && !p->dstLOD);
      if constexpr (std::is_same_v<Copy, CUDA_MEMCPY3D>) {
        require(!p->reserved0 && !p->reserved1);
      } else {
        if (p->srcContext)
          context(p->srcContext);
        if (p->dstContext)
          context(p->dstContext);
      }
      depth = p->Depth;
      srcRows = p->srcHeight;
      dstRows = p->dstHeight;
      srcZ = p->srcZ;
      dstZ = p->dstZ;
    }
    const auto width = p->WidthInBytes, height = p->Height;
    if (!width || !height || !depth)
      return;
    require(p->srcMemoryType != CU_MEMORYTYPE_ARRAY && p->dstMemoryType != CU_MEMORYTYPE_ARRAY,
            CUDA_ERROR_NOT_SUPPORTED);
    auto srcPtr = p->srcMemoryType == CU_MEMORYTYPE_HOST ? id(p->srcHost) : p->srcDevice;
    auto dstPtr = p->dstMemoryType == CU_MEMORYTYPE_HOST ? id(p->dstHost) : p->dstDevice;
    // Validate both full footprints before submitting the first row.
    auto src = volume({srcPtr, p->srcMemoryType}, p->srcPitch, srcRows, p->srcXInBytes,
                      p->srcY, srcZ, width, height, depth);
    auto dst = volume({dstPtr, p->dstMemoryType}, p->dstPitch, dstRows, p->dstXInBytes,
                      p->dstY, dstZ, width, height, depth);
    for (size_t z = 0; z < depth; ++z)
      for (size_t y = 0; y < height; ++y)
        copyRows(dst.row(z, y), src.row(z, y), width, stream);
  });
}

template <class T>
CUresult fill(CUdeviceptr ptr, T value, size_t count, CUstream stream, size_t pitch = 0,
              size_t height = 1) {
  return guarded([&] {
    auto &ctx = context(streamOwner(stream));
    if (!count || !height)
      return;
    size_t width = multiply(count, sizeof(T));
    require(!(ptr % sizeof(T)) && !(pitch % sizeof(T)) && (height == 1 || pitch >= width));
    checkRange(ptr, add(multiply(height - 1, pitch), width));
    for (size_t y = 0; y < height; ++y)
      enqueue(ctx, stream, Op::Fill,
              Packet{}.put(ptr + y * pitch).put(count).u(sizeof(T)).u(value));
  });
}

void pointerInfo(void *out, CUpointer_attribute attr, CUdeviceptr ptr, const Allocation *a,
                 bool multiple) {
  require(out);
  require(a || multiple);
  bool host = a && a->second.hostFlags.has_value();
  auto write = [out](auto value) { memcpy(out, &value, sizeof value); };
  switch (attr) {
  case CU_POINTER_ATTRIBUTE_CONTEXT:
    write(a ? a->second.owner : nullptr);
    break;
  case CU_POINTER_ATTRIBUTE_MEMORY_TYPE:
    write(a ? unsigned(host ? CU_MEMORYTYPE_HOST : CU_MEMORYTYPE_DEVICE) : 0U);
    break;
  case CU_POINTER_ATTRIBUTE_DEVICE_POINTER:
    write(CUdeviceptr{});
    context();
    require(!host || multiple);
    if (a && !host)
      write(ptr);
    break;
  case CU_POINTER_ATTRIBUTE_HOST_POINTER:
    write(host ? reinterpret_cast<void *>(ptr) : nullptr);
    require(host || multiple);
    break;
  case CU_POINTER_ATTRIBUTE_SYNC_MEMOPS: write(unsigned(a && a->second.syncMemops)); break;
  case CU_POINTER_ATTRIBUTE_BUFFER_ID: write(a ? a->second.bufferId : u64{}); break;
  case CU_POINTER_ATTRIBUTE_DEVICE_ORDINAL: write(a ? 0 : -1); break;
  case CU_POINTER_ATTRIBUTE_RANGE_START_ADDR: write(a ? a->first : CUdeviceptr{}); break;
  case CU_POINTER_ATTRIBUTE_RANGE_SIZE: write(a ? a->second.bytes : size_t{}); break;
  case CU_POINTER_ATTRIBUTE_MAPPED: write(a ? 1U : 0U); break;
  case CU_POINTER_ATTRIBUTE_ACCESS_FLAGS:
    write(a && !host ? CU_POINTER_ATTRIBUTE_ACCESS_FLAG_READWRITE : CU_POINTER_ATTRIBUTE_ACCESS_FLAG_NONE);
    break;
  case CU_POINTER_ATTRIBUTE_ALLOWED_HANDLE_TYPES: write(u64{}); break;
  case CU_POINTER_ATTRIBUTE_IS_MANAGED:
  case CU_POINTER_ATTRIBUTE_IS_LEGACY_CUDA_IPC_CAPABLE:
  case CU_POINTER_ATTRIBUTE_IS_GPU_DIRECT_RDMA_CAPABLE:
  case CU_POINTER_ATTRIBUTE_IS_HW_DECOMPRESS_CAPABLE: write(0U); break;
  case CU_POINTER_ATTRIBUTE_MEMPOOL_HANDLE: write(CUmemoryPool{}); break;
  default: throw CUDA_ERROR_NOT_SUPPORTED;
  }
}
} // namespace

extern "C" {
CUresult cuMemGetInfo_v2(size_t *freeBytes, size_t *total) {
  return guarded([&] {
    context();
    Bytes data = request(Op::Memory);
    Reader r(data);
    u64 available = r.get(), capacity = r.get();
    r.end();
    if (freeBytes)
      *freeBytes = available;
    if (total)
      *total = capacity;
  });
}

CUresult cuMemAllocAsync(CUdeviceptr *out, size_t bytes, CUstream stream) {
  return guarded([&] {
    auto owner = streamOwner(stream);
    context(owner).reject(stream);
    require(out);
    *out = allocate(owner, bytes);
  });
}

CUresult cuMemAlloc_v2(CUdeviceptr *out, size_t bytes) {
  return cuMemAllocAsync(out, bytes, nullptr);
}

CUresult cuMemAllocPitch_v2(CUdeviceptr *out, size_t *pitch, size_t width, size_t height,
                            unsigned element) {
  return guarded([&] {
    context();
    require(out && pitch && width && height && (element == 4 || element == 8 || element == 16));
    size_t row = add(width, 255) & ~size_t(255);
    *out = allocate(current(), multiply(row, height));
    *pitch = row;
  });
}

CUresult cuMemFreeAsync(CUdeviceptr ptr, CUstream stream) {
  return guarded([&] {
    context(streamOwner(stream)).reject(stream);
    freeDevice(ptr);
  });
}

CUresult cuMemFree_v2(CUdeviceptr ptr) {
  return guarded([&] {
    initialized();
    if (current())
      context();
    freeDevice(ptr);
  });
}

CUresult cuMemGetAddressRange_v2(CUdeviceptr *base, size_t *bytes, CUdeviceptr ptr) {
  return guarded([&] {
    context();
    auto *a = allocation(ptr);
    require(a);
    if (base)
      *base = a->first;
    if (bytes)
      *bytes = a->second.bytes;
  });
}

CUresult cuPointerGetAttribute(void *out, CUpointer_attribute attr, CUdeviceptr ptr) {
  return guarded([&] { pointerInfo(out, attr, ptr, pointerRange(ptr), false); });
}

CUresult cuPointerSetAttribute(const void *value, CUpointer_attribute attr, CUdeviceptr ptr) {
  return guarded([&] {
    auto *a = pointerRange(ptr);
    require(a && value && attr == CU_POINTER_ATTRIBUTE_SYNC_MEMOPS);
    unsigned enable;
    copyHost(&enable, value, sizeof enable);
    // Finish earlier operations before enabling the guarantee. Subsequent
    // copies and fills already complete synchronously on this transport.
    if (enable && !a->second.syncMemops)
      command(Op::Sync);
    a->second.syncMemops = enable;
  });
}

CUresult cuPointerGetAttributes(unsigned n, CUpointer_attribute *attrs, void **out,
                                CUdeviceptr ptr) {
  return guarded([&] {
    require(attrs && out && n);
    auto *a = pointerRange(ptr);
    for (unsigned i = 0; i < n; ++i)
      pointerInfo(out[i], attrs[i], ptr, a, true);
  });
}

CUresult cuMemcpyHtoDAsync_v2(CUdeviceptr dst, const void *src, size_t n, CUstream stream) {
  return copy({dst, CU_MEMORYTYPE_DEVICE}, {id(src), CU_MEMORYTYPE_HOST}, n, stream);
}
CUresult cuMemcpyDtoHAsync_v2(void *dst, CUdeviceptr src, size_t n, CUstream stream) {
  return copy({id(dst), CU_MEMORYTYPE_HOST}, {src, CU_MEMORYTYPE_DEVICE}, n, stream);
}
CUresult cuMemcpyDtoDAsync_v2(CUdeviceptr dst, CUdeviceptr src, size_t n, CUstream stream) {
  return copy({dst, CU_MEMORYTYPE_DEVICE}, {src, CU_MEMORYTYPE_DEVICE}, n, stream);
}
CUresult cuMemcpyAsync(CUdeviceptr dst, CUdeviceptr src, size_t n, CUstream stream) {
  return copy({dst, CU_MEMORYTYPE_UNIFIED}, {src, CU_MEMORYTYPE_UNIFIED}, n, stream);
}
CUresult cuMemcpyPeerAsync(CUdeviceptr dst, CUcontext dstCtx, CUdeviceptr src, CUcontext srcCtx,
                           size_t n, CUstream stream) {
  return copy({dst, CU_MEMORYTYPE_DEVICE}, {src, CU_MEMORYTYPE_DEVICE}, n, stream, dstCtx, srcCtx);
}
CUresult cuMemcpyPeer(CUdeviceptr dst, CUcontext dstCtx, CUdeviceptr src, CUcontext srcCtx,
                      size_t n) {
  return cuMemcpyPeerAsync(dst, dstCtx, src, srcCtx, n, nullptr);
}
CUresult cuMemcpyHtoD_v2(CUdeviceptr dst, const void *src, size_t n) {
  return cuMemcpyHtoDAsync_v2(dst, src, n, nullptr);
}
CUresult cuMemcpyDtoH_v2(void *dst, CUdeviceptr src, size_t n) {
  return cuMemcpyDtoHAsync_v2(dst, src, n, nullptr);
}
CUresult cuMemcpyDtoD_v2(CUdeviceptr dst, CUdeviceptr src, size_t n) {
  return cuMemcpyDtoDAsync_v2(dst, src, n, nullptr);
}
CUresult cuMemcpy(CUdeviceptr dst, CUdeviceptr src, size_t n) {
  return cuMemcpyAsync(dst, src, n, nullptr);
}
CUresult cuMemcpy2D_v2(const CUDA_MEMCPY2D *p) { return copyVolume(p, nullptr); }
CUresult cuMemcpy2DUnaligned_v2(const CUDA_MEMCPY2D *p) { return copyVolume(p, nullptr); }
CUresult cuMemcpy2DAsync_v2(const CUDA_MEMCPY2D *p, CUstream stream) { return copyVolume(p, stream); }
CUresult cuMemcpy3D_v2(const CUDA_MEMCPY3D *p) { return copyVolume(p, nullptr); }
CUresult cuMemcpy3DAsync_v2(const CUDA_MEMCPY3D *p, CUstream stream) { return copyVolume(p, stream); }
CUresult cuMemcpy3DPeer(const CUDA_MEMCPY3D_PEER *p) { return copyVolume(p, nullptr); }
CUresult cuMemcpy3DPeerAsync(const CUDA_MEMCPY3D_PEER *p, CUstream stream) {
  return copyVolume(p, stream);
}

#define DEFINE_MEMSET(bits, type)                                                              \
  CUresult cuMemsetD##bits##_v2(CUdeviceptr p, type v, size_t n) {                              \
    return fill(p, v, n, nullptr);                                                              \
  }                                                                                            \
  CUresult cuMemsetD##bits##Async(CUdeviceptr p, type v, size_t n, CUstream s) {                 \
    return fill(p, v, n, s);                                                                    \
  }                                                                                            \
  CUresult cuMemsetD2D##bits##_v2(CUdeviceptr p, size_t pitch, type v, size_t w, size_t h) {     \
    return fill(p, v, w, nullptr, pitch, h);                                                    \
  }                                                                                            \
  CUresult cuMemsetD2D##bits##Async(CUdeviceptr p, size_t pitch, type v, size_t w, size_t h,     \
                                     CUstream s) {                                               \
    return fill(p, v, w, s, pitch, h);                                                          \
  }
DEFINE_MEMSET(8, unsigned char)
DEFINE_MEMSET(16, unsigned short)
DEFINE_MEMSET(32, unsigned int)
#undef DEFINE_MEMSET
} // extern "C"

namespace {
void load(Context &ctx, CUmodule *out, View image) {
  Bytes data = request(Op::Load, image);
  require(data.size() == sizeof(u64), CUDA_ERROR_UNKNOWN);
  auto module = reinterpret_cast<CUmodule>(Reader(data).get());
  require(module, CUDA_ERROR_UNKNOWN);
  remember(Op::Unload, id(module), [&] { return ctx.modules.insert(module).second; });
  *out = module;
}

std::string_view symbol(const Context &ctx, CUmodule module, const char *name) {
  require(ctx.modules.contains(module), CUDA_ERROR_INVALID_HANDLE);
  require(name && *name);
  size_t size = strnlen(name, 65536);
  require(size <= 65535);
  return {name, size};
}

CUfunction lookup(Context &ctx, CUmodule module, std::string_view name) {
  for (auto &[f, known] : ctx.functions)
    if (known.module == module && known.name == name)
      return f;
  auto data = request(Op::Function, Packet{}.put(id(module)).text(name).data);
  Reader r(data);
  auto f = reinterpret_cast<CUfunction>(r.get());
  u32 count = r.u();
  require(f && count <= MaxParams && r.data.size() == count * 2 * sizeof(u32),
          CUDA_ERROR_INVALID_IMAGE);
  Function fn{module, std::string(name), {}};
  fn.params.reserve(count);
  std::bitset<MaxParams> used;
  for (u32 i = 0; i < count; ++i) {
    u32 offset = r.u(), size = r.u();
    require(size && offset < MaxParams && size <= MaxParams - offset, CUDA_ERROR_INVALID_IMAGE);
    for (u32 j = offset; j < offset + size; ++j) {
      require(!used[j], CUDA_ERROR_INVALID_IMAGE);
      used.set(j);
    }
    fn.params.push_back({offset, size});
    fn.bytes = std::max<size_t>(fn.bytes, offset + size);
  }
  r.end();
  require(ctx.functions.emplace(f, std::move(fn)).second, CUDA_ERROR_UNKNOWN);
  return f;
}

void parameters(const Function &fn, void **args, void **extra, Packet &packet) {
  require(!args || !extra);
  size_t start = packet.data.size();
  packet.data.resize(start + fn.bytes); // zero all inter-parameter padding
  Byte *dst = packet.data.data() + start;
  if (!extra) {
    require(args || fn.params.empty());
    for (size_t i = 0; i < fn.params.size(); ++i) {
      auto [offset, size] = fn.params[i];
      require(args[i]);
      copyHost(dst + offset, args[i], size);
    }
    return;
  }

  const void *buffer = nullptr;
  size_t bytes = 0;
  bool gotPointer = false, gotSize = false;
  for (size_t i = 0;; i += 2) {
    void *key = extra[i];
    if (key == CU_LAUNCH_PARAM_END)
      break;
    // There are exactly two legal settings. Reject duplicates and unknown
    // tokens before touching their associated values.
    if (key == CU_LAUNCH_PARAM_BUFFER_POINTER && !gotPointer) {
      buffer = extra[i + 1];
      gotPointer = true;
    } else if (key == CU_LAUNCH_PARAM_BUFFER_SIZE && !gotSize) {
      copyHost(&bytes, extra[i + 1], sizeof bytes);
      gotSize = true;
    } else {
      throw CUDA_ERROR_INVALID_VALUE;
    }
  }
  require(bytes <= fn.bytes, CUDA_ERROR_LAUNCH_OUT_OF_RESOURCES);
  require(bytes == fn.bytes && (!bytes || buffer));
  if (bytes)
    copyHost(dst, buffer, bytes);
}

CUresult launch(const CUlaunchConfig *config, CUfunction f, void **args, void **extra,
                bool cooperative) {
  return guarded([&] {
    auto &ctx = context();
    const auto &fn = ctx.function(f);
    require(config && (!config->numAttrs || config->attrs));
    auto &c = *config;
    require(c.gridDimX && c.gridDimY && c.gridDimZ && c.blockDimX && c.blockDimY && c.blockDimZ);
    for (unsigned i = 0; i < c.numAttrs; ++i) {
      const auto &attr = c.attrs[i];
      if (attr.id == CU_LAUNCH_ATTRIBUTE_COOPERATIVE)
        cooperative = attr.value.cooperative;
      else
        require(attr.id == CU_LAUNCH_ATTRIBUTE_IGNORE, CUDA_ERROR_NOT_SUPPORTED);
    }
    Packet packet;
    packet.put(id(f)).u(c.gridDimX).u(c.gridDimY).u(c.gridDimZ)
        .u(c.blockDimX).u(c.blockDimY).u(c.blockDimZ)
        .u(c.sharedMemBytes).put(ctx.streamId(c.hStream));
    const auto streamOffset = packet.data.size() - sizeof(u64);
    parameters(fn, args, extra, packet);
    enqueue(ctx, c.hStream, cooperative ? Op::Cooperative : Op::Launch, packet, streamOffset);
  });
}
} // namespace

extern "C" {
CUresult cuModuleLoad(CUmodule *module, const char *path) {
  return guarded([&] {
    auto &ctx = context();
    require(module);
    load(ctx, module, ModuleImage::file(path));
  });
}

CUresult cuModuleLoadDataEx(CUmodule *module, const void *image, unsigned n,
                            CUjit_option *options, void **values) {
  return guarded([&] {
    auto &ctx = context();
    require(module && (!n || (options && values)));
    // The v1 server compiles for its own device using default options.
    for (unsigned i = 0; i < n; ++i)
      require(options[i] == CU_JIT_TARGET_FROM_CUCONTEXT, CUDA_ERROR_NOT_SUPPORTED);
    load(ctx, module, ModuleImage::memory(image));
  });
}

CUresult cuModuleLoadData(CUmodule *module, const void *image) {
  return cuModuleLoadDataEx(module, image, 0, nullptr, nullptr);
}

CUresult cuModuleLoadFatBinary(CUmodule *module, const void *image) {
  return guarded([&] {
    auto &ctx = context();
    require(module);
    load(ctx, module, ModuleImage::memory(image, true));
  });
}

CUresult cuModuleGetLoadingMode(CUmoduleLoadingMode *mode) {
  return guarded([&] {
    initialized();
    require(mode);
    *mode = CU_MODULE_EAGER_LOADING;
  });
}

CUresult cuModuleUnload(CUmodule module) {
  return guarded([&] { initialized().unload(context(), module); });
}

CUresult cuModuleGetFunction(CUfunction *out, CUmodule module, const char *name) {
  return guarded([&] {
    auto &ctx = context();
    require(out);
    *out = lookup(ctx, module, symbol(ctx, module, name));
  });
}

CUresult cuModuleGetGlobal_v2(CUdeviceptr *ptr, size_t *bytes, CUmodule module,
                              const char *name) {
  return guarded([&] {
    auto &ctx = context();
    require(ptr || bytes);
    Packet p;
    p.put(id(module)).text(symbol(ctx, module, name));
    auto data = request(Op::Global, p.data);
    Reader r(data);
    u64 address = r.get(), size = r.get();
    r.end();
    require(address && size && size <= UINT64_MAX - address, CUDA_ERROR_UNKNOWN);
    auto &d = driver();
    auto [it, inserted] = d.memory.try_emplace(address, Range{size, module, d.nextBuffer, current()});
    if (inserted)
      ++d.nextBuffer;
    else
      require(it->second.module == module && it->second.owner == current() &&
              it->second.bytes == size, CUDA_ERROR_UNKNOWN);
    if (ptr)
      *ptr = address;
    if (bytes)
      *bytes = size;
  });
}

CUresult cuFuncGetParamInfo(CUfunction f, size_t index, size_t *offset, size_t *size) {
  return guarded([&] {
    const auto &fn = context().function(f);
    require(offset && index < fn.params.size());
    *offset = fn.params[index].offset;
    if (size)
      *size = fn.params[index].size;
  });
}

CUresult cuFuncGetAttribute(int *value, CUfunction_attribute attr, CUfunction f) {
  return guarded([&] {
    context().function(f);
    require(value);
    *value = scalar<int>(Op::FuncAttribute, Packet{}.put(id(f)).u(attr));
  });
}

CUresult cuFuncGetName(const char **name, CUfunction f) {
  return guarded([&] {
    require(name);
    *name = context().function(f).name.c_str();
  });
}

CUresult cuFuncGetModule(CUmodule *module, CUfunction f) {
  return guarded([&] {
    require(module);
    *module = context().function(f).module;
  });
}

CUresult cuFuncLoad(CUfunction f) {
  return guarded([&] { context().function(f); });
}

CUresult cuFuncIsLoaded(CUfunctionLoadingState *state, CUfunction f) {
  return guarded([&] {
    context().function(f);
    require(state);
    *state = CU_FUNCTION_LOADING_STATE_LOADED;
  });
}

CUresult cuLaunchKernel(CUfunction f, unsigned gx, unsigned gy, unsigned gz,
                        unsigned bx, unsigned by, unsigned bz, unsigned shared,
                        CUstream stream, void **args, void **extra) {
  CUlaunchConfig c{gx, gy, gz, bx, by, bz, shared, stream, nullptr, 0};
  return launch(&c, f, args, extra, false);
}

CUresult cuLaunchKernelEx(const CUlaunchConfig *config, CUfunction f, void **args, void **extra) {
  return launch(config, f, args, extra, false);
}

CUresult cuLaunchCooperativeKernel(CUfunction f, unsigned gx, unsigned gy, unsigned gz,
                                   unsigned bx, unsigned by, unsigned bz, unsigned shared,
                                   CUstream stream, void **args) {
  CUlaunchConfig c{gx, gy, gz, bx, by, bz, shared, stream, nullptr, 0};
  return launch(&c, f, args, nullptr, true);
}

CUresult cuOccupancyMaxActiveBlocksPerMultiprocessorWithFlags(
    int *blocks, CUfunction f, int blockSize, size_t shared, unsigned flags) {
  return guarded([&] {
    context().function(f);
    require(blocks && blockSize > 0);
    require(!flags, CUDA_ERROR_NOT_SUPPORTED);
    *blocks = scalar<int>(Op::Occupancy, Packet{}.put(id(f)).u(blockSize).put(shared));
  });
}

CUresult cuOccupancyMaxActiveBlocksPerMultiprocessor(int *blocks, CUfunction f,
                                                    int blockSize, size_t shared) {
  return cuOccupancyMaxActiveBlocksPerMultiprocessorWithFlags(blocks, f, blockSize, shared, 0);
}

CUresult cuOccupancyMaxPotentialBlockSizeWithFlags(int *minGrid, int *blockSize, CUfunction f,
                                                  CUoccupancyB2DSize dynamic, size_t shared,
                                                  int limit, unsigned flags) {
  int maximum = 0, sms = 0, warp = 0, threads = 0;
  CUresult result = guarded([&] {
    context().function(f);
    require(minGrid && blockSize && limit >= 0);
    require(!flags, CUDA_ERROR_NOT_SUPPORTED);
    const auto &d = info();
    sms = d.sms;
    warp = d.warp;
    threads = d.threadsPerSM;
    maximum = scalar<int>(Op::FuncAttribute,
                          Packet{}.put(id(f)).u(CU_FUNC_ATTRIBUTE_MAX_THREADS_PER_BLOCK));
    require(maximum > 0 && maximum <= d.threads && sms > 0 && warp > 0 && threads > 0,
            CUDA_ERROR_UNKNOWN);
  });
  if (result != CUDA_SUCCESS)
    return result;

  // Test larger blocks first on ties. User callbacks must run outside the
  // transport lock and may themselves call the driver.
  int best = 0, grid = 0, block = 0;
  for (int n = limit ? std::min(limit, maximum) : maximum; n > 0; n = (n - 1) / warp * warp) {
    int active;
    result = cuOccupancyMaxActiveBlocksPerMultiprocessor(&active, f, n, dynamic ? dynamic(n) : shared);
    if (result != CUDA_SUCCESS)
      return result;
    if (active < 0 || active > INT_MAX / std::max(n, sms))
      return CUDA_ERROR_UNKNOWN;
    if (active * n > best) {
      best = active * n;
      grid = active * sms;
      block = n;
      if (best >= threads)
        break;
    }
  }
  *minGrid = grid;
  *blockSize = block;
  return CUDA_SUCCESS;
}

CUresult cuOccupancyMaxPotentialBlockSize(int *minGrid, int *blockSize, CUfunction f,
                                         CUoccupancyB2DSize dynamic, size_t shared, int limit) {
  return cuOccupancyMaxPotentialBlockSizeWithFlags(minGrid, blockSize, f, dynamic, shared, limit, 0);
}
} // extern "C"

namespace {
// Only guest CPUs access these pages. The server sees staged copies, never
// guest host addresses or a fictitious device mapping.
void pin(void *ptr, size_t bytes, unsigned flags, bool registered) {
  auto &d = driver();
  auto start = id(ptr);
  require(start && bytes && bytes <= UINTPTR_MAX - start);
  size_t page = sysconf(_SC_PAGESIZE);
  auto next = d.pinned.lower_bound(start);
  // Linux mlock is page-granular and locks do not stack. Reject a second
  // registration sharing a page so an unregister cannot unpin its neighbor.
  if (next != d.pinned.end())
    require((start + bytes - 1) / page < next->first / page,
            CUDA_ERROR_HOST_MEMORY_ALREADY_REGISTERED);
  if (next != d.pinned.begin()) {
    auto &[prev, range] = *std::prev(next);
    require((prev + range.bytes - 1) / page < start / page,
            CUDA_ERROR_HOST_MEMORY_ALREADY_REGISTERED);
  }
  auto it = d.pinned.emplace_hint(next, start,
      Range{bytes, nullptr, d.nextBuffer++, current(), flags, registered});
  if (mlock(ptr, bytes)) {
    int error = errno;
    d.pinned.erase(it);
    if (error == EPERM)
      throw CUDA_ERROR_NOT_PERMITTED;
    throw error == ENOMEM || error == EAGAIN ? CUDA_ERROR_OUT_OF_MEMORY : CUDA_ERROR_INVALID_VALUE;
  }
}
} // namespace

extern "C" {
CUresult cuMemHostAlloc(void **out, size_t bytes, unsigned flags) {
  return guarded([&] {
    context();
    require(out && bytes && !(flags & ~(CU_MEMHOSTALLOC_PORTABLE | CU_MEMHOSTALLOC_DEVICEMAP |
                                         CU_MEMHOSTALLOC_WRITECOMBINED)));
    require(!(flags & ~CU_MEMHOSTALLOC_PORTABLE), CUDA_ERROR_NOT_SUPPORTED);
    void *ptr = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    require(ptr != MAP_FAILED, CUDA_ERROR_OUT_OF_MEMORY);
    try {
      pin(ptr, bytes, flags, false);
    } catch (...) {
      munmap(ptr, bytes);
      throw;
    }
    *out = ptr;
  });
}

CUresult cuMemAllocHost_v2(void **out, size_t bytes) { return cuMemHostAlloc(out, bytes, 0); }

CUresult cuMemHostRegister_v2(void *ptr, size_t bytes, unsigned flags) {
  return guarded([&] {
    context();
    require(!(flags & ~(CU_MEMHOSTREGISTER_PORTABLE | CU_MEMHOSTREGISTER_DEVICEMAP |
                         CU_MEMHOSTREGISTER_IOMEMORY | CU_MEMHOSTREGISTER_READ_ONLY)));
    require(!(flags & (CU_MEMHOSTREGISTER_DEVICEMAP | CU_MEMHOSTREGISTER_IOMEMORY)),
            CUDA_ERROR_NOT_SUPPORTED);
    pin(ptr, bytes, flags, true);
  });
}

CUresult cuMemHostUnregister(void *ptr) {
  return guarded([&] {
    context();
    auto &pinned = driver().pinned;
    auto it = pinned.find(id(ptr));
    require(it != pinned.end() && it->second.registered, CUDA_ERROR_HOST_MEMORY_NOT_REGISTERED);
    require(!munlock(ptr, it->second.bytes), CUDA_ERROR_OPERATING_SYSTEM);
    pinned.erase(it);
  });
}

CUresult cuMemFreeHost(void *ptr) {
  return guarded([&] {
    context();
    auto &pinned = driver().pinned;
    auto it = pinned.find(id(ptr));
    require(it != pinned.end() && !it->second.registered);
    require(!munmap(ptr, it->second.bytes), CUDA_ERROR_OPERATING_SYSTEM);
    pinned.erase(it);
  });
}

CUresult cuMemHostGetFlags(unsigned *out, void *ptr) {
  return guarded([&] {
    context();
    auto *range = findRange(driver().pinned, id(ptr));
    require(out && range && !range->second.registered);
    *out = *range->second.hostFlags;
  });
}

CUresult cuMemHostGetDevicePointer_v2(CUdeviceptr *, void *, unsigned) {
  return CUDA_ERROR_NOT_SUPPORTED;
}

CUresult cuMemAllocManaged(CUdeviceptr *, size_t, unsigned) { return CUDA_ERROR_NOT_SUPPORTED; }
} // extern "C"

extern "C" {
CUresult cuGetErrorName(CUresult error, const char **out) {
  if (!out)
    return CUDA_ERROR_INVALID_VALUE;
  *out = errorText(error).name;
  return *out ? CUDA_SUCCESS : CUDA_ERROR_INVALID_VALUE;
}

CUresult cuGetErrorString(CUresult error, const char **out) {
  if (!out)
    return CUDA_ERROR_INVALID_VALUE;
  *out = errorText(error).description;
  return *out ? CUDA_SUCCESS : CUDA_ERROR_INVALID_VALUE;
}
} // extern "C"

extern "C" {
// Legacy size-only queries have a narrower ABI. Never alias entry points
// that would write a 64-bit device pointer into a 32-bit caller's storage.
CUresult cuDeviceTotalMem(unsigned *bytes, CUdevice dev) {
  if (!bytes)
    return CUDA_ERROR_INVALID_VALUE;
  size_t total;
  auto result = cuDeviceTotalMem_v2(&total, dev);
  if (result == CUDA_SUCCESS)
    *bytes = std::min<size_t>(total, UINT_MAX);
  return result;
}

CUresult cuMemGetInfo(unsigned *available, unsigned *total) {
  size_t freeBytes, totalBytes;
  auto result = cuMemGetInfo_v2(&freeBytes, &totalBytes);
  if (result == CUDA_SUCCESS) {
    if (available)
      *available = std::min<size_t>(freeBytes, UINT_MAX);
    if (total)
      *total = std::min<size_t>(totalBytes, UINT_MAX);
  }
  return result;
}

CUresult cuMemAllocHost(void **out, unsigned bytes) { return cuMemAllocHost_v2(out, bytes); }

// No v1 operations exist for these APIs. Keep commonly linked callers
// loadable and let them detect the missing functionality at the call site.
#define UNSUPPORTED(name, ...) CUresult name(__VA_ARGS__) { return CUDA_ERROR_NOT_SUPPORTED; }
UNSUPPORTED(cuGetExportTable, const void **, const CUuuid *)
UNSUPPORTED(cuDeviceGetDefaultMemPool, CUmemoryPool *, CUdevice)
UNSUPPORTED(cuDeviceGetMemPool, CUmemoryPool *, CUdevice)
UNSUPPORTED(cuMemAllocFromPoolAsync, CUdeviceptr *, size_t, CUmemoryPool, CUstream)
UNSUPPORTED(cuCtxGetLimit, size_t *, CUlimit)
UNSUPPORTED(cuCtxSetLimit, CUlimit, size_t)
UNSUPPORTED(cuCtxGetCacheConfig, CUfunc_cache *)
UNSUPPORTED(cuCtxSetCacheConfig, CUfunc_cache)
UNSUPPORTED(cuCtxGetSharedMemConfig, CUsharedconfig *)
UNSUPPORTED(cuCtxSetSharedMemConfig, CUsharedconfig)
UNSUPPORTED(cuFuncSetAttribute, CUfunction, CUfunction_attribute, int)
UNSUPPORTED(cuFuncSetCacheConfig, CUfunction, CUfunc_cache)
UNSUPPORTED(cuFuncSetSharedMemConfig, CUfunction, CUsharedconfig)
UNSUPPORTED(cuModuleGetFunctionCount, unsigned *, CUmodule)
UNSUPPORTED(cuModuleEnumerateFunctions, CUfunction *, unsigned, CUmodule)
CUresult cuLaunchHostFunc(CUstream stream, CUhostFn, void *) {
  return guarded([&] {
    context(streamOwner(stream)).reject(stream);
    throw CUDA_ERROR_NOT_SUPPORTED;
  });
}

CUresult cuStreamAddCallback(CUstream stream, CUstreamCallback, void *, unsigned) {
  return cuLaunchHostFunc(stream, nullptr, nullptr);
}
UNSUPPORTED(cuLaunchCooperativeKernelMultiDevice, CUDA_LAUNCH_PARAMS *, unsigned, unsigned)
#undef UNSUPPORTED

// All dispatch is serialized, so the per-thread stream variants may use
// the same synchronous implementation. The header verifies each signature.
#define ALIAS(name, target) \
  __typeof__(target) name __attribute__((alias(#target), visibility("default")))
ALIAS(cuCtxCreate, cuCtxCreate_v2);
ALIAS(cuCtxDestroy, cuCtxDestroy_v2);
ALIAS(cuCtxPushCurrent, cuCtxPushCurrent_v2);
ALIAS(cuCtxPopCurrent, cuCtxPopCurrent_v2);
ALIAS(cuDevicePrimaryCtxRelease, cuDevicePrimaryCtxRelease_v2);
ALIAS(cuDevicePrimaryCtxReset, cuDevicePrimaryCtxReset_v2);
ALIAS(cuDevicePrimaryCtxSetFlags, cuDevicePrimaryCtxSetFlags_v2);
ALIAS(cuMemHostRegister, cuMemHostRegister_v2);
ALIAS(cuStreamDestroy, cuStreamDestroy_v2);
ALIAS(cuEventDestroy, cuEventDestroy_v2);
ALIAS(cuEventElapsedTime, cuEventElapsedTime_v2);
#define PTDS(name) ALIAS(name##_ptds, name)
#define PTSZ(name) ALIAS(name##_ptsz, name)
PTDS(cuMemcpy);
PTDS(cuMemcpyPeer);
PTDS(cuMemcpy3DPeer);
PTDS(cuMemcpyHtoD_v2);
PTDS(cuMemcpyDtoH_v2);
PTDS(cuMemcpyDtoD_v2);
PTDS(cuMemcpy2D_v2);
PTDS(cuMemcpy2DUnaligned_v2);
PTDS(cuMemcpy3D_v2);
PTSZ(cuMemcpyAsync);
PTSZ(cuMemcpyPeerAsync);
PTSZ(cuMemcpy3DPeerAsync);
PTSZ(cuMemcpyHtoDAsync_v2);
PTSZ(cuMemcpyDtoHAsync_v2);
PTSZ(cuMemcpyDtoDAsync_v2);
PTSZ(cuMemcpy2DAsync_v2);
PTSZ(cuMemcpy3DAsync_v2);
PTDS(cuMemsetD8_v2);
PTDS(cuMemsetD16_v2);
PTDS(cuMemsetD32_v2);
PTDS(cuMemsetD2D8_v2);
PTDS(cuMemsetD2D16_v2);
PTDS(cuMemsetD2D32_v2);
PTSZ(cuMemsetD8Async);
PTSZ(cuMemsetD16Async);
PTSZ(cuMemsetD32Async);
PTSZ(cuMemsetD2D8Async);
PTSZ(cuMemsetD2D16Async);
PTSZ(cuMemsetD2D32Async);
PTSZ(cuMemAllocAsync);
PTSZ(cuMemFreeAsync);
PTSZ(cuMemAllocFromPoolAsync);
PTSZ(cuStreamGetCtx);
PTSZ(cuStreamGetCtx_v2);
PTSZ(cuStreamGetDevice);
PTSZ(cuStreamGetFlags);
PTSZ(cuStreamGetId);
PTSZ(cuStreamGetPriority);
PTSZ(cuStreamWaitEvent);
PTSZ(cuStreamQuery);
PTSZ(cuStreamSynchronize);
PTSZ(cuStreamIsCapturing);
PTSZ(cuStreamBeginCapture);
PTSZ(cuStreamBeginCapture_v2);
PTSZ(cuStreamEndCapture);
PTSZ(cuStreamGetCaptureInfo);
PTSZ(cuStreamGetCaptureInfo_v2);
PTSZ(cuStreamGetCaptureInfo_v3);
PTSZ(cuGraphLaunch);
PTSZ(cuStreamAddCallback);
PTSZ(cuEventRecord);
PTSZ(cuEventRecordWithFlags);
PTSZ(cuLaunchHostFunc);
PTSZ(cuLaunchKernel);
PTSZ(cuLaunchKernelEx);
PTSZ(cuLaunchCooperativeKernel);
#undef PTSZ
#undef PTDS
#undef ALIAS
} // extern "C"

#include "driver_proc.hpp"

extern "C" {
CUresult cuGetProcAddress_v2(const char *name, void **out, int version, cuuint64_t flags,
                             CUdriverProcAddressQueryResult *status) {
  if (!name || !out || version < 0 || version > CUDA_VERSION ||
      flags & ~cuuint64_t(CU_GET_PROC_ADDRESS_LEGACY_STREAM |
                          CU_GET_PROC_ADDRESS_PER_THREAD_DEFAULT_STREAM))
    return CUDA_ERROR_INVALID_VALUE;
  auto state = lookupProcedure(name, *out, version,
                               flags & CU_GET_PROC_ADDRESS_PER_THREAD_DEFAULT_STREAM);
  if (status)
    *status = state;
  return CUDA_SUCCESS;
}

CUresult cuGetProcAddress(const char *name, void **out, int version, cuuint64_t flags) {
  auto result = cuGetProcAddress_v2(name, out, version, flags, nullptr);
  if (result != CUDA_SUCCESS)
    return result;
  return *out ? CUDA_SUCCESS : CUDA_ERROR_NOT_FOUND;
}
} // extern "C"
