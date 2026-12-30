#include "compute.hpp"
#include "server_io.hpp"
#include "../graphics/host.hpp"
#include <cuda.h>
#include <charconv>
#include <climits>
#include <sstream>

namespace vx::server {
namespace {
constexpr u64 PointVersion = 0x3154505550475856; // VXGPUPT1
constexpr u64 DefaultLimit = 8ULL << 30;

u64 number(const char *arg, u64 max) {
  u64 n;
  auto end = arg + strlen(arg);
  auto result = std::from_chars(arg, end, n);
  valid(result.ec == std::errc{} && result.ptr == end && n <= max, "invalid numeric argument");
  return n;
}

struct Options {
  int pool = -1;
  const char *restore = nullptr;
  u64 limit = DefaultLimit;
  bool deferContext = false;

  Options(int argc, char **argv) {
    bool hasLimit = false;
    for (int i = 1; i < argc; ++i) {
      std::string_view option(argv[i]);
      if (option == "--defer-context") {
        valid(!deferContext, "duplicate GPU context option");
        deferContext = true;
        continue;
      }
      valid(++i < argc, "missing GPU option argument");
      if (option == "--pool" && pool == -1) {
        pool = number(argv[i], INT_MAX);
        int type;
        socklen_t len = sizeof(type);
        sockaddr_un peer{};
        socklen_t size = sizeof(peer);
        valid(!getsockopt(pool, SOL_SOCKET, SO_TYPE, &type, &len) && type == SOCK_SEQPACKET &&
                  !getpeername(pool, reinterpret_cast<sockaddr *>(&peer), &size) &&
                  peer.sun_family == AF_UNIX && !fcntl(pool, F_SETFD, FD_CLOEXEC),
              "invalid GPU pool channel");
      } else if (option == "--restore" && !restore) {
        restore = argv[i];
      } else if (option == "--limit-mib" && !hasLimit) {
        limit = number(argv[i], Arena / MiB) * MiB;
        valid(limit > 0, "empty GPU quota");
        hasLimit = true;
      } else {
        throw std::invalid_argument(
            "usage: virtax-gpud [--pool FD] [--restore PATH] [--limit-mib N] [--defer-context]");
      }
    }
  }
};

std::string quotedJson(std::string_view text) {
  std::string s = "\"";
  for (unsigned char c : text.substr(0, 1024)) {
    if (c == '"' || c == '\\')
      s += '\\';
    s += c >= ' ' && c < 127 ? char(c) : '?';
  }
  return s + '"';
}

std::string cudaError(CUresult code) {
  const char *name = nullptr;
  return cuGetErrorName(code, &name) == CUDA_SUCCESS ? name : "CUDA error " + std::to_string(code);
}

void check(CUresult code) {
  if (code != CUDA_SUCCESS)
    throw code;
}

bool fatal(CUresult code) {
  switch (code) {
  case CUDA_ERROR_DEINITIALIZED:
  case CUDA_ERROR_ECC_UNCORRECTABLE:
  case CUDA_ERROR_ILLEGAL_ADDRESS:
  case CUDA_ERROR_LAUNCH_TIMEOUT:
  case CUDA_ERROR_CONTEXT_IS_DESTROYED:
  case CUDA_ERROR_ASSERT:
  case CUDA_ERROR_HARDWARE_STACK_ERROR:
  case CUDA_ERROR_ILLEGAL_INSTRUCTION:
  case CUDA_ERROR_MISALIGNED_ADDRESS:
  case CUDA_ERROR_INVALID_ADDRESS_SPACE:
  case CUDA_ERROR_INVALID_PC:
  case CUDA_ERROR_LAUNCH_FAILED:
    return true;
  default:
    return false;
  }
}

struct Device {
  CUdevice device;
  CUcontext context = nullptr;
  char name[256]{};
  CUresult failure = CUDA_SUCCESS;

  Device() {
    check(cuInit(0));
    check(cuDeviceGet(&device, 0));
    check(cuDeviceGetName(name, sizeof(name), device));
  }
  ~Device() {
    if (context) {
      cuCtxSetCurrent(nullptr);
      cuDevicePrimaryCtxRelease(device);
    }
  }

  // VirGL has its own rendering process. A display-only machine can report
  // stats and checkpoint an empty session table without a CUDA context.
  template <class Fn> void inspect(Fn fn) {
    if (context)
      run(fn);
    else
      fn();
  }

  // Even a failed operation may have queued work. A poisoned primary
  // context invalidates all sessions, so never capture or reuse it.
  template <class Fn> void run(Fn fn) {
    check(failure);
    if (!context) {
      CUcontext acquired;
      check(cuDevicePrimaryCtxRetain(&acquired, device));
      context = acquired;
    }
    check(failure = cuCtxSetCurrent(context));
    try {
      fn();
    } catch (CUresult e) {
      failure = cuCtxSynchronize();
      if (fatal(e))
        failure = e;
      throw;
    } catch (...) {
      failure = cuCtxSynchronize();
      throw;
    }
    check(failure = cuCtxSynchronize());
  }
};

using Hash = std::array<Byte, 32>;
Hash fingerprint(View input) {
  Digest digest;
  digest.add(input.data(), input.size());
  return digest.finish();
}

struct Last {
  u64 sequence = 0;
  Op op{};
  Hash hash{};
  Response response;

  void save(Out &out) const {
    out.put(sequence);
    out.put(u32(op));
    out.raw(hash.data(), hash.size());
    out.put(response.status);
    out.blob(response.body ? View(response.body->data) : View{});
  }
  void restore(In &in) {
    sequence = in.get();
    op = Op(in.get(UINT32_MAX));
    in.raw(hash.data(), hash.size());
    response.status = in.get(CUDA_ERROR_UNKNOWN);
    auto packet = std::make_shared<Packet>();
    packet->data = in.blob(response.status ? 0 : MaxMessage);
    valid(sequence && !fatal(CUresult(response.status)), "invalid GPU replay record");
    if (sequence == 1)
      valid(op == Op::Open && hash == fingerprint({}) && !response.status && packet->data.empty(),
            "invalid GPU open record");
    else if (!response.status)
      valid(op > Op::Close && op <= LastOp, "invalid GPU replay operation");
    response.body = std::move(packet);
  }
};

struct Session {
  u64 id;
  Last last;
  Compute compute;
  graphics::Context gl;

  Session(u64 id, u32 slot, int pool, u64 limit) : id(id), compute(slot, pool, limit) {}
};

struct Backend {
  Device gpu;
  int directory, pool;
  u64 limit, launches = 0;
  std::array<std::unique_ptr<Session>, MaxSessions> sessions{};

  Backend(int dir, const Options &args)
      : directory(dir), pool(args.pool), limit(args.limit) {
    if (!args.deferContext)
      gpu.run([] {});
    if (args.restore)
      restore(args.restore);
  }
  ~Backend() {
    if (gpu.context)
      cuCtxSetCurrent(gpu.context);
    sessions = {};
  }

  u32 find(u64 id) const {
    for (u32 i = 0; i < MaxSessions; ++i)
      if ((sessions[i] ? sessions[i]->id : 0) == id)
        return i;
    return MaxSessions;
  }

  MemoryStats totals() const {
    MemoryStats total;
    for (const auto &s : sessions) {
      if (!s)
        continue;
      auto m = s->compute.stats();
      total.allocated += m.allocated;
      total.mapped += m.mapped;
      total.shared += m.shared;
      total.cow += m.cow;
      total.imported += m.imported;
    }
    return total;
  }

  bool fits() const {
    auto m = totals();
    return m.allocated <= limit && m.mapped <= limit;
  }

  u64 count() const {
    return std::count_if(sessions.begin(), sessions.end(), [](const auto &s) { return bool(s); });
  }

  std::string stats() const {
    auto m = totals();
    std::ostringstream json;
    json << R"({"ok":true,"name":)" << quotedJson(gpu.name)
         << R"(,"cuda_context":)" << (gpu.context ? "true" : "false")
         << R"(,"allocated_bytes":)" << m.allocated << R"(,"mapped_bytes":)" << m.mapped
         << R"(,"limit_bytes":)" << limit << R"(,"shared_bytes":)" << m.shared
         << R"(,"cow_bytes":)" << m.cow << R"(,"imported_bytes":)" << m.imported
         << R"(,"launches":)" << launches << R"(,"sessions":)" << count() << "}";
    return json.str();
  }

  void restore(const char *path) {
    In in(path);
    valid(in.get() == PointVersion, "unsupported GPU checkpoint");
    limit = in.get(limit);
    valid(limit && limit % MiB == 0, "invalid saved GPU quota");
    launches = in.get();
    // Any saved session, including one with no mapped pages, must be fully
    // restored and synchronized before the keeper receives READY.
    if (u64 n = in.get(MaxSessions)) {
      gpu.run([&] {
        for (; n; --n) {
          u32 slot = in.get(MaxSessions - 1);
          u64 id = in.get();
          valid(id && !sessions[slot] && find(id) == MaxSessions, "invalid GPU session");
          auto &s = sessions[slot];
          s = std::make_unique<Session>(id, slot, pool, limit);
          s->last.restore(in);
          s->compute.restore(in);
          valid(fits(), "GPU point exceeds VM quota");
          s->gl.restore(in);
        }
      });
    }
    in.end();
  }

  void capture() {
    char path[] = "gpu.save.XXXXXX";
    FD temp(mkstemp(path));
    valid(temp.n >= 0, "cannot create GPU point");
    try {
      Out out(path);
      gpu.inspect([&] {
        valid(fits(), "GPU quota exceeded");
        out.put(PointVersion);
        out.put(limit);
        out.put(launches);
        out.put(count());
        for (u32 slot = 0; slot < MaxSessions; ++slot) {
          if (auto &s = sessions[slot]) {
            out.put(slot);
            out.put(s->id);
            s->last.save(out);
            s->compute.save(out);
            s->gl.save(out);
          }
        }
      });
      out.finish();
      struct stat st{};
      valid(!fstat(out.fd.n, &st) && u64(st.st_size) <= Arena + (2ULL << 30),
            "GPU point exceeds restore limit");
      valid(!rename(path, "gpu.save") && !fsync(directory), "cannot publish GPU point");
    } catch (...) {
      unlink(path);
      throw;
    }
  }

  std::string control(char command) {
    std::string error;
    try {
      if (command == 'S') {
        capture();
        return R"({"ok":true})";
      }
      valid(command == 'I', "unknown GPU control command");
      std::string json;
      gpu.inspect([&] { json = stats(); });
      return json;
    } catch (CUresult e) {
      error = cudaError(e);
    } catch (const std::exception &e) {
      error = e.what();
    }
    return R"({"ok":false,"error":)" + quotedJson(error) + "}";
  }

  void dispatch(Session &s, Op op, Reader &in, Packet &out) {
    valid(op > Op::Close && op <= LastOp);
    if (op == Op::Gl) {
      s.gl.dispatch(in, out);
    } else {
      if (op == Op::New) {
        Reader size = in;
        u64 bytes = size.get();
        size.end();
        auto used = totals().allocated;
        if (used > limit || bytes > limit - used)
          throw CUDA_ERROR_OUT_OF_MEMORY;
      }
      s.compute.dispatch(op, in, out);
      if (op == Op::Memory) {
        // The driver reports physical availability and Compute accounts for
        // this session. The remaining VM quota also includes every sibling.
        Reader info(out.data);
        const auto available = info.get();
        const auto total = info.get();
        info.end();
        const auto used = totals().mapped;
        out.data.clear();
        out.put(std::min(available, limit - std::min(used, limit))).put(total);
      }
      // New can round up to a page and Load can allocate module globals.
      // Only Compute knows the resulting footprint. Both operations return
      // exactly the handle needed to undo them before exposing the reply.
      if ((op == Op::New || op == Op::Load) && !fits()) {
        Reader handle(out.data);
        Packet ignored;
        s.compute.dispatch(op == Op::New ? Op::Free : Op::Unload, handle, ignored);
        throw CUDA_ERROR_OUT_OF_MEMORY;
      }
    }
    in.end();
  }

  Response request(const Header &h, View input) {
    const Response invalid{CUDA_ERROR_INVALID_VALUE, {}};
    if (h.session && h.op == Op::Close && !h.sequence && input.empty()) {
      // Owner death can race any outstanding sequence, including a lost Close.
      const auto slot = find(h.session);
      if (slot != MaxSessions)
        gpu.run([&] { sessions[slot].reset(); });
      return {};
    }
    if (!h.session || !h.sequence)
      return invalid;
    u32 slot = find(h.session);
    const bool opening = slot == MaxSessions;
    if (opening) {
      if (h.sequence != 1 || h.op != Op::Open || !input.empty())
        return invalid;
      slot = find(0);
      if (slot == MaxSessions)
        return {CUDA_ERROR_OUT_OF_MEMORY, {}};
    }
    auto &s = sessions[slot];
    Hash hash = fingerprint(input);
    if (!opening) {
      const Last &last = s->last;
      if (h.sequence == last.sequence)
        return h.op == last.op && hash == last.hash ? last.response : invalid;
      if (h.sequence != last.sequence + 1)
        return invalid;
    }

    // Reserve the reply before any side effects. Installing the replay
    // record is allocation-free and precedes even the first socket write.
    Response result;
    try {
      auto out = std::make_shared<Packet>();
      gpu.run([&] {
        Reader in(input);
        if (opening)
          s = std::make_unique<Session>(h.session, slot, pool, limit);
        else if (h.op == Op::Close) {
          in.end();
          s.reset();
        } else {
          dispatch(*s, h.op, in, *out);
        }
      });
      if (h.op == Op::Launch || h.op == Op::Cooperative)
        ++launches;
      result.body = std::move(out);
    } catch (CUresult e) {
      result.status = e;
    } catch (const std::invalid_argument &) {
      result.status = CUDA_ERROR_INVALID_VALUE;
    } catch (const std::bad_alloc &) {
      result.status = CUDA_ERROR_OUT_OF_MEMORY;
    } catch (const std::exception &e) {
      fprintf(stderr, "GPU dispatch: %s\n", e.what());
      result.status = CUDA_ERROR_UNKNOWN;
    }
    if (s)
      s->last = {h.sequence, h.op, hash, result};
    return result;
  }
};

int run(int argc, char **argv) {
  Options args(argc, argv);
  FD pool(args.pool);
  FD directory(open(".", O_RDONLY | O_DIRECTORY | O_CLOEXEC));
  valid(directory.n >= 0 && !flock(directory.n, LOCK_EX | LOCK_NB), "GPU directory busy");
  umask(0077);
  auto stop = stopSignals();
  Backend backend(directory.n, args);
  serve(backend, stop.n);
  return 0;
}
} // namespace
} // namespace vx::server

int main(int argc, char **argv) {
  try {
    return vx::server::run(argc, argv);
  } catch (CUresult e) {
    fprintf(stderr, "virtax-gpud: %s\n", vx::server::cudaError(e).c_str());
  } catch (const std::exception &e) {
    fprintf(stderr, "virtax-gpud: %s\n", e.what());
  }
  return 1;
}
