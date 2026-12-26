#pragma once
// A minimal guest and VMM: file-backed RAM, virtio-gpu requests and the
// helper's pipes. Nothing here links against virglrenderer.
#include "../layout.hpp"
#include "../memory.hpp"
#include "../stream.hpp"
#include <csignal>
#include <cstdio>
#include <filesystem>
#include <linux/virtio_gpu.h>
#include <map>
#include <random>
#include <string>
#include <sys/un.h>
#include <sys/wait.h>

namespace vx::virgl::test {
inline void check(bool ok, const std::string &what) {
  if (!ok)
    throw std::runtime_error(what);
}

struct Answer {
  u32 status = 0;
  Bytes data;
};

class Helper {
public:
  Helper(const std::string &binary, const std::string &directory) : directory_(directory) {
    int in[2], out[2];
    check(pipe2(in, O_CLOEXEC) == 0 && pipe2(out, O_CLOEXEC) == 0, "pipe");
    pid_ = fork();
    check(pid_ >= 0, "fork");
    if (!pid_) {
      if (chdir(directory.c_str()) || dup2(in[0], 0) < 0 || dup2(out[1], 1) < 0)
        _exit(126);
      execl(binary.c_str(), binary.c_str(), nullptr);
      _exit(127);
    }
    close(in[0]);
    close(out[1]);
    to_ = in[1];
    from_ = out[0];
  }
  ~Helper() {
    if (pid_ > 0) {
      kill(pid_, SIGKILL);
      waitpid(pid_, nullptr, 0);
    }
    close(to_);
    close(from_);
  }
  Helper(const Helper &) = delete;
  Helper &operator=(const Helper &) = delete;

  Answer call(u32 command, View payload = {}) {
    u32 header[] = {command, u32(payload.size())};
    put(header, sizeof(header));
    put(payload.data(), payload.size());
    return answer();
  }
  void put(const void *data, size_t size) {
    auto p = static_cast<const Byte *>(data);
    while (size) {
      auto n = write(to_, p, size);
      check(n > 0, "the helper went away");
      p += n;
      size -= size_t(n);
    }
  }
  Answer answer() {
    u32 header[2];
    exactly(from_, header, sizeof(header));
    check(header[1] <= MaxMessage, "oversized answer");
    Answer a{header[0], Bytes(header[1])};
    exactly(from_, a.data.data(), a.data.size());
    return a;
  }
  // Closes the request pipe and returns the exit status.
  int finish() {
    close(std::exchange(to_, -1));
    int status = 0;
    check(waitpid(pid_, &status, 0) == pid_, "wait");
    pid_ = -1;
    return WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
  }
  std::string control(char command) {
    FD fd(socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0));
    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    auto path = directory_ + "/virgl.ctrl";
    check(path.size() < sizeof(address.sun_path), "socket path");
    strcpy(address.sun_path, path.c_str());
    check(connect(fd.n, reinterpret_cast<sockaddr *>(&address), sizeof(address)) == 0,
          "connect to virgl.ctrl");
    check(sendAll(fd.n, &command, 1), "control request");
    std::string text;
    char chunk[4096];
    for (ssize_t n; (n = recv(fd.n, chunk, sizeof(chunk), 0)) > 0;)
      text.append(chunk, size_t(n));
    return text;
  }

private:
  std::string directory_;
  pid_t pid_ = -1;
  int to_ = -1, from_ = -1;
};

using Pages = std::vector<u64>;

class Guest {
public:
  static constexpr u64 Page = 4096;
  static constexpr u64 Low = 0x40000000, High = 0x100000000;

  Guest(std::string binary, std::string directory, u64 half = 128 * MiB)
      : binary_(std::move(binary)), directory_(std::move(directory)), half_(half) {
    std::filesystem::create_directories(directory_);
    FD file(open((directory_ + "/ram.raw").c_str(), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0600));
    check(file.n >= 0 && ftruncate(file.n, off_t(2 * half)) == 0, "create ram.raw");
    ram_ = Mapping(2 * half, file.n);
    // Interleave two regions so that every buffer is scattered.
    for (u64 at = 0; at < half; at += Page) {
      free_.push_back(High + at);
      free_.push_back(Low + at);
    }
  }

  void start() {
    helper.reset();
    helper = std::make_unique<Helper>(binary_, directory_);
    auto a = helper->call(0, View(hello().data));
    check(!a.status && a.data.empty(), "Hello: " + std::string(a.data.begin(), a.data.end()));
  }
  // The guest RAM order in the file is the reverse of its physical order.
  Packet hello() const {
    Packet p;
    return p.u(2).put(Low).put(half_).put(half_).put(High).put(half_).put(0);
  }
  Byte *at(u64 address) {
    return ram_.data() + (address >= High ? address - High : address - Low + half_);
  }
  const std::string &directory() const { return directory_; }
  const std::string &binary() const { return binary_; }

  Pages allocate(u64 size) {
    u64 n = (size + Page - 1) / Page;
    check(free_.size() >= n, "test guest is out of memory");
    Pages p(free_.end() - ptrdiff_t(n), free_.end());
    free_.resize(free_.size() - n);
    for (auto page : p)
      memset(at(page), 0, Page);
    return p;
  }
  void release(const Pages &pages) { free_.insert(free_.end(), pages.begin(), pages.end()); }
  void write(const Pages &pages, const void *data, size_t size, size_t offset = 0) {
    auto p = static_cast<const Byte *>(data);
    each(pages, size, offset, [&](Byte *to, size_t n) {
      memcpy(to, p, n);
      p += n;
    });
  }
  Bytes read(const Pages &pages, size_t size, size_t offset = 0) {
    Bytes out(size);
    auto p = out.data();
    each(pages, size, offset, [&](Byte *from, size_t n) {
      memcpy(p, from, n);
      p += n;
    });
    return out;
  }

  // Sends a fenced command the way Linux does and checks the fence.
  Bytes send(u32 type, u32 context, const Packet &body, u32 expected = VIRTIO_GPU_RESP_OK_NODATA) {
    virtio_gpu_ctrl_hdr header{};
    header.type = type;
    header.flags = VIRTIO_GPU_FLAG_FENCE;
    header.fence_id = ++fence_ + (1ULL << 40);
    header.ctx_id = context;
    Packet p;
    p.raw(&header, sizeof(header)).raw(body.data.data(), body.data.size());
    auto a = helper->call(1, p.data);
    check(!a.status, "transport error: " + std::string(a.data.begin(), a.data.end()));
    check(a.data.size() >= sizeof(header), "short response");
    virtio_gpu_ctrl_hdr reply;
    memcpy(&reply, a.data.data(), sizeof(reply));
    char text[128];
    snprintf(text, sizeof(text), "command 0x%x answered 0x%x, expected 0x%x", type, reply.type,
             expected);
    check(reply.type == expected, text);
    check(reply.flags == VIRTIO_GPU_FLAG_FENCE && reply.fence_id == header.fence_id &&
              reply.ctx_id == context,
          "fence was not preserved");
    return Bytes(a.data.begin() + sizeof(header), a.data.end());
  }

  std::unique_ptr<Helper> helper;

private:
  template <class F> void each(const Pages &pages, size_t size, size_t offset, F f) {
    check(offset + size <= pages.size() * Page, "test buffer range");
    while (size) {
      size_t n = std::min(size, size_t(Page - offset % Page));
      f(at(pages[offset / Page]) + offset % Page, n);
      offset += n;
      size -= n;
    }
  }
  std::string binary_, directory_;
  u64 half_;
  Mapping ram_;
  Pages free_;
  u64 fence_ = 0;
};

inline Packet words(std::initializer_list<u32> values) {
  Packet p;
  for (auto v : values)
    p.u(v);
  return p;
}
inline Packet backing(u32 resource, const Pages &pages, u64 size) {
  auto p = words({resource, u32(pages.size())});
  for (auto page : pages) {
    u32 n = u32(std::min<u64>(size, Guest::Page));
    p.put(page).u(n).u(0);
    size -= n;
  }
  return p;
}

constexpr u32 Sampler = 1U << 3, Vertex = 1U << 4, Custom = 1U << 17, Staging = 1U << 19;
constexpr u32 BGRA8 = 1, R8 = 64, RGBA8 = 67;
constexpr u32 BadParameter = VIRTIO_GPU_RESP_ERR_INVALID_PARAMETER;
constexpr u32 BadResource = VIRTIO_GPU_RESP_ERR_INVALID_RESOURCE_ID;
constexpr u32 BadContext = VIRTIO_GPU_RESP_ERR_INVALID_CONTEXT_ID;
constexpr u32 Unspecified = VIRTIO_GPU_RESP_ERR_UNSPEC;
constexpr u32 Full = VIRTIO_GPU_RESP_ERR_OUT_OF_MEMORY;
constexpr u32 OK = VIRTIO_GPU_RESP_OK_NODATA;

inline Bytes noise(size_t size) {
  static std::mt19937 generator(1);
  Bytes data(size);
  for (auto &b : data)
    b = Byte(generator());
  return data;
}

struct Shape {
  u32 target, format, bind, width, height = 1, depth = 1, layers = 1, levels = 1, samples = 0;
};
// The body of RESOURCE_CREATE_3D.
inline Packet create(u32 id, const Shape &s) {
  return words({id, s.target, s.format, s.bind, s.width, s.height, s.depth, s.layers, s.levels - 1,
                s.samples, 0, 0});
}
inline Packet transfer(u32 id, const Box &b, u64 offset = 0, u32 level = 0, u32 stride = 0, u32 layer = 0) {
  return words({b.x, b.y, b.z, b.w, b.h, b.d}).put(offset).u(id).u(level).u(stride).u(layer);
}
inline Packet context(u32 length = 4) {
  Packet p = words({length, 0});
  Bytes name(64, 'a');
  return p.raw(name.data(), name.size());
}
inline Packet stream(const Packet &commands) {
  return words({u32(commands.data.size()), 0}).raw(commands.data.data(), commands.data.size());
}
inline Packet op(Op3D code, std::initializer_list<u32> args) {
  auto p = words({u32(code) | u32(args.size()) << 16});
  for (u32 a : args)
    p.u(a);
  return p;
}
} // namespace vx::virgl::test
