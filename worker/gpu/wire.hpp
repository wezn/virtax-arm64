#pragma once
// The host and guest are little-endian Linux. No host ABI structs, paths or
// control-plane operations on this channel. A process serializes its requests.
#include <array>
#include <bit>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <type_traits>
#include <vector>

namespace vx {
using u32 = uint32_t;
using u64 = uint64_t;
using Byte = unsigned char;
using Bytes = std::vector<Byte>;
using View = std::span<const Byte>;
constexpr u32 Magic = 0x31554756; // VGU1
constexpr u32 Port = 994;
constexpr u32 MiB = 1U << 20;
constexpr u32 Transfer = 8 * MiB;
constexpr u32 MaxMessage = 32 * MiB;
constexpr u32 MaxParams = 32768;
constexpr u32 MaxObjects = 4096;
constexpr u32 MaxSessions = 32;
constexpr u64 Base = 0x300000000000ULL;
constexpr u64 Arena = 32ULL << 30;
static_assert(std::endian::native == std::endian::little);

enum class Op : u32 {
  Open = 1,
  Close,
  Info,
  Attribute,
  Memory,
  New,
  Free,
  Fill,
  Upload,
  Download,
  Copy,
  Load,
  Unload,
  Function,
  Global,
  Launch,
  Cooperative,
  Sync,
  StreamNew,
  StreamDrop,
  StreamSync,
  EventNew,
  EventDrop,
  Record,
  Wait,
  Elapsed,
  BlasScale,
  BlasAxpy,
  BlasGemm,
  BlasDot,
  BlasGemmBatched,
  FuncAttribute,
  Occupancy,
  EventSync,
  DriverVersion,
  Gl,
  BlasGemmEx,
  BlasGemmStridedBatchedEx,
  PriorityRange,
  StreamPriority,
  BlasLtMatmul
};
constexpr Op LastOp = Op::BlasLtMatmul;
static_assert(static_cast<u32>(LastOp) == 41);
struct Header {
  u32 magic;
  Op op;
  u64 session, sequence;
  u32 size, reserved;
};
struct Reply {
  u32 magic, status;
  u64 sequence;
  u32 size, reserved;
};
static_assert(sizeof(Header) == 32 && sizeof(Reply) == 24);

inline void valid(bool ok, const char *what = "invalid GPU request") {
  if (!ok)
    throw std::invalid_argument(what);
}
inline bool sendAll(int fd, const void *data, size_t left) {
  auto p = static_cast<const Byte *>(data);
  while (left) {
    ssize_t n = send(fd, p, left, MSG_NOSIGNAL);
    if (n < 0 && errno == EINTR)
      continue;
    if (n <= 0)
      return false;
    p += n;
    left -= n;
  }
  return true;
}
inline bool receiveAll(int fd, void *data, size_t left) {
  auto p = static_cast<Byte *>(data);
  while (left) {
    ssize_t n = recv(fd, p, left, 0);
    if (n < 0 && errno == EINTR)
      continue;
    if (n <= 0)
      return false;
    p += n;
    left -= n;
  }
  return true;
}

struct Packet {
  Bytes data;
  Packet &raw(const void *p, size_t n) {
    valid(n <= MaxMessage - data.size() && (p || !n));
    size_t old = data.size();
    data.resize(old + n);
    if (n)
      memcpy(data.data() + old, p, n);
    return *this;
  }
  Packet &put(u64 v) { return raw(&v, sizeof(v)); }
  Packet &u(u32 v) { return raw(&v, sizeof(v)); }
  Packet &f(float v) { return u(std::bit_cast<u32>(v)); }
  Packet &text(std::string_view v) {
    valid(v.size() <= 65535);
    return u(static_cast<u32>(v.size())).raw(v.data(), v.size());
  }
};

struct Reader {
  View data;
  explicit Reader(View input) : data(input) {}
  View take(size_t n) {
    valid(n <= data.size());
    auto v = data.first(n);
    data = data.subspan(n);
    return v;
  }
  template <class T> T value() {
    static_assert(std::is_trivially_copyable_v<T>);
    auto bytes = take(sizeof(T));
    T v;
    memcpy(&v, bytes.data(), sizeof(T));
    return v;
  }
  u64 get() { return value<u64>(); }
  u32 u() { return value<u32>(); }
  float f() { return value<float>(); }
  std::string text() {
    auto bytes = take(u());
    valid(bytes.size() <= 65535);
    return std::string((const char *)bytes.data(), bytes.size());
  }
  void end() const { valid(data.empty()); }
};
} // namespace vx
