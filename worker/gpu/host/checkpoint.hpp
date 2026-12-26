#pragma once
#include "../wire.hpp"
#include <fcntl.h>
#include <openssl/evp.h>
#include <sys/stat.h>
#include <unistd.h>
#include <memory>
#include <algorithm>
#include <utility>

namespace vx {
struct FD {
  int n = -1;
  explicit FD(int fd = -1) : n(fd) {}
  ~FD() {
    if (n >= 0)
      close(n);
  }
  FD(const FD &) = delete;
  FD &operator=(const FD &) = delete;
  FD(FD &&o) noexcept : n(std::exchange(o.n, -1)) {}
  int release() { return std::exchange(n, -1); }
};
struct Digest {
  std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> md{EVP_MD_CTX_new(), EVP_MD_CTX_free};
  Digest() {
    valid(md && EVP_DigestInit_ex(md.get(), EVP_sha256(), nullptr) == 1, "digest initialization");
  }
  void add(const void *p, size_t n) {
    valid(EVP_DigestUpdate(md.get(), p, n) == 1, "digest update");
  }
  std::array<Byte, 32> finish() {
    std::array<Byte, 32> out{};
    unsigned int n = 0;
    valid(EVP_DigestFinal_ex(md.get(), out.data(), &n) == 1 && n == out.size(), "digest finish");
    return out;
  }
};
inline void exactly(int fd, void *buf, size_t bytes) {
  auto p = static_cast<Byte *>(buf);
  while (bytes) {
    auto n = read(fd, p, bytes);
    if (n < 0 && errno == EINTR)
      continue;
    valid(n > 0, "truncated GPU state");
    bytes -= n;
    p += n;
  }
}
struct Out {
  FD fd;
  Digest digest;
  explicit Out(const char *path)
      : fd(open(path, O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW | O_CLOEXEC, 0600)) {
    valid(fd.n >= 0, "cannot write GPU point");
  }
  void raw(const void *buf, size_t bytes) {
    digest.add(buf, bytes);
    auto p = static_cast<const Byte *>(buf);
    while (bytes) {
      auto n = write(fd.n, p, bytes);
      if (n < 0 && errno == EINTR)
        continue;
      valid(n > 0, "cannot write GPU point");
      p += n;
      bytes -= n;
    }
  }
  void put(u64 n) { raw(&n, sizeof(n)); }
  void blob(View v) {
    put(v.size());
    raw(v.data(), v.size());
  }
  void text(const std::string &s) { blob(View((const Byte *)s.data(), s.size())); }
  void finish() {
    auto d = digest.finish();
    valid(write(fd.n, d.data(), d.size()) == ssize_t(d.size()) && fsync(fd.n) == 0,
          "checkpoint flush failed");
  }
};
struct In {
  FD fd;
  u64 left;
  explicit In(const char *path) : fd(open(path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC)) {
    struct stat st{};
    valid(fd.n >= 0 && fstat(fd.n, &st) == 0 && S_ISREG(st.st_mode) && st.st_size >= 32 &&
              u64(st.st_size) <= Arena + (2ULL << 30),
          "invalid GPU file");
    left = st.st_size - 32;
    // Check integrity before passing any module bytes to the CUDA driver.
    Digest hash;
    Bytes scratch(MiB);
    for (u64 i = 0; i < left;) {
      size_t n = std::min<u64>(scratch.size(), left - i);
      exactly(fd.n, scratch.data(), n);
      hash.add(scratch.data(), n);
      i += n;
    }
    std::array<Byte, 32> expected{};
    exactly(fd.n, expected.data(), expected.size());
    valid(hash.finish() == expected && lseek(fd.n, 0, SEEK_SET) == 0,
          "GPU checkpoint checksum mismatch");
  }
  void raw(void *data, size_t n) {
    valid(n <= left, "short checkpoint");
    exactly(fd.n, data, n);
    left -= n;
  }
  void skip(size_t n) {
    valid(n <= left && lseek(fd.n, n, SEEK_CUR) >= 0, "checkpoint seek");
    left -= n;
  }
  u64 get(u64 limit = UINT64_MAX) {
    u64 n;
    raw(&n, sizeof(n));
    valid(n <= limit, "invalid checkpoint field");
    return n;
  }
  Bytes blob(u64 limit = MaxMessage) {
    Bytes v(get(limit));
    raw(v.data(), v.size());
    return v;
  }
  std::string text() {
    auto v = blob(65535);
    return std::string(v.begin(), v.end());
  }
  void end() const { valid(!left, "unknown GPU checkpoint fields"); }
};
} // namespace vx
