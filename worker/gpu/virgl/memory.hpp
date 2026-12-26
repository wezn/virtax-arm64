#pragma once
// The guest's file-backed RAM and the scatter lists resources keep into it.
#include "../host/checkpoint.hpp"
#include <sys/mman.h>
#include <sys/uio.h>

namespace vx::virgl {
class Mapping {
public:
  Mapping() = default;
  // A file mapping is shared with the VMM. Without a file it is private scratch
  // memory that costs nothing until touched.
  explicit Mapping(u64 size, int fd = -1, u64 offset = 0) : size_(size) {
    int flags = fd < 0 ? MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE : MAP_SHARED;
    void *p = mmap(nullptr, size, PROT_READ | PROT_WRITE, flags, fd, off_t(offset));
    if (p == MAP_FAILED)
      throw std::bad_alloc();
    data_ = static_cast<Byte *>(p);
  }
  ~Mapping() {
    if (data_)
      munmap(data_, size_);
  }
  Mapping(Mapping &&o) noexcept
      : data_(std::exchange(o.data_, nullptr)), size_(std::exchange(o.size_, 0)) {}
  Mapping &operator=(Mapping &&o) noexcept {
    std::swap(data_, o.data_);
    std::swap(size_, o.size_);
    return *this;
  }
  Byte *data() const { return data_; }
  // Gives scratch memory back to the host. It reads as zeros afterwards.
  void discard() const { madvise(data_, size_, MADV_DONTNEED); }

private:
  Byte *data_ = nullptr;
  u64 size_ = 0;
};

// Guest-physical ranges in ./ram.raw, as given by the VMM's Hello.
class Memory {
public:
  struct Region {
    u64 guest, size, offset;
    bool operator==(const Region &) const = default;
  };

  explicit Memory(Reader in) {
    FD file(open("ram.raw", O_RDWR | O_CLOEXEC | O_NOFOLLOW));
    struct stat st{};
    valid(file.n >= 0 && fstat(file.n, &st) == 0 && S_ISREG(st.st_mode), "cannot open ram.raw");
    u32 count = in.u();
    valid(count > 0 && count <= 64, "guest memory region count");
    const u64 page = u64(sysconf(_SC_PAGESIZE)), length = u64(st.st_size);
    for (u32 i = 0; i < count; ++i) {
      Region r{in.get(), in.get(), in.get()};
      valid(r.size && !((r.guest | r.size | r.offset) % page), "guest memory region alignment");
      valid(r.guest <= UINT64_MAX - r.size && r.offset <= length && r.size <= length - r.offset,
            "guest memory region bounds");
      for (const auto &o : regions_)
        valid(apart(r.guest, r.size, o.guest, o.size) && apart(r.offset, r.size, o.offset, o.size),
              "overlapping guest memory regions");
      regions_.push_back(r);
    }
    in.end();
    for (const auto &r : regions_)
      maps_.emplace_back(r.size, file.n, r.offset);
  }

  // Null unless the entire range lies within one region.
  Byte *find(u64 address, u64 length) const {
    for (size_t i = 0; i < regions_.size(); ++i) {
      const auto &r = regions_[i];
      if (address >= r.guest && address - r.guest <= r.size && length <= r.size - (address - r.guest))
        return maps_[i].data() + (address - r.guest);
    }
    return nullptr;
  }
  const std::vector<Region> &regions() const { return regions_; }

private:
  static bool apart(u64 a, u64 an, u64 b, u64 bn) { return a + an <= b || b + bn <= a; }
  std::vector<Region> regions_;
  std::vector<Mapping> maps_;
};

// virglrenderer keeps the iovec pointer, so a Backing outlives its attachment
// and never changes while attached.
class Backing {
public:
  Backing() = default;
  Backing(Backing &&) = default;
  Backing &operator=(Backing &&) = default;

  void add(Byte *data, u64 length) {
    if (!iov_.empty() && static_cast<Byte *>(iov_.back().iov_base) + iov_.back().iov_len == data) {
      iov_.back().iov_len += length;
    } else {
      starts_.push_back(size_);
      iov_.push_back({data, length});
    }
    size_ += length;
  }
  // Private memory with the same segment lengths, so that virglrenderer takes
  // the same upload paths as it does with guest pages.
  Backing scratch() const {
    Backing copy;
    copy.memory_ = Mapping(size_);
    copy.starts_ = starts_;
    copy.size_ = size_;
    for (size_t i = 0; i < iov_.size(); ++i)
      copy.iov_.push_back({copy.memory_.data() + starts_[i], iov_[i].iov_len});
    return copy;
  }

  void discard() const { memory_.discard(); } // Scratch only.

  iovec *data() { return iov_.data(); }
  int count() const { return int(iov_.size()); }
  u64 size() const { return size_; }
  void read(u64 offset, Byte *to, u64 length) const {
    each(offset, length, [&](Byte *at, u64 n) {
      memcpy(to, at, n);
      to += n;
    });
  }
  void write(u64 offset, const Byte *from, u64 length) const {
    each(offset, length, [&](Byte *at, u64 n) {
      memcpy(at, from, n);
      from += n;
    });
  }

private:
  template <class F> void each(u64 offset, u64 length, F f) const {
    valid(offset <= size_ && length <= size_ - offset, "backing range");
    if (!length)
      return;
    size_t i = size_t(std::upper_bound(starts_.begin(), starts_.end(), offset) - starts_.begin()) - 1;
    for (offset -= starts_[i]; length; offset = 0, ++i) {
      u64 n = std::min<u64>(iov_[i].iov_len - offset, length);
      f(static_cast<Byte *>(iov_[i].iov_base) + offset, n);
      length -= n;
    }
  }
  std::vector<iovec> iov_;
  std::vector<u64> starts_;
  u64 size_ = 0;
  Mapping memory_;
};
} // namespace vx::virgl
