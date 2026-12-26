#include "memory.hpp"
#include "checkpoint.hpp"
#include <cuda.h>
#include <map>
#include <poll.h>
#include <set>
#include <sys/random.h>

namespace vx {
namespace {
constexpr u64 PageSize = 2 * MiB;
constexpr u32 PageCount = Arena / PageSize;
constexpr u64 Align = 512; // Also the texture alignment of current devices.
constexpr u64 SmallMax = PageSize / 2;
constexpr u64 MaxAllocations = 1 << 20;
constexpr u32 Window = 32; // Pages copied at a time, the most memory a copy needs on top.
constexpr u64 WindowSpacing = 512 * MiB; // The driver moves closer reservations.
constexpr u64 Trim = 4096;
constexpr u64 Tag = 0x31304d454d5856; // VXMEM01
constexpr int PoolTimeoutMs = 10000;
using Key = std::array<Byte, 16>;
using Handle = CUmemGenericAllocationHandle;

void cu(CUresult r) {
  if (r != CUDA_SUCCESS)
    throw r;
}
constexpr u64 roundUp(u64 n, u64 unit) { return (n + unit - 1) / unit * unit; }
bool isSmall(u64 bytes) { return bytes <= SmallMax; }
// Address space taken by an allocation.
u64 footprint(u64 bytes) { return roundUp(bytes, isSmall(bytes) ? Align : PageSize); }

struct Reservation {
  u64 at = 0, bytes;
  // The driver takes the address as a hint only. Elsewhere, pointers in saved buffers would be
  // wrong, or a window would take the address of another session.
  Reservation(u64 hint, u64 n, bool exact) : bytes(n) {
    CUdeviceptr p;
    cu(cuMemAddressReserve(&p, bytes, 0, hint, 0));
    if (exact ? p != hint : p < Base + MaxSessions * Arena && p + bytes > Base) {
      cuMemAddressFree(p, bytes);
      throw CUDA_ERROR_MAP_FAILED;
    }
    at = p;
  }
  ~Reservation() { cuMemAddressFree(at, bytes); }
  Reservation(const Reservation &) = delete;
  Reservation &operator=(const Reservation &) = delete;
};

// Client of keeper.py's PagePool. Never throws. The pool only saves memory, so after any failure
// this stops using it. Pages that are already shared must still be copied before a write, since
// other processes may keep mapping them.
class Pool {
  int fd;

  void lose() {
    // A late reply would be taken for the answer to another request, also by other sessions.
    shutdown(fd, SHUT_RDWR);
    fd = -1;
  }

public:
  explicit Pool(int channel) : fd(channel) {}
  bool usable() const { return fd >= 0; }

  // Replies 1 for done, 0 for absent or 2 with a descriptor. Returns 0 if the pool is lost.
  char ask(char command, const Key &key, int sent = -1, FD *received = nullptr) {
    if (!usable())
      return '0';
    char message[17];
    message[0] = command;
    memcpy(message + 1, key.data(), key.size());
    alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int))] = {};
    iovec data{message, sizeof(message)};
    msghdr m{};
    m.msg_iov = &data;
    m.msg_iovlen = 1;
    if (sent >= 0) {
      m.msg_control = control;
      m.msg_controllen = sizeof(control);
      auto c = CMSG_FIRSTHDR(&m);
      c->cmsg_level = SOL_SOCKET;
      c->cmsg_type = SCM_RIGHTS;
      c->cmsg_len = CMSG_LEN(sizeof(int));
      memcpy(CMSG_DATA(c), &sent, sizeof(int));
    }
    ssize_t n;
    while ((n = sendmsg(fd, &m, MSG_NOSIGNAL)) < 0 && errno == EINTR) {
    }
    if (n != sizeof(message)) {
      lose();
      return '0';
    }
    pollfd ready{fd, POLLIN, 0};
    while ((n = poll(&ready, 1, PoolTimeoutMs)) < 0 && errno == EINTR) {
    }
    char reply = 0;
    if (n == 1) {
      data = {&reply, 1};
      m = {};
      m.msg_iov = &data;
      m.msg_iovlen = 1;
      m.msg_control = control;
      m.msg_controllen = sizeof(control);
      while ((n = recvmsg(fd, &m, MSG_CMSG_CLOEXEC | MSG_DONTWAIT)) < 0 && errno == EINTR) {
      }
    }
    if (n != 1 || reply < '0' || reply > '2') {
      lose();
      return '0';
    }
    // This has no descriptor if the process has run out of them. The caller gives the page back.
    for (auto c = CMSG_FIRSTHDR(&m); c; c = CMSG_NXTHDR(&m, c))
      if (c->cmsg_level == SOL_SOCKET && c->cmsg_type == SCM_RIGHTS) {
        int got;
        memcpy(&got, CMSG_DATA(c), sizeof(int));
        FD owner(got);
        if (received)
          std::swap(received->n, owner.n);
      }
    return reply;
  }
  void drop(const Key &key) { ask('-', key); }
};

enum class Access { Unmapped, None, Read, Write };
struct Page {
  Handle handle = 0;
  Access access = Access::Unmapped;
  bool shared = false; // Held in the pool under key. Never written again.
  bool imported = false;
  bool dead = false; // Could not be unmapped when it was freed.
  Key key{};
  bool live() const { return handle && !dead; }
  Access wanted() const { return shared ? Access::Read : Access::Write; }
};

Handle createPage() {
  CUmemAllocationProp prop{};
  prop.type = CU_MEM_ALLOCATION_TYPE_PINNED;
  prop.location = {CU_MEM_LOCATION_TYPE_DEVICE, 0};
  prop.requestedHandleTypes = CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR;
  Handle h;
  cu(cuMemCreate(&h, PageSize, &prop, 0));
  return h;
}
Handle importPage(const FD &fd) {
  Handle h;
  if (fd.n < 0 || cuMemImportFromShareableHandle(&h, reinterpret_cast<void *>(intptr_t(fd.n)),
                                                 CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR))
    return 0;
  return h;
}
void setAccess(u64 at, u64 bytes, Access access) {
  CUmemAccessDesc desc{};
  desc.location = {CU_MEM_LOCATION_TYPE_DEVICE, 0};
  desc.flags =
      access == Access::Read ? CU_MEM_ACCESS_FLAGS_PROT_READ : CU_MEM_ACCESS_FLAGS_PROT_READWRITE;
  cu(cuMemSetAccess(at, bytes, &desc, 1));
}
std::vector<Key> randomKeys(size_t count) {
  std::vector<Key> keys(count);
  auto p = reinterpret_cast<Byte *>(keys.data());
  for (size_t left = count * sizeof(Key); left;) {
    auto n = getrandom(p, left, 0);
    if (n < 0 && errno == EINTR)
      continue;
    if (n <= 0)
      throw std::runtime_error("no random page keys");
    p += n;
    left -= n;
  }
  return keys;
}
} // namespace

struct Memory::Impl {
  const u64 slot, limit;
  Reservation arena, scratch;
  Pool pool;
  std::vector<Page> pages{PageCount};
  std::map<u64, u64> allocations; // Address to the bytes requested.
  // Free ranges inside pages of small allocations, never spanning two pages.
  std::map<u64, u64> gaps;
  std::set<std::pair<u64, u64>> gapsBySize;
  u64 allocated = 0, copied = 0;
  u32 backed = 0, shared = 0, imported = 0;
  bool unsettled = false; // A failure left pages without their mapping or access.

  Impl(u32 s, int poolFd, u64 bytes)
      : slot(s), limit(std::min(bytes, Arena)), arena(Base + s * Arena, Arena, true),
        scratch(Base + MaxSessions * Arena + s * WindowSpacing, Window * PageSize, false),
        pool(poolFd) {}
  ~Impl() { clear(); }

  u64 address(u32 page) const { return arena.at + page * PageSize; }
  u32 pageOf(u64 ptr) const { return (ptr - arena.at) / PageSize; }

  bool contains(u64 ptr, u64 bytes) const {
    auto it = allocations.upper_bound(ptr);
    if (it == allocations.begin())
      return false;
    --it;
    u64 offset = ptr - it->first;
    return offset <= it->second && bytes <= it->second - offset;
  }

  // Pages

  void install(u32 i, Handle h) {
    pages[i] = Page{};
    pages[i].handle = h;
    ++backed;
  }
  void share(Page &p, const Key &key, bool fromPool) {
    p.key = key;
    p.shared = true;
    p.imported = fromPool;
    ++shared;
    imported += fromPool;
  }
  // Only after unmapping. The pool may be the last holder.
  void unshare(Page &p) {
    if (!p.shared)
      return;
    --shared;
    imported -= p.imported;
    p.shared = p.imported = false;
    pool.drop(p.key);
  }
  CUresult release(u32 i) {
    auto &p = pages[i];
    if (!p.handle)
      return CUDA_SUCCESS;
    if (p.access != Access::Unmapped)
      if (auto r = cuMemUnmap(address(i), PageSize)) {
        // Nothing uses these addresses any more. Keep them out of circulation.
        p.dead = true;
        unshare(p);
        return r;
      }
    cuMemRelease(p.handle);
    unshare(p);
    p = Page{};
    --backed;
    return CUDA_SUCCESS;
  }
  CUresult release(u32 first, u32 count) {
    CUresult result = CUDA_SUCCESS;
    for (u32 i = first; i < first + count; ++i)
      if (auto r = release(i))
        result = r;
    return result;
  }
  void clear() {
    allocations.clear();
    gaps.clear();
    gapsBySize.clear();
    allocated = 0;
    release(0, PageCount);
    unsettled = false;
  }

  // Gives live pages their mapping and access.
  void settle(u32 first, u32 end) {
    for (u32 i = first; i < end; ++i)
      if (auto &p = pages[i]; p.live() && p.access == Access::Unmapped) {
        cu(cuMemMap(address(i), PageSize, 0, p.handle, 0));
        p.access = Access::None;
      }
    for (u32 i = first, next; i < end; i = next) {
      next = i + 1;
      auto wanted = pages[i].wanted();
      auto needs = [&](const Page &p) {
        return p.live() && p.access != wanted && p.wanted() == wanted;
      };
      if (!needs(pages[i]))
        continue;
      while (next < end && needs(pages[next]))
        ++next;
      setAccess(address(i), (next - i) * PageSize, wanted);
      for (u32 k = i; k < next; ++k)
        pages[k].access = wanted;
    }
  }
  void settleAll() {
    settle(0, PageCount);
    unsettled = false;
  }
  // Runs a change that can stop half way. The next call finishes what cannot be repaired here.
  template <class F> void transition(F change) {
    if (unsettled)
      settleAll();
    unsettled = true;
    try {
      change();
      unsettled = false;
    } catch (...) {
      try {
        settleAll();
      } catch (CUresult) {
      }
      throw;
    }
  }

  void back(u32 first, u32 count) {
    try {
      for (u32 i = first; i < first + count; ++i)
        install(i, createPage());
      settle(first, first + count);
      // Also keeps contents freed by one session from another.
      cu(cuMemsetD8(address(first), 0, count * PageSize));
      cu(cuCtxSynchronize());
    } catch (...) {
      release(first, count);
      throw;
    }
  }

  // Puts the page in the pool if possible. The caller settles it.
  void publish(u32 i, const Key &key) {
    auto &p = pages[i];
    int exported = -1;
    if (!pool.usable() || cuMemExportToShareableHandle(&exported, p.handle,
                                                       CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR, 0))
      return;
    FD mine(exported), theirs;
    auto reply = pool.ask('+', key, mine.n, &theirs);
    if (reply == '1')
      share(p, key, false);
    if (reply != '2')
      return;
    // Another process restored the same page first. Use that one and free ours.
    auto h = importPage(theirs);
    if (!h || cuMemUnmap(address(i), PageSize)) {
      if (h)
        cuMemRelease(h);
      pool.drop(key);
      return;
    }
    cuMemRelease(std::exchange(p.handle, h));
    p.access = Access::Unmapped;
    share(p, key, true);
  }

  // Replaces shared pages, at most Window, with private copies.
  void privatize(std::span<const u32> list) {
    struct Copies {
      u64 at;
      u32 mapped = 0;
      std::array<Handle, Window> handles{};
      ~Copies() {
        if (mapped)
          cuMemUnmap(at, mapped * PageSize);
        for (auto h : handles)
          if (h)
            cuMemRelease(h);
      }
    } copies{scratch.at};
    for (u32 k = 0; k < list.size(); ++k) {
      copies.handles[k] = createPage();
      cu(cuMemMap(copies.at + k * PageSize, PageSize, 0, copies.handles[k], 0));
      ++copies.mapped;
    }
    setAccess(copies.at, list.size() * PageSize, Access::Write);
    for (u32 k = 0; k < list.size(); ++k)
      cu(cuMemcpyDtoD(copies.at + k * PageSize, address(list[k]), PageSize));
    cu(cuCtxSynchronize());
    cu(cuMemUnmap(copies.at, copies.mapped * PageSize));
    copies.mapped = 0;
    for (u32 k = 0; k < list.size(); ++k) {
      auto &p = pages[list[k]];
      cu(cuMemUnmap(address(list[k]), PageSize));
      p.access = Access::Unmapped;
      // If this fails, the shared page is mapped again.
      cu(cuMemMap(address(list[k]), PageSize, 0, copies.handles[k], 0));
      p.access = Access::None;
      cuMemRelease(std::exchange(p.handle, std::exchange(copies.handles[k], 0)));
      unshare(p);
      copied += PageSize;
    }
  }
  void writable(u32 first, u32 end) {
    if (!shared && !unsettled)
      return;
    transition([&] {
      std::vector<u32> list;
      for (u32 i = first; i < end; ++i) {
        if (pages[i].live() && pages[i].shared)
          list.push_back(i);
        if (list.size() == Window || (i + 1 == end && !list.empty())) {
          privatize(list);
          settle(list.front(), list.back() + 1);
          list.clear();
        }
      }
    });
  }

  // Allocations

  void addGap(u64 at, u64 bytes) {
    if (!bytes)
      return;
    gaps[at] = bytes;
    gapsBySize.insert({bytes, at});
  }
  void removeGap(std::map<u64, u64>::iterator it) {
    gapsBySize.erase({it->second, it->first});
    gaps.erase(it);
  }

  u64 allocate(u64 bytes) {
    if (!bytes)
      throw CUDA_ERROR_INVALID_VALUE;
    if (bytes > limit - allocated || allocations.size() >= MaxAllocations)
      throw CUDA_ERROR_OUT_OF_MEMORY;
    u64 size = footprint(bytes), at = 0;
    u32 pageLimit = roundUp(limit, PageSize) / PageSize;
    if (isSmall(bytes)) {
      auto best = gapsBySize.lower_bound({size, 0});
      if (best == gapsBySize.end()) {
        // Taken from the end of the arena to leave long runs for large allocations.
        u32 i = PageCount;
        while (i && pages[i - 1].handle)
          --i;
        if (!i || backed >= pageLimit)
          throw CUDA_ERROR_OUT_OF_MEMORY;
        back(i - 1, 1);
        addGap(address(i - 1), PageSize);
        best = gapsBySize.lower_bound({size, 0});
      }
      at = best->second;
      u64 left = best->first - size;
      removeGap(gaps.find(at));
      addGap(at + size, left);
    } else {
      u32 count = size / PageSize, first = 0, run = 0;
      while (run < count && first + run < PageCount) {
        if (pages[first + run].handle) {
          first += run + 1;
          run = 0;
        } else
          ++run;
      }
      if (run < count || count > pageLimit - std::min(backed, pageLimit))
        throw CUDA_ERROR_OUT_OF_MEMORY;
      back(first, count);
      at = address(first);
    }
    allocations[at] = bytes;
    allocated += bytes;
    return at;
  }

  void free(u64 at) {
    if (!at)
      return;
    auto it = allocations.find(at);
    if (it == allocations.end())
      throw CUDA_ERROR_INVALID_VALUE;
    u64 bytes = it->second, size = footprint(bytes);
    allocations.erase(it);
    allocated -= bytes;
    if (!isSmall(bytes)) {
      cu(release(pageOf(at), size / PageSize));
      return;
    }
    u64 page = address(pageOf(at));
    auto next = gaps.lower_bound(at);
    if (next != gaps.begin()) {
      auto before = std::prev(next);
      if (before->first >= page && before->first + before->second == at) {
        at = before->first;
        size += before->second;
        removeGap(before);
      }
    }
    if (next != gaps.end() && next->first == at + size && next->first < page + PageSize) {
      size += next->second;
      removeGap(next);
    }
    if (size == PageSize)
      cu(release(pageOf(at)));
    else
      addGap(at, size);
  }

  // Checkpoints: tag, slot, the allocations, the key of every page behind them in address order,
  // then the contents of each page without its trailing zeros.

  void save(Out &out) {
    std::vector<u32> list;
    for (u32 i = 0; i < PageCount; ++i)
      if (pages[i].live())
        list.push_back(i);
    // A page keeps its key until it is written, so later checkpoints share it with this one.
    auto keys = randomKeys(list.size());
    transition([&] {
      cu(cuCtxSynchronize());
      for (size_t k = 0; k < list.size(); ++k) {
        if (!pages[list[k]].shared)
          publish(list[k], keys[k]);
        else
          keys[k] = pages[list[k]].key;
      }
      settle(0, PageCount);
    });
    out.put(Tag);
    out.put(slot);
    out.put(allocations.size());
    for (auto [at, bytes] : allocations) {
      out.put(at);
      out.put(bytes);
    }
    out.put(list.size());
    out.raw(keys.data(), keys.size() * sizeof(Key));
    Bytes contents(PageSize);
    for (u32 i : list) {
      cu(cuMemcpyDtoH(contents.data(), address(i), PageSize));
      u64 end = PageSize, word;
      for (; end; end -= sizeof(word)) {
        memcpy(&word, contents.data() + end - sizeof(word), sizeof(word));
        if (word)
          break;
      }
      end = roundUp(end, Trim);
      out.put(end);
      out.raw(contents.data(), end);
    }
  }

  // Reads the allocations and returns the pages they need.
  std::vector<u32> readAllocations(In &in) {
    std::vector<u32> list;
    u64 end = arena.at, count = in.get(MaxAllocations);
    for (u64 k = 0; k < count; ++k) {
      u64 at = in.get(), bytes = in.get(Arena), size = footprint(bytes);
      valid(bytes && at >= end && at - arena.at < Arena && size <= Arena - (at - arena.at) &&
                at % (isSmall(bytes) ? Align : PageSize) == 0,
            "invalid GPU allocation");
      u32 first = pageOf(at), last = pageOf(at + size - 1);
      valid(!isSmall(bytes) || first == last, "invalid GPU allocation");
      for (u32 i = first; i <= last; ++i) {
        if (!list.empty() && list.back() == i)
          continue;
        // Close the previous page of small allocations.
        if (!list.empty() && end % PageSize)
          addGap(end, PageSize - end % PageSize);
        end = address(i);
        list.push_back(i);
      }
      if (isSmall(bytes)) {
        addGap(end, at - end);
        end = at;
      }
      end = at + size;
      allocations[at] = bytes;
      allocated += bytes;
      if (allocated > limit)
        throw CUDA_ERROR_OUT_OF_MEMORY;
    }
    if (end % PageSize)
      addGap(end, PageSize - end % PageSize);
    if (list.size() > roundUp(limit, PageSize) / PageSize)
      throw CUDA_ERROR_OUT_OF_MEMORY;
    return list;
  }

  void load(In &in) {
    valid(in.get() == Tag, "unknown GPU memory state");
    valid(in.get() == slot, "GPU memory of another slot");
    auto list = readAllocations(in);
    valid(in.get() == list.size(), "invalid GPU pages");
    std::vector<Key> keys(list.size());
    in.raw(keys.data(), keys.size() * sizeof(Key));
    auto sorted = keys;
    std::sort(sorted.begin(), sorted.end());
    valid(std::adjacent_find(sorted.begin(), sorted.end()) == sorted.end(), "repeated GPU page");
    for (size_t k = 0; k < list.size(); ++k) {
      if (pages[list[k]].handle)
        throw CUDA_ERROR_MAP_FAILED; // Dead.
      FD fd;
      if (pool.ask('?', keys[k], -1, &fd) == '2') {
        if (auto h = importPage(fd)) {
          install(list[k], h);
          share(pages[list[k]], keys[k], true);
          continue;
        }
        pool.drop(keys[k]);
      }
      install(list[k], createPage());
    }
    settle(0, PageCount);
    Bytes contents(PageSize);
    for (size_t k = 0; k < list.size(); ++k) {
      u64 bytes = in.get(PageSize);
      valid(bytes % Trim == 0, "invalid GPU page");
      if (pages[list[k]].shared) {
        in.skip(bytes);
        continue;
      }
      in.raw(contents.data(), bytes);
      if (bytes)
        cu(cuMemcpyHtoD(address(list[k]), contents.data(), bytes));
      if (bytes < PageSize)
        cu(cuMemsetD8(address(list[k]) + bytes, 0, PageSize - bytes));
      cu(cuCtxSynchronize()); // Complete before anyone else can map it.
      publish(list[k], keys[k]);
    }
    settle(0, PageCount);
  }

  void restore(In &in) {
    clear();
    try {
      load(in);
    } catch (...) {
      clear();
      throw;
    }
  }
};

Memory::Memory(u32 slot, int poolFd, u64 limitBytes) {
  valid(slot < MaxSessions, "invalid GPU session slot");
  impl = std::make_unique<Impl>(slot, poolFd, limitBytes);
}
Memory::~Memory() = default;
u64 Memory::allocate(u64 bytes) { return impl->allocate(bytes); }
void Memory::free(u64 ptr) { impl->free(ptr); }
bool Memory::contains(u64 ptr, u64 bytes) const { return impl->contains(ptr, bytes); }
void Memory::writable(u64 ptr, u64 bytes) {
  valid(impl->contains(ptr, bytes), "GPU range is not allocated");
  if (bytes)
    impl->writable(impl->pageOf(ptr), impl->pageOf(ptr + bytes - 1) + 1);
}
void Memory::writableAll() { impl->writable(0, PageCount); }
void Memory::save(Out &out) { impl->save(out); }
void Memory::restore(In &in) { impl->restore(in); }
MemoryStats Memory::stats() const {
  MemoryStats s;
  s.allocated = impl->allocated;
  s.mapped = impl->backed * PageSize;
  s.shared = impl->shared * PageSize;
  s.cow = impl->copied;
  s.imported = impl->imported * PageSize;
  return s;
}
} // namespace vx
