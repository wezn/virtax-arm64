#pragma once
#include "../wire.hpp"
#include <memory>

namespace vx {
struct Out; // checkpoint.hpp
struct In;

struct MemoryStats {
  u64 allocated = 0; // Bytes requested by live allocations.
  u64 mapped = 0;    // Bytes of 2 MiB pages backing them, shared or not.
  u64 shared = 0;    // The part of mapped that is held in the page pool, read-only here.
  u64 cow = 0;       // Total bytes copied since construction to make shared pages writable.
  u64 imported = 0;  // The part of shared that was mapped from the pool instead of allocated here.
};

// Device memory of one guest session at addresses that survive checkpoints.
//
// It owns [Base + slot * Arena, Base + (slot + 1) * Arena) in this process. Addresses are plain
// CUdeviceptr values, so pointers stored inside buffers stay valid in every branch. A 2 MiB page is
// the unit of sharing and copying. Small allocations share pages.
//
// The primary context of device 0 must be current for every call, including the destructor. Callers
// serialize calls and leave no GPU work in flight across them. CUDA failures are thrown as CUresult
// and bad arguments or checkpoints as std::invalid_argument.
class Memory {
public:
  // poolFd is a borrowed keeper.py PagePool channel, or -1 to never share pages. Several Memory
  // objects of a process may use the same one. If the channel fails, pages simply stop being
  // shared.
  Memory(u32 slot, int poolFd, u64 limitBytes);
  ~Memory();
  Memory(const Memory &) = delete;
  Memory &operator=(const Memory &) = delete;

  // Aligned to 512 bytes, or to 2 MiB above 1 MiB. The limit applies to the bytes requested and to
  // the pages behind them. Both throw CUDA_ERROR_OUT_OF_MEMORY.
  u64 allocate(u64 bytes);
  // Accepts only addresses returned by allocate, and zero, which does nothing.
  void free(u64 ptr);
  // Whether the range lies inside a single live allocation.
  bool contains(u64 ptr, u64 bytes) const;

  // Call before the host writes to a range, and before launching a kernel whose writes are unknown.
  // These replace shared pages with private copies at the same address. A failure leaves the
  // contents intact and the call can be repeated.
  void writable(u64 ptr, u64 bytes);
  void writableAll();

  // Writes a complete copy, then the pages also stay in the pool for branches to map while any
  // process holds them. Afterwards they are read-only until made writable.
  void save(Out &);
  // Replaces all contents. The checkpoint must come from the same slot and fit the limit. After a
  // failure this is empty.
  void restore(In &);

  MemoryStats stats() const;

private:
  struct Impl;
  std::unique_ptr<Impl> impl;
};
} // namespace vx
