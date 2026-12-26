#pragma once
#include "checkpoint.hpp"
#include "memory.hpp"
#include <cuda.h>
#include <memory>

namespace vx {
// One guest process's compute objects: allocations, modules, functions,
// streams and events. The caller serializes every member on a thread with the
// VM's CUDA context current, including destruction. Each operation has
// finished on the device when dispatch returns, so nothing is in flight at a
// checkpoint. Open, Close and Gl belong to the server.
//
// Failures throw CUresult (also for driver and cuBLAS errors),
// std::invalid_argument for a malformed request and std::bad_alloc.
class Compute {
public:
  // limitBytes is this session's effective memory limit, as Info and Memory
  // report it. poolFd is borrowed, and -1 disables page sharing.
  Compute(u32 slot, int poolFd, u64 limitBytes);
  ~Compute();
  Compute(const Compute &) = delete;
  Compute &operator=(const Compute &) = delete;

  void dispatch(Op op, Reader &in, Packet &out);
  void save(Out &);
  // Only into a newly constructed session with the same slot. Destroy it if
  // this throws.
  void restore(In &);
  MemoryStats stats() const;

private:
  struct Impl;
  std::unique_ptr<Impl> impl;
};
} // namespace vx
