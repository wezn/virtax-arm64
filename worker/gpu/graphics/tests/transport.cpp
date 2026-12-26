// Test-only replacement for the driver's RPC transport. This DSO contains
// no renderer. All GL requests cross a socket to the native host process.
#include "../../wire.hpp"
#include <cstdlib>
#include <mutex>

using namespace vx;
extern "C" int vxGpuCall(unsigned op, const void *request, size_t n, void *reply, size_t *size) {
  static std::mutex mutex;
  static u64 sequence = 0;
  std::lock_guard lock(mutex);
  auto env = std::getenv("VX_TEST_FD");
  if (!env || op != unsigned(Op::Gl) || n > MaxMessage)
    return 1;
  int fd = std::atoi(env);
  Header header{Magic, Op::Gl, 1, ++sequence, u32(n), 0};
  Reply result{};
  if (!sendAll(fd, &header, sizeof(header)) || !sendAll(fd, request, n) ||
      !receiveAll(fd, &result, sizeof(result)) || result.magic != Magic ||
      result.sequence != sequence || result.status || result.size > (size ? *size : 0) ||
      !receiveAll(fd, reply, result.size))
    return 1;
  if (size)
    *size = result.size;
  return 0;
}
