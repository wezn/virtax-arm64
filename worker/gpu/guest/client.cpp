#include "client.hpp"
#include "session.hpp"

namespace vx::guest {
namespace {
std::mutex mutex;
Session session;

void initialize() {
  session.initialize();
  sockaddr_un un{};
  auto length = lifetimeAddress(un);
  if (!length)
    return;
  session.owner = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
  if (session.owner >= 0 && connect(session.owner, reinterpret_cast<sockaddr *>(&un), length)) {
    const int error = errno;
    session.release();
    if (error == ECONNREFUSED) // Older initramfs or standalone driver.
      return;
  }
  Registration reg{};
  ucred peer{};
  socklen_t size = sizeof peer;
  if (session.owner < 0 ||
      getsockopt(session.owner, SOL_SOCKET, SO_PEERCRED, &peer, &size) ||
      (peer.uid && session.address.ss_family != AF_UNIX) ||
      !transfer(session.owner, reinterpret_cast<Byte *>(&reg), sizeof reg, Clock::now() + 10s) ||
      reg.status || !reg.id) {
    session.release();
    session = {};
    throw reg.status ? static_cast<CUresult>(reg.status) : CUDA_ERROR_NO_DEVICE;
  }
  session.id = reg.id;
  session.next = 2; // The monitor has completed Open.
}

// Never send Close for a parent's session or let a fork inherit a locked
// mutex. The child draws a fresh ID on its own first call.
void beforeFork() { mutex.lock(); }
void afterFork() { mutex.unlock(); }
void inChild() {
  session.release();
  session = {};
  mutex.unlock();
}

struct Shutdown {
  ~Shutdown() {
    std::unique_lock lock(mutex, std::try_to_lock);
    if (!lock)
      return;
    if (session.next > 1 && !session.pending && !session.stopped) {
      try {
        session.exchange(Op::Close, {});
      } catch (...) {
      }
    }
    session.stopped = true;
    session.release();
  }
} shutdown;
} // namespace

std::mutex &gate() {
  static const int rc = pthread_atfork(beforeFork, afterFork, inChild);
  require(!rc, CUDA_ERROR_OPERATING_SYSTEM);
  return mutex;
}

void prepare() {
  require(!session.stopped, CUDA_ERROR_DEINITIALIZED);
  // Do not implicitly Open another session after an ambiguous failure.
  // Reusing the previous sequence for a different operation is unsafe.
  require(!session.pending || session.next == 1, CUDA_ERROR_DEVICE_UNAVAILABLE);
}

Bytes request(Op op, View data) {
  require(data.size() <= MaxMessage && op >= Op::Open && op <= LastOp);
  require((op != Op::Open && op != Op::Close) || data.empty());
  if (!session.id)
    initialize();
  if (session.next == 1)
    session.exchange(Op::Open, {});
  if (op == Op::Open)
    return {};
  if (op != Op::Close)
    return session.exchange(op, data);
  session.stopped = true;
  try {
    session.exchange(op, data);
  } catch (...) {
    session.release();
    throw;
  }
  session.release();
  return {};
}
} // namespace vx::guest

extern "C" int vxGpuCall(unsigned op, const void *input, size_t size, void *output,
                         size_t *replySize) {
  using namespace vx;
  using namespace vx::guest;
  size_t capacity = replySize ? *replySize : 0;
  if (replySize)
    *replySize = 0;
  return guarded([&] {
    require((!size || input) && size <= MaxMessage && (!capacity || output));
    if (captureBlas(static_cast<Op>(op), {static_cast<const Byte *>(input), size})) return;
    auto bytes = request(static_cast<Op>(op), {static_cast<const Byte *>(input), size});
    if (replySize)
      *replySize = bytes.size();
    require(bytes.size() <= capacity);
    if (!bytes.empty())
      memcpy(output, bytes.data(), bytes.size());
  });
}
