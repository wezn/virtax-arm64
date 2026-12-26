#include "client.hpp"
#include "driver_internal.hpp"
#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <linux/vm_sockets.h>
#include <poll.h>
#include <pthread.h>
#include <sys/random.h>
#include <sys/un.h>
#include <thread>
#include <unistd.h>

namespace vx::guest {
namespace {
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

// Blocking vsock connect can take minutes when there is no backend. Keep the
// socket nonblocking throughout, with one deadline for the entire frame.
bool ready(int fd, short events, Clock::time_point until) {
  for (;;) {
    auto left = std::chrono::ceil<std::chrono::milliseconds>(until - Clock::now());
    if (left <= 0ms)
      return false;
    pollfd p{fd, events, 0};
    int n = poll(&p, 1, static_cast<int>(left.count()));
    if (n >= 0)
      return n && (p.revents & events);
    if (errno != EINTR)
      return false;
  }
}

template <class T> bool transfer(int fd, T *buf, size_t size, Clock::time_point until) {
  constexpr bool sending = std::is_const_v<T>;
  while (size) {
    if (Clock::now() >= until)
      return false;
    ssize_t n;
    if constexpr (sending)
      n = send(fd, buf, size, MSG_NOSIGNAL);
    else
      n = recv(fd, buf, size, 0);
    if (n > 0) {
      buf += n;
      size -= n;
    } else if (n == 0 || (errno != EINTR &&
               (errno != EAGAIN || !ready(fd, sending ? POLLOUT : POLLIN, until)))) {
      return false;
    }
  }
  return true;
}

struct Session {
  int fd = -1;
  u64 id = 0, next = 1;
  bool pending = false, stopped = false;
  sockaddr_storage address{};
  socklen_t length = 0;

  void disconnect() {
    if (fd >= 0)
      close(fd);
    fd = -1;
  }

  void initialize() {
    if (const char *path = std::getenv("VIRTAX_GPU_SOCKET"); path && *path) {
      sockaddr_un un{};
      un.sun_family = AF_UNIX;
      size_t n = strnlen(path, sizeof un.sun_path);
      require(n < sizeof un.sun_path);
      memcpy(un.sun_path, path, n + 1);
      length = offsetof(sockaddr_un, sun_path) + n + 1;
      memcpy(&address, &un, sizeof un);
    } else {
      sockaddr_vm vm{};
      vm.svm_family = AF_VSOCK;
      vm.svm_cid = VMADDR_CID_HOST;
      vm.svm_port = Port;
      length = sizeof vm;
      memcpy(&address, &vm, sizeof vm);
    }
    do {
      u64 random;
      ssize_t n = getrandom(&random, sizeof random, 0);
      if (n < 0 && errno == EINTR)
        continue;
      require(n == sizeof random, CUDA_ERROR_OPERATING_SYSTEM);
      id = random;
    } while (!id);
  }

  bool connectToHost(Clock::time_point until) {
    fd = socket(address.ss_family, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    if (fd < 0)
      return false;
    if (!connect(fd, reinterpret_cast<const sockaddr *>(&address), length))
      return true;
    if ((errno == EINPROGRESS || errno == EINTR) && ready(fd, POLLOUT, until)) {
      int error = 0;
      socklen_t n = sizeof error;
      if (!getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &n) && !error)
        return true;
    }
    disconnect();
    return false;
  }

  Bytes exchange(Op op, View data) {
    const bool opening = op == Op::Open, closing = op == Op::Close;
    const Header header{Magic, op, id, next, static_cast<u32>(data.size()), 0};
    const auto deadline = Clock::now() + (closing ? 250ms : opening ? 8s : 180s);
    const unsigned attempts = closing ? 1 : opening ? 5 : 9;
    Bytes bytes;
    for (unsigned attempt = 0; attempt < attempts; ++attempt) {
      if (attempt)
        std::this_thread::sleep_until(std::min(deadline, Clock::now() + 25ms * (1 << (attempt - 1))));
      if (Clock::now() >= deadline)
        break;
      if (fd < 0 && !connectToHost(std::min(deadline, Clock::now() + 2s)))
        continue;
      auto until = std::min(deadline, Clock::now() + (opening ? 3s : 120s));
      Reply reply{};
      // A reset can interrupt any byte of either frame. Until the complete
      // reply has arrived, only this exact request may use this sequence.
      pending = true;
      if (!transfer(fd, reinterpret_cast<const Byte *>(&header), sizeof header, until) ||
          !transfer(fd, data.data(), data.size(), until) ||
          !transfer(fd, reinterpret_cast<Byte *>(&reply), sizeof reply, until)) {
        disconnect();
        continue;
      }
      if (reply.magic != Magic || reply.sequence != next || reply.reserved ||
          reply.size > MaxMessage || (reply.size && (reply.status || opening || closing))) {
        disconnect();
        stopped = true;
        throw CUDA_ERROR_UNKNOWN;
      }
      bytes.resize(reply.size);
      if (!transfer(fd, bytes.data(), bytes.size(), until)) {
        disconnect();
        continue;
      }
      pending = false;
      ++next;
      if (reply.status) {
        if (opening) {
          disconnect();
          *this = {};
        }
        throw static_cast<CUresult>(reply.status);
      }
      return bytes;
    }
    throw opening ? CUDA_ERROR_NO_DEVICE : CUDA_ERROR_DEVICE_UNAVAILABLE;
  }
};

std::mutex mutex;
Session session;

// Never send Close for a parent's session or let a fork inherit a locked
// mutex. The child draws a fresh ID on its own first call.
void beforeFork() { mutex.lock(); }
void afterFork() { mutex.unlock(); }
void inChild() {
  session.disconnect();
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
    session.disconnect();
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
  require(data.size() <= MaxMessage && op >= Op::Open && op <= Op::Gl);
  require((op != Op::Open && op != Op::Close) || data.empty());
  if (!session.id)
    session.initialize();
  if (session.next == 1)
    session.exchange(Op::Open, {});
  if (op == Op::Open)
    return {};
  if (op == Op::Close)
    session.stopped = true;
  auto out = session.exchange(op, data);
  if (op == Op::Close)
    session.disconnect();
  return out;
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
    auto bytes = request(static_cast<Op>(op), {static_cast<const Byte *>(input), size});
    if (replySize)
      *replySize = bytes.size();
    require(bytes.size() <= capacity);
    if (!bytes.empty())
      memcpy(output, bytes.data(), bytes.size());
  });
}
