// Local guest only. An accepted socket owns exactly one random session.
// The application cannot supply a session ID, backend address or command.
#include "session.hpp"
#include <semaphore>

namespace vx::guest {
namespace {
std::counting_semaphore<2 * MaxSessions> capacity(2 * MaxSessions);

void watch(int fd) {
  Session s;
  Registration reg{};
  try {
    s.initialize();
    s.exchange(Op::Open, {});
    reg.id = s.id;
  } catch (CUresult status) {
    reg.status = status;
  } catch (...) {
    reg.status = CUDA_ERROR_UNKNOWN;
  }
  s.disconnect();
  if (sendAll(fd, &reg, sizeof reg) && reg.id) {
    char byte;
    while (true) {
      auto n = recv(fd, &byte, 1, 0);
      if (!n || (n < 0 && errno != EINTR))
        break;
    }
  }
  close(fd);
  if (reg.id || s.pending) {
    s.next = 0;
    try {
      s.exchange(Op::Close, {});
    } catch (...) {
      // Older daemon, or backend unavailable throughout the retry window.
    }
    s.disconnect();
  }
  capacity.release();
}
} // namespace
} // namespace vx::guest

int main(int argc, char **argv) {
  using namespace vx::guest;
  sockaddr_un un{};
  auto length = lifetimeAddress(un);
  int listener = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (!length || listener < 0 || bind(listener, reinterpret_cast<sockaddr *>(&un), length) ||
      listen(listener, 64))
    return 1;
  // Release the initramfs start script only once the listener is ready.
  if (argc == 2 && std::string_view(argv[1]) == "--background") {
    pid_t pid = fork();
    if (pid != 0)
      return pid < 0;
  }
  for (;;) {
    int fd = accept4(listener, nullptr, nullptr, SOCK_CLOEXEC);
    if (fd < 0) {
      if (errno == EINTR)
        continue;
      return 1;
    }
    if (!capacity.try_acquire()) {
      close(fd);
      continue;
    }
    try {
      std::thread(watch, fd).detach();
    } catch (...) {
      close(fd);
      capacity.release();
    }
  }
}
