// virtax-virgl: runs one VM's virtio-gpu commands for its VMM.
//
// The VMM starts this in the machine directory and talks over stdin and stdout.
// The host's worker uses ./virgl.ctrl. Neither is reachable from the guest.
#include "device.hpp"
#include <algorithm>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <optional>
#include <sys/un.h>
#include <thread>

using namespace vx;
using namespace vx::virgl;

namespace {
enum class Command : u32 { Hello, Control, Cursor, Reset, Restore };

// False at a clean end of input.
bool receive(void *data, size_t size, bool start) {
  auto p = static_cast<Byte *>(data);
  for (size_t done = 0; done < size;) {
    auto n = read(STDIN_FILENO, p + done, size - done);
    if (n < 0 && errno == EINTR)
      continue;
    if (n == 0 && start && done == 0)
      return false;
    if (n <= 0)
      throw Fatal("truncated VMM request");
    done += size_t(n);
  }
  return true;
}

void respond(int fd, u32 status, View payload) {
  const u32 header[] = {status, u32(payload.size())};
  iovec iov[] = {{const_cast<u32 *>(header), sizeof(header)},
                 {const_cast<Byte *>(payload.data()), payload.size()}};
  size_t left = sizeof(header) + payload.size();
  while (left) {
    auto n = writev(fd, iov, 2);
    if (n < 0 && errno == EINTR)
      continue;
    if (n <= 0)
      throw Fatal("the VMM closed its end");
    left -= size_t(n);
    for (auto &v : iov) {
      size_t used = std::min(size_t(n), v.iov_len);
      v.iov_base = static_cast<Byte *>(v.iov_base) + used;
      v.iov_len -= used;
      n -= ssize_t(used);
    }
  }
}

using Clock = std::chrono::steady_clock;
// Pace capture starts. Preserve time for guest commands even on a slow readback.
std::chrono::milliseconds frameGap() {
  // Only a host-selected Gamecast helper may capture a 120 Hz monitor.
  // Keep the 4 ms minimum for guest work after every readback in both modes.
  const char *gamecast = std::getenv("VIRTAX_GAMECAST");
  return std::chrono::milliseconds(gamecast && std::string_view(gamecast) == "1" ? 6 : 15);
}
constexpr auto FrameWait = std::chrono::seconds(2); // For the GL thread.
constexpr auto FrameSend = std::chrono::seconds(5); // For the whole picture.

std::string failure(std::string_view why) {
  return "{\"ok\":false,\"error\":" + quote(why) + "}";
}

// One command byte per connection, answered with one JSON object or a picture.
class ControlSocket {
public:
  explicit ControlSocket(Device &device) : device_(device) {
    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    strcpy(address.sun_path, "virgl.ctrl");
    struct stat st{};
    // A stopped machine leaves its socket behind.
    if (lstat(address.sun_path, &st) == 0 && S_ISSOCK(st.st_mode))
      unlink(address.sun_path);
    valid(fd_.n >= 0 && bind(fd_.n, reinterpret_cast<sockaddr *>(&address), sizeof(address)) == 0 &&
              listen(fd_.n, 8) == 0,
          "cannot listen on virgl.ctrl");
    std::thread([this] { serve(); }).detach();
  }

  // Returns once the VMM has sent something. Draws for viewers until then, and
  // in between two requests if it is time for another picture.
  void idle() {
    if (!device_.monitor())
      return;
    for (;;) {
      auto early = std::chrono::ceil<std::chrono::milliseconds>(next_ - Clock::now()).count();
      pollfd fds[] = {{STDIN_FILENO, POLLIN, 0}, {early > 0 ? -1 : frames_->fd(), POLLIN, 0}};
      if (poll(fds, 2, early > 0 ? int(early) : -1) < 0) {
        if (errno == EINTR)
          continue;
        throw Fatal("cannot wait for the VMM");
      }
      if (fds[1].revents) {
        const auto start = Clock::now();
        frames_->serve([&](Picture &picture) { device_.frame(picture); });
        next_ = std::max(start + gap_, Clock::now() + std::chrono::milliseconds(4));
      }
      if (fds[0].revents)
        return;
    }
  }

private:
  [[noreturn]] void serve() {
    for (;;) {
      FD peer(accept4(fd_.n, nullptr, nullptr, SOCK_CLOEXEC));
      if (peer.n < 0) {
        usleep(10000);
        continue;
      }
      ucred who{};
      socklen_t size = sizeof(who);
      if (getsockopt(peer.n, SOL_SOCKET, SO_PEERCRED, &who, &size) ||
          (who.uid != geteuid() && who.uid != 0))
        continue;
      timeval limit{2, 0};
      setsockopt(peer.n, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof(limit));
      setsockopt(peer.n, SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof(limit));
      char command = 0;
      if (!receiveAll(peer.n, &command, 1))
        continue;
      if ((command == 'P' || command == 'N') && device_.monitor()) {
        show(std::move(peer), command == 'N');
        continue;
      }
      auto reply = answer(command);
      sendAll(peer.n, reply.data(), reply.size());
    }
  }
  // A viewer that is slow to read must not hold up other commands.
  void show(FD peer, bool encoder) {
    if (!frames_->enter()) {
      auto reply = failure("too many viewers");
      sendAll(peer.n, reply.data(), reply.size());
      return;
    }
    try {
      std::thread([frames = frames_, peer = std::move(peer), encoder] {
        try {
          auto picture = frames->next(FrameWait);
          auto reply = !picture                 ? failure("the renderer is busy")
                       : !picture->error.empty() ? picture->error
                       : encoder ? video(*picture).value_or(failure("the picture has an odd size"))
                                 : ppm(*picture);
          picture.reset(); // The next one can use its memory during a slow send.
          sendWithin(peer.n, reply, FrameSend);
        } catch (const std::exception &) {
        }
        frames->leave();
      }).detach();
    } catch (const std::exception &) {
      frames_->leave(); // No thread. The viewer sees an empty answer.
    }
  }
  std::string answer(char command) {
    switch (command) {
    case 'I':
      return device_.info();
    case 'S':
      return device_.save();
    case 'P':
    case 'N':
      return failure("the display is not enabled");
    default:
      return failure("unknown command");
    }
  }
  Device &device_;
  const std::chrono::milliseconds gap_ = frameGap();
  Clock::time_point next_{}; // The earliest time for a picture. GL thread only.
  std::shared_ptr<Frames> frames_ = std::make_shared<Frames>(); // Shared with viewers.
  FD fd_{socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0)};
};

void serve(int out) {
  std::optional<Device> device;
  std::optional<ControlSocket> control;
  Bytes request;
  u32 header[2];
  for (;;) {
    if (control)
      control->idle();
    if (!receive(header, sizeof(header), true))
      return;
    if (header[1] > MaxMessage)
      throw Fatal("oversized VMM request");
    request.resize(header[1]);
    receive(request.data(), request.size(), false);
    auto command = Command(header[0]);
    Bytes reply;
    u32 status = 0;
    try {
      if (command == Command::Hello) {
        valid(!device, "repeated Hello");
        device.emplace(Reader(request));
        control.emplace(*device);
      } else {
        valid(device.has_value(), "Hello must come first");
        switch (command) {
        case Command::Control:
          reply = device->control(request);
          break;
        case Command::Cursor:
          device->cursor(request);
          break;
        case Command::Reset:
          valid(request.empty(), "unexpected Reset payload");
          device->reset();
          break;
        case Command::Restore:
          valid(request.empty(), "unexpected Restore payload");
          device->restore();
          break;
        default:
          throw std::invalid_argument("unknown command");
        }
      }
    } catch (const Fatal &error) {
      std::string_view what = error.what();
      respond(out, 1, View(reinterpret_cast<const Byte *>(what.data()), what.size()));
      throw;
    } catch (const std::exception &error) {
      std::string_view what = error.what();
      fprintf(stderr, "virgl: %s\n", error.what());
      reply.assign(what.begin(), what.end());
      status = 1;
    }
    respond(out, status, reply);
  }
}
} // namespace

int main(int argc, char **) {
  if (argc != 1) {
    fputs("virtax-virgl takes no arguments. The VMM starts it.\n", stderr);
    return 2;
  }
  // Libraries may print to stdout. Keep the protocol on a private descriptor.
  int out = fcntl(STDOUT_FILENO, F_DUPFD_CLOEXEC, 3);
  if (out < 0 || dup2(STDERR_FILENO, STDOUT_FILENO) < 0)
    return 1;
  signal(SIGPIPE, SIG_IGN);
  umask(077);
  int code = 0;
  try {
    serve(out);
  } catch (const std::exception &error) {
    fprintf(stderr, "virgl: %s\n", error.what());
    code = 1;
  }
  unlink("virgl.ctrl");
  // The kernel reclaims GPU contexts. Do not wait for driver teardown.
  _exit(code);
}
