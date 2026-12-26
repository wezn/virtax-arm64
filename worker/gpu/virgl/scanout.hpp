#pragma once
// The optional monitor: which resource it shows, and how viewers get a picture
// of it without touching the GL thread.
#include "../host/checkpoint.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <poll.h>
#include <string>
#include <sys/eventfd.h>

namespace vx::virgl {
constexpr u32 MonitorWidth = 1280, MonitorHeight = 720;
constexpr u64 MaxFrame = 8 * u64(MiB); // Of one PPM file, with its header.

// Part of a resource. Without a resource the monitor is off.
struct Scanout {
  u32 resource = 0, x = 0, y = 0, width = 0, height = 0;
};

// Whether ./virgl.display asks for a monitor. Throws if it is anything but a
// private empty regular file.
bool monitorRequested();

// Hands pictures from the GL thread to viewers, who wait on threads of their
// own. Requests that arrive together share one picture.
class Frames {
public:
  using Picture = std::shared_ptr<const std::string>;
  static constexpr int MaxViewers = 4;

  Frames() { valid(wake_.n >= 0, "cannot create an eventfd"); }

  // Readable while a viewer waits for serve().
  int fd() const { return wake_.n; }

  // False if there are too many viewers. Otherwise leave() must follow.
  bool enter() {
    if (viewers_.fetch_add(1) < MaxViewers)
      return true;
    leave();
    return false;
  }
  void leave() { --viewers_; }

  // Null if the GL thread does not get to it in time.
  Picture next(std::chrono::milliseconds limit) {
    std::unique_lock lock(mutex_);
    const u64 ticket = ++wanted_;
    eventfd_write(wake_.n, 1);
    if (!ready_.wait_for(lock, limit, [&] { return served_ >= ticket; }))
      return nullptr;
    return latest_;
  }

  // Runs on the GL thread. draw() returns the reply for all waiting viewers.
  template <class F> void serve(F draw) {
    u64 ticket;
    {
      std::lock_guard lock(mutex_);
      eventfd_t count;
      eventfd_read(wake_.n, &count);
      ticket = wanted_;
    }
    auto picture = std::make_shared<const std::string>(draw());
    std::lock_guard lock(mutex_);
    latest_ = std::move(picture);
    served_ = ticket;
    ready_.notify_all();
  }

private:
  FD wake_{eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK)};
  std::atomic<int> viewers_ = 0;
  std::mutex mutex_;
  std::condition_variable ready_;
  u64 wanted_ = 0, served_ = 0;
  Picture latest_;
};

// False if the peer does not take everything within the limit in total.
inline bool sendWithin(int fd, std::string_view data, std::chrono::milliseconds limit) {
  using Clock = std::chrono::steady_clock;
  const auto end = Clock::now() + limit;
  while (!data.empty()) {
    auto left = std::chrono::duration_cast<std::chrono::milliseconds>(end - Clock::now()).count();
    if (left <= 0)
      return false;
    pollfd p{fd, POLLOUT, 0};
    if (poll(&p, 1, int(left)) <= 0)
      continue; // The deadline decides.
    auto n = send(fd, data.data(), data.size(), MSG_NOSIGNAL | MSG_DONTWAIT);
    if (n < 0 && errno != EINTR && errno != EAGAIN)
      return false;
    data.remove_prefix(size_t(std::max<ssize_t>(n, 0)));
  }
  return true;
}
} // namespace vx::virgl
