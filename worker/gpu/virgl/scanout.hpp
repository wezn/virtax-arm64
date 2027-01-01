#pragma once
// The optional monitor: which resource it shows, and how viewers get a picture
// of it without touching the GL thread.
#include "../host/checkpoint.hpp"
#include "picture.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <poll.h>
#include <string>
#include <sys/eventfd.h>
#include <vector>

namespace vx::virgl {
constexpr u32 MonitorWidth = 1280, MonitorHeight = 720;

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
  using Shot = std::shared_ptr<const Picture>;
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
  Shot next(std::chrono::milliseconds limit) {
    std::unique_lock lock(mutex_);
    const u64 ticket = ++wanted_;
    eventfd_write(wake_.n, 1);
    if (!ready_.wait_for(lock, limit, [&] { return served_ >= ticket; }))
      return nullptr;
    return latest_;
  }

  // Runs on the GL thread. draw() fills the picture for all waiting viewers.
  template <class F> void serve(F draw) {
    u64 ticket;
    {
      std::lock_guard lock(mutex_);
      eventfd_t count;
      eventfd_read(wake_.n, &count);
      ticket = wanted_;
    }
    // Fresh memory for every picture costs more than reading it. Once the last
    // viewer is done with one, use its memory again.
    auto it = std::find_if(pool_.begin(), pool_.end(), [](auto &p) { return p.use_count() == 1; });
    if (it == pool_.end())
      it = pool_.insert(it, std::make_shared<Picture>());
    std::atomic_thread_fence(std::memory_order_acquire);
    auto picture = *it;
    draw(*picture);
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
  Shot latest_;
  std::vector<std::shared_ptr<Picture>> pool_; // GL thread only.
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
