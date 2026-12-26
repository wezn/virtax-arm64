#pragma once
#include "checkpoint.hpp"
#include <chrono>
#include <csignal>
#include <cstdio>
#include <new>
#include <optional>
#include <poll.h>
#include <sys/file.h>
#include <sys/signalfd.h>
#include <sys/un.h>

namespace vx::server {
constexpr size_t AdminSlots = 4, DataSlots = 2 * MaxSessions;

struct Response {
  u32 status = 0;
  std::shared_ptr<const Packet> body;
};

class Listener {
  const char *path;
  struct stat node{};

  bool sameSocket() const {
    struct stat now{};
    return !lstat(path, &now) && S_ISSOCK(now.st_mode) &&
           now.st_dev == node.st_dev && now.st_ino == node.st_ino;
  }

public:
  FD fd{socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0)};

  Listener(const char *name, int backlog) : path(name) {
    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    valid(fd.n >= 0 && strlen(path) < sizeof(addr.sun_path), "GPU socket setup failed");
    strcpy(addr.sun_path, path);
    auto address = reinterpret_cast<sockaddr *>(&addr);
    // A directory flock serializes bind/unlink with other backends. Never
    // remove a live listener, symlink, or a file left here by another owner.
    if (!lstat(path, &node)) {
      FD probe(socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
      valid(S_ISSOCK(node.st_mode) && node.st_uid == geteuid() && probe.n >= 0 &&
                connect(probe.n, address, sizeof(addr)) < 0 && errno == ECONNREFUSED &&
                sameSocket() && !unlink(path),
            "GPU socket path in use");
    }
    valid(!bind(fd.n, address, sizeof(addr)) && !lstat(path, &node), "GPU socket bind failed");
    if (chmod(path, 0600) || listen(fd.n, backlog)) {
      if (sameSocket())
        unlink(path);
      throw std::runtime_error("GPU listen failed");
    }
  }
  ~Listener() {
    if (sameSocket())
      unlink(path);
  }
};

inline FD stopSignals() {
  signal(SIGPIPE, SIG_IGN);
  sigset_t mask;
  sigemptyset(&mask);
  sigaddset(&mask, SIGINT);
  sigaddset(&mask, SIGTERM);
  valid(!sigprocmask(SIG_BLOCK, &mask, nullptr), "cannot block stop signals");
  FD stop(signalfd(-1, &mask, SFD_CLOEXEC | SFD_NONBLOCK));
  valid(stop.n >= 0, "cannot monitor stop signals");
  return stop;
}

// Keep the CUDA context on one thread. Advance at most one request per
// connection per poll round. A stalled peer owns no lock or execution slot.
// Responses can outlive a session's replay entry (a reconnect or Close).
struct Peer {
  using Clock = std::chrono::steady_clock;
  FD fd;
  bool control;
  Clock::time_point deadline;
  Header header{};
  std::unique_ptr<Byte[]> input;
  size_t offset = 0;
  bool writing = false;
  Reply reply{};
  std::shared_ptr<const Packet> body;
  std::string json;

  Peer(int socket, bool admin) : fd(socket), control(admin) { refresh(); }
  void refresh() {
    deadline = Clock::now() + std::chrono::seconds(control ? 5 : 180);
  }
  static bool retry() { return errno == EAGAIN || errno == EINTR; }

  template <class Backend> bool readRequest(Backend &backend) {
    if (control) {
      char command;
      auto n = recv(fd.n, &command, 1, 0);
      if (n != 1)
        return n < 0 && retry();
      json = backend.control(command);
    } else {
      const bool prefix = offset < sizeof(header);
      void *dst = prefix ? reinterpret_cast<Byte *>(&header) + offset
                         : input.get() + (offset - sizeof(header));
      size_t left = prefix ? sizeof(header) - offset : sizeof(header) + header.size - offset;
      auto n = recv(fd.n, dst, left, 0);
      if (n <= 0)
        return n < 0 && retry();
      offset += n;
      refresh();
      if (offset < sizeof(header))
        return true;
      if (prefix) {
        if (header.magic != Magic || header.reserved || header.size > MaxMessage)
          return false;
        // An announced length alone should not fault in MaxMessage bytes.
        if (header.size) {
          input.reset(new (std::nothrow) Byte[header.size]);
          if (!input)
            return false;
        }
      }
      if (offset < sizeof(header) + header.size)
        return true;
      auto response = backend.request(header, {input.get(), header.size});
      input.reset();
      body = std::move(response.body);
      reply = {Magic, response.status, header.sequence, body ? u32(body->data.size()) : 0, 0};
    }
    writing = true;
    offset = 0;
    refresh();
    return writeReply();
  }

  bool writeReply() {
    const bool prefix = offset < sizeof(reply);
    const void *src;
    size_t left;
    if (control) {
      src = json.data() + offset;
      left = json.size() - offset;
    } else if (prefix) {
      src = reinterpret_cast<Byte *>(&reply) + offset;
      left = sizeof(reply) - offset;
    } else {
      src = body->data.data() + (offset - sizeof(reply));
      left = sizeof(reply) + reply.size - offset;
    }
    auto n = send(fd.n, src, left, MSG_NOSIGNAL);
    if (n <= 0)
      return n < 0 && retry();
    refresh();
    offset += n;
    if (control)
      return offset < json.size(); // EOF delimits the JSON
    if (offset == sizeof(reply) + reply.size) {
      body.reset();
      writing = false;
      offset = 0;
    }
    return true;
  }
};

template <class Backend> void serve(Backend &backend, int stop) {
  Listener admin("gpu.ctrl", AdminSlots), data("gpu.sock", DataSlots);
  constexpr size_t Slots = AdminSlots + DataSlots;
  std::array<std::optional<Peer>, Slots> peers;
  std::array<pollfd, Slots + 3> events{};
  events[0] = {stop, POLLIN, 0};
  events[1] = {admin.fd.n, POLLIN, 0};
  events[2] = {data.fd.n, POLLIN, 0};
  valid(puts("READY") >= 0 && !fflush(stdout), "keeper disconnected");
  // The keeper reads exactly one line from the readiness pipe. CUDA flushes
  // device printf to stdout during synchronization. Route it to gpu.log so
  // kernels cannot stall the VM when the unread pipe fills.
  valid(dup2(STDERR_FILENO, STDOUT_FILENO) >= 0, "cannot redirect GPU output");
  for (;;) {
    for (size_t i = 0; i < Slots; ++i) {
      auto &p = peers[i];
      events[3 + i] = {p ? p->fd.n : -1, short(p && p->writing ? POLLOUT : POLLIN), 0};
    }
    int n = poll(events.data(), events.size(), 1000);
    if (n < 0 && errno == EINTR)
      continue;
    valid(n >= 0, "GPU poll failed");
    if (events[0].revents)
      return;
    for (size_t i = 0; i < Slots; ++i) {
      auto &p = peers[i];
      if (!p)
        continue;
      auto &event = events[3 + i];
      if (event.revents & event.events) {
        if (!(p->writing ? p->writeReply() : p->readRequest(backend)))
          p.reset();
      } else if (event.revents || Peer::Clock::now() >= p->deadline) {
        p.reset();
      }
    }
    for (size_t i : {1, 2}) {
      if (!events[i].revents)
        continue;
      FD client(accept4(events[i].fd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
      if (client.n < 0 && (Peer::retry() || errno == ECONNABORTED))
        continue;
      valid(client.n >= 0, "GPU accept failed");
      for (size_t j = i == 1 ? 0 : AdminSlots; j < (i == 1 ? AdminSlots : Slots); ++j) {
        if (!peers[j]) {
          peers[j].emplace(client.release(), i == 1);
          break;
        }
      }
    }
  }
}
} // namespace vx::server
