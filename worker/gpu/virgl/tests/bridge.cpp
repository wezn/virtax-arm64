// Runs an application on Mesa's own virgl driver without a VM. Mesa's virpipe
// winsys speaks the vtest protocol. This answers it by issuing the virtio-gpu
// commands a Linux guest would, with every buffer scattered over guest RAM.
//
//   bridge HELPER WORKDIR RESTORE_EVERY COMMAND [ARGS...]
//
// With RESTORE_EVERY > 0 the helper is checkpointed, killed and restored after
// every so many command streams.
#include "../stream.hpp"
#include "guest.hpp"
#include <poll.h>
#include <set>

using namespace vx;
using namespace vx::virgl;
using namespace vx::virgl::test;

namespace {
constexpr u32 Context1 = 1;
enum Vtest : u32 {
  GetCaps = 1,
  ResourceUnref = 3,
  SubmitCmd = 6,
  BusyWait = 7,
  CreateRenderer = 8,
  GetCaps2 = 9,
  Ping = 10,
  Version = 11,
  ResourceCreate2 = 12,
  TransferGet2 = 13,
  TransferPut2 = 14,
};

class Session {
public:
  Session(int fd, const std::string &binary, const std::string &directory, unsigned every)
      : fd_(fd), guest_(binary, directory, 512ULL * MiB), every_(every) {
    guest_.start();
    virtio_gpu_ctx_create create{};
    create.nlen = 6;
    memcpy(create.debug_name, "bridge", 6);
    Packet p;
    p.raw(reinterpret_cast<Byte *>(&create) + sizeof(create.hdr), sizeof(create) - sizeof(create.hdr));
    guest_.send(VIRTIO_GPU_CMD_CTX_CREATE, Context1, p);
  }

  void run() {
    u32 header[2];
    while (receiveAll(fd_, header, sizeof(header)))
      handle(header[1], header[0]);
    fprintf(stderr, "bridge: %u streams, %u restores, %s\n", streams_, restores_,
            guest_.helper->control('I').c_str());
    check(guest_.helper->finish() == 0, "helper exit status");
  }

private:
  struct Shared {
    u64 size;
    Pages pages;
    Mapping client;
  };

  std::vector<u32> args(size_t n) {
    std::vector<u32> v(n);
    check(receiveAll(fd_, v.data(), n * 4), "truncated vtest command");
    return v;
  }
  void reply(std::initializer_list<u32> words) {
    check(sendAll(fd_, words.begin(), words.size() * 4), "vtest reply");
  }

  void handle(u32 command, u32 length) {
    switch (command) {
    case CreateRenderer: {
      std::string name(length, 0);
      check(receiveAll(fd_, name.data(), length), "renderer name");
      break;
    }
    case Ping:
      reply({0, Ping});
      break;
    case Version:
      reply({1, Version, std::min(args(1)[0], 2U)});
      break;
    case BusyWait:
      // Every command is finished before its virtio response.
      args(2);
      reply({1, BusyWait, 0});
      break;
    case GetCaps:
    case GetCaps2: {
      u32 id = command == GetCaps ? 1 : 2;
      auto info = guest_.send(VIRTIO_GPU_CMD_GET_CAPSET_INFO, 0, words({id - 1, 0}),
                              VIRTIO_GPU_RESP_OK_CAPSET_INFO);
      u32 fields[3];
      memcpy(fields, info.data(), sizeof(fields));
      auto caps = guest_.send(VIRTIO_GPU_CMD_GET_CAPSET, 0, words({id, fields[1]}),
                              VIRTIO_GPU_RESP_OK_CAPSET);
      check(fields[0] == id && caps.size() == fields[2], "capability set");
      reply({u32(caps.size()) + 1, id});
      check(sendAll(fd_, caps.data(), caps.size()), "capabilities");
      break;
    }
    case ResourceCreate2:
      create(args(11));
      break;
    case ResourceUnref: {
      u32 id = args(1)[0];
      guest_.send(VIRTIO_GPU_CMD_CTX_DETACH_RESOURCE, Context1, words({id, 0}));
      guest_.send(VIRTIO_GPU_CMD_RESOURCE_UNREF, 0, words({id, 0}));
      if (auto it = shared_.find(id); it != shared_.end()) {
        guest_.release(it->second.pages);
        shared_.erase(it);
      }
      break;
    }
    case TransferGet2:
    case TransferPut2: {
      auto a = args(10);
      bool upload = command == TransferPut2;
      Packet p;
      p.raw(&a[2], 24).put(a[9]).u(a[0]).u(a[1]).u(0).u(0);
      auto before = copyIn(a[0]);
      guest_.send(upload ? VIRTIO_GPU_CMD_TRANSFER_TO_HOST_3D : VIRTIO_GPU_CMD_TRANSFER_FROM_HOST_3D,
                  Context1, p);
      copyOut(a[0], before);
      break;
    }
    case SubmitCmd:
      submit(args(length));
      break;
    default:
      throw std::runtime_error("vtest command " + std::to_string(command));
    }
  }

  void create(std::vector<u32> a) {
    Packet p;
    p.raw(a.data(), 40).u(0).u(0);
    guest_.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_3D, 0, p);
    if (u64 size = a[10]) {
      FD file(memfd_create("vtest", MFD_CLOEXEC));
      check(file.n >= 0 && ftruncate(file.n, off_t(size)) == 0, "memfd");
      Shared s{size, guest_.allocate(size), Mapping(size, file.n)};
      guest_.send(VIRTIO_GPU_CMD_RESOURCE_ATTACH_BACKING, 0, backing(a[0], s.pages, size));
      shared_.insert_or_assign(a[0], std::move(s));
      char byte = 0, control[CMSG_SPACE(sizeof(int))]{};
      iovec iov{&byte, 1};
      msghdr message{};
      message.msg_iov = &iov;
      message.msg_iovlen = 1;
      message.msg_control = control;
      message.msg_controllen = sizeof(control);
      auto c = CMSG_FIRSTHDR(&message);
      c->cmsg_level = SOL_SOCKET;
      c->cmsg_type = SCM_RIGHTS;
      c->cmsg_len = CMSG_LEN(sizeof(int));
      memcpy(CMSG_DATA(c), &file.n, sizeof(int));
      check(sendmsg(fd_, &message, 0) == 1, "send memfd");
    }
    guest_.send(VIRTIO_GPU_CMD_CTX_ATTACH_RESOURCE, Context1, words({a[0], 0}));
  }

  Bytes copyIn(u32 id) {
    auto it = shared_.find(id);
    if (it == shared_.end())
      return {};
    auto &s = it->second;
    guest_.write(s.pages, s.client.data(), s.size);
    return guest_.read(s.pages, s.size);
  }
  // The client may already be writing elsewhere in the buffer, so only pass on
  // what the host changed.
  void copyOut(u32 id, const Bytes &before) {
    if (before.empty())
      return;
    auto &s = shared_.at(id);
    auto after = guest_.read(s.pages, s.size);
    for (size_t i = 0; i < after.size(); ++i)
      if (after[i] != before[i])
        s.client.data()[i] = after[i];
  }

  void submit(std::vector<u32> stream) {
    std::set<u32> touched;
    check(walk(stream,
               [&](Stream c) {
                 if (c.op == Op3D::Transfer)
                   touched.insert(c.args[0]);
                 else if (c.op == Op3D::CopyTransfer)
                   touched.insert({c.args[0], c.args[11]});
                 else if (c.op == Op3D::CreateObject && c.object == 9)
                   queries_[c.args[0]] = c.args[3];
                 else if (c.op == Op3D::GetQueryResult)
                   touched.insert(queries_[c.args[0]]);
                 else if (c.op == Op3D::GetMemoryInfo)
                   touched.insert(c.args[0]);
                 return true;
               }),
          "malformed stream from Mesa");
    std::map<u32, Bytes> before;
    for (u32 id : touched)
      before[id] = copyIn(id);
    Packet p;
    p.u(u32(stream.size() * 4)).u(0).raw(stream.data(), stream.size() * 4);
    guest_.send(VIRTIO_GPU_CMD_SUBMIT_3D, Context1, p);
    for (auto &[id, bytes] : before)
      copyOut(id, bytes);
    if (++streams_, every_ && streams_ % every_ == 0)
      restore();
  }

  void restore() {
    auto status = guest_.helper->control('S');
    check(status.find("\"ok\":true") != std::string::npos, "checkpoint: " + status);
    std::map<u32, Bytes> before;
    for (auto &[id, s] : shared_)
      before[id] = guest_.read(s.pages, s.size);
    guest_.start(); // Kills the previous helper.
    auto dir = guest_.directory();
    std::filesystem::rename(dir + "/virgl.save", dir + "/virgl.restore");
    auto a = guest_.helper->call(4);
    check(!a.status, "restore: " + std::string(a.data.begin(), a.data.end()));
    for (auto &[id, s] : shared_)
      check(before[id] == guest_.read(s.pages, s.size), "restore changed guest memory");
    ++restores_;
  }

  int fd_;
  Guest guest_;
  unsigned every_, streams_ = 0, restores_ = 0;
  std::map<u32, Shared> shared_;
  std::map<u32, u32> queries_;
};
} // namespace

int main(int argc, char **argv) try {
  if (argc < 5) {
    fputs("usage: bridge HELPER WORKDIR RESTORE_EVERY COMMAND [ARGS...]\n", stderr);
    return 2;
  }
  auto helper = std::filesystem::absolute(argv[1]).string();
  auto work = std::filesystem::absolute(argv[2]).string();
  std::filesystem::create_directories(work);
  auto path = work + "/vtest.sock";
  unlink(path.c_str());
  FD listener(socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0));
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  check(path.size() < sizeof(address.sun_path), "WORKDIR is too long for a socket");
  strcpy(address.sun_path, path.c_str());
  check(bind(listener.n, reinterpret_cast<sockaddr *>(&address), sizeof(address)) == 0 &&
            listen(listener.n, 16) == 0,
        "listen");
  pid_t app = fork();
  if (!app) {
    setenv("VTEST_SOCKET_NAME", path.c_str(), 1);
    setenv("LIBGL_ALWAYS_SOFTWARE", "1", 1); // Selects virpipe, not a software renderer.
    setenv("GALLIUM_DRIVER", "virpipe", 1);
    setenv("EGL_PLATFORM", "surfaceless", 1);
    setenv("MESA_SHADER_CACHE_DISABLE", "1", 1);
    setenv("__EGL_VENDOR_LIBRARY_FILENAMES", "/usr/share/glvnd/egl_vendor.d/50_mesa.json", 1);
    execvp(argv[4], argv + 4);
    perror(argv[4]);
    _exit(127);
  }
  // One helper per connection, as one VM would have.
  int sessions = 0, failed = 0, running = 0, result = -1;
  while (result < 0 || running) {
    pollfd p{listener.n, POLLIN, 0};
    if (result < 0 && poll(&p, 1, 50) > 0) {
      FD client(accept4(listener.n, nullptr, nullptr, SOCK_CLOEXEC));
      ++sessions;
      if (!fork()) {
        try {
          auto dir = work + "/vm" + std::to_string(sessions);
          Session(client.n, helper, dir, unsigned(atoi(argv[3]))).run();
          std::filesystem::remove_all(dir);
          _exit(0);
        } catch (const std::exception &error) {
          fprintf(stderr, "bridge: %s\n", error.what());
          _exit(1);
        }
      }
      ++running;
    }
    int status;
    pid_t pid = waitpid(-1, &status, result < 0 ? WNOHANG : 0);
    if (pid == app)
      result = WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
    else if (pid > 0)
      --running, failed += status != 0;
  }
  check(sessions > 0, "the application never used the virgl driver");
  check(!failed, "a session failed");
  return result;
} catch (const std::exception &error) {
  fprintf(stderr, "bridge: %s\n", error.what());
  return 1;
}
