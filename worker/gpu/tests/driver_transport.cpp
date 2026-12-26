// Link against the guest driver. No GPU, privileges or external server needed.
#ifdef NDEBUG
#undef NDEBUG
#endif
#include "../guest/client.hpp"
#include "../wire.hpp"
#include <cuda.h>
#include <cassert>
#include <cstdlib>
#include <sys/un.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

using namespace vx;
namespace {
constexpr unsigned threads = 8, rounds = 20;
int call(Op op, const void *p = nullptr, size_t n = 0, void *out = nullptr,
         size_t *size = nullptr) {
  return vxGpuCall(static_cast<unsigned>(op), p, n, out, size);
}

void waitFor(pid_t child) {
  int status;
  assert(waitpid(child, &status, 0) == child && WIFEXITED(status) && !WEXITSTATUS(status));
}

Bytes upload() {
  Packet p;
  p.put(Base + 128);
  p.data.resize(sizeof(u64) + Transfer);
  for (size_t i = sizeof(u64); i < p.data.size(); ++i)
    p.data[i] = Byte(i * 13 + i / 8192);
  return std::move(p.data);
}

void client() {
  assert(call(Op::Gl, nullptr, 1) == CUDA_ERROR_INVALID_VALUE);
  assert(call(Op::Gl, "x", MaxMessage + 1) == CUDA_ERROR_INVALID_VALUE);
  assert(call(static_cast<Op>(999)) == CUDA_ERROR_INVALID_VALUE);
  u64 data = 123;
  size_t size = sizeof data;
  assert(call(Op::Gl, &data, size, &data, &size) == 0 && data == 321 && size == 8);
  assert(call(Op::Open) == 0);
  assert(call(Op::Sync) == CUDA_ERROR_INVALID_HANDLE);
  size = 1;
  assert(call(Op::Gl, nullptr, 0, &data, &size) == CUDA_ERROR_INVALID_VALUE);
  assert(data == 321 && size == 8);
  auto bytes = upload();
  assert(call(Op::Upload, bytes.data(), bytes.size()) == CUDA_SUCCESS);

  std::vector<std::thread> workers;
  for (u64 i = 0; i < threads; ++i) {
    workers.emplace_back([i] {
      for (u64 j = 0; j < rounds; ++j) {
        u64 value = i * rounds + j, reply = 0;
        size_t n = sizeof reply;
        assert(call(Op::Gl, &value, sizeof value, &reply, &n) == 0);
        assert(n == sizeof reply && reply == ~value);
      }
    });
  }
  for (auto &t : workers)
    t.join();
  pid_t child = fork();
  assert(child >= 0);
  if (!child) {
    assert(call(Op::Sync) == 0);
    return;
  }
  waitFor(child);
  assert(call(Op::Sync) == 0);
}

struct Peer {
  int listener, fd = -1;
  u64 session = 0, sequence = 1;
  ~Peer() { close(fd); }
  void acceptNext() {
    if (fd >= 0)
      close(fd);
    fd = accept(listener, nullptr, nullptr);
    assert(fd >= 0);
  }
  void header(Op op, size_t size) {
    Header h{};
    assert(receiveAll(fd, &h, sizeof h));
    if (!session)
      session = h.session;
    assert(h.magic == Magic && h.op == op && h.size == size && !h.reserved);
    assert(session && h.session == session && h.sequence == sequence);
  }
  u64 read(Op op, size_t size = 0) {
    header(op, size);
    u64 data = 0;
    assert(size <= sizeof data && receiveAll(fd, &data, size));
    return data;
  }
  void reply(u32 status = 0, u32 size = 0, u64 data = 0) {
    Reply h{Magic, status, sequence++, size, 0};
    assert(sendAll(fd, &h, sizeof h) && sendAll(fd, &data, size));
  }
};

void server(int listener) {
  Peer peer{listener};
  peer.acceptNext();
  peer.read(Op::Open);
  // Lose the Open reply. Replay must retain the same random ID.
  peer.acceptNext();
  peer.read(Op::Open);
  peer.reply();
  assert(peer.read(Op::Gl, 8) == 123);
  Reply partial{Magic, 0, 2, 8, 0};
  assert(sendAll(peer.fd, &partial, sizeof partial) && sendAll(peer.fd, "abc", 3));
  peer.acceptNext();
  assert(peer.read(Op::Gl, 8) == 123);
  peer.reply(0, 8, 321);
  peer.read(Op::Sync);
  peer.reply(CUDA_ERROR_INVALID_HANDLE);
  peer.read(Op::Gl);
  peer.reply(0, 8, 123);
  // Lose most of an upload, then lose the acknowledgment after receiving
  // all of it. Only an exact replay is safe in either case.
  auto expected = upload();
  Bytes data(expected.size());
  auto readUpload = [&](size_t bytes) {
    peer.header(Op::Upload, expected.size());
    assert(receiveAll(peer.fd, data.data(), bytes));
    assert(!memcmp(data.data(), expected.data(), bytes));
  };
  readUpload(8192);
  peer.acceptNext();
  readUpload(expected.size());
  partial = Reply{Magic, 0, peer.sequence, 0, 0};
  assert(sendAll(peer.fd, &partial, sizeof partial - 1));
  peer.acceptNext();
  readUpload(expected.size());
  peer.reply();
  for (unsigned j = 0; j < threads * rounds; ++j) {
    auto data = peer.read(Op::Gl, 8);
    peer.reply(0, 8, ~data);
  }
  Peer child{listener};
  child.acceptNext();
  child.read(Op::Open);
  assert(child.session != peer.session);
  child.reply();
  child.read(Op::Sync);
  child.reply();
  child.read(Op::Close);
  child.reply();
  peer.read(Op::Sync);
  peer.reply();
  peer.read(Op::Close);
  peer.reply();
}
} // namespace

int main() {
  alarm(20);
  char dir[] = "/tmp/vx-driver-XXXXXX";
  assert(mkdtemp(dir));
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  strcpy(address.sun_path, (std::string(dir) + "/gpu").c_str());
  int listener = socket(AF_UNIX, SOCK_STREAM, 0);
  assert(listener >= 0 && !bind(listener, reinterpret_cast<sockaddr *>(&address), sizeof address));
  assert(!listen(listener, 8) && !setenv("VIRTAX_GPU_SOCKET", address.sun_path, 1));
  pid_t child = fork();
  assert(child >= 0);
  if (!child) {
    close(listener);
    client();
    return 0;
  }
  server(listener);
  waitFor(child);
  // An explicitly rejected Open leaves no ambiguous operation. The next
  // initialization can try again, but a closed session stays closed.
  child = fork();
  assert(child >= 0);
  if (!child) {
    close(listener);
    assert(cuInit(0) == CUDA_ERROR_OUT_OF_MEMORY);
    assert(cuInit(0) == CUDA_SUCCESS);
    assert(call(Op::Close) == CUDA_SUCCESS);
    assert(cuInit(0) == CUDA_ERROR_DEINITIALIZED);
    return 0;
  }
  {
    Peer first{listener}, second{listener};
    first.acceptNext();
    first.read(Op::Open);
    first.reply(CUDA_ERROR_OUT_OF_MEMORY);
    second.acceptNext();
    second.read(Op::Open);
    assert(second.session != first.session);
    second.reply();
    second.read(Op::Close);
    second.reply();
  }
  waitFor(child);
  for (Reply invalid : {Reply{Magic, 0, 3, 0, 0}, Reply{Magic, 0, 2, MaxMessage + 1, 0},
                        Reply{Magic, 1, 2, 4, 0}, Reply{Magic, 0, 2, 0, 1}}) {
    child = fork();
    assert(child >= 0);
    if (!child) {
      close(listener);
      assert(call(Op::Sync) == CUDA_ERROR_UNKNOWN);
      assert(call(Op::Sync) == CUDA_ERROR_DEINITIALIZED);
      return 0;
    }
    Peer peer{listener};
    peer.acceptNext();
    peer.read(Op::Open);
    peer.reply();
    peer.read(Op::Sync);
    assert(sendAll(peer.fd, &invalid, sizeof invalid));
    waitFor(child);
  }
  close(listener);
  unlink(address.sun_path);
  rmdir(dir);
}
