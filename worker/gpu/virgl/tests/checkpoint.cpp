// Saves, kills and restores the helper, and checks what survives. Also what must
// not be saved or restored.
//
//   checkpoint HELPER WORKDIR
#include "guest.hpp"
#include <fstream>
#include <iterator>

using namespace vx;
using namespace vx::virgl;
using namespace vx::virgl::test;

namespace {
Bytes load(const std::string &path) {
  std::ifstream file(path, std::ios::binary);
  check(bool(file), "open " + path);
  return Bytes(std::istreambuf_iterator<char>(file), {});
}

class Machine {
public:
  Machine(const std::string &binary, const std::string &directory)
      : guest(binary, directory, 64ULL * MiB) {
    guest.start();
  }
  std::string path(const char *name) const { return guest.directory() + "/" + name; }
  void save() {
    auto reply = guest.helper->control('S');
    check(reply.starts_with("{\"ok\":true,"), "save: " + reply);
    check(!std::filesystem::exists(path("virgl.save.tmp")), "partial file is left behind");
  }
  void unsaved(const char *why) {
    auto reply = guest.helper->control('S');
    check(reply.starts_with("{\"ok\":false,") && reply.find(why) != std::string::npos,
          "a checkpoint should fail: " + reply);
    check(guest.helper->control('I').find("\"checkpointable\":false") != std::string::npos,
          "information about a blocked checkpoint");
  }
  Answer restore() { return guest.helper->call(4); }
  // The way a worker does it. RAM must come through untouched.
  void cycle() {
    save();
    guest.start();
    std::filesystem::rename(path("virgl.save"), path("virgl.restore"));
    auto before = load(path("ram.raw"));
    auto a = restore();
    check(!a.status && a.data.empty(), "restore: " + std::string(a.data.begin(), a.data.end()));
    check(before == load(path("ram.raw")), "the restore changed guest RAM");
  }
  u64 records() {
    auto info = guest.helper->control('I');
    auto at = info.find("\"journal_records\":");
    check(at != std::string::npos, "journal size: " + info);
    return std::stoull(info.substr(at + 18));
  }
  Guest guest;
};

constexpr u32 Edge = 256, ImageBytes = Edge * Edge * 4;

void image(Guest &g, u32 id, const Pages &pages, u32 ctx) {
  g.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_3D, 0, create(id, {Tex2D, RGBA8, Sampler, Edge, Edge}));
  g.send(VIRTIO_GPU_CMD_RESOURCE_ATTACH_BACKING, 0, backing(id, pages, ImageBytes));
  g.send(VIRTIO_GPU_CMD_CTX_ATTACH_RESOURCE, ctx, words({id, 0}));
}
const Box All{0, 0, 0, Edge, Edge, 1};

void contents(Machine &m) {
  auto &g = m.guest;
  for (u32 ctx : {1U, 2U})
    g.send(VIRTIO_GPU_CMD_CTX_CREATE, ctx, context());
  auto pages = g.allocate(ImageBytes);
  image(g, 1, pages, 1);

  // An upload whose source pages have changed since, then part of one through a
  // staging buffer with wide rows.
  auto first = noise(ImageBytes), stage = noise(ImageBytes), last = noise(ImageBytes);
  g.write(pages, first.data(), first.size());
  g.send(VIRTIO_GPU_CMD_TRANSFER_TO_HOST_3D, 1, transfer(1, All));
  auto staging = g.allocate(ImageBytes);
  g.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_3D, 0, create(2, {Buffer, R8, Staging, ImageBytes}));
  g.send(VIRTIO_GPU_CMD_RESOURCE_ATTACH_BACKING, 0, backing(2, staging, ImageBytes));
  g.send(VIRTIO_GPU_CMD_CTX_ATTACH_RESOURCE, 1, words({2, 0}));
  g.write(staging, stage.data(), stage.size());
  g.send(VIRTIO_GPU_CMD_SUBMIT_3D, 1,
         stream(op(Op3D::CopyTransfer, {1, 0, 0, 1024, 40960, 10, 20, 0, 30, 40, 1, 2, 4096, 1})));
  for (u32 y = 0; y < 40; ++y)
    std::copy_n(&stage[4096 + y * 1024], 120, &first[((20 + y) * Edge + 10) * 4]);
  g.write(pages, last.data(), last.size());
  g.write(staging, last.data(), last.size());

  // Buffers the renderer keeps in host memory, with and without pages.
  constexpr u32 Small = 10000;
  auto query = noise(Small), idle = noise(Small);
  auto live = g.allocate(Small), spare = g.allocate(Small);
  for (u32 id : {3U, 4U}) {
    g.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_3D, 0, create(id, {Buffer, R8, Custom, Small}));
    g.send(VIRTIO_GPU_CMD_RESOURCE_ATTACH_BACKING, 0, backing(id, id == 3 ? live : spare, Small));
  }
  g.write(live, query.data(), Small);
  g.write(spare, idle.data(), Small);
  g.send(VIRTIO_GPU_CMD_RESOURCE_DETACH_BACKING, 0, words({4, 0}));
  g.write(spare, last.data(), Small);

  // A context the renderer has disabled.
  g.send(VIRTIO_GPU_CMD_SUBMIT_3D, 2,
         stream(op(Op3D::Transfer, {9, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 0, 1})),
         VIRTIO_GPU_RESP_ERR_UNSPEC);

  for (int round = 0; round < 3; ++round) {
    m.cycle();
    g.write(pages, last.data(), last.size());
    g.send(VIRTIO_GPU_CMD_TRANSFER_FROM_HOST_3D, 1, transfer(1, All));
    check(g.read(pages, ImageBytes) == first, "image after a restore");
    check(g.read(live, Small) == query, "attached host buffer after a restore");
    g.send(VIRTIO_GPU_CMD_SUBMIT_3D, 2, stream({}), VIRTIO_GPU_RESP_ERR_UNSPEC);
    g.send(VIRTIO_GPU_CMD_SUBMIT_3D, 1, stream(op(Op3D::CreateSubContext, {7U + u32(round)})));
  }
  g.send(VIRTIO_GPU_CMD_RESOURCE_ATTACH_BACKING, 0, backing(4, spare, Small));
  check(g.read(spare, Small) == idle, "detached host buffer after a restore");

  // Nothing is kept for contexts and resources that are gone.
  check(m.records() > 10, "journal");
  for (u32 id : {1U, 2U, 3U, 4U})
    g.send(VIRTIO_GPU_CMD_RESOURCE_UNREF, 0, words({id, 0}));
  check(m.records() > 10, "journal of a live context");
  for (u32 ctx : {1U, 2U})
    g.send(VIRTIO_GPU_CMD_CTX_DESTROY, ctx, {});
  check(m.records() == 0, "journal of an empty device");
  m.cycle();
  check(!g.helper->call(3).status, "reset");
  for (auto &p : {pages, staging, live, spare})
    g.release(p);
}

void blocked(Machine &m) {
  auto &g = m.guest;
  // Too many uploads for the journal.
  constexpr u32 Wide = 2048, Bytes16M = Wide * Wide * 4;
  auto pages = g.allocate(Bytes16M);
  g.send(VIRTIO_GPU_CMD_CTX_CREATE, 1, context());
  g.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_3D, 0, create(1, {Tex2D, RGBA8, Sampler, Wide, Wide}));
  g.send(VIRTIO_GPU_CMD_RESOURCE_ATTACH_BACKING, 0, backing(1, pages, Bytes16M));
  auto upload = [&](int times) {
    while (times--)
      g.send(VIRTIO_GPU_CMD_TRANSFER_TO_HOST_3D, 0, transfer(1, {0, 0, 0, Wide, Wide, 1}));
  };
  upload(31);
  m.save();
  auto saved = load(m.path("virgl.save"));
  upload(1);
  m.unsaved("too much rendering");
  check(load(m.path("virgl.save")) == saved, "a failed checkpoint replaced the last one");
  upload(5);
  auto info = g.helper->control('I');
  check(info.find("\"journal_bytes\":" ) != std::string::npos && m.records() < 5, "journal is freed");
  // The loss spreads to a context that uses the resource and ends with both.
  g.send(VIRTIO_GPU_CMD_CTX_ATTACH_RESOURCE, 1, words({1, 0}));
  g.send(VIRTIO_GPU_CMD_RESOURCE_UNREF, 0, words({1, 0}));
  m.unsaved("too much rendering");
  g.send(VIRTIO_GPU_CMD_CTX_DESTROY, 1, {});
  m.save();

  // Query results in GPU memory that a replay cannot reproduce. The commands
  // themselves are invalid here, which does not matter to the check.
  for (auto [type, index, why] : {std::tuple{0U, ~0U, "availability"}, {2U, 0U, "GPU times"}}) {
    g.send(VIRTIO_GPU_CMD_CTX_CREATE, 1, context());
    auto p = words({u32(Op3D::CreateObject) | 9U << 8 | 4U << 16, 5, type, 0, 1});
    auto q = op(Op3D::GetQueryResultBuffer, {5, 1, 0, 0, 0, index});
    p.raw(q.data.data(), q.data.size());
    g.send(VIRTIO_GPU_CMD_SUBMIT_3D, 1, stream(p), VIRTIO_GPU_RESP_ERR_UNSPEC);
    m.unsaved(why);
    check(!g.helper->call(3).status, "reset");
    m.save();
  }
  g.release(pages);
}

void refused(Machine &m) {
  auto &g = m.guest;
  auto pages = g.allocate(ImageBytes);
  auto build = [&] {
    g.send(VIRTIO_GPU_CMD_CTX_CREATE, 1, context());
    image(g, 1, pages, 1);
    g.send(VIRTIO_GPU_CMD_TRANSFER_TO_HOST_3D, 1, transfer(1, All));
  };
  build();
  m.save();
  const auto good = load(m.path("virgl.save"));
  auto put = [&](const Bytes &data) {
    std::ofstream(m.path("virgl.restore"), std::ios::binary)
        .write(reinterpret_cast<const char *>(data.data()), std::streamsize(data.size()));
  };
  put(good);
  check(m.restore().status, "restore into a device in use");
  g.send(VIRTIO_GPU_CMD_TRANSFER_FROM_HOST_3D, 1, transfer(1, All)); // And it goes on.

  g.start();
  auto fails = [&](const Bytes &data, const char *what) {
    put(data);
    auto a = m.restore();
    std::string text(a.data.begin(), a.data.end());
    check(a.status && text.find(what) != std::string::npos,
          std::string("restore should fail with '") + what + "': " + text);
    // The device is empty and works.
    build();
    g.send(VIRTIO_GPU_CMD_RESOURCE_UNREF, 0, words({1, 0}));
    g.send(VIRTIO_GPU_CMD_CTX_DESTROY, 1, {});
  };
  auto bad = good;
  bad[good.size() / 2] ^= 1;
  fails(bad, "checksum");
  fails(Bytes(good.begin(), good.end() - 1), "checksum");
  fails({}, "invalid GPU file");
  auto sign = [&](Bytes data) {
    {
      Out out(m.path("other").c_str());
      out.raw(data.data(), data.size() - 32);
      out.finish();
    }
    return load(m.path("other"));
  };
  check(sign(good) == good, "checksum in the test");
  bad = good;
  bad[0] ^= 1;
  fails(sign(bad), "format");
  bad = good;
  bad[20] ^= 1; // The driver's name.
  fails(sign(bad), "needs its own");
  u64 identity;
  memcpy(&identity, &good[8], 8);
  const size_t code = 16 + identity + 8;
  bad = good;
  bad[code] ^= 1;
  fails(sign(bad), "in the replay");
  bad = good;
  bad[good.size() - 40] ^= 1; // The digest of the final state.
  fails(sign(bad), "different contexts");
  std::filesystem::remove(m.path("virgl.restore"));
  check(m.restore().status, "restore without a file");

  // The same RAM at other addresses.
  put(good);
  Helper other(g.binary(), g.directory());
  Packet hello;
  hello.u(1).put(Guest::Low).put(64ULL * MiB).put(0);
  check(!other.call(0, hello.data).status, "Hello");
  check(other.call(4).status, "restore with another memory layout");

  auto a = m.restore();
  check(!a.status, "restore after failures: " + std::string(a.data.begin(), a.data.end()));
  g.send(VIRTIO_GPU_CMD_TRANSFER_FROM_HOST_3D, 1, transfer(1, All));
}
} // namespace

int main(int argc, char **argv) try {
  if (argc != 3) {
    fputs("usage: checkpoint HELPER WORKDIR\n", stderr);
    return 2;
  }
  auto binary = std::filesystem::absolute(argv[1]).string();
  auto directory = std::filesystem::absolute(argv[2]).string();
  {
    Machine machine(binary, directory);
    contents(machine);
    blocked(machine);
    refused(machine);
  }
  std::filesystem::remove_all(directory);
  fputs("checkpoint: passed\n", stderr);
  return 0;
} catch (const std::exception &error) {
  fprintf(stderr, "checkpoint: %s\n", error.what());
  return 1;
}
