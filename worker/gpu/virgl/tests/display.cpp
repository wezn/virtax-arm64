// The optional monitor: the marker file, SET_SCANOUT and RESOURCE_FLUSH, pictures
// of guest-written and GPU-written resources, slow viewers and checkpoints.
//
//   display HELPER WORKDIR
#include "guest.hpp"
#include <chrono>
#include <fstream>
#include <iterator>
#include <poll.h>
#include <sys/stat.h>
#include <thread>

using namespace vx;
using namespace vx::virgl;
using namespace vx::virgl::test;

namespace {
using Clock = std::chrono::steady_clock;
constexpr u32 BGRX8 = 2;
constexpr u32 YTop = VIRTIO_GPU_RESOURCE_FLAG_Y_0_TOP;
const auto SetScanout = VIRTIO_GPU_CMD_SET_SCANOUT;
const auto Flush = VIRTIO_GPU_CMD_RESOURCE_FLUSH;

double seconds(Clock::time_point since) {
  return std::chrono::duration<double>(Clock::now() - since).count();
}
Bytes load(const std::string &path) {
  std::ifstream file(path, std::ios::binary);
  check(bool(file), "open " + path);
  return Bytes(std::istreambuf_iterator<char>(file), {});
}

struct Image {
  u32 id, format, width, height, flags;
  Pages pages;
  Bytes data; // What the guest uploaded.
};

class Machine {
public:
  Machine(const std::string &binary, const std::string &directory, bool monitor)
      : guest(binary, directory, 64ULL * MiB) {
    mark(monitor);
    guest.start();
  }
  std::string path(const char *name) const { return guest.directory() + "/" + name; }
  void mark(bool monitor) {
    std::filesystem::remove(path("virgl.display"));
    if (monitor)
      FD(open(path("virgl.display").c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600));
  }
  std::string info() { return guest.helper->control('I'); }
  void shows(u32 width, u32 height) {
    auto text = info();
    check(text.find("\"display\":{\"enabled\":true,\"width\":" + std::to_string(width) +
                    ",\"height\":" + std::to_string(height) + ",") != std::string::npos,
          "display information: " + text);
  }
  u64 number(const std::string &key) {
    auto text = info();
    auto at = text.find("\"" + key + "\":");
    check(at != std::string::npos, key + ": " + text);
    return std::stoull(text.substr(at + key.size() + 3));
  }
  void dark(const char *why) {
    auto reply = guest.helper->control('P');
    check(reply.starts_with("{\"ok\":false,") && reply.find(why) != std::string::npos,
          std::string("no picture because '") + why + "': " + reply.substr(0, 200));
  }
  void save() {
    auto reply = guest.helper->control('S');
    check(reply.starts_with("{\"ok\":true,"), "save: " + reply);
  }
  Answer restore(const Bytes &data) {
    std::ofstream(path("virgl.restore"), std::ios::binary)
        .write(reinterpret_cast<const char *>(data.data()), std::streamsize(data.size()));
    return guest.helper->call(4);
  }
  void cycle() {
    save();
    guest.start();
    auto before = load(path("ram.raw"));
    auto a = restore(load(path("virgl.save")));
    check(!a.status, "restore: " + std::string(a.data.begin(), a.data.end()));
    check(before == load(path("ram.raw")), "the restore changed guest RAM");
  }

  // Like a dumb buffer with Y_0_TOP, which Linux creates with the 2D command, or
  // like one of Mesa's without.
  Image image(u32 id, u32 format, u32 width, u32 height, u32 flags) {
    const u32 size = width * height * 4;
    Image i{id, format, width, height, flags, guest.allocate(size), noise(size)};
    if (flags && (format == BGRA8 || format == BGRX8))
      guest.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_2D, 0, words({id, format, width, height}));
    else
      guest.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_3D, 0,
                 words({id, Tex2D, format, Sampler | 2, width, height, 1, 1, 0, 0, flags, 0}));
    guest.send(VIRTIO_GPU_CMD_RESOURCE_ATTACH_BACKING, 0, backing(id, i.pages, size));
    upload(i);
    return i;
  }
  void upload(Image &i) {
    guest.write(i.pages, i.data.data(), i.data.size());
    if (i.flags)
      guest.send(VIRTIO_GPU_CMD_TRANSFER_TO_HOST_2D, 0,
                 words({0, 0, i.width, i.height}).put(0).u(i.id).u(0));
    else
      guest.send(VIRTIO_GPU_CMD_TRANSFER_TO_HOST_3D, 0,
                 transfer(i.id, {0, 0, 0, i.width, i.height, 1}));
  }
  void show(u32 id, u32 x, u32 y, u32 w, u32 h, u32 expected = OK) {
    guest.send(SetScanout, 0, words({x, y, w, h, 0, id}), expected);
  }
  void show(const Image &i) {
    show(i.id, 0, 0, i.width, i.height);
    guest.send(Flush, 0, words({0, 0, i.width, i.height, i.id, 0}));
  }
  Guest guest;
};

std::string ppm(u32 width, u32 height) {
  return "P6\n" + std::to_string(width) + " " + std::to_string(height) + "\n255\n";
}
// The expected picture of part of an image, by the names of its colors.
std::string expected(const Image &i, u32 x, u32 y, u32 w, u32 h) {
  std::array<u32, 3> at{};
  switch (i.format) {
  case 1: case 2: case 100: case 101:
    at = {2, 1, 0};
    break;
  case 3: case 4:
    at = {1, 2, 3};
    break;
  default:
    at = {0, 1, 2};
  }
  auto out = ppm(w, h);
  for (u32 row = y; row < y + h; ++row)
    for (u32 column = x; column < x + w; ++column)
      for (u32 c : at)
        out += char(i.data[(row * i.width + column) * 4 + c]);
  return out;
}
std::string expected(const Image &i) { return expected(i, 0, 0, i.width, i.height); }
// The same picture for a video encoder, from the definition of BT.601. Rounding
// in the helper's 8-bit arithmetic may move a sample by one step.
void encoded(const std::string &reply, const std::string &picture, u32 w, u32 h,
             const std::string &what) {
  const auto title = "NV12 " + std::to_string(w) + " " + std::to_string(h) + "\n";
  check(reply.starts_with(title) && reply.size() == title.size() + w * h * 3 / 2, "size of" + what);
  auto rgb = [&, start = ppm(w, h).size()](u32 x, u32 y, u32 c) {
    return double(Byte(picture[start + (y * w + x) * 3 + c]));
  };
  auto near = [&](size_t at, double value) {
    check(std::abs(Byte(reply[title.size() + at]) - value) <= 1.5,
          "sample " + std::to_string(at) + " of" + what);
  };
  for (u32 y = 0; y < h; ++y)
    for (u32 x = 0; x < w; ++x)
      near(y * w + x,
           16 + (65.481 * rgb(x, y, 0) + 128.553 * rgb(x, y, 1) + 24.966 * rgb(x, y, 2)) / 255);
  for (u32 y = 0; y < h; y += 2)
    for (u32 x = 0; x < w; x += 2) {
      double c[3];
      for (u32 k = 0; k < 3; ++k)
        c[k] = (rgb(x, y, k) + rgb(x + 1, y, k) + rgb(x, y + 1, k) + rgb(x + 1, y + 1, k)) / 4;
      near(w * h + y / 2 * w + x, 128 + (112 * c[2] - 74.203 * c[1] - 37.797 * c[0]) / 255);
      near(w * h + y / 2 * w + x + 1, 128 + (112 * c[0] - 93.786 * c[1] - 18.214 * c[2]) / 255);
    }
}

void marker(const std::string &binary, const std::string &directory) {
  Guest guest(binary, directory, MiB);
  const auto path = directory + "/virgl.display";
  auto refused = [&](const char *what) {
    Helper helper(binary, directory);
    auto a = helper.call(0, guest.hello().data);
    check(a.status && std::string(a.data.begin(), a.data.end()).find("virgl.display") !=
                          std::string::npos,
          std::string("a marker that is ") + what);
    std::filesystem::remove(path);
  };
  auto touch = [](const std::string &name, mode_t mode) {
    FD fd(open(name.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600));
    check(fd.n >= 0 && fchmod(fd.n, mode) == 0, "create " + name);
  };
  touch(path, 0600);
  std::ofstream(path) << "1";
  refused("not empty");
  touch(path, 0640);
  refused("not private");
  touch(directory + "/other", 0600);
  std::filesystem::create_symlink(directory + "/other", path);
  refused("a symbolic link");
  std::filesystem::create_directory(path);
  refused("a directory");
}

void headless(Machine &m) {
  auto &g = m.guest;
  auto info = g.send(VIRTIO_GPU_CMD_GET_DISPLAY_INFO, 0, {}, VIRTIO_GPU_RESP_OK_DISPLAY_INFO);
  check(info == Bytes(info.size()), "a headless device has no monitor");
  auto i = m.image(1, BGRX8, 64, 32, YTop);
  m.show(i);
  // As before the monitor existed, nothing looks at the rectangles.
  m.show(1, 60, 60, 60, 60);
  g.send(Flush, 0, words({60, 60, 60, 60, 1, 0}));
  m.show(9, 0, 0, 64, 32, BadResource);
  m.dark("not enabled");
  check(m.info().find("\"display\":{\"enabled\":false,\"width\":0,\"height\":0,") !=
            std::string::npos,
        "headless information");
  m.save();
  auto saved = load(m.path("virgl.save"));
  check(!memcmp(saved.data(), "VIRGL001", 8), "headless checkpoints keep their format");
  m.cycle();
}

void pictures(Machine &m) {
  auto &g = m.guest;
  auto info = g.send(VIRTIO_GPU_CMD_GET_DISPLAY_INFO, 0, {}, VIRTIO_GPU_RESP_OK_DISPLAY_INFO);
  auto monitor = words({0, 0, 1280, 720, 1, 0}).data;
  monitor.resize(info.size());
  check(info == monitor, "one monitor of 1280x720");
  m.dark("disconnected");
  m.shows(0, 0);

  // Every format, stored either way up.
  for (u32 format : {1U, 2U, 3U, 4U, 67U, 134U, 100U, 101U, 104U, 230U})
    for (u32 flags : {0U, YTop}) {
      auto what = " in format " + std::to_string(format) + ", flags " + std::to_string(flags);
      auto i = m.image(1, format, 61, 37, flags);
      m.show(i);
      const auto ram = load(m.path("ram.raw"));
      const auto records = m.number("journal_records"), bytes = m.number("journal_bytes");
      check(g.helper->control('P') == expected(i), "picture" + what);
      m.show(1, 7, 5, 40, 20);
      check(g.helper->control('P') == expected(i, 7, 5, 40, 20), "part of a picture" + what);
      encoded(g.helper->control('N'), expected(i, 7, 5, 40, 20), 40, 20, " video" + what);
      m.shows(40, 20);
      check(m.number("journal_records") == records && m.number("journal_bytes") == bytes,
            "a picture is in the journal");
      check(ram == load(m.path("ram.raw")), "a picture changed guest RAM");
      g.send(VIRTIO_GPU_CMD_RESOURCE_UNREF, 0, words({1, 0}));
      m.dark("disconnected");
      g.release(i.pages);
    }

  // The size of the monitor. Changes appear, and the count says so.
  auto a = m.image(1, BGRX8, 1280, 720, YTop), b = m.image(2, BGRX8, 1280, 720, 0);
  m.show(a);
  check(g.helper->control('P') == expected(a), "a full picture");
  encoded(g.helper->control('N'), expected(a), 1280, 720, " a full video picture");
  m.show(1, 0, 0, 1279, 720);
  check(g.helper->control('N').find("odd size") != std::string::npos, "video needs an even size");
  m.show(a);
  m.shows(1280, 720);
  auto flushes = m.number("flushes");
  a.data = noise(a.data.size());
  m.upload(a);
  g.send(Flush, 0, words({0, 0, 1280, 720, 1, 0}));
  g.send(Flush, 0, words({0, 0, 1280, 720, 2, 0})); // Not on the monitor.
  check(m.number("flushes") == flushes + 1, "flush count");
  check(g.helper->control('P') == expected(a), "an updated picture");

  // What the monitor cannot show leaves it as it is.
  m.show(9, 0, 0, 64, 64, BadResource);
  for (auto r : {std::array<u32, 4>{0, 0, 0, 720}, {0, 0, 1280, 0}, {1, 0, 1280, 720},
                 {0, 1, 1280, 720}, {0xffffffff, 0, 1, 1}, {0, 0xffffffff, 1, 1}})
    m.show(2, r[0], r[1], r[2], r[3], BadParameter);
  g.send(SetScanout, 0, words({0, 0, 1280, 720, 1, 2}), VIRTIO_GPU_RESP_ERR_INVALID_SCANOUT_ID);
  g.send(Flush, 0, words({1, 0, 1280, 720, 1, 0}), BadParameter);
  g.send(Flush, 0, words({0, 0, 1, 1, 9, 0}), BadResource);
  for (auto shape : {Shape{Tex2D, R8, Sampler, 64, 64}, {Tex2DArray, BGRX8, Sampler, 64, 64, 1, 2},
                     {Buffer, R8, Vertex, 4096}, {Tex2D, BGRX8, 2, 64, 64, 1, 1, 1, 4}}) {
    g.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_3D, 0, create(3, shape));
    m.show(3, 0, 0, 64, 1, BadParameter);
    g.send(VIRTIO_GPU_CMD_RESOURCE_UNREF, 0, words({3, 0}));
  }
  check(g.helper->control('P') == expected(a), "the picture after refused requests");

  // Written by the GPU: a blit to the other orientation, then a cleared target.
  // The scissor matters. Without it, and in RESOURCE_COPY_REGION, virglrenderer 1.0
  // copies the texture as it is, upside down if only one of the two has Y_0_TOP.
  g.send(VIRTIO_GPU_CMD_CTX_CREATE, 1, context());
  for (u32 id : {1U, 2U})
    g.send(VIRTIO_GPU_CMD_CTX_ATTACH_RESOURCE, 1, words({id, 0}));
  m.show(b);
  check(g.helper->control('P') == expected(b), "the second buffer");
  g.send(VIRTIO_GPU_CMD_SUBMIT_3D, 1,
         stream(op(Op3D(16), {0xf | 1 << 10, 0, 1280 | 720 << 16, 2, 0, BGRX8, 0, 0, 0, 1280, 720, 1,
                              1, 0, BGRX8, 0, 0, 0, 1280, 720, 1})));
  check(g.helper->control('P') == expected(a), "a blit on the GPU");
  auto draw = words({u32(Op3D::CreateObject) | 8U << 8 | 5U << 16, 5, 2, BGRX8, 0, 0});
  for (auto &p : {op(Op3D(5), {1, 0, 5}),
                  op(Op3D(7), {4, std::bit_cast<u32>(1.0F), std::bit_cast<u32>(0.6F),
                               std::bit_cast<u32>(0.2F), 0, 0, 0, 0})})
    draw.raw(p.data.data(), p.data.size());
  g.send(VIRTIO_GPU_CMD_SUBMIT_3D, 1, stream(draw));
  auto orange = ppm(1280, 720);
  for (u32 i = 0; i < 1280 * 720; ++i)
    orange += "\xff\x99\x33";
  check(g.helper->control('P') == orange, "a render target");

  // Off, by a request with a size as Linux sends it, and by a reset.
  m.show(0, 0, 0, 1280, 720);
  m.dark("disconnected");
  m.shows(0, 0);
  m.show(b);
  check(!g.helper->call(3).status, "reset");
  m.dark("disconnected");
  g.release(a.pages);
  g.release(b.pages);

  g.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_2D, 0, words({1, BGRX8, 2560, 1440}));
  m.show(1, 0, 0, 2560, 1440);
  m.dark("larger than 8 MiB");
  m.show(1, 0, 0, 1920, 1080);
  check(g.helper->control('P').size() == ppm(1920, 1080).size() + 1920 * 1080 * 3, "1080p");
  check(g.helper->control('N').size() == 15 + 1920 * 1080 * 3 / 2, "1080p video");
  check(!g.helper->call(3).status, "reset");
}

int connectTo(const std::string &path) {
  int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  strcpy(address.sun_path, path.c_str());
  check(connect(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) == 0, "connect");
  return fd;
}

void viewers(Machine &m) {
  auto &g = m.guest;
  auto i = m.image(1, BGRX8, 1280, 720, YTop);
  m.show(i);
  const auto picture = expected(i);

  // Viewers that ask and never read. Rendering and other commands go on.
  std::vector<FD> slow;
  auto start = Clock::now();
  for (int k = 0; k < 4; ++k) {
    slow.emplace_back(connectTo(m.path("virgl.ctrl")));
    check(sendAll(slow.back().n, "P", 1), "slow viewer");
    pollfd p{slow.back().n, POLLIN, 0};
    check(poll(&p, 1, 2000) == 1, "a slow viewer gets data");
  }
  m.dark("too many viewers");
  for (int k = 0; k < 50; ++k)
    m.upload(i);
  m.save();
  m.shows(1280, 720);
  check(seconds(start) < 3, "slow viewers hold up the device");
  // They are dropped, however slowly they read.
  std::this_thread::sleep_for(std::chrono::milliseconds(5500) - (Clock::now() - start));
  check(g.helper->control('P') == picture, "a picture after slow viewers");
  slow.clear();

  // A busy guest and several viewers at once.
  std::atomic<bool> done = false;
  std::atomic<int> good = 0;
  std::vector<std::thread> readers;
  for (int k = 0; k < 3; ++k)
    readers.emplace_back([&] {
      try {
        for (int n = 0; n < 10; ++n)
          good += g.helper->control('P') == picture;
      } catch (const std::exception &) {
      }
    });
  std::thread waiter([&] {
    for (auto &r : readers)
      r.join();
    done = true;
  });
  int flushes = 0;
  for (; !done; ++flushes)
    g.send(Flush, 0, words({0, 0, 1280, 720, 1, 0}));
  waiter.join();
  check(good == 30, "pictures from a busy device: " + std::to_string(good));
  check(flushes > 100, "eager viewers hold up the device: " + std::to_string(flushes));

  // The GL thread is stuck in half a request.
  u32 header[] = {2, sizeof(virtio_gpu_update_cursor)};
  g.helper->put(header, sizeof(header));
  start = Clock::now();
  m.dark("busy");
  check(seconds(start) > 1 && seconds(start) < 4, "time to give up on a picture");
  g.helper->put(Bytes(header[1]).data(), header[1]);
  check(!g.helper->answer().status, "the rest of the request");
  check(g.helper->control('P') == picture, "a picture after a delay");
  check(!g.helper->call(3).status, "reset");
  g.release(i.pages);
}

void checkpoints(Machine &m) {
  auto &g = m.guest;
  m.cycle(); // An empty device.
  m.dark("disconnected");
  auto a = m.image(1, BGRX8, 1280, 720, YTop), b = m.image(2, BGRX8, 800, 600, 0);
  auto c = m.image(3, BGRA8, 64, 64, YTop);
  // The last assignment counts, not the order of the resources.
  m.show(a);
  m.show(b);
  m.show(a);
  // The pages have changed since the upload.
  g.write(a.pages, noise(a.data.size()).data(), a.data.size());
  for (int round = 0; round < 2; ++round) {
    m.cycle();
    m.shows(1280, 720);
    check(g.helper->control('P') == expected(a), "the picture after a restore");
  }
  // To another resource that lives on, while the first one goes.
  m.show(2, 10, 20, 300, 200);
  g.send(VIRTIO_GPU_CMD_RESOURCE_UNREF, 0, words({1, 0}));
  m.cycle();
  m.shows(300, 200);
  check(g.helper->control('P') == expected(b, 10, 20, 300, 200), "the other resource");
  const auto shown = load(m.path("virgl.save"));
  check(!memcmp(shown.data(), "VIRGL002", 8), "checkpoint format");

  // Off, with the resources still there.
  m.show(0, 0, 0, 0, 0);
  m.cycle();
  m.dark("disconnected");
  // Off, because the shown resource is gone and its ID is in use again.
  m.show(c);
  g.send(VIRTIO_GPU_CMD_RESOURCE_UNREF, 0, words({3, 0}));
  g.release(c.pages);
  c = m.image(3, BGRA8, 64, 64, YTop);
  m.cycle();
  m.dark("disconnected");

  // Damaged assignments and devices of the other kind.
  auto sign = [&](Bytes data) {
    {
      Out out(m.path("other").c_str());
      out.raw(data.data(), data.size() - 32);
      out.finish();
    }
    return load(m.path("other"));
  };
  auto fails = [&](const Bytes &data, const char *what) {
    auto r = m.restore(data);
    std::string text(r.data.begin(), r.data.end());
    check(r.status && text.find(what) != std::string::npos,
          std::string("restore should fail with '") + what + "': " + text);
    check(m.number("resources") == 0, "a failed restore leaves resources");
  };
  g.start();
  for (auto [field, value] : {std::pair{0, 77U}, {1, 501U}, {3, 0U}}) {
    auto bad = shown;
    memcpy(&bad[bad.size() - 32 - 40 + size_t(field) * 8], &value, 4);
    fails(sign(bad), "unusable resource");
  }
  m.dark("disconnected");
  m.mark(false);
  g.start();
  fails(shown, "needs virgl.display");
  g.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_2D, 0, words({1, BGRX8, 64, 64}));
  m.save();
  const auto plain = load(m.path("virgl.save"));
  m.mark(true);
  g.start();
  fails(plain, "without virgl.display");
  auto r = m.restore(shown);
  check(!r.status, "restore after failures: " + std::string(r.data.begin(), r.data.end()));
  check(g.helper->control('P') == expected(b, 10, 20, 300, 200), "the picture after failures");
}
} // namespace

int main(int argc, char **argv) try {
  if (argc != 3) {
    fputs("usage: display HELPER WORKDIR\n", stderr);
    return 2;
  }
  auto binary = std::filesystem::absolute(argv[1]).string();
  auto directory = std::filesystem::absolute(argv[2]).string();
  marker(binary, directory);
  {
    Machine machine(binary, directory, false);
    headless(machine);
  }
  {
    Machine machine(binary, directory, true);
    pictures(machine);
    viewers(machine);
    checkpoints(machine);
  }
  std::filesystem::remove_all(directory);
  fputs("display: passed\n", stderr);
  return 0;
} catch (const std::exception &error) {
  fprintf(stderr, "display: %s\n", error.what());
  return 1;
}
