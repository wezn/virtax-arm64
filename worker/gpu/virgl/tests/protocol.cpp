// The VMM protocol, malformed guest requests and transfers in every format, on
// the real renderer.
//
//   protocol HELPER WORKDIR
#include "../layout.hpp"
#include "../stream.hpp"
#include "guest.hpp"
#include <functional>
#include <random>

using namespace vx;
using namespace vx::virgl;
using namespace vx::virgl::test;

namespace {
constexpr u32 Sampler = 1U << 3, Vertex = 1U << 4, Custom = 1U << 17, Staging = 1U << 19;
constexpr u32 BGRA8 = 1, R8 = 64, RGBA8 = 67;
constexpr u32 BadParameter = VIRTIO_GPU_RESP_ERR_INVALID_PARAMETER;
constexpr u32 BadResource = VIRTIO_GPU_RESP_ERR_INVALID_RESOURCE_ID;
constexpr u32 BadContext = VIRTIO_GPU_RESP_ERR_INVALID_CONTEXT_ID;
constexpr u32 Unspecified = VIRTIO_GPU_RESP_ERR_UNSPEC;
constexpr u32 Full = VIRTIO_GPU_RESP_ERR_OUT_OF_MEMORY;
constexpr u32 OK = VIRTIO_GPU_RESP_OK_NODATA;

std::mt19937 generator(1);
Bytes noise(size_t size) {
  Bytes data(size);
  for (auto &b : data)
    b = Byte(generator());
  return data;
}

struct Shape {
  u32 target, format, bind, width, height = 1, depth = 1, layers = 1, levels = 1, samples = 0;
};
// The body of RESOURCE_CREATE_3D.
Packet create(u32 id, const Shape &s) {
  return words({id, s.target, s.format, s.bind, s.width, s.height, s.depth, s.layers, s.levels - 1,
                s.samples, 0, 0});
}
Packet transfer(u32 id, const Box &b, u64 offset = 0, u32 level = 0, u32 stride = 0, u32 layer = 0) {
  return words({b.x, b.y, b.z, b.w, b.h, b.d}).put(offset).u(id).u(level).u(stride).u(layer);
}
Packet context(u32 length = 4) {
  Packet p = words({length, 0});
  Bytes name(64, 'a');
  return p.raw(name.data(), name.size());
}
Packet stream(const Packet &commands) {
  return words({u32(commands.data.size()), 0}).raw(commands.data.data(), commands.data.size());
}
Packet op(Op3D code, std::initializer_list<u32> args) {
  auto p = words({u32(code) | u32(args.size()) << 16});
  for (u32 a : args)
    p.u(a);
  return p;
}

void hello(const std::string &binary, const std::string &directory) {
  Guest guest(binary, directory, MiB);
  const u64 low = Guest::Low, high = Guest::High;
  auto attempt = [&](const Packet &p, bool good, const char *what) {
    Helper helper(binary, directory);
    auto a = helper.call(0, p.data);
    check(good == !a.status && good == a.data.empty(), std::string("Hello ") + what);
    if (good) {
      check(helper.call(0, p.data).status, "repeated Hello");
    } else {
      check(helper.call(1, context().data).status, "command after a failed Hello");
    }
    check(helper.finish() == 0, "exit status after the end of input");
  };
  auto regions = [](std::initializer_list<std::array<u64, 3>> list) {
    auto p = words({u32(list.size())});
    for (auto &r : list)
      p.put(r[0]).put(r[1]).put(r[2]);
    return p;
  };
  attempt(guest.hello(), true, "with two regions");
  attempt({}, false, "without a payload");
  attempt(regions({}), false, "without regions");
  attempt(words({65}), false, "with too many regions");
  attempt(guest.hello().u(0), false, "with trailing bytes");
  attempt(regions({{low, 0, 0}}), false, "with an empty region");
  attempt(regions({{low + 1, MiB, 0}}), false, "with an unaligned address");
  attempt(regions({{low, MiB, 512}}), false, "with an unaligned offset");
  attempt(regions({{low, 3 * MiB, 0}}), false, "beyond the end of RAM");
  attempt(regions({{low, 4096, ~4095ULL}}), false, "with a wrapping offset");
  attempt(regions({{~4095ULL, 8192, 0}}), false, "with a wrapping address");
  attempt(regions({{low, MiB, 0}, {low + 4096, MiB, MiB}}), false, "with overlapping addresses");
  attempt(regions({{low, MiB, 0}, {high, MiB, 4096}}), false, "with overlapping offsets");

  auto ram = directory + "/ram.raw", real = directory + "/real.raw";
  std::filesystem::rename(ram, real);
  attempt(guest.hello(), false, "without ram.raw");
  std::filesystem::create_symlink(real, ram);
  attempt(guest.hello(), false, "with a symbolic link");
  std::filesystem::remove(ram);
  std::filesystem::rename(real, ram);
}

void framing(const std::string &binary, const std::string &directory) {
  Guest guest(binary, directory, MiB);
  {
    Helper helper(binary, directory);
    check(helper.call(3).status && helper.call(1).status, "command before Hello");
    check(helper.finish() == 0, "exit status without a Hello");
  }
  guest.start();
  auto &h = *guest.helper;
  check(h.call(99).status, "unknown command");
  check(h.call(3, Bytes(4)).status, "Reset with a payload");
  check(h.call(2, Bytes(8)).status, "short cursor command");
  auto a = h.call(2, Bytes(sizeof(virtio_gpu_update_cursor)));
  check(!a.status && a.data.empty(), "cursor command");
  a = h.call(1);
  u32 code = 0;
  check(!a.status && a.data.size() == sizeof(virtio_gpu_ctrl_hdr), "empty control request");
  memcpy(&code, a.data.data(), 4);
  check(code == Unspecified, "empty control request answer");
  auto info = h.control('I');
  check(info.starts_with("{\"ok\":true,") && info.ends_with("}"), "control socket: " + info);
  check(info.find("NVIDIA") != std::string::npos, "renderer: " + info);
  check(h.control('x').starts_with("{\"ok\":false,"), "unknown control command");
  u32 large[] = {1, MaxMessage + 1};
  h.put(large, sizeof(large));
  check(h.finish() == 1, "exit status after an oversized request");

  guest.start();
  u32 partial[] = {1, 100, 0};
  guest.helper->put(partial, sizeof(partial));
  check(guest.helper->finish() == 1, "exit status after a truncated request");
}

void requests(Guest &g) {
  auto display = g.send(VIRTIO_GPU_CMD_GET_DISPLAY_INFO, 0, {}, VIRTIO_GPU_RESP_OK_DISPLAY_INFO);
  check(display.size() == sizeof(virtio_gpu_resp_display_info) - sizeof(virtio_gpu_ctrl_hdr) &&
            display == Bytes(display.size()),
        "no scanout is active");
  for (u32 i : {0U, 1U}) {
    auto info = g.send(VIRTIO_GPU_CMD_GET_CAPSET_INFO, 0, words({i, 0}),
                       VIRTIO_GPU_RESP_OK_CAPSET_INFO);
    u32 f[4];
    check(info.size() == sizeof(f), "capability set information");
    memcpy(f, info.data(), sizeof(f));
    check(f[0] == i + 1 && f[2] > 0, "capability set identity");
    auto caps = g.send(VIRTIO_GPU_CMD_GET_CAPSET, 0, words({f[0], f[1]}), VIRTIO_GPU_RESP_OK_CAPSET);
    check(caps.size() == f[2], "capability set size");
    g.send(VIRTIO_GPU_CMD_GET_CAPSET, 0, words({f[0], f[1] + 1}), BadParameter);
  }
  g.send(VIRTIO_GPU_CMD_GET_CAPSET_INFO, 0, words({2, 0}), BadParameter);
  g.send(VIRTIO_GPU_CMD_GET_CAPSET, 0, words({3, 0}), BadParameter);
  for (u32 type : {0U, 0xffffffffU, u32(VIRTIO_GPU_CMD_GET_EDID),
                   u32(VIRTIO_GPU_CMD_RESOURCE_ASSIGN_UUID),
                   u32(VIRTIO_GPU_CMD_RESOURCE_CREATE_BLOB), u32(VIRTIO_GPU_CMD_RESOURCE_MAP_BLOB)})
    g.send(type, 0, Packet(words({1, 1, 1, 1, 1, 1, 1, 1})), Unspecified);

  // Contexts.
  g.send(VIRTIO_GPU_CMD_CTX_CREATE, 0, context(), BadParameter);
  g.send(VIRTIO_GPU_CMD_CTX_CREATE, 1, context(65), BadParameter);
  g.send(VIRTIO_GPU_CMD_CTX_CREATE, 1, words({0}), BadParameter);
  g.send(VIRTIO_GPU_CMD_CTX_CREATE, 1, context(64));
  g.send(VIRTIO_GPU_CMD_CTX_CREATE, 1, context(), BadContext);
  g.send(VIRTIO_GPU_CMD_CTX_DESTROY, 2, {}, BadContext);
  for (u32 id = 2; id <= 256; ++id)
    g.send(VIRTIO_GPU_CMD_CTX_CREATE, id * 1000, context());
  g.send(VIRTIO_GPU_CMD_CTX_CREATE, 7, context(), Full);
  for (u32 id = 2; id <= 256; ++id)
    g.send(VIRTIO_GPU_CMD_CTX_DESTROY, id * 1000, {});

  // Resources.
  const Shape image{Tex2D, RGBA8, Sampler, 64, 64};
  auto make = [&](u32 id, const Shape &s, u32 expected = OK) {
    g.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_3D, 0, create(id, s), expected);
  };
  make(0, image, BadResource);
  make(1, image);
  make(1, image, BadResource);
  make(2, {Tex2D, 0, Sampler, 64, 64}, BadParameter);
  make(2, {Tex2D, 100000, Sampler, 64, 64}, BadParameter);
  make(2, {99, RGBA8, Sampler, 64, 64}, BadParameter);
  make(2, {Tex2D, RGBA8, Sampler, 0, 64}, BadParameter);
  make(2, {Tex2D, RGBA8, Sampler, 0xffffffff, 0xffffffff}, BadParameter);
  make(2, {Tex2D, RGBA8, Sampler, 64, 64, 1, 1, 40}, BadParameter);
  make(2, {Tex3D, RGBA8, Sampler, 16384, 16384, 16384}, BadParameter);
  // Eight GiB in total, however it is divided.
  u32 last = 100;
  for (; last < 120; ++last) {
    Packet p = create(last, {Tex2D, 31, Sampler, 8192, 8192});
    try {
      g.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_3D, 0, p, Full);
      break;
    } catch (const std::runtime_error &) {
    }
  }
  check(last == 107, "storage limit after " + std::to_string(last - 100) + " GiB");
  while (last-- > 100)
    g.send(VIRTIO_GPU_CMD_RESOURCE_UNREF, 0, words({last, 0}));
  g.send(VIRTIO_GPU_CMD_RESOURCE_UNREF, 0, words({2, 0}), BadResource);
  g.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_2D, 0, words({2, BGRA8, 64, 64}));
  g.send(VIRTIO_GPU_CMD_SET_SCANOUT, 0, words({0, 0, 64, 64, 0, 2}));
  g.send(VIRTIO_GPU_CMD_SET_SCANOUT, 0, words({0, 0, 64, 64, 1, 2}),
         VIRTIO_GPU_RESP_ERR_INVALID_SCANOUT_ID);
  g.send(VIRTIO_GPU_CMD_RESOURCE_FLUSH, 0, words({0, 0, 64, 64, 2, 0}));
  g.send(VIRTIO_GPU_CMD_RESOURCE_FLUSH, 0, words({0, 0, 64, 64, 3, 0}), BadResource);

  // Backing pages.
  auto attach = [&](Packet p, u32 expected) {
    g.send(VIRTIO_GPU_CMD_RESOURCE_ATTACH_BACKING, 0, p, expected);
  };
  auto entry = [](u64 address, u32 length) { return words({1, 1}).put(address).u(length).u(0); };
  const u64 end = Guest::Low + 128 * u64(MiB);
  attach(words({3, 0}), BadResource);
  attach(words({1, 0}), BadParameter);
  attach(words({1, 1}), BadParameter);
  attach(words({1, 0xffffffff}), BadParameter);
  attach(entry(0, 4096), BadParameter);
  attach(entry(Guest::Low - 1, 4096), BadParameter);
  attach(entry(end - 4096, 4097), BadParameter);
  attach(entry(~0ULL, 4096), BadParameter);
  attach(entry(Guest::Low, 0), BadParameter);
  g.send(VIRTIO_GPU_CMD_RESOURCE_DETACH_BACKING, 0, words({1, 0}), Unspecified);
  auto pages = g.allocate(64 * 64 * 4);
  attach(backing(1, pages, 64 * 64 * 4), OK);
  attach(backing(1, pages, 64 * 64 * 4), Unspecified);

  // Transfers.
  auto to = [&](u32 ctx, Packet p, u32 expected = OK) {
    g.send(VIRTIO_GPU_CMD_TRANSFER_TO_HOST_3D, ctx, p, expected);
    g.send(VIRTIO_GPU_CMD_TRANSFER_FROM_HOST_3D, ctx, p, expected);
  };
  const Box all{0, 0, 0, 64, 64, 1};
  to(1, transfer(1, all), BadResource); // Not attached to the context.
  g.send(VIRTIO_GPU_CMD_CTX_ATTACH_RESOURCE, 1, words({9, 0}), BadResource);
  g.send(VIRTIO_GPU_CMD_CTX_ATTACH_RESOURCE, 9, words({1, 0}), BadContext);
  for (u32 i = 0; i < 2; ++i)
    g.send(VIRTIO_GPU_CMD_CTX_ATTACH_RESOURCE, 1, words({1, 0}));
  to(1, transfer(1, all));
  to(0, transfer(1, all));
  to(9, transfer(1, all), BadContext);
  to(1, transfer(9, all), BadResource);
  to(1, transfer(2, all), BadResource);
  to(0, transfer(2, all), BadParameter); // No backing.
  to(1, transfer(1, {0, 0, 0, 65, 64, 1}), BadParameter);
  to(1, transfer(1, {0xffffffff, 0, 0, 2, 1, 1}), BadParameter);
  to(1, transfer(1, {0, 0, 0, 0, 0, 0}), BadParameter);
  to(1, transfer(1, {0, 0, 0, 64, 64, 2}), BadParameter);
  to(1, transfer(1, all, 4), BadParameter);
  to(1, transfer(1, all, ~0ULL), BadParameter);
  to(1, transfer(1, all, 0, 1), BadParameter);
  to(1, transfer(1, all, 0, 0, 1), BadParameter);
  to(1, transfer(1, all, 0, 0, 512), BadParameter);
  to(1, transfer(1, all, 0, 0, 0x80000000), BadParameter);
  to(1, transfer(1, all)); // The context still works.

  // Streams.
  auto submit = [&](u32 ctx, Packet p, u32 expected) {
    g.send(VIRTIO_GPU_CMD_SUBMIT_3D, ctx, p, expected);
  };
  submit(9, stream({}), BadContext);
  submit(1, stream({}), OK);
  submit(1, words({3, 0, 0}), BadParameter);
  submit(1, words({400, 0, 0}), BadParameter);
  submit(1, stream(words({1U << 16})), BadParameter);
  submit(1, stream(op(Op3D::PipeResourceCreate, {0})), BadParameter);
  submit(1, stream(op(Op3D::Transfer, {1, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 0, 2})), BadParameter);
  submit(1, stream(op(Op3D::CopyTransfer, {1, 0, 0, 4, 4, 0, 0, 0, 1, 1, 1, 1, 0, 3})), BadParameter);
  submit(1, stream(op(Op3D(53), {0})), BadParameter);
  submit(1, stream(op(Op3D(255), {0})), BadParameter);
  submit(1, stream(op(Op3D::CreateSubContext, {1})), OK);
  // The renderer disables a context after an invalid command.
  submit(1, stream(op(Op3D::Transfer, {9, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 0, 1})), Unspecified);
  submit(1, stream(op(Op3D::SetSubContext, {0})), Unspecified);
  g.send(VIRTIO_GPU_CMD_CTX_DESTROY, 1, {});
  g.send(VIRTIO_GPU_CMD_CTX_CREATE, 1, context());
  submit(1, stream(op(Op3D::CreateSubContext, {1})), OK);

  // A reset forgets everything, including contexts with errors.
  submit(1, stream(op(Op3D::Transfer, {9, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 0, 1})), Unspecified);
  auto a = g.helper->call(3);
  check(!a.status && a.data.empty(), "reset");
  check(!g.helper->call(3).status, "second reset");
  g.send(VIRTIO_GPU_CMD_CTX_DESTROY, 1, {}, BadContext);
  g.send(VIRTIO_GPU_CMD_RESOURCE_UNREF, 0, words({1, 0}), BadResource);
  g.send(VIRTIO_GPU_CMD_CTX_CREATE, 1, context());
  make(1, image);
  attach(backing(1, pages, 64 * 64 * 4), OK);
  to(0, transfer(1, all));
  submit(1, stream(op(Op3D::CreateSubContext, {1})), OK);
  check(!g.helper->call(3).status, "final reset");
  g.release(pages);
}

// Uploads a box, spoils the guest's copy, downloads it and compares every byte
// of the buffer. Streams use the transfer commands Mesa prefers.
// A second image is uploaded in between, so that stale memory cannot pass.
bool roundTrip(Guest &g, const Shape &shape, const Box &box, u32 level, u32 stride, u32 layerStride,
               u64 offset, bool inStream) {
  constexpr u32 Image = 1, Decoy = 2, Stage = 3;
  g.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_3D, 0, create(Image, shape));
  g.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_3D, 0, create(Decoy, shape));
  virgl_renderer_resource_create_args args{};
  args.target = shape.target, args.format = shape.format, args.width = shape.width;
  args.height = shape.height, args.depth = shape.depth, args.array_size = shape.layers;
  args.last_level = shape.levels - 1;
  auto l = layout(args, box, level, stride, layerStride);
  check(l.has_value(), "test box");
  const u64 size = offset + l->size + 64;
  auto pages = g.allocate(size);
  auto source = noise(size);
  g.write(pages, source.data(), size);
  g.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_3D, 0, create(Stage, {Buffer, R8, Staging, u32(size)}));
  for (u32 id : {Image, Decoy, Stage}) {
    g.send(VIRTIO_GPU_CMD_RESOURCE_ATTACH_BACKING, 0, backing(id, pages, size));
    g.send(VIRTIO_GPU_CMD_CTX_ATTACH_RESOURCE, 1, words({id, 0}));
  }

  auto upload = [&](u32 id) {
    if (inStream)
      g.send(VIRTIO_GPU_CMD_SUBMIT_3D, 1,
             stream(op(Op3D::CopyTransfer,
                       {id, level, 0, u32(l->stride), u32(l->layerStride), box.x, box.y, box.z, box.w,
                        box.h, box.d, Stage, u32(offset), 1})));
    else
      g.send(VIRTIO_GPU_CMD_TRANSFER_TO_HOST_3D, 1,
             transfer(id, box, offset, level, stride, layerStride));
  };
  auto blank = noise(size);
  upload(Image);
  g.write(pages, blank.data(), size);
  upload(Decoy);
  g.send(VIRTIO_GPU_CMD_TRANSFER_FROM_HOST_3D, 1,
         transfer(Image, box, offset, level, stride, layerStride));
  auto result = g.read(pages, size);
  // Only the box may have changed.
  auto expected = blank;
  for (u64 z = 0; z < l->layers; ++z)
    for (u64 y = 0; y < l->rows; ++y) {
      u64 at = offset + z * l->layerStride + y * l->stride;
      std::copy_n(source.begin() + ptrdiff_t(at), l->row, expected.begin() + ptrdiff_t(at));
    }
  bool same = result == expected;
  // Formats that lose bits must still leave the padding alone.
  for (u64 z = 0; z < l->layers; ++z)
    for (u64 y = 0; y < l->rows; ++y) {
      u64 at = offset + z * l->layerStride + y * l->stride;
      std::copy_n(result.begin() + ptrdiff_t(at), l->row, expected.begin() + ptrdiff_t(at));
    }
  check(result == expected, "a download wrote outside its box, format " +
                                std::to_string(shape.format));
  for (u32 id : {Image, Decoy, Stage}) {
    g.send(VIRTIO_GPU_CMD_CTX_DETACH_RESOURCE, 1, words({id, 0}));
    g.send(VIRTIO_GPU_CMD_RESOURCE_UNREF, 0, words({id, 0}));
  }
  g.release(pages);
  return same;
}

void transfers(Guest &g) {
  g.send(VIRTIO_GPU_CMD_CTX_CREATE, 1, context());
  auto caps = g.send(VIRTIO_GPU_CMD_GET_CAPSET, 0, words({2, 0}), VIRTIO_GPU_RESP_OK_CAPSET);
  auto offered = [&](u32 format) {
    u32 word;
    memcpy(&word, caps.data() + 4 + format / 32 * 4, 4);
    return word >> format % 32 & 1;
  };
  u32 exact = 0, total = 0;
  std::string lossy;
  for (u32 format = 1; format < std::size(Formats); ++format) {
    // virglrenderer cannot download the subsampled formats.
    if (!offered(format) || !Formats[format].bytes || Formats[format].width == 2)
      continue;
    ++total;
    // Part of a mipmap level, aligned to every block size.
    bool same = roundTrip(g, {Tex2D, format, Sampler, 240, 240, 1, 1, 2}, {60, 60, 0, 60, 60, 1}, 1,
                          2048, 0, 32, false);
    exact += same;
    if (!same)
      lossy += " " + std::to_string(format);
  }
  fprintf(stderr, "protocol: %u of %u formats return every bit. The others:%s\n", exact, total,
          lossy.c_str());
  // Depth formats with unused bits or more precision than the texture.
  check(lossy == " 17 18 21 126 136", "unexpected formats lose bits");

  struct Case {
    const char *name;
    Shape shape;
    Box box;
    u32 level = 0, stride = 0, layer = 0;
    u64 offset = 0;
  };
  const Case cases[] = {
      {"buffer", {Buffer, R8, Vertex, 70000}, {13, 0, 0, 65001, 1, 1}, 0, 0, 0, 7},
      {"1D texture", {Tex1D, RGBA8, Sampler, 100}, {3, 0, 0, 90, 1, 1}},
      {"part of a 2D level", {Tex2D, RGBA8, Sampler, 200, 100, 1, 1, 4}, {5, 7, 0, 50, 21, 1}, 1, 512, 0, 12},
      {"BGRA", {Tex2D, BGRA8, Sampler, 77, 33}, {1, 2, 0, 70, 30, 1}, 0, 400, 0, 4096},
      {"large image", {Tex2D, RGBA8, Sampler, 2049, 1025}, {0, 0, 0, 2049, 1025, 1}, 0, 8448, 0, 64},
      {"3D texture", {Tex3D, RGBA8, Sampler, 40, 30, 20}, {4, 5, 6, 30, 20, 10}, 0, 160, 3520, 100},
      {"array layers", {Tex2DArray, RGBA8, Sampler, 40, 30, 1, 8}, {4, 5, 2, 30, 20, 5}, 0, 160, 3520, 0},
      {"1D array", {Tex1DArray, RGBA8, Sampler, 40, 1, 1, 8}, {4, 0, 2, 30, 1, 5}, 0, 160, 160, 0},
      {"cube face", {Cube, RGBA8, Sampler, 32, 32, 1, 6}, {0, 0, 4, 32, 32, 1}},
      {"cube faces", {Cube, RGBA8, Sampler, 32, 32, 1, 6}, {2, 3, 1, 20, 21, 4}, 0, 128, 4096, 8},
      {"cube array", {CubeArray, RGBA8, Sampler, 32, 32, 1, 12}, {2, 3, 1, 20, 21, 9}, 0, 128, 4096, 8},
      {"compressed layers", {Tex2DArray, 105, Sampler, 64, 64, 1, 4}, {8, 4, 1, 32, 16, 3}, 0, 160, 960, 16},
      {"compressed blocks", {Tex2D, 105, Sampler, 64, 64}, {8, 4, 0, 32, 16, 1}, 0, 128, 0, 16},
  };
  for (auto &c : cases)
    for (bool inStream : {false, true}) {
      // virglrenderer cannot do these. Mesa uploads them one by one.
      if (inStream && c.box.d > 1 && (c.shape.target == Cube || c.shape.format == 105))
        continue;
      auto name = std::string(c.name) + (inStream ? " in a stream" : "");
      bool same = false;
      try {
        same = roundTrip(g, c.shape, c.box, c.level, c.stride, c.layer, c.offset, inStream);
      } catch (const std::exception &error) {
        throw std::runtime_error(name + ": " + error.what());
      }
      check(same, "different data: " + name);
    }

  // CUSTOM buffers live in host memory and are copied on attach and detach.
  auto data = noise(10000);
  auto first = g.allocate(data.size()), second = g.allocate(data.size());
  g.write(first, data.data(), data.size());
  g.send(VIRTIO_GPU_CMD_RESOURCE_CREATE_3D, 0, create(5, {Buffer, R8, Custom, u32(data.size())}));
  g.send(VIRTIO_GPU_CMD_RESOURCE_ATTACH_BACKING, 0, backing(5, first, data.size()));
  g.write(first, data.data(), data.size());
  g.send(VIRTIO_GPU_CMD_RESOURCE_DETACH_BACKING, 0, words({5, 0}));
  g.send(VIRTIO_GPU_CMD_RESOURCE_ATTACH_BACKING, 0, backing(5, second, data.size()));
  check(g.read(second, data.size()) == data, "host buffer moves between pages");
  g.send(VIRTIO_GPU_CMD_RESOURCE_UNREF, 0, words({5, 0}));
  g.send(VIRTIO_GPU_CMD_CTX_DESTROY, 1, {});
}
} // namespace

int main(int argc, char **argv) try {
  if (argc != 3) {
    fputs("usage: protocol HELPER WORKDIR\n", stderr);
    return 2;
  }
  auto binary = std::filesystem::absolute(argv[1]).string();
  auto directory = std::filesystem::absolute(argv[2]).string();
  hello(binary, directory);
  framing(binary, directory);
  {
    Guest guest(binary, directory);
    guest.start();
    requests(guest);
    transfers(guest);
    check(guest.helper->finish() == 0, "exit status");
    check(!std::filesystem::exists(directory + "/virgl.ctrl"), "virgl.ctrl is left behind");
  }
  std::filesystem::remove_all(directory);
  fputs("protocol: passed\n", stderr);
  return 0;
} catch (const std::exception &error) {
  fprintf(stderr, "protocol: %s\n", error.what());
  return 1;
}
