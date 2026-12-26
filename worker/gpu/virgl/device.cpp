#include "device.hpp"
#include <chrono>
#include <cstdio>
#include <dlfcn.h>
#include <fstream>
#include <iterator>
#include <thread>

namespace vx::virgl {
namespace {
using Clock = std::chrono::steady_clock;
constexpr auto FenceTimeout = std::chrono::seconds(30);
constexpr u32 RenderTarget = 1U << 1;
constexpr u32 QueryObject = 9;

// Queries whose results differ from run to run: timestamps, elapsed time, GPU
// progress and pipeline statistics.
bool timed(u32 type) { return (type >= 2 && type <= 4) || type == 9 || type == 10; }

[[noreturn]] void refuse(u32 code) { throw Refused{code}; }

// A guest can provoke an error message with every command.
void message(virgl_log_level_flags level, const char *text, void *) {
  static std::mutex mutex;
  static double tokens = 100;
  static u64 dropped = 0;
  static auto last = Clock::now();
  if (level < VIRGL_LOG_LEVEL_WARNING)
    return;
  std::lock_guard lock(mutex);
  auto now = Clock::now();
  tokens = std::min(100.0, tokens + std::chrono::duration<double>(now - last).count());
  last = now;
  if (tokens < 1) {
    ++dropped;
    return;
  }
  tokens -= 1;
  if (dropped)
    fprintf(stderr, "virgl: %llu messages dropped\n", (unsigned long long)dropped);
  dropped = 0;
  size_t n = strnlen(text, 1000);
  while (n && text[n - 1] == '\n')
    --n;
  fprintf(stderr, "virgl: %.*s\n", int(n), text);
}

// Word offsets in virgl_caps_v2, which only ever grows at the end.
constexpr size_t UniformBlocks = 74; // Also in virgl_caps_v1.
constexpr size_t CapabilityBits = 98, CapabilityBits2 = 172, CapabilityRenderer = 174;
// Shader clocks cannot be replayed. Copy transfers from the host share the
// faults that Device::download works around. NVIDIA rejects the shaders that
// virglrenderer writes for separable programs. Without that bit Mesa has them
// linked together. The others need blob resources, untyped resources and GBM
// scanout, which this device does not offer.
constexpr u32 HiddenBits = 1U << 11 | 1U << 31;
constexpr u32 HiddenBits2 = 1U << 1 | 1U << 7 | 1U << 8 | 1U << 9;

// The library in use, which a checkpoint depends on.
std::array<Byte, 32> libraryDigest() {
  Dl_info library{};
  auto symbol = dlsym(RTLD_DEFAULT, "virgl_renderer_init");
  std::ifstream file;
  if (symbol && dladdr(symbol, &library))
    file.open(library.dli_fname, std::ios::binary);
  std::string text{std::istreambuf_iterator<char>(file), {}};
  if (text.empty())
    throw Fatal("cannot read virglrenderer's file");
  Digest digest;
  digest.add(text.data(), text.size());
  return digest.finish();
}
} // namespace

std::string quote(std::string_view text) {
  std::string out = "\"";
  for (unsigned char c : text) {
    if (c == '"' || c == '\\')
      out += '\\';
    out += c < 32 || c > 126 ? '?' : char(c);
  }
  return out + '"';
}

Device::Device(Reader memory) : memory_(memory), library_(libraryDigest()) {
  callbacks_.version = 1;
  callbacks_.write_fence = [](void *self, uint32_t id) {
    static_cast<Device *>(self)->retired_ = id;
  };
  callbacks_.create_gl_context = [](void *self, int, virgl_renderer_gl_ctx_param *param) {
    return virgl_renderer_gl_context(static_cast<Device *>(self)->display_.create(*param));
  };
  callbacks_.destroy_gl_context = [](void *self, virgl_renderer_gl_context context) {
    static_cast<Device *>(self)->display_.destroy(context);
  };
  callbacks_.make_current = [](void *self, int, virgl_renderer_gl_context context) {
    return static_cast<Device *>(self)->display_.current(context) ? 0 : -EIO;
  };
  // virglrenderer does not check that its first context exists.
  virgl_renderer_gl_ctx_param probe{2, false, 4, 3, 0};
  auto context = display_.create(probe);
  if (context == EGL_NO_CONTEXT || !display_.current(context))
    throw Fatal("cannot create an NVIDIA OpenGL 4.3 context");
  display_.identify();
  display_.current(EGL_NO_CONTEXT);
  display_.destroy(context);

  virgl_set_log_callback(message, nullptr, nullptr);
  if (int error = virgl_renderer_init(this, 0, &callbacks_))
    throw Fatal("virglrenderer initialization failed: " + std::to_string(error));
  for (u32 id : {VIRTIO_GPU_CAPSET_VIRGL, VIRTIO_GPU_CAPSET_VIRGL2}) {
    u32 version = 0, size = 0;
    virgl_renderer_get_cap_set(id, &version, &size);
    if (!size || size > 65536 || size % 4)
      throw Fatal("virglrenderer has no usable capability set");
    Capset caps{id, version, Bytes(size)};
    virgl_renderer_fill_caps(id, version, caps.data.data());
    // NVIDIA has 14 uniform blocks per stage. virglrenderer keeps one of them for
    // itself, which leaves Mesa just short of OpenGL 4.3. Offer all 14. A shader
    // that uses every one and also needs virglrenderer's fails to link.
    u32 blocks;
    memcpy(&blocks, caps.data.data() + UniformBlocks * 4, 4);
    if (blocks == 14)
      memcpy(caps.data.data() + UniformBlocks * 4, &++blocks, 4);
    if (id == VIRTIO_GPU_CAPSET_VIRGL2) {
      auto word = [&](size_t i) { return caps.data.data() + i * 4; };
      if (size < (CapabilityRenderer + 16) * 4 ||
          memcmp(word(CapabilityRenderer), display_.renderer().data(),
                 std::min<size_t>(display_.renderer().size(), 63)))
        throw Fatal("unexpected virglrenderer capability layout");
      for (auto [i, hidden] : {std::pair{CapabilityBits, HiddenBits}, {CapabilityBits2, HiddenBits2}}) {
        u32 bits;
        memcpy(&bits, word(i), 4);
        bits &= ~hidden;
        memcpy(word(i), &bits, 4);
      }
    }
    capsets_.push_back(std::move(caps));
  }
  fprintf(stderr, "virgl: %s, OpenGL %s\n", display_.renderer().c_str(), display_.version().c_str());
}

Device::~Device() {
  // Detach first. The renderer copies some buffers back at that point.
  for (auto &[id, r] : resources_)
    if (r.backing)
      virgl_renderer_resource_detach_iov(int(id), nullptr, nullptr);
  virgl_renderer_cleanup(this);
}

Resource &Device::resource(u32 id) {
  auto it = resources_.find(id);
  if (it == resources_.end())
    refuse(VIRTIO_GPU_RESP_ERR_INVALID_RESOURCE_ID);
  return it->second;
}
Context &Device::context(u32 id) {
  auto it = contexts_.find(id);
  if (it == contexts_.end())
    refuse(VIRTIO_GPU_RESP_ERR_INVALID_CONTEXT_ID);
  return it->second;
}

Bytes Device::control(Bytes &request) {
  std::lock_guard lock(mutex_);
  return run(request);
}

Bytes Device::run(Bytes &request) {
  virtio_gpu_ctrl_hdr header{};
  Packet out;
  out.data.resize(sizeof(header));
  u32 code = VIRTIO_GPU_RESP_OK_NODATA;
  captures_.clear();
  changed_.reset();
  closing_ = false;
  try {
    if (request.size() < sizeof(header))
      refuse(VIRTIO_GPU_RESP_ERR_UNSPEC);
    memcpy(&header, request.data(), sizeof(header));
    execute(header, request, out);
    memcpy(&code, out.data.data(), sizeof(code));
    code = code ? code : u32(VIRTIO_GPU_RESP_OK_NODATA);
  } catch (const Refused &error) {
    code = error.code;
  } catch (const std::invalid_argument &) {
    code = VIRTIO_GPU_RESP_ERR_INVALID_PARAMETER;
  } catch (const std::bad_alloc &) {
    code = VIRTIO_GPU_RESP_ERR_OUT_OF_MEMORY;
    if (changed_)
      journal_.lose(changed_, "the host ran out of memory");
  }
  if (code >= VIRTIO_GPU_RESP_ERR_UNSPEC) {
    out.data.resize(sizeof(header));
    ++stats_.errors;
  }
  // The renderer notices that a context is disabled when it switches to it. Make
  // that happen at every command, so that a replay agrees.
  virgl_renderer_force_ctx_0();
  if (changed_) {
    try {
      journal_.add(changed_, {code, Bytes(request), std::move(captures_)});
    } catch (const std::bad_alloc &) {
      journal_.lose(changed_, "the host ran out of memory");
    }
    if (closing_)
      journal_.close(changed_);
  }
  virtio_gpu_ctrl_hdr answer{};
  answer.type = code;
  // Linux completes a fence by its ID, for failed commands too.
  if (header.flags & VIRTIO_GPU_FLAG_FENCE && !replaying_) {
    fence();
    answer.flags = VIRTIO_GPU_FLAG_FENCE;
    answer.fence_id = header.fence_id;
    answer.ctx_id = header.ctx_id;
  }
  memcpy(out.data.data(), &answer, sizeof(answer));
  ++stats_.commands;
  publish();
  return std::move(out.data);
}

void Device::execute(const virtio_gpu_ctrl_hdr &header, Bytes &request, Packet &out) {
  Reader in{View(request).subspan(sizeof(header))};
  auto body = [&]<class T>(T command) {
    auto bytes = in.take(sizeof(T) - sizeof(header));
    memcpy(reinterpret_cast<Byte *>(&command) + sizeof(header), bytes.data(), bytes.size());
    return command;
  };
  auto answer = [&]<class T>(const T &data, u32 type) {
    out.data.resize(sizeof(header));
    memcpy(out.data.data(), &type, sizeof(type));
    out.raw(reinterpret_cast<const Byte *>(&data) + sizeof(header), sizeof(T) - sizeof(header));
  };

  switch (header.type) {
  case VIRTIO_GPU_CMD_GET_DISPLAY_INFO: {
    virtio_gpu_resp_display_info info{};
    if (monitor_) {
      info.pmodes[0].r = {0, 0, MonitorWidth, MonitorHeight};
      info.pmodes[0].enabled = 1;
    }
    answer(info, VIRTIO_GPU_RESP_OK_DISPLAY_INFO);
    break;
  }
  case VIRTIO_GPU_CMD_GET_CAPSET_INFO: {
    auto c = body(virtio_gpu_get_capset_info{});
    valid(c.capset_index < capsets_.size());
    const auto &caps = capsets_[c.capset_index];
    virtio_gpu_resp_capset_info info{};
    info.capset_id = caps.id;
    info.capset_max_version = caps.version;
    info.capset_max_size = u32(caps.data.size());
    answer(info, VIRTIO_GPU_RESP_OK_CAPSET_INFO);
    break;
  }
  case VIRTIO_GPU_CMD_GET_CAPSET: {
    auto c = body(virtio_gpu_get_capset{});
    auto caps = std::find_if(capsets_.begin(), capsets_.end(),
                             [&](const auto &s) { return s.id == c.capset_id; });
    valid(caps != capsets_.end() && c.capset_version <= caps->version);
    answer(virtio_gpu_ctrl_hdr{}, VIRTIO_GPU_RESP_OK_CAPSET);
    out.raw(caps->data.data(), caps->data.size());
    break;
  }
  case VIRTIO_GPU_CMD_RESOURCE_CREATE_2D: {
    auto c = body(virtio_gpu_resource_create_2d{});
    virgl_renderer_resource_create_args args{};
    args.handle = c.resource_id;
    args.target = Tex2D;
    args.format = c.format;
    args.bind = RenderTarget;
    args.width = c.width;
    args.height = c.height;
    args.depth = args.array_size = 1;
    args.flags = VIRTIO_GPU_RESOURCE_FLAG_Y_0_TOP;
    create(args);
    break;
  }
  case VIRTIO_GPU_CMD_RESOURCE_CREATE_3D: {
    auto c = body(virtio_gpu_resource_create_3d{});
    virgl_renderer_resource_create_args args{};
    args.handle = c.resource_id;
    args.target = c.target;
    args.format = c.format;
    args.bind = c.bind;
    args.width = c.width;
    args.height = c.height;
    args.depth = c.depth;
    args.array_size = c.array_size;
    args.last_level = c.last_level;
    args.nr_samples = c.nr_samples;
    args.flags = c.flags;
    create(args);
    break;
  }
  case VIRTIO_GPU_CMD_RESOURCE_UNREF:
    unref(body(virtio_gpu_resource_unref{}).resource_id);
    break;
  case VIRTIO_GPU_CMD_RESOURCE_ATTACH_BACKING: {
    auto c = body(virtio_gpu_resource_attach_backing{});
    attach(c.resource_id, in, c.nr_entries);
    break;
  }
  case VIRTIO_GPU_CMD_RESOURCE_DETACH_BACKING: {
    auto &r = resource(body(virtio_gpu_resource_detach_backing{}).resource_id);
    if (!r.backing)
      refuse(VIRTIO_GPU_RESP_ERR_UNSPEC);
    changed_ = r.group;
    // The renderer now copies the pages to its own memory.
    if (keptByHost(r))
      capture(r.args.handle, r, 0, plain(std::min<u64>(r.args.width, r.backing->size())));
    virgl_renderer_resource_detach_iov(int(r.args.handle), nullptr, nullptr);
    segments_ -= u64(r.backing->count());
    r.backing.reset();
    r.live.reset();
    break;
  }
  case VIRTIO_GPU_CMD_SET_SCANOUT: {
    auto c = body(virtio_gpu_set_scanout{});
    if (c.scanout_id != 0)
      refuse(VIRTIO_GPU_RESP_ERR_INVALID_SCANOUT_ID);
    setScanout({c.resource_id, c.r.x, c.r.y, c.r.width, c.r.height});
    break;
  }
  case VIRTIO_GPU_CMD_RESOURCE_FLUSH: {
    auto c = body(virtio_gpu_resource_flush{});
    flush(c.resource_id, c.r);
    break;
  }
  case VIRTIO_GPU_CMD_TRANSFER_TO_HOST_2D: {
    auto c = body(virtio_gpu_transfer_to_host_2d{});
    transfer(0, c.resource_id, {c.r.x, c.r.y, 0, c.r.width, c.r.height, 1}, 0, 0, 0, c.offset, true);
    break;
  }
  case VIRTIO_GPU_CMD_CTX_CREATE: {
    auto c = body(virtio_gpu_ctx_create{});
    valid(header.ctx_id && c.nlen <= sizeof(c.debug_name) && !c.context_init);
    if (contexts_.contains(header.ctx_id))
      refuse(VIRTIO_GPU_RESP_ERR_INVALID_CONTEXT_ID);
    if (contexts_.size() >= MaxContexts)
      refuse(VIRTIO_GPU_RESP_ERR_OUT_OF_MEMORY);
    std::string name(c.debug_name, strnlen(c.debug_name, c.nlen));
    for (auto &ch : name)
      ch = ch < 32 || ch > 126 ? '?' : ch;
    if (virgl_renderer_context_create(header.ctx_id, u32(name.size()), name.c_str()))
      refuse(VIRTIO_GPU_RESP_ERR_UNSPEC);
    {
      auto &ctx = contexts_[header.ctx_id];
      ctx.name = name;
      changed_ = ctx.group = journal_.open();
    }
    break;
  }
  case VIRTIO_GPU_CMD_CTX_DESTROY:
    changed_ = context(header.ctx_id).group;
    closing_ = true;
    virgl_renderer_context_destroy(header.ctx_id);
    contexts_.erase(header.ctx_id);
    break;
  case VIRTIO_GPU_CMD_CTX_ATTACH_RESOURCE:
  case VIRTIO_GPU_CMD_CTX_DETACH_RESOURCE: {
    u32 id = body(virtio_gpu_ctx_resource{}).resource_id;
    auto &ctx = context(header.ctx_id);
    auto &r = resource(id);
    if (header.type == VIRTIO_GPU_CMD_CTX_ATTACH_RESOURCE) {
      if (!ctx.resources.insert(id).second)
        break;
      journal_.join(ctx.group, r.group);
      virgl_renderer_ctx_attach_resource(int(header.ctx_id), int(id));
    } else {
      if (!ctx.resources.erase(id))
        break;
      virgl_renderer_ctx_detach_resource(int(header.ctx_id), int(id));
    }
    changed_ = ctx.group;
    break;
  }
  case VIRTIO_GPU_CMD_TRANSFER_TO_HOST_3D:
  case VIRTIO_GPU_CMD_TRANSFER_FROM_HOST_3D: {
    auto c = body(virtio_gpu_transfer_host_3d{});
    transfer(header.ctx_id, c.resource_id, {c.box.x, c.box.y, c.box.z, c.box.w, c.box.h, c.box.d},
             c.level, c.stride, c.layer_stride, c.offset,
             header.type == VIRTIO_GPU_CMD_TRANSFER_TO_HOST_3D);
    break;
  }
  case VIRTIO_GPU_CMD_SUBMIT_3D: {
    auto c = body(virtio_gpu_cmd_submit{});
    valid(c.size % 4 == 0 && c.size <= in.data.size() && c.size <= MaxStream);
    static_assert(sizeof(c) % 4 == 0);
    context(header.ctx_id);
    auto words = reinterpret_cast<u32 *>(request.data() + sizeof(c));
    submit(header.ctx_id, {words, c.size / 4});
    break;
  }
  default:
    refuse(VIRTIO_GPU_RESP_ERR_UNSPEC);
  }
}

void Device::create(const virgl_renderer_resource_create_args &args) {
  if (!args.handle || resources_.contains(args.handle))
    refuse(VIRTIO_GPU_RESP_ERR_INVALID_RESOURCE_ID);
  auto bytes = storage(args);
  valid(bytes.has_value());
  if (resources_.size() >= MaxResources || *bytes > MaxResourceBytes - bytes_)
    refuse(VIRTIO_GPU_RESP_ERR_OUT_OF_MEMORY);
  auto &r = resources_[args.handle];
  r.args = args;
  if (virgl_renderer_resource_create(&r.args, nullptr, 0)) {
    resources_.erase(args.handle);
    refuse(VIRTIO_GPU_RESP_ERR_INVALID_PARAMETER);
  }
  virgl_renderer_resource_info info{};
  const auto &f = Formats[args.format];
  if (virgl_renderer_resource_get_info(int(args.handle), &info) ||
      info.stride != blocks(args.width, f.width) * f.bytes) {
    fprintf(stderr, "virgl: format %u layout mismatch\n", args.format);
    virgl_renderer_resource_unref(args.handle);
    resources_.erase(args.handle);
    refuse(VIRTIO_GPU_RESP_ERR_INVALID_PARAMETER);
  }
  r.bytes = *bytes;
  bytes_ += *bytes;
  changed_ = r.group = journal_.open();
}

void Device::unref(u32 id) {
  auto &r = resource(id);
  changed_ = r.group;
  closing_ = true;
  // Query objects can outlive the resource and must not see its old pages.
  if (r.backing) {
    virgl_renderer_resource_detach_iov(int(id), nullptr, nullptr);
    segments_ -= u64(r.backing->count());
  }
  virgl_renderer_resource_unref(id);
  for (auto &[key, ctx] : contexts_)
    ctx.resources.erase(id);
  if (id == scanout_.resource)
    scanout_ = {};
  bytes_ -= r.bytes;
  resources_.erase(id);
}

void Device::attach(u32 id, Reader &in, u32 count) {
  auto &r = resource(id);
  if (r.backing)
    refuse(VIRTIO_GPU_RESP_ERR_UNSPEC);
  valid(count > 0 && count <= MaxSegments &&
        in.data.size() >= u64(count) * sizeof(virtio_gpu_mem_entry));
  auto backing = std::make_unique<Backing>();
  for (u32 i = 0; i < count; ++i) {
    auto e = in.value<virtio_gpu_mem_entry>();
    auto data = e.length ? memory_.find(e.addr, e.length) : nullptr;
    valid(data != nullptr);
    backing->add(data, e.length);
    // virglrenderer adds up the length in 32 bits.
    valid(backing->size() <= UINT32_MAX);
  }
  if (u64(backing->count()) > MaxLiveSegments - segments_)
    refuse(VIRTIO_GPU_RESP_ERR_OUT_OF_MEMORY);
  if (replaying_)
    r.live = std::exchange(backing, std::make_unique<Backing>(backing->scratch()));
  if (virgl_renderer_resource_attach_iov(int(id), backing->data(), backing->count()))
    refuse(VIRTIO_GPU_RESP_ERR_UNSPEC);
  segments_ += u64(backing->count());
  r.backing = std::move(backing);
  changed_ = r.group;
}

void Device::transfer(u32 ctx, u32 id, const Box &box, u32 level, u32 stride, u32 layer,
                      u64 offset, bool upload) {
  auto &r = resource(id);
  if (ctx && !context(ctx).resources.contains(id))
    refuse(VIRTIO_GPU_RESP_ERR_INVALID_RESOURCE_ID);
  // Refuse what virglrenderer would. It answers by disabling the context.
  auto l = layout(r.args, box, level, stride, layer);
  valid(l && r.backing && offset <= r.backing->size() && l->size <= r.backing->size() - offset);
  if (upload)
    changed_ = r.group, capture(id, r, offset, *l);
  if (upload && r.args.target != Cube && Formats[r.args.format].width == 1) {
    Box b = box;
    if (virgl_renderer_transfer_write_iov(id, ctx, int(level), stride, layer, &b, offset, nullptr, 0))
      refuse(VIRTIO_GPU_RESP_ERR_UNSPEC);
    return;
  }
  // virglrenderer cannot upload several cube faces or compressed layers at once
  // and downloads only the first of several layers of anything.
  for (u32 i = 0; i < box.d; ++i, offset += l->layerStride) {
    Box b{box.x, box.y, box.z + i, box.w, box.h, 1};
    if (upload ? virgl_renderer_transfer_write_iov(id, ctx, int(level), u32(l->stride), 0, &b, offset,
                                                   nullptr, 0)
               : download(ctx, r, *l, b, level, offset)) {
      changed_ = r.group; // A failure disables the context.
      refuse(VIRTIO_GPU_RESP_ERR_UNSPEC);
    }
  }
}

int Device::download(u32 ctx, Resource &r, const Layout &l, Box box, u32 level, u64 offset) {
  const auto &a = r.args;
  const u32 width = u32(minify(a.width, level)), height = u32(minify(a.height, level));
  if (a.target == Buffer || readable(a.format) ||
      (!box.x && !box.y && box.w == width && box.h == height))
    return virgl_renderer_transfer_read_iov(a.handle, ctx, level, u32(l.stride), 0, &box, offset,
                                            nullptr, 0);
  // virglrenderer takes these from the level's first row and column whatever the
  // box says. Fetch the entire level and copy the box out of it.
  const auto &f = Formats[a.format];
  const u64 stride = blocks(width, f.width) * f.bytes;
  Bytes image(stride * blocks(height, f.height));
  iovec all{image.data(), image.size()};
  Box whole{0, 0, box.z, width, height, 1};
  if (int error = virgl_renderer_transfer_read_iov(a.handle, ctx, level, u32(stride), 0, &whole, 0,
                                                   &all, 1))
    return error;
  for (u64 y = 0; y < l.rows; ++y)
    r.backing->write(offset + y * l.stride,
                     &image[(box.y / f.height + y) * stride + box.x / f.width * f.bytes], l.row);
  return 0;
}

// Whether virglrenderer reads this format through a framebuffer.
bool Device::readable(u32 format) const {
  u32 render, depth;
  memcpy(&render, &capsets_[0].data[(1 + 16 + format / 32) * 4], 4);
  memcpy(&depth, &capsets_[0].data[(1 + 32 + format / 32) * 4], 4);
  return (render | depth) >> format % 32 & 1;
}

void Device::submit(u32 id, std::span<u32> words) {
  auto &ctx = context(id);
  valid(walk(words, supported), "unsupported command stream");
  ++stats_.submissions;
  changed_ = ctx.group;
  bool results = false;
  auto obstacle = prepare(ctx, words, results);
  int error = virgl_renderer_submit_cmd(words.data(), int(id), int(words.size()));
  // Query results are written to guest memory once the GPU has them. Do not
  // return while such a write is outstanding.
  if (results)
    fence();
  if (!obstacle.empty())
    journal_.lose(ctx.group, obstacle);
  if (error)
    refuse(VIRTIO_GPU_RESP_ERR_UNSPEC);
}

// Captures the guest memory a stream reads and removes its dependence on timing.
// Returns a reason if it cannot be replayed all the same.
std::string Device::prepare(Context &ctx, std::span<u32> words, bool &results) {
  std::string obstacle;
  walk(words, [&](const Stream &c) {
    const auto &a = c.args;
    switch (c.op) {
    case Op3D::Transfer:
    case Op3D::CopyTransfer: {
      auto image = resources_.find(a[0]);
      bool copy = c.op == Op3D::CopyTransfer;
      auto source = copy ? resources_.find(a[11]) : image;
      if (image == resources_.end() || source == resources_.end() || !source->second.backing)
        break; // The renderer refuses it.
      const auto &backing = *source->second.backing;
      u64 offset = a[copy ? 12 : 11];
      auto l = layout(image->second.args, {a[5], a[6], a[7], a[8], a[9], a[10]}, a[1], a[3], a[4]);
      if (l && offset <= backing.size() && l->size <= backing.size() - offset)
        capture(source->first, source->second, offset, *l);
      break;
    }
    case Op3D::SetSubContext:
      if (!a.empty())
        ctx.sub = a[0];
      break;
    case Op3D::DestroySubContext:
      if (a.empty())
        break;
      std::erase_if(ctx.queries, [&](const auto &q) { return q.first.first == a[0]; });
      if (ctx.sub == a[0])
        ctx.sub = 0;
      break;
    case Op3D::CreateObject:
      if (c.object == QueryObject && a.size() >= 2)
        ctx.queries[{ctx.sub, a[0]}] = a[1] & 0xffff;
      break;
    case Op3D::DestroyObject:
      if (c.object == QueryObject && !a.empty())
        ctx.queries.erase({ctx.sub, a[0]});
      break;
    case Op3D::GetQueryResult:
      results = true;
      break;
    case Op3D::SetRenderCondition:
      // The modes that do not wait draw or not depending on the GPU's progress.
      if (a.size() >= 3)
        a[2] &= ~1U;
      break;
    case Op3D::GetQueryResultBuffer:
      if (a.size() >= 6) {
        a[2] = 1; // Wait.
        auto query = ctx.queries.find({ctx.sub, a[0]});
        if (a[5] == ~0U)
          obstacle = "a buffer holds the availability of a query";
        else if (query == ctx.queries.end() || timed(query->second))
          obstacle = "a buffer holds GPU times or statistics";
      }
      break;
    default:
      break;
    }
    return true;
  });
  return obstacle;
}

void Device::capture(u32 id, const Resource &source, u64 offset, const Layout &l) {
  if (journal_.lost(changed_))
    return;
  // Take whole ranges unless that wastes much memory.
  const u64 rows = l.row * l.rows * l.layers;
  Capture c{id, offset, l.even && rows < l.size / 4 * 3 ? l : plain(l.size), {}};
  c.data.resize(c.layout.row * c.layout.rows * c.layout.layers);
  auto to = c.data.data();
  c.each([&](u64 at, u64 n) {
    source.backing->read(at, to, n);
    to += n;
  });
  captures_.push_back(std::move(c));
}

// False if the GPU is still at work after the limit. A later fence covers this
// one, so nothing has to be cleaned up.
bool Device::settle(std::chrono::milliseconds limit) {
  if (++fence_ == 0)
    ++fence_;
  if (virgl_renderer_create_fence(int(fence_), 0))
    throw Fatal("cannot create a GPU fence");
  const auto start = Clock::now();
  for (u32 spins = 0;; ++spins) {
    virgl_renderer_poll();
    if (retired_ == fence_)
      return true;
    auto waited = Clock::now() - start;
    if (waited > limit)
      return false;
    if (waited > std::chrono::microseconds(100))
      std::this_thread::sleep_for(std::chrono::microseconds(20));
  }
}

void Device::fence() {
  if (!settle(FenceTimeout))
    throw Fatal("the GPU did not signal a fence");
  ++stats_.fences;
}

void Device::cursor(View request) {
  // Pictures do not include the cursor.
  valid(request.size() >= sizeof(virtio_gpu_update_cursor), "short cursor command");
}

void Device::reset() {
  std::lock_guard lock(mutex_);
  clear();
}

void Device::clear() {
  for (auto &[id, r] : resources_)
    if (r.backing)
      virgl_renderer_resource_detach_iov(int(id), nullptr, nullptr);
  virgl_renderer_reset();
  resources_.clear();
  contexts_.clear();
  journal_.clear();
  scanout_ = {};
  bytes_ = segments_ = 0;
  publish();
}

void Device::publish() {
  stats_.contexts = contexts_.size();
  stats_.resources = resources_.size();
  stats_.resourceBytes = bytes_;
  stats_.journalBytes = journal_.bytes();
  stats_.journalRecords = journal_.records();
  stats_.blocked = journal_.blocked();
  stats_.scanout = scanout_;
  std::lock_guard lock(publish_);
  published_ = stats_;
}

std::string Device::info() {
  Stats s;
  {
    std::lock_guard lock(publish_);
    s = published_;
  }
  std::string out = "{\"ok\":true,\"renderer\":" + quote(display_.renderer()) +
                    ",\"version\":" + quote(display_.version());
  for (auto [key, value] : {std::pair{"contexts", s.contexts},
                            {"resources", s.resources},
                            {"resource_bytes", s.resourceBytes},
                            {"commands", s.commands},
                            {"submissions", s.submissions},
                            {"fences", s.fences},
                            {"errors", s.errors},
                            {"journal_bytes", s.journalBytes},
                            {"journal_records", s.journalRecords},
                            {"journal_limit", JournalLimit}})
    out += ",\"" + std::string(key) + "\":" + std::to_string(value);
  out += ",\"display\":{\"enabled\":" + std::string(monitor_ ? "true" : "false") +
         ",\"width\":" + std::to_string(s.scanout.width) +
         ",\"height\":" + std::to_string(s.scanout.height) +
         ",\"flushes\":" + std::to_string(s.flushes) + "}";
  out += ",\"checkpointable\":" + std::string(s.blocked.empty() ? "true" : "false");
  if (!s.blocked.empty())
    out += ",\"reason\":" + quote(s.blocked);
  return out + "}";
}
} // namespace vx::virgl
