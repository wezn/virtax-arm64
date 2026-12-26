// Checkpoints: the journal on disk, and its replay in an empty device.
//
// The replay must not disturb guest RAM, which already has its final contents.
// Resources therefore get scratch pages, filled with the recorded uploads, and
// the guest's pages only at the end.
#include "device.hpp"
#include <chrono>

namespace vx::virgl {
namespace {
constexpr u64 Version = 0x3130304c47524956; // "VIRGL001"
// With a monitor, what it shows follows the digest. It is not in the journal,
// because it belongs to no context and its resources come and go.
constexpr u64 MonitorVersion = 0x3230304c47524956; // "VIRGL002"
constexpr char Saved[] = "virgl.save", Partial[] = "virgl.save.tmp", Restored[] = "virgl.restore";

// Free video memory, which the capability sets report, always differs.
constexpr size_t VideoMemory = 173;

std::string hex(u32 n) {
  char text[16];
  snprintf(text, sizeof(text), "0x%x", n);
  return text;
}
} // namespace

// Whatever the replay depends on besides the journal.
Bytes Device::identity() const {
  Packet p;
  p.text(display_.renderer()).text(display_.version()).raw(library_.data(), library_.size());
  for (const auto &caps : capsets_) {
    auto data = caps.data;
    if (data.size() >= (VideoMemory + 1) * 4)
      memset(&data[VideoMemory * 4], 0, 4);
    p.u(caps.id).u(caps.version).u(u32(data.size())).raw(data.data(), data.size());
  }
  for (const auto &r : memory_.regions())
    p.put(r.guest).put(r.size).put(r.offset);
  return p.data;
}

// The objects this device tracks, to compare them after a replay.
std::array<Byte, 32> Device::digest() const {
  Digest d;
  auto number = [&](u64 n) { d.add(&n, sizeof(n)); };
  number(contexts_.size());
  for (const auto &[id, ctx] : contexts_) {
    number(id);
    number(ctx.resources.size());
    for (u32 resource : ctx.resources)
      number(resource);
  }
  number(resources_.size());
  for (const auto &[id, r] : resources_) {
    d.add(&r.args, sizeof(r.args));
    number(r.backing ? r.backing->size() : 0);
    number(r.backing ? u64(r.backing->count()) : 0);
  }
  return d.finish();
}

std::string Device::save() {
  std::lock_guard lock(mutex_);
  try {
    if (auto why = journal_.blocked(); !why.empty())
      throw std::runtime_error(why);
    auto records = journal_.inOrder();
    {
      Out out(Partial);
      out.put(monitor_ ? MonitorVersion : Version);
      out.blob(identity());
      out.put(records.size());
      Packet p;
      for (auto record : records) {
        p.data.clear();
        p.u(record->code).u(u32(record->captures.size())).u(u32(record->request.size()));
        out.raw(p.data.data(), p.data.size());
        out.raw(record->request.data(), record->request.size());
        for (const auto &c : record->captures) {
          p.data.clear();
          p.put(c.resource).put(c.offset);
          p.put(c.layout.row).put(c.layout.rows).put(c.layout.layers);
          p.put(c.layout.stride).put(c.layout.layerStride);
          out.raw(p.data.data(), p.data.size());
          out.raw(c.data.data(), c.data.size());
        }
      }
      auto state = digest();
      out.raw(state.data(), state.size());
      if (monitor_)
        for (u32 field : {scanout_.resource, scanout_.x, scanout_.y, scanout_.width, scanout_.height})
          out.put(field);
      out.finish();
    }
    FD directory(open(".", O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    valid(rename(Partial, Saved) == 0 && directory.n >= 0 && fsync(directory.n) == 0,
          "cannot replace virgl.save");
    return "{\"ok\":true,\"records\":" + std::to_string(records.size()) +
           ",\"bytes\":" + std::to_string(journal_.bytes()) + "}";
  } catch (const std::exception &error) {
    unlink(Partial);
    return "{\"ok\":false,\"error\":" + quote(error.what()) + "}";
  }
}

void Device::replay(Record record) {
  virtio_gpu_ctrl_hdr header{};
  for (const auto &c : record.captures) {
    auto it = resources_.find(c.resource);
    valid(it != resources_.end() && it->second.live, "the checkpoint uses missing pages");
    auto from = c.data.data();
    c.each([&](u64 at, u64 n) {
      it->second.backing->write(at, from, n);
      from += n;
    });
  }
  auto answer = run(record.request);
  memcpy(&header, answer.data(), sizeof(header));
  u32 type = 0;
  memcpy(&type, record.request.data(), std::min(record.request.size(), sizeof(type)));
  if (header.type != record.code)
    throw std::runtime_error("command " + hex(type) + " answered " + hex(header.type) +
                             " instead of " + hex(record.code) + " in the replay");
  for (const auto &c : record.captures)
    if (auto it = resources_.find(c.resource); it != resources_.end() && it->second.live)
      it->second.backing->discard();
}

// Moves every resource from its scratch pages to the guest's.
void Device::adopt() {
  for (auto &[id, r] : resources_) {
    if (!r.live)
      continue;
    // The renderer keeps some buffers in its own memory. It reads the pages when
    // they are detached and writes the same bytes to the new ones.
    Bytes chunk(MiB);
    if (keptByHost(r))
      for (u64 at = 0, size = std::min<u64>(r.args.width, r.live->size()); at < size;) {
        u64 n = std::min<u64>(chunk.size(), size - at);
        r.live->read(at, chunk.data(), n);
        r.backing->write(at, chunk.data(), n);
        at += n;
      }
    virgl_renderer_resource_detach_iov(int(id), nullptr, nullptr);
    if (virgl_renderer_resource_attach_iov(int(id), r.live->data(), r.live->count()))
      throw std::runtime_error("cannot attach guest pages after the replay");
    r.backing = std::move(r.live);
  }
}

void Device::restore() {
  std::lock_guard lock(mutex_);
  if (!contexts_.empty() || !resources_.empty())
    throw std::runtime_error("the device is in use");
  const auto start = std::chrono::steady_clock::now();
  try {
    In in(Restored);
    const u64 version = in.get();
    valid(version == Version || version == MonitorVersion, "unknown virgl checkpoint format");
    // The guest's driver knows whether it has a monitor.
    if ((version == MonitorVersion) != monitor_)
      throw std::runtime_error(monitor_ ? "the checkpoint was saved without virgl.display"
                                        : "the checkpoint needs virgl.display");
    if (in.blob() != identity())
      throw std::runtime_error(
          "the checkpoint needs its own NVIDIA driver, virglrenderer and guest memory layout");
    replaying_ = true;
    const u64 records = in.get();
    for (u64 i = 0; i < records; ++i) {
      u32 sizes[3];
      in.raw(sizes, sizeof(sizes));
      valid(sizes[2] <= MaxMessage, "invalid checkpoint record");
      Record record{sizes[0], Bytes(sizes[2]), {}};
      in.raw(record.request.data(), record.request.size());
      for (u32 k = 0; k < sizes[1]; ++k) {
        Capture c{u32(in.get(UINT32_MAX)), in.get(), {}, {}};
        auto &l = c.layout;
        for (auto field : {&l.row, &l.rows, &l.layers, &l.stride, &l.layerStride})
          *field = in.get(INT32_MAX);
        const u64 rows = l.rows * l.layers;
        valid(!l.row || rows <= JournalLimit / l.row, "invalid checkpoint capture");
        c.data.resize(l.row * rows);
        in.raw(c.data.data(), c.data.size());
        record.captures.push_back(std::move(c));
      }
      replay(std::move(record));
      // Keep the GPU's queue short.
      if (i % 64 == 63)
        fence();
    }
    std::array<Byte, 32> state;
    in.raw(state.data(), state.size());
    Scanout shown;
    if (monitor_)
      for (auto field : {&shown.resource, &shown.x, &shown.y, &shown.width, &shown.height})
        *field = u32(in.get(UINT32_MAX));
    in.end();
    if (state != digest())
      throw std::runtime_error("the replay produced different contexts or resources");
    if (shown.resource) {
      valid(showable(shown), "the checkpoint shows an unusable resource");
      scanout_ = shown;
    }
    fence();
    adopt();
    replaying_ = false;
    if (auto why = journal_.blocked(); !why.empty())
      throw std::runtime_error(why);
    publish();
    fprintf(stderr, "virgl: replayed %llu commands in %.2f s\n", (unsigned long long)records,
            std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count());
  } catch (const Fatal &) {
    throw;
  } catch (...) {
    replaying_ = false;
    clear();
    throw;
  }
}
} // namespace vx::virgl
