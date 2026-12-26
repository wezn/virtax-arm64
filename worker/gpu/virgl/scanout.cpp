// The monitor's half of the device: SET_SCANOUT, RESOURCE_FLUSH and pictures.
#include "device.hpp"

namespace vx::virgl {
namespace {
constexpr auto GpuPatience = std::chrono::milliseconds(250);

// Where a pixel of four bytes has its colors.
struct Pixel {
  u32 format;
  Byte r, g, b;
};
constexpr Pixel Pixels[] = {
    {1, 2, 1, 0},   // B8G8R8A8, DRM's ARGB8888
    {2, 2, 1, 0},   // B8G8R8X8, DRM's XRGB8888
    {3, 1, 2, 3},   // A8R8G8B8
    {4, 1, 2, 3},   // X8R8G8B8
    {67, 0, 1, 2},  // R8G8B8A8
    {134, 0, 1, 2}, // R8G8B8X8
    {100, 2, 1, 0}, // The same in sRGB. A monitor takes the bytes as they are.
    {101, 2, 1, 0}, {104, 0, 1, 2}, {230, 0, 1, 2},
};
const Pixel *pixel(u32 format) {
  auto it = std::find_if(std::begin(Pixels), std::end(Pixels),
                         [&](const auto &p) { return p.format == format; });
  return it == std::end(Pixels) ? nullptr : it;
}

std::string failure(std::string_view why) {
  return "{\"ok\":false,\"error\":" + quote(why) + "}";
}
} // namespace

bool monitorRequested() {
  struct stat st{};
  if (lstat("virgl.display", &st)) {
    valid(errno == ENOENT, "cannot check virgl.display");
    return false;
  }
  valid(S_ISREG(st.st_mode) && !st.st_size && st.st_uid == geteuid() && !(st.st_mode & 077),
        "virgl.display must be a private empty file");
  return true;
}

// Whether the monitor can show this.
bool Device::showable(const Scanout &s) const {
  auto it = resources_.find(s.resource);
  if (it == resources_.end())
    return false;
  const auto &a = it->second.args;
  return a.target == Tex2D && a.nr_samples <= 1 && pixel(a.format) && readable(a.format) &&
         s.width && s.height && u64(s.x) + s.width <= a.width && u64(s.y) + s.height <= a.height;
}

void Device::setScanout(const Scanout &s) {
  if (s.resource)
    resource(s.resource);
  if (!monitor_)
    return;
  // Linux still sends a size when it turns the monitor off.
  valid(!s.resource || showable(s));
  scanout_ = s.resource ? s : Scanout{};
}

// The picture always comes from the live resource, so a flush has nothing to
// copy. Viewers can tell from the count that there is something new.
void Device::flush(u32 id, const virtio_gpu_rect &r) {
  const auto &a = resource(id).args;
  if (!monitor_)
    return;
  valid(u64(r.x) + r.width <= a.width && u64(r.y) + r.height <= a.height);
  if (id == scanout_.resource)
    ++stats_.flushes;
}

// This leaves the guest's pages, the journal and the guest's contexts alone, and
// so needs no lock against save(), which only reads.
std::string Device::frame() try {
  if (!monitor_)
    return failure("the display is not enabled");
  const auto s = scanout_;
  if (!s.resource)
    return failure("the display is disconnected");
  auto out = "P6\n" + std::to_string(s.width) + " " + std::to_string(s.height) + "\n255\n";
  const u64 count = u64(s.width) * s.height, header = out.size();
  if (count * 3 > MaxFrame - header)
    return failure("the picture is larger than 8 MiB");
  // Reading pixels waits for the GPU without a limit of its own.
  if (!settle(GpuPatience))
    return failure("the GPU is busy");
  Bytes image(count * 4);
  iovec all{image.data(), image.size()};
  Box box{s.x, s.y, 0, s.width, s.height, 1};
  // Rows arrive in the guest's order, the top one first. The renderer accounts
  // for Y_0_TOP, which dumb buffers have and Mesa's do not.
  int error = virgl_renderer_transfer_read_iov(s.resource, 0, 0, s.width * 4, 0, &box, 0, &all, 1);
  virgl_renderer_force_ctx_0();
  if (error)
    return failure("cannot read the picture");
  const auto p = *pixel(resource(s.resource).args.format);
  out.resize(header + count * 3);
  auto to = out.data() + header;
  for (auto from = image.data(), end = from + image.size(); from != end; from += 4) {
    *to++ = char(from[p.r]);
    *to++ = char(from[p.g]);
    *to++ = char(from[p.b]);
  }
  return out;
} catch (const std::bad_alloc &) {
  return failure("out of memory");
}
} // namespace vx::virgl
