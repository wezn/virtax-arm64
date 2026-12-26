#pragma once
// The virtio-gpu device model. Commands arrive as raw control queue requests
// and run on virglrenderer. All calls except info() belong to the GL thread.
#include "layout.hpp"
#include "memory.hpp"
#include <linux/virtio_gpu.h>
#include <map>
#include <memory>
#include <mutex>
#include <set>

namespace vx::virgl {
constexpr u32 MaxContexts = 256;
constexpr u32 MaxResources = 65536;
constexpr u32 MaxSegments = 1U << 20;        // Backing entries per resource.
constexpr u64 MaxLiveSegments = 1ULL << 22;  // Backing entries per device.
constexpr u32 MaxStream = MaxMessage - 64;

// The renderer can no longer be trusted. The process must exit.
struct Fatal : std::runtime_error {
  using std::runtime_error::runtime_error;
};
// A guest error, answered with a virtio-gpu response code.
struct Refused {
  u32 code;
};

struct Resource {
  virgl_renderer_resource_create_args args{};
  u64 bytes = 0;
  std::unique_ptr<Backing> backing;
};

struct Context {
  std::string name;
  std::set<u32> resources;
};

class Device {
public:
  explicit Device(Reader memory);
  ~Device();
  Device(const Device &) = delete;
  Device &operator=(const Device &) = delete;

  // Returns the response. The VMM bounds it by the guest's writable buffers.
  Bytes control(Bytes &request);
  void cursor(View request);
  void reset();
  std::string info();

private:
  struct Capset {
    u32 id, version;
    Bytes data;
  };
  struct Stats {
    u64 contexts = 0, resources = 0, resourceBytes = 0;
    u64 commands = 0, submissions = 0, fences = 0, errors = 0;
  };

  void execute(const virtio_gpu_ctrl_hdr &header, Bytes &request, Packet &out);
  void create(const virgl_renderer_resource_create_args &args);
  void unref(u32 id);
  void attach(u32 id, Reader &in, u32 count);
  void transfer(u32 context, u32 id, const Box &box, u32 level, u32 stride, u32 layer, u64 offset,
                bool upload);
  int download(u32 context, Resource &r, const Layout &l, Box box, u32 level, u64 offset);
  bool readable(u32 format) const;
  void submit(u32 context, std::span<u32> words);
  Resource &resource(u32 id);
  Context &context(u32 id);
  void fence();
  void publish();

  // Contexts must be destroyed before the display and the guest's memory.
  Memory memory_;
  Display display_;
  virgl_renderer_callbacks callbacks_{};
  std::vector<Capset> capsets_;
  std::map<u32, Resource> resources_;
  std::map<u32, Context> contexts_;
  u64 bytes_ = 0, segments_ = 0;
  u32 fence_ = 0, retired_ = 0;
  Stats stats_, published_;
  std::mutex publish_;
};
} // namespace vx::virgl
