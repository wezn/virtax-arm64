#pragma once
// The virtio-gpu device model. Commands arrive as raw control queue requests
// and run on virglrenderer. All calls except info() and save() belong to the GL
// thread.
#include "journal.hpp"
#include "memory.hpp"
#include "scanout.hpp"
#include "stream.hpp"
#include <linux/virtio_gpu.h>
#include <mutex>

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
  // During a restore, backing is scratch memory and live has the guest's pages.
  std::unique_ptr<Backing> backing, live;
  Journal::Handle group;
};

// virglrenderer keeps these buffers in host memory while they have no pages.
inline bool keptByHost(const Resource &r) { return r.args.bind == 1U << 17; }

struct Context {
  std::string name;
  std::set<u32> resources;
  Journal::Handle group;
  // Query types by sub-context and handle.
  u32 sub = 0;
  std::map<std::pair<u32, u32>, u32> queries;
};

std::string quote(std::string_view text); // For JSON.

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
  // Writes ./virgl.save for the current state. The VMM must be paused, so that
  // the state matches the guest's RAM. Returns a JSON object.
  std::string save();
  // Rebuilds the state in ./virgl.restore. Guest RAM stays as it is. After an
  // exception the device is empty.
  void restore();
  // What the monitor shows, as a binary PPM file, or a JSON object with an error.
  std::string frame();
  bool monitor() const { return monitor_; }

private:
  struct Capset {
    u32 id, version;
    Bytes data;
  };
  struct Stats {
    u64 contexts = 0, resources = 0, resourceBytes = 0;
    u64 commands = 0, submissions = 0, fences = 0, errors = 0;
    u64 journalBytes = 0, journalRecords = 0;
    u64 flushes = 0;
    Scanout scanout;
    std::string blocked;
  };

  void execute(const virtio_gpu_ctrl_hdr &header, Bytes &request, Packet &out);
  void create(const virgl_renderer_resource_create_args &args);
  void unref(u32 id);
  void attach(u32 id, Reader &in, u32 count);
  void transfer(u32 context, u32 id, const Box &box, u32 level, u32 stride, u32 layer, u64 offset,
                bool upload);
  int download(u32 context, Resource &r, const Layout &l, Box box, u32 level, u64 offset);
  bool readable(u32 format) const;
  bool showable(const Scanout &s) const;
  void setScanout(const Scanout &s);
  void flush(u32 id, const virtio_gpu_rect &r);
  void submit(u32 context, std::span<u32> words);
  Bytes run(Bytes &request);
  std::string prepare(Context &ctx, std::span<u32> words, bool &results);
  void capture(u32 resource, const Resource &source, u64 offset, const Layout &layout);
  void replay(Record record);
  void adopt();
  void clear();
  std::array<Byte, 32> digest() const;
  Bytes identity() const;
  Resource &resource(u32 id);
  Context &context(u32 id);
  bool settle(std::chrono::milliseconds limit);
  void fence();
  void publish();

  const bool monitor_ = monitorRequested();
  // Contexts must be destroyed before the display and the guest's memory.
  Memory memory_;
  std::array<Byte, 32> library_;
  Display display_;
  virgl_renderer_callbacks callbacks_{};
  std::vector<Capset> capsets_;
  std::map<u32, Resource> resources_;
  std::map<u32, Context> contexts_;
  Scanout scanout_;
  u64 bytes_ = 0, segments_ = 0;
  u32 fence_ = 0, retired_ = 0;
  Journal journal_;
  std::vector<Capture> captures_; // For the current command.
  Journal::Handle changed_;       // Whose state it changed, if any.
  bool closing_ = false;          // It removed a context or resource.
  bool replaying_ = false;
  std::mutex mutex_; // Held by every command and by save().
  Stats stats_, published_;
  std::mutex publish_;
};
} // namespace vx::virgl
