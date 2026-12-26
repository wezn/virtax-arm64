#pragma once
// Image layout arithmetic, matching virglrenderer's own transfer checks.
#include "display.hpp"
#include <optional>

// virglrenderer only declares this.
struct virgl_box {
  uint32_t x, y, z, w, h, d;
};

namespace vx::virgl {
using Box = virgl_box;
constexpr u64 MaxResourceBytes = 8ULL << 30; // Estimated GL storage per device.

struct Format {
  Byte width, height, bytes;
};
inline constexpr Format Formats[] = {
#include "formats.inc"
};

// Gallium texture targets.
enum Target : u32 { Buffer, Tex1D, Tex2D, Tex3D, Cube, Rect, Tex1DArray, Tex2DArray, CubeArray };

struct Layout {
  u64 row, rows, layers;  // Bytes per row of blocks, rows per layer.
  u64 stride, layerStride, size;
  bool even; // The strides are multiples of the unit below them.
};
// One contiguous range.
inline Layout plain(u64 size) { return {size, 1, 1, size, size, size, true}; }

inline u64 minify(u32 size, u32 level) { return std::max<u64>(1, level < 32 ? size >> level : 0); }
inline u64 blocks(u64 size, u32 block) { return (size + block - 1) / block; }

// Estimated storage. Rejects formats that have no single-plane layout.
std::optional<u64> storage(const virgl_renderer_resource_create_args &args);
// Empty if virglrenderer would refuse this box or these strides.
std::optional<Layout> layout(const virgl_renderer_resource_create_args &args, const Box &box,
                             u32 level, u32 stride, u32 layerStride);
} // namespace vx::virgl
