#include "layout.hpp"

namespace vx::virgl {
std::optional<u64> storage(const virgl_renderer_resource_create_args &a) {
  if (a.format >= std::size(Formats) || !Formats[a.format].bytes || a.last_level > 15 ||
      a.nr_samples > 64)
    return {};
  // This also keeps the products below within 64 bits.
  if (a.target != Buffer && (a.width > 32768 || a.height > 32768 || a.depth > 32768 ||
                             a.array_size > 32768))
    return {};
  if (a.target == Buffer)
    return a.width;
  const auto &f = Formats[a.format];
  u64 total = 0;
  for (u32 level = 0; level <= a.last_level; ++level)
    total += blocks(minify(a.width, level), f.width) * blocks(minify(a.height, level), f.height) *
             f.bytes * minify(a.depth, level);
  u64 copies = u64(std::max(a.array_size, 1U)) * std::max(a.nr_samples, 1U);
  if (total > MaxResourceBytes / copies)
    return {};
  return total * copies;
}

std::optional<Layout> layout(const virgl_renderer_resource_create_args &a, const Box &box,
                             u32 level, u32 stride, u32 layerStride) {
  if (level > a.last_level || !box.w || !box.h || !box.d)
    return {};
  u64 depth = 1;
  if (a.target == Tex3D)
    depth = minify(a.depth, level);
  else if (a.target == Cube || a.target == Tex1DArray || a.target == Tex2DArray ||
           a.target == CubeArray)
    depth = a.array_size;
  const u64 width = minify(a.width, level), height = minify(a.height, level);
  if (u64(box.x) + box.w > width || u64(box.y) + box.h > height || u64(box.z) + box.d > depth)
    return {};

  const auto &f = Formats[a.format];
  Layout l{};
  l.row = blocks(box.w, f.width) * f.bytes;
  l.rows = blocks(box.h, f.height);
  l.layers = box.d;
  l.stride = stride ? stride : blocks(width, f.width) * f.bytes;
  l.layerStride = layerStride ? layerStride : blocks(height, f.height) * l.stride;
  if (l.stride < l.row || l.layerStride < l.rows * l.stride)
    return {};
  l.size = (l.layers - 1) * l.layerStride + (l.rows - 1) * l.stride + l.row;
  l.even = l.stride % f.bytes == 0 && l.layerStride % l.stride == 0;
  // Buffers move box.w bytes whatever their format is.
  if (a.target == Buffer)
    l.size = l.row = std::max<u64>(l.row, box.w);
  // virglrenderer computes these in 32 bits.
  if (l.stride > INT32_MAX || l.layerStride > INT32_MAX || l.size > INT32_MAX)
    return {};
  return l;
}
} // namespace vx::virgl
