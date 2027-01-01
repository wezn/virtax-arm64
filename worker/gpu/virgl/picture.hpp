#pragma once
// What a viewer gets from one readback of the monitor. The GL thread only copies
// the pixels. Every viewer converts them on its own thread.
#include "../wire.hpp"
#include <algorithm>
#include <array>
#include <optional>
#include <string>
#ifdef __ARM_NEON
#include <arm_neon.h>
#endif

namespace vx::virgl {
constexpr u64 MaxFrame = 8 * u64(MiB); // Of one reply, with its header.

struct Picture {
  std::string error; // A complete JSON reply. The rest is empty.
  u32 width = 0, height = 0;
  std::array<Byte, 3> at{}; // Where a pixel of four bytes has red, green and blue.
  Bytes pixels;
};

inline std::string ppm(const Picture &p) {
  auto out = "P6\n" + std::to_string(p.width) + " " + std::to_string(p.height) + "\n255\n";
  const size_t header = out.size();
  out.resize(header + size_t(p.width) * p.height * 3);
  auto to = out.data() + header;
  const auto [r, g, b] = p.at;
  for (auto from = p.pixels.data(), end = from + p.pixels.size(); from != end; from += 4) {
    *to++ = char(from[r]);
    *to++ = char(from[g]);
    *to++ = char(from[b]);
  }
  return out;
}

namespace nv12 {
// BT.601 in the limited range, with the 8-bit weights that libyuv uses.
inline Byte luma(int r, int g, int b) { return Byte(((66 * r + 129 * g + 25 * b + 128) >> 8) + 16); }
inline Byte blue(int r, int g, int b) {
  return Byte(((112 * b - 74 * g - 38 * r + 128) >> 8) + 128);
}
inline Byte red(int r, int g, int b) {
  return Byte(((112 * r - 94 * g - 18 * b + 128) >> 8) + 128);
}

inline void lumaRow(const Byte *from, Byte *to, u32 width, const std::array<Byte, 3> &at) {
  u32 x = 0;
#ifdef __ARM_NEON
  for (; x + 16 <= width; x += 16) {
    const auto p = vld4q_u8(from + x * 4);
    const auto r = p.val[at[0]], g = p.val[at[1]], b = p.val[at[2]];
    auto low = vmull_u8(vget_low_u8(r), vdup_n_u8(66));
    low = vmlal_u8(low, vget_low_u8(g), vdup_n_u8(129));
    low = vmlal_u8(low, vget_low_u8(b), vdup_n_u8(25));
    auto high = vmull_u8(vget_high_u8(r), vdup_n_u8(66));
    high = vmlal_u8(high, vget_high_u8(g), vdup_n_u8(129));
    high = vmlal_u8(high, vget_high_u8(b), vdup_n_u8(25));
    vst1q_u8(to + x, vaddq_u8(vcombine_u8(vrshrn_n_u16(low, 8), vrshrn_n_u16(high, 8)), vdupq_n_u8(16)));
  }
#endif
  for (; x < width; ++x)
    to[x] = luma(from[x * 4 + at[0]], from[x * 4 + at[1]], from[x * 4 + at[2]]);
}

// One pair of color samples for every two by two pixels.
inline void chromaRow(const Byte *a, const Byte *b, Byte *to, u32 width,
                      const std::array<Byte, 3> &at) {
  u32 x = 0;
#ifdef __ARM_NEON
  for (; x + 16 <= width; x += 16) {
    const auto p = vld4q_u8(a + x * 4), q = vld4q_u8(b + x * 4);
    int16x8_t mean[3];
    for (int c = 0; c < 3; ++c)
      mean[c] = vreinterpretq_s16_u16(
          vrshrq_n_u16(vpadalq_u8(vpaddlq_u8(p.val[at[size_t(c)]]), q.val[at[size_t(c)]]), 2));
    auto u = vmulq_n_s16(mean[2], 112);
    u = vmlsq_n_s16(vmlsq_n_s16(u, mean[1], 74), mean[0], 38);
    auto v = vmulq_n_s16(mean[0], 112);
    v = vmlsq_n_s16(vmlsq_n_s16(v, mean[1], 94), mean[2], 18);
    const auto middle = vdup_n_u8(128);
    uint8x8x2_t out;
    out.val[0] = vadd_u8(vreinterpret_u8_s8(vrshrn_n_s16(u, 8)), middle);
    out.val[1] = vadd_u8(vreinterpret_u8_s8(vrshrn_n_s16(v, 8)), middle);
    vst2_u8(to + x, out);
  }
#endif
  for (; x < width; x += 2) {
    int mean[3];
    for (size_t c = 0; c < 3; ++c) {
      const u32 i = x * 4 + at[c];
      mean[c] = (a[i] + a[i + 4] + b[i] + b[i + 4] + 2) >> 2;
    }
    to[x] = blue(mean[0], mean[1], mean[2]);
    to[x + 1] = red(mean[0], mean[1], mean[2]);
  }
}
} // namespace nv12

// What a video encoder takes: a line of text, a plane of brightness and a plane
// of color pairs. Nothing if the size is odd.
inline std::optional<std::string> video(const Picture &p) {
  if (p.width % 2 || p.height % 2)
    return std::nullopt;
  auto out = "NV12 " + std::to_string(p.width) + " " + std::to_string(p.height) + "\n";
  const size_t header = out.size(), stride = size_t(p.width) * 4;
  out.resize(header + size_t(p.width) * p.height * 3 / 2);
  auto y = reinterpret_cast<Byte *>(out.data()) + header, uv = y + size_t(p.width) * p.height;
  for (u32 row = 0; row < p.height; row += 2) {
    const auto a = p.pixels.data() + row * stride, b = a + stride;
    nv12::lumaRow(a, y + size_t(row) * p.width, p.width, p.at);
    nv12::lumaRow(b, y + size_t(row + 1) * p.width, p.width, p.at);
    nv12::chromaRow(a, b, uv + size_t(row / 2) * p.width, p.width, p.at);
  }
  return out;
}
} // namespace vx::virgl
