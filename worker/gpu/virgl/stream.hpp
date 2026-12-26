#pragma once
// The parts of the virgl command stream this device has to understand. Each
// command is a header word, u8 opcode, u8 object type, u16 length, followed by
// that many words.
#include "../wire.hpp"

namespace vx::virgl {
enum class Op3D : u32 {
  CreateObject = 1,
  DestroyObject = 3,
  GetQueryResult = 21,
  SetRenderCondition = 26,
  SetSubContext = 28,
  CreateSubContext = 29,
  DestroySubContext = 30,
  GetQueryResultBuffer = 42,
  Transfer = 43,
  CopyTransfer = 45,
  PipeResourceCreate = 48,
  PipeResourceSetType = 49,
  GetMemoryInfo = 50,
  LinkShader = 52, // The last one before the video commands.
};

struct Stream {
  Op3D op;
  u32 object;
  std::span<u32> args;
};

// The device offers no blob resources, no video and no copy transfers from the
// host, so a guest has no reason to send what depends on them. Mesa downloads
// with virtio-gpu commands only.
inline bool supported(const Stream &c) {
  switch (c.op) {
  case Op3D::PipeResourceCreate:
  case Op3D::PipeResourceSetType:
    return false;
  case Op3D::Transfer:
    return c.args.size() == 13 && c.args[12] == 1;
  case Op3D::CopyTransfer:
    return c.args.size() == 14 && !(c.args[13] & 2);
  default:
    return c.op <= Op3D::LinkShader;
  }
}

// False if a command is truncated or refused by the visitor.
template <class F> bool walk(std::span<u32> words, F visit) {
  while (!words.empty()) {
    u32 header = words[0];
    size_t length = header >> 16;
    if (length >= words.size() ||
        !visit(Stream{Op3D(header & 0xff), header >> 8 & 0xff, words.subspan(1, length)}))
      return false;
    words = words.subspan(1 + length);
  }
  return true;
}
} // namespace vx::virgl
