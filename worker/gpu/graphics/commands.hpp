#pragma once
#include "../wire.hpp"
#include <GLES2/gl2.h>
#include <algorithm>

namespace vx::graphics {
constexpr u32 Protocol = 0x314c4756; // VGL1 inside Op::Gl
constexpr u32 MaxDimension = 4096;
constexpr u32 MaxAttributes = 16;
constexpr u32 MaxSource = MiB;
constexpr u32 MaxCommands = 262144;
constexpr u32 MaxReplay = 64 * MiB;
constexpr u32 MaxBuffers = 256 * MiB;
constexpr u32 MaxRequest = Transfer + 256;

// Record only successful mutations and locations that must stay identical.
// Never forward client addresses, native object names or EGL handles.
enum class Cmd : u32 {
  Probe = 1,
  Start,
  Stop,
  Error,
  Raise,
  Present,
  Finish,
  Flush,
  GetString,
  Is,
  IsEnabled,
  GetState,
  GetBuffer,
  GetShader,
  GetProgram,
  GetShaderSource,
  GetShaderLog,
  GetProgramLog,
  GetPrecision,
  GetAttached,
  GetActiveAttrib,
  GetActiveUniform,
  GetUniform,
  GetVertex,
  GetTexture,
  CheckFramebuffer,
  GetAttachment,
  GetRenderbuffer,
  ReadPixels,
  IndexRange,
  ReleaseCompiler,
  FirstMutation,
  CreateShader,
  CreateProgram,
  Generate,
  Delete,
  Bind,
  BufferData,
  BufferSubData,
  ShaderSource,
  CompileShader,
  AttachShader,
  DetachShader,
  LinkProgram,
  ValidateProgram,
  UseProgram,
  BindAttrib,
  AttribLocation,
  UniformLocation,
  Uniform,
  VertexPointer,
  VertexEnable,
  DrawArrays,
  DrawElements,
  PixelStore,
  TexImage,
  TexSubImage,
  TexParameter,
  CopyTexImage,
  CopyTexSubImage,
  RenderbufferStorage,
  AttachRenderbuffer,
  AttachTexture,
#define VX_GL(name, ...) name,
#include "scalars.inc"
#undef VX_GL
  End
};
inline bool recorded(Cmd cmd) { return cmd > Cmd::FirstMutation && cmd < Cmd::End; }

enum class Kind : u32 { Buffer = 1, Texture, Framebuffer, Renderbuffer, Shader, Program };

struct Fault {
  GLenum code;
  bool undefinedState = false;
};
inline void check(bool ok, GLenum code = GL_INVALID_VALUE) {
  if (!ok)
    throw Fault{code};
}
inline bool errorCode(GLenum e) {
  return e == GL_INVALID_ENUM || e == GL_INVALID_VALUE || e == GL_INVALID_OPERATION ||
         e == GL_INVALID_FRAMEBUFFER_OPERATION || e == GL_OUT_OF_MEMORY;
}
inline u32 componentBytes(GLenum type) {
  switch (type) {
  case GL_BYTE:
  case GL_UNSIGNED_BYTE:
    return 1;
  case GL_SHORT:
  case GL_UNSIGNED_SHORT:
    return 2;
  case GL_FLOAT:
  case GL_FIXED:
    return 4;
  default:
    throw Fault{GL_INVALID_ENUM};
  }
}
inline u32 indexBytes(GLenum type) {
  switch (type) {
  case GL_UNSIGNED_BYTE:
    return 1;
  case GL_UNSIGNED_SHORT:
    return 2;
  case GL_UNSIGNED_INT:
    return 4; // OES_element_index_uint
  default:
    throw Fault{GL_INVALID_ENUM};
  }
}
inline u64 vertexCount(View indices, u32 bytes) {
  if (indices.empty())
    return 0;
  u32 largest = 0;
  while (!indices.empty()) {
    u32 index = 0;
    memcpy(&index, indices.data(), bytes);
    largest = std::max(largest, index);
    indices = indices.subspan(bytes);
  }
  return u64(largest) + 1;
}

struct Attribute {
  bool enabled = false;
  GLuint buffer = 0;
  GLint size = 4;
  GLenum type = GL_FLOAT;
  GLboolean normalized = GL_FALSE;
  GLsizei stride = 0;
  // A guest pointer only on the guest, or a byte offset in a bound buffer.
  uintptr_t pointer = 0;

  bool detached = false;

  void detach(GLuint id) {
    if (id && buffer == id) {
      buffer = 0;
      // Keep the old offset queryable. Never interpret it as a client address.
      detached = true;
    }
  }

  u64 bytes(u64 vertices) const {
    u32 width = componentBytes(type) * size;
    return vertices ? (vertices - 1) * (stride ? stride : width) + width : 0;
  }
};

struct Rows {
  size_t width; // bytes, excluding padding
  size_t stride;
  size_t bytes(GLsizei height) const { return height ? (height - 1) * stride + width : 0; }
};
inline Rows rows(GLsizei width, GLenum format, GLenum type, u32 align) {
  check(width >= 0 && u32(width) <= MaxDimension);
  u32 pixel;
  switch (format) {
  case GL_ALPHA:
  case GL_LUMINANCE:
    pixel = 1;
    break;
  case GL_LUMINANCE_ALPHA:
    pixel = 2;
    break;
  case GL_RGB:
    pixel = 3;
    break;
  case GL_RGBA:
    pixel = 4;
    break;
  default:
    throw Fault{GL_INVALID_ENUM};
  }
  if (type != GL_UNSIGNED_BYTE) {
    check(type == GL_UNSIGNED_SHORT_5_6_5 || type == GL_UNSIGNED_SHORT_4_4_4_4 ||
              type == GL_UNSIGNED_SHORT_5_5_5_1,
          GL_INVALID_ENUM);
    check(format == (type == GL_UNSIGNED_SHORT_5_6_5 ? GL_RGB : GL_RGBA), GL_INVALID_OPERATION);
    pixel = 2;
  }
  u32 bytes = width * pixel;
  return {bytes, (bytes + align - 1) & ~(align - 1)};
}

inline bool texParameter(GLenum name) {
  return name == GL_TEXTURE_MIN_FILTER || name == GL_TEXTURE_MAG_FILTER ||
         name == GL_TEXTURE_WRAP_S || name == GL_TEXTURE_WRAP_T;
}
inline u32 uniformComponents(GLenum type) {
  switch (type) {
  case GL_FLOAT:
  case GL_INT:
  case GL_BOOL:
  case GL_SAMPLER_2D:
  case GL_SAMPLER_CUBE:
    return 1;
  case GL_FLOAT_VEC2:
  case GL_INT_VEC2:
  case GL_BOOL_VEC2:
    return 2;
  case GL_FLOAT_VEC3:
  case GL_INT_VEC3:
  case GL_BOOL_VEC3:
    return 3;
  case GL_FLOAT_VEC4:
  case GL_INT_VEC4:
  case GL_BOOL_VEC4:
  case GL_FLOAT_MAT2:
    return 4;
  case GL_FLOAT_MAT3:
    return 9;
  case GL_FLOAT_MAT4:
    return 16;
  default:
    throw Fault{GL_INVALID_ENUM};
  }
}
} // namespace vx::graphics
