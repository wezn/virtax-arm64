#include "guest.hpp"
#include <unordered_map>
#include <utility>

extern "C" int vxGpuCall(unsigned op, const void *request, size_t requestSize, void *reply,
                         size_t *replySize);

using namespace vx;
using namespace vx::graphics;

namespace {
// This shadow is in the guest process and travels with its VM snapshot. Only
// the current EGL thread can access it. No client pointer crosses the wire.
struct Shadow {
  GLuint array = 0, element = 0;
  u32 pack = 4, unpack = 4;
  std::array<Attribute, MaxAttributes> attributes;
  std::unordered_map<GLenum, std::string> strings;
};
Shadow gl;
thread_local bool current = false;
thread_local GLenum localError = GL_NO_ERROR;

template <class T> void argument(Packet &packet, T value) {
  if constexpr (std::is_same_v<T, GLfloat>)
    packet.f(value);
  else
    packet.u(u32(value));
}
template <class... Args> Packet message(Cmd cmd, Args... args) {
  Packet packet;
  packet.u(Protocol).u(u32(cmd));
  (argument(packet, args), ...);
  return packet;
}

struct Rejected {}; // GL error already latched by the backend.
struct Response {
  Bytes bytes;
  View data() const { return View(bytes).subspan(sizeof(u32)); }
  u32 word() const {
    Reader in(data());
    auto value = in.u();
    in.end();
    return value;
  }
};

Response send(const Packet &packet, size_t capacity = 0) {
  check(packet.data.size() <= MaxRequest, GL_OUT_OF_MEMORY);
  size_t n = sizeof(u32) + capacity;
  Response result{Bytes(n)};
  valid(vxGpuCall(unsigned(Op::Gl), packet.data.data(), packet.data.size(), result.bytes.data(),
                  &n) == 0 &&
            n >= sizeof(u32) && n <= result.bytes.size(),
        "GLES transport");
  result.bytes.resize(n);
  Reader in(result.bytes);
  if (in.u())
    throw Rejected{};
  return result;
}

void raiseError(GLenum error) noexcept {
  if (current) {
    try {
      send(message(Cmd::Raise, error));
    } catch (Rejected) {
      return;
    } catch (...) {
    }
  }
  if (!localError)
    localError = error;
}

template <class F> auto invoke(F fn) noexcept -> std::invoke_result_t<F> {
  try {
    check(current, GL_INVALID_OPERATION);
    return fn();
  } catch (Rejected) {
  } catch (Fault e) {
    raiseError(e.code);
  } catch (const std::bad_alloc &) {
    raiseError(GL_OUT_OF_MEMORY);
  } catch (...) {
    if (!localError)
      localError = GL_INVALID_OPERATION;
  }
  if constexpr (!std::is_void_v<std::invoke_result_t<F>>)
    return {};
}

template <class... Args> void submit(Cmd cmd, Args... args) {
  invoke([&] { send(message(cmd, args...)); });
}
template <class... Args> u32 single(Cmd cmd, Args... args) {
  return invoke([&] { return send(message(cmd, args...), sizeof(u32)).word(); });
}
void copy(void *dst, View data) {
  if (!data.empty()) {
    check(dst);
    memcpy(dst, data.data(), data.size());
  }
}

template <class T, class... Args> void get(T *data, u32 maximum, Cmd cmd, Args... args) {
  invoke([&] {
    check(data);
    auto result = send(message(cmd, args...), maximum * sizeof(T));
    copy(data, result.data());
  });
}

void uploadRange(GLenum target, u32 offset, u32 size, const void *data) {
  auto cursor = static_cast<const Byte *>(data);
  do {
    auto chunk = std::min(size, Transfer);
    auto request = message(Cmd::BufferSubData, target, chunk, offset);
    request.raw(cursor, chunk);
    send(request);
    offset += chunk;
    size -= chunk;
    if (chunk)
      cursor += chunk;
  } while (size);
}

void generate(Kind kind, GLsizei n, GLuint *ids) {
  invoke([&] {
    check(n >= 0 && (ids || !n));
    check(u32(n) <= MaxObjects, GL_OUT_OF_MEMORY);
    auto response = send(message(Cmd::Generate, kind, n), n * sizeof(GLuint));
    valid(response.data().size() == n * sizeof(GLuint));
    copy(ids, response.data());
  });
}
void removeNames(Kind kind, GLsizei n, const GLuint *ids) {
  invoke([&] {
    check(n >= 0 && (ids || !n) && u32(n) <= MaxObjects);
    auto request = message(Cmd::Delete, kind, n);
    request.raw(ids, n * sizeof(GLuint));
    send(request);
    if (kind == Kind::Buffer) {
      for (GLsizei i = 0; i < n; ++i) {
        if (gl.array == ids[i])
          gl.array = 0;
        if (gl.element == ids[i])
          gl.element = 0;
        for (auto &attribute : gl.attributes)
          attribute.detach(ids[i]);
      }
    }
  });
}
} // namespace

extern "C" bool vxGlControl(Cmd cmd, u32 width, u32 height) noexcept {
  try {
    send(cmd == Cmd::Start ? message(cmd, width, height) : message(cmd));
    if (cmd == Cmd::Start || cmd == Cmd::Stop)
      gl = Shadow{};
    return true;
  } catch (...) {
    return false;
  }
}
extern "C" void vxGlCurrent(bool active) noexcept {
  current = active;
  localError = GL_NO_ERROR;
}

extern "C" {
GLenum glGetError() {
  if (localError)
    return std::exchange(localError, GL_NO_ERROR);
  if (!current)
    return GL_NO_ERROR;
  try {
    return send(message(Cmd::Error), sizeof(u32)).word();
  } catch (...) {
    return GL_INVALID_OPERATION;
  }
}
const GLubyte *glGetString(GLenum key) {
  return invoke([&] {
    auto found = gl.strings.find(key);
    if (found == gl.strings.end()) {
      auto response = send(message(Cmd::GetString, key), 65535 + sizeof(u32));
      Reader in(response.data());
      found = gl.strings.emplace(key, in.text()).first;
      in.end();
    }
    return reinterpret_cast<const GLubyte *>(found->second.c_str());
  });
}

#define VX_GL(name, args, ...)                                                                     \
  void gl##name args { submit(Cmd::name, __VA_ARGS__); }
#include "scalars.inc"
#undef VX_GL
void glFinish() { submit(Cmd::Finish); }
void glFlush() { submit(Cmd::Flush); }
void glReleaseShaderCompiler() { submit(Cmd::ReleaseCompiler); }
GLboolean glIsEnabled(GLenum cap) { return single(Cmd::IsEnabled, cap); }

void glGetIntegerv(GLenum key, GLint *data) { get(data, 4, Cmd::GetState, key, GL_INT); }
void glGetBooleanv(GLenum key, GLboolean *data) { get(data, 4, Cmd::GetState, key, GL_BOOL); }
void glGetFloatv(GLenum key, GLfloat *data) { get(data, 4, Cmd::GetState, key, GL_FLOAT); }
void glGetBufferParameteriv(GLenum target, GLenum key, GLint *value) {
  get(value, 1, Cmd::GetBuffer, target, key);
}

#define OBJECT(name)                                                                               \
  void glGen##name##s(GLsizei n, GLuint *ids) { generate(Kind::name, n, ids); }                    \
  void glDelete##name##s(GLsizei n, const GLuint *ids) { removeNames(Kind::name, n, ids); }        \
  GLboolean glIs##name(GLuint id) { return single(Cmd::Is, Kind::name, id); }
OBJECT(Buffer)
OBJECT(Texture)
OBJECT(Framebuffer)
OBJECT(Renderbuffer)
#undef OBJECT
GLboolean glIsShader(GLuint id) { return single(Cmd::Is, Kind::Shader, id); }
GLboolean glIsProgram(GLuint id) { return single(Cmd::Is, Kind::Program, id); }
void glDeleteShader(GLuint id) { removeNames(Kind::Shader, 1, &id); }
void glDeleteProgram(GLuint id) { removeNames(Kind::Program, 1, &id); }
GLuint glCreateShader(GLenum type) { return single(Cmd::CreateShader, type); }
GLuint glCreateProgram() { return single(Cmd::CreateProgram); }

void glBindTexture(GLenum target, GLuint id) { submit(Cmd::Bind, Kind::Texture, target, id); }
void glBindFramebuffer(GLenum target, GLuint id) {
  submit(Cmd::Bind, Kind::Framebuffer, target, id);
}
void glBindRenderbuffer(GLenum target, GLuint id) {
  submit(Cmd::Bind, Kind::Renderbuffer, target, id);
}
void glBindBuffer(GLenum target, GLuint id) {
  invoke([&] {
    send(message(Cmd::Bind, Kind::Buffer, target, id));
    (target == GL_ARRAY_BUFFER ? gl.array : gl.element) = id;
  });
}
void glBufferData(GLenum target, GLsizeiptr size, const void *data, GLenum usage) {
  invoke([&] {
    check(size >= 0);
    check(size <= MaxBuffers, GL_OUT_OF_MEMORY);
    auto request = message(Cmd::BufferData, target, size, usage);
    if (data && size <= Transfer)
      request.raw(data, size);
    send(request);
    if (data && size > Transfer)
      uploadRange(target, 0, size, data);
  });
}
void glBufferSubData(GLenum target, GLintptr offset, GLsizeiptr size, const void *data) {
  invoke([&] {
    check(offset >= 0 && offset <= MaxBuffers && size >= 0 && size <= MaxBuffers &&
          (data || !size));
    if (size > Transfer) {
      // Reject a bad range before any prefix of a split write takes effect.
      auto capacity = send(message(Cmd::GetBuffer, target, GL_BUFFER_SIZE), sizeof(u32)).word();
      check(u64(offset) + size <= capacity);
    }
    uploadRange(target, offset, size, data);
  });
}

void glShaderSource(GLuint shader, GLsizei count, const GLchar *const *strings,
                    const GLint *lengths) {
  invoke([&] {
    check(count >= 0 && (strings || !count));
    auto request = message(Cmd::ShaderSource, shader);
    size_t remaining = MaxSource;
    for (GLsizei i = 0; i < count; ++i) {
      check(strings[i]);
      size_t length =
          lengths && lengths[i] >= 0 ? size_t(lengths[i]) : strnlen(strings[i], remaining + 1);
      check(length <= remaining, GL_OUT_OF_MEMORY);
      request.raw(strings[i], length);
      remaining -= length;
    }
    send(request);
  });
}
// Compile/link/validation statuses are checked during replay. The API exposes
// them through glGetShaderiv/glGetProgramiv, not these void calls.
void glCompileShader(GLuint shader) { single(Cmd::CompileShader, shader); }
void glLinkProgram(GLuint program) { single(Cmd::LinkProgram, program); }
void glValidateProgram(GLuint program) { single(Cmd::ValidateProgram, program); }
void glUseProgram(GLuint program) { submit(Cmd::UseProgram, program); }
void glAttachShader(GLuint program, GLuint shader) { submit(Cmd::AttachShader, program, shader); }
void glDetachShader(GLuint program, GLuint shader) { submit(Cmd::DetachShader, program, shader); }
void glGetShaderiv(GLuint shader, GLenum key, GLint *params) {
  get(params, 1, Cmd::GetShader, shader, key);
}
void glGetProgramiv(GLuint program, GLenum key, GLint *params) {
  get(params, 1, Cmd::GetProgram, program, key);
}
void glGetShaderPrecisionFormat(GLenum stage, GLenum format, GLint *range, GLint *precision) {
  invoke([&] {
    check(range && precision);
    auto result = send(message(Cmd::GetPrecision, stage, format), 3 * sizeof(GLint));
    Reader in(result.data());
    range[0] = in.u();
    range[1] = in.u();
    *precision = in.u();
  });
}
void glGetAttachedShaders(GLuint program, GLsizei max, GLsizei *count, GLuint *shaders) {
  invoke([&] {
    check(max >= 0 && (shaders || !max));
    auto capacity = std::min(u32(max), MaxObjects);
    auto result = send(message(Cmd::GetAttached, program, capacity), capacity * sizeof(GLuint));
    copy(shaders, result.data());
    if (count)
      *count = result.data().size() / sizeof(GLuint);
  });
}
} // extern "C"

namespace {
void outputString(Cmd cmd, GLuint id, GLsizei capacity, GLsizei *length, GLchar *data,
                  GLuint index = 0, GLint *size = nullptr, GLenum *type = nullptr) {
  invoke([&] {
    check(capacity >= 0 && (data || !capacity));
    auto request = message(cmd, id);
    bool active = cmd == Cmd::GetActiveAttrib || cmd == Cmd::GetActiveUniform;
    if (active)
      request.u(index);
    auto limit = std::min(u32(capacity), MaxSource + 1);
    request.u(limit);
    auto response = send(request, limit + 2 * sizeof(u32));
    Reader in(response.data());
    if (active) {
      auto n = in.u(), t = in.u();
      if (size)
        *size = n;
      if (type)
        *type = t;
    }
    valid(!limit ? in.data.empty() : in.data.size() < limit);
    copy(data, in.data);
    if (limit)
      data[in.data.size()] = 0;
    if (length)
      *length = in.data.size();
  });
}
GLint location(Cmd cmd, GLuint program, const char *name, GLuint index = 0) {
  GLint result = -1;
  invoke([&] {
    check(name && strnlen(name, 65536) <= 65535);
    auto request = message(cmd, program);
    if (cmd == Cmd::BindAttrib)
      request.u(index);
    request.text(name);
    if (cmd == Cmd::BindAttrib)
      send(request);
    else
      result = send(request, sizeof(u32)).word();
  });
  return result;
}

template <class T>
void uniform(GLint location, GLenum type, GLsizei count, const T *data,
             GLboolean transpose = GL_FALSE) {
  invoke([&] {
    check(count >= 0 && !transpose);
    if (location == -1)
      return;
    u64 n = u64(count) * uniformComponents(type) * sizeof(T);
    check(n <= Transfer, GL_OUT_OF_MEMORY);
    check(data || !n);
    auto request = message(Cmd::Uniform, location, type, count);
    request.raw(data, n);
    send(request);
  });
}
} // namespace

extern "C" {
void glGetShaderInfoLog(GLuint id, GLsizei cap, GLsizei *len, GLchar *data) {
  outputString(Cmd::GetShaderLog, id, cap, len, data);
}
void glGetProgramInfoLog(GLuint id, GLsizei cap, GLsizei *len, GLchar *data) {
  outputString(Cmd::GetProgramLog, id, cap, len, data);
}
void glGetShaderSource(GLuint id, GLsizei cap, GLsizei *len, GLchar *data) {
  outputString(Cmd::GetShaderSource, id, cap, len, data);
}
void glGetActiveUniform(GLuint id, GLuint index, GLsizei cap, GLsizei *len, GLint *size,
                        GLenum *type, GLchar *data) {
  outputString(Cmd::GetActiveUniform, id, cap, len, data, index, size, type);
}
void glGetActiveAttrib(GLuint id, GLuint index, GLsizei cap, GLsizei *len, GLint *size,
                       GLenum *type, GLchar *data) {
  outputString(Cmd::GetActiveAttrib, id, cap, len, data, index, size, type);
}
void glBindAttribLocation(GLuint program, GLuint index, const GLchar *name) {
  location(Cmd::BindAttrib, program, name, index);
}
GLint glGetAttribLocation(GLuint program, const GLchar *name) {
  return location(Cmd::AttribLocation, program, name);
}
GLint glGetUniformLocation(GLuint program, const GLchar *name) {
  return location(Cmd::UniformLocation, program, name);
}
void glGetUniformfv(GLuint program, GLint loc, GLfloat *data) {
  get(data, 16, Cmd::GetUniform, program, loc, GL_FLOAT);
}
void glGetUniformiv(GLuint program, GLint loc, GLint *data) {
  get(data, 16, Cmd::GetUniform, program, loc, GL_INT);
}

#define UNIFORMS(suffix, T, base)                                                                  \
  void glUniform1##suffix(GLint loc, T x) { uniform(loc, base, 1, &x); }                           \
  void glUniform2##suffix(GLint loc, T x, T y) {                                                   \
    T v[] = {x, y};                                                                                \
    uniform(loc, base##_VEC2, 1, v);                                                               \
  }                                                                                                \
  void glUniform3##suffix(GLint loc, T x, T y, T z) {                                              \
    T v[] = {x, y, z};                                                                             \
    uniform(loc, base##_VEC3, 1, v);                                                               \
  }                                                                                                \
  void glUniform4##suffix(GLint loc, T x, T y, T z, T w) {                                         \
    T v[] = {x, y, z, w};                                                                          \
    uniform(loc, base##_VEC4, 1, v);                                                               \
  }                                                                                                \
  void glUniform1##suffix##v(GLint loc, GLsizei n, const T *v) { uniform(loc, base, n, v); }       \
  void glUniform2##suffix##v(GLint loc, GLsizei n, const T *v) {                                   \
    uniform(loc, base##_VEC2, n, v);                                                               \
  }                                                                                                \
  void glUniform3##suffix##v(GLint loc, GLsizei n, const T *v) {                                   \
    uniform(loc, base##_VEC3, n, v);                                                               \
  }                                                                                                \
  void glUniform4##suffix##v(GLint loc, GLsizei n, const T *v) { uniform(loc, base##_VEC4, n, v); }
UNIFORMS(f, GLfloat, GL_FLOAT)
UNIFORMS(i, GLint, GL_INT)
#undef UNIFORMS
void glUniformMatrix2fv(GLint loc, GLsizei n, GLboolean t, const GLfloat *v) {
  uniform(loc, GL_FLOAT_MAT2, n, v, t);
}
void glUniformMatrix3fv(GLint loc, GLsizei n, GLboolean t, const GLfloat *v) {
  uniform(loc, GL_FLOAT_MAT3, n, v, t);
}
void glUniformMatrix4fv(GLint loc, GLsizei n, GLboolean t, const GLfloat *v) {
  uniform(loc, GL_FLOAT_MAT4, n, v, t);
}
} // extern "C"

namespace {
void enableAttribute(GLuint i, bool enabled) {
  invoke([&] {
    check(i < MaxAttributes);
    send(message(Cmd::VertexEnable, i, enabled));
    gl.attributes[i].enabled = enabled;
  });
}

void draw(GLenum mode, GLsizei count, u32 firstOrType, const void *indices, bool indexed) {
  invoke([&] {
    check(mode <= GL_TRIANGLE_FAN, GL_INVALID_ENUM);
    check(count >= 0 && (indexed || firstOrType <= INT32_MAX));
    auto request = message(indexed ? Cmd::DrawElements : Cmd::DrawArrays, mode, count, firstOrType);
    u64 vertices = count ? u64(firstOrType) + count : 0;
    if (indexed) {
      u32 width = indexBytes(firstOrType);
      size_t bytes = size_t(count) * width;
      check(bytes <= (gl.element ? MaxBuffers : Transfer), GL_OUT_OF_MEMORY);
      if (gl.element) {
        auto offset = reinterpret_cast<uintptr_t>(indices);
        check(offset <= MaxBuffers, GL_INVALID_OPERATION);
        request.u(offset);
        // With an element buffer and client attributes, only the backend has
        // the current indices. Ask for the required range before copying.
        if (std::any_of(gl.attributes.begin(), gl.attributes.end(),
                        [](const Attribute &a) { return a.enabled && !a.buffer; })) {
          auto response =
              send(message(Cmd::IndexRange, mode, count, firstOrType, offset), sizeof(u64));
          vertices = Reader(response.data()).get();
        }
      } else {
        check(indices || !count, GL_INVALID_OPERATION);
        request.u(0).raw(indices, bytes);
        vertices = vertexCount(View(request.data).last(bytes), width);
      }
    }
    size_t total = request.data.size() - (indexed ? 24 : 20);
    for (const auto &a : gl.attributes) {
      if (!vertices || !a.enabled || a.buffer)
        continue;
      check(!a.detached && a.pointer != 0, GL_INVALID_OPERATION);
      u64 size = a.bytes(vertices);
      check(size <= Transfer - total, GL_OUT_OF_MEMORY);
      request.raw(reinterpret_cast<const void *>(a.pointer), size);
      total += size;
    }
    send(request);
  });
}
void image(GLenum target, GLint level, GLint a, GLint b, GLsizei w, GLsizei h, GLenum format,
           GLenum type, const void *data, bool sub) {
  invoke([&] {
    check(h >= 0 && u32(h) <= MaxDimension);
    auto layout = rows(w, format, type, gl.unpack);
    size_t size = layout.bytes(h);
    check(data || !size || !sub);
    if (!sub) {
      auto request = message(Cmd::TexImage, target, level, a, b, w, h, format, type);
      if (data && size <= Transfer)
        request.raw(data, size);
      send(request);
      if (!data || size <= Transfer)
        return;
      a = b = 0; // Storage allocated. Populate large images in whole-row strips.
    }
    check(b <= INT32_MAX - h);
    GLsizei step = layout.stride ? Transfer / layout.stride : MaxDimension;
    auto pixels = static_cast<const Byte *>(data);
    GLsizei y = 0;
    do {
      GLsizei count = std::min(step, h - y);
      auto request = message(Cmd::TexSubImage, target, level, a, b + y, w, count, format, type);
      if (pixels)
        request.raw(pixels + y * layout.stride, layout.bytes(count));
      send(request);
      y += count;
    } while (y < h);
  });
}
} // namespace

extern "C" {
void glVertexAttrib1f(GLuint i, GLfloat x) { glVertexAttrib4f(i, x, 0, 0, 1); }
void glVertexAttrib2f(GLuint i, GLfloat x, GLfloat y) { glVertexAttrib4f(i, x, y, 0, 1); }
void glVertexAttrib3f(GLuint i, GLfloat x, GLfloat y, GLfloat z) {
  glVertexAttrib4f(i, x, y, z, 1);
}
void glVertexAttrib1fv(GLuint i, const GLfloat *v) {
  if (v)
    glVertexAttrib1f(i, v[0]);
  else
    raiseError(GL_INVALID_VALUE);
}
void glVertexAttrib2fv(GLuint i, const GLfloat *v) {
  if (v)
    glVertexAttrib2f(i, v[0], v[1]);
  else
    raiseError(GL_INVALID_VALUE);
}
void glVertexAttrib3fv(GLuint i, const GLfloat *v) {
  if (v)
    glVertexAttrib3f(i, v[0], v[1], v[2]);
  else
    raiseError(GL_INVALID_VALUE);
}
void glVertexAttrib4fv(GLuint i, const GLfloat *v) {
  if (v)
    glVertexAttrib4f(i, v[0], v[1], v[2], v[3]);
  else
    raiseError(GL_INVALID_VALUE);
}
void glEnableVertexAttribArray(GLuint i) { enableAttribute(i, true); }
void glDisableVertexAttribArray(GLuint i) { enableAttribute(i, false); }
void glVertexAttribPointer(GLuint i, GLint size, GLenum type, GLboolean normalized, GLsizei stride,
                           const void *pointer) {
  invoke([&] {
    check(i < MaxAttributes && size >= 1 && size <= 4 && stride >= 0);
    componentBytes(type);
    auto addr = reinterpret_cast<uintptr_t>(pointer);
    check(!gl.array || addr <= MaxBuffers, GL_INVALID_OPERATION);
    send(message(Cmd::VertexPointer, i, size, type, normalized, stride, gl.array ? addr : 0));
    gl.attributes[i] = {gl.attributes[i].enabled, gl.array, size, type, normalized, stride, addr};
  });
}
void glGetVertexAttribPointerv(GLuint index, GLenum key, void **out) {
  invoke([&] {
    check(index < MaxAttributes && out);
    check(key == GL_VERTEX_ATTRIB_ARRAY_POINTER, GL_INVALID_ENUM);
    *out = reinterpret_cast<void *>(gl.attributes[index].pointer);
  });
}
void glGetVertexAttribfv(GLuint i, GLenum key, GLfloat *data) {
  get(data, 4, Cmd::GetVertex, i, key, GL_FLOAT);
}
void glGetVertexAttribiv(GLuint i, GLenum key, GLint *data) {
  get(data, 4, Cmd::GetVertex, i, key, GL_INT);
}
void glDrawArrays(GLenum mode, GLint first, GLsizei count) {
  draw(mode, count, first, nullptr, false);
}
void glDrawElements(GLenum mode, GLsizei count, GLenum type, const void *indices) {
  draw(mode, count, type, indices, true);
}

void glPixelStorei(GLenum name, GLint value) {
  invoke([&] {
    send(message(Cmd::PixelStore, name, value));
    (name == GL_PACK_ALIGNMENT ? gl.pack : gl.unpack) = value;
  });
}
void glReadPixels(GLint x, GLint y, GLsizei w, GLsizei h, GLenum format, GLenum type, void *data) {
  invoke([&] {
    check(w >= 0 && u32(w) <= MaxDimension && h >= 0 && u32(h) <= MaxDimension &&
          y <= INT32_MAX - h);
    check(format == GL_RGBA || format == GL_RGB, GL_INVALID_ENUM);
    auto layout = rows(w, format, type, gl.pack);
    check(data || !w || !h);
    auto pixels = static_cast<Byte *>(data);
    GLsizei step = w ? Transfer / layout.stride : MaxDimension;
    GLsizei row = 0;
    do {
      GLsizei count = std::min(step, h - row);
      size_t bytes = layout.bytes(count);
      auto response = send(message(Cmd::ReadPixels, x, y + row, w, count, format, type), bytes);
      valid(response.data().size() == bytes);
      // Preserve the caller's row padding, including the final unpadded row.
      for (GLsizei j = 0; w && j < count; ++j)
        memcpy(pixels + (row + j) * layout.stride, response.data().data() + j * layout.stride,
               layout.width);
      row += count;
    } while (row < h);
  });
}
void glTexImage2D(GLenum target, GLint level, GLint internal, GLsizei w, GLsizei h, GLint border,
                  GLenum format, GLenum type, const void *data) {
  image(target, level, internal, border, w, h, format, type, data, false);
}
void glTexSubImage2D(GLenum target, GLint level, GLint x, GLint y, GLsizei w, GLsizei h,
                     GLenum format, GLenum type, const void *data) {
  image(target, level, x, y, w, h, format, type, data, true);
}
void glCopyTexImage2D(GLenum target, GLint level, GLenum format, GLint x, GLint y, GLsizei w,
                      GLsizei h, GLint border) {
  submit(Cmd::CopyTexImage, target, level, format, x, y, w, h, border);
}
void glCopyTexSubImage2D(GLenum target, GLint level, GLint dx, GLint dy, GLint x, GLint y,
                         GLsizei w, GLsizei h) {
  submit(Cmd::CopyTexSubImage, target, level, dx, dy, x, y, w, h);
}
void glTexParameterf(GLenum target, GLenum name, GLfloat value) {
  submit(Cmd::TexParameter, target, name, GL_FLOAT, value);
}
void glTexParameteri(GLenum target, GLenum name, GLint value) {
  submit(Cmd::TexParameter, target, name, GL_INT, value);
}
void glTexParameterfv(GLenum target, GLenum name, const GLfloat *value) {
  if (value)
    glTexParameterf(target, name, *value);
  else
    raiseError(GL_INVALID_VALUE);
}
void glTexParameteriv(GLenum target, GLenum name, const GLint *value) {
  if (value)
    glTexParameteri(target, name, *value);
  else
    raiseError(GL_INVALID_VALUE);
}
void glGetTexParameterfv(GLenum target, GLenum name, GLfloat *value) {
  get(value, 1, Cmd::GetTexture, target, name, GL_FLOAT);
}
void glGetTexParameteriv(GLenum target, GLenum name, GLint *value) {
  get(value, 1, Cmd::GetTexture, target, name, GL_INT);
}
GLenum glCheckFramebufferStatus(GLenum target) { return single(Cmd::CheckFramebuffer, target); }
void glFramebufferRenderbuffer(GLenum target, GLenum attachment, GLenum type, GLuint id) {
  submit(Cmd::AttachRenderbuffer, target, attachment, type, id);
}
void glFramebufferTexture2D(GLenum target, GLenum attachment, GLenum type, GLuint id, GLint level) {
  submit(Cmd::AttachTexture, target, attachment, type, id, level);
}
void glRenderbufferStorage(GLenum target, GLenum format, GLsizei w, GLsizei h) {
  submit(Cmd::RenderbufferStorage, target, format, w, h);
}
void glGetFramebufferAttachmentParameteriv(GLenum target, GLenum attachment, GLenum key, GLint *v) {
  get(v, 1, Cmd::GetAttachment, target, attachment, key);
}
void glGetRenderbufferParameteriv(GLenum target, GLenum key, GLint *v) {
  get(v, 1, Cmd::GetRenderbuffer, target, key);
}

// No binary shader or compressed texture formats are advertised.
void glShaderBinary(GLsizei, const GLuint *, GLenum, const void *, GLsizei) {
  raiseError(GL_INVALID_ENUM);
}
void glCompressedTexImage2D(GLenum, GLint, GLenum, GLsizei, GLsizei, GLint, GLsizei, const void *) {
  raiseError(GL_INVALID_ENUM);
}
void glCompressedTexSubImage2D(GLenum, GLint, GLint, GLint, GLsizei, GLsizei, GLenum, GLsizei,
                               const void *) {
  raiseError(GL_INVALID_ENUM);
}
} // extern "C"
