#include "host.hpp"
#include "commands.hpp"
#include "../host/checkpoint.hpp"
#include <EGL/egl.h>
#include <EGL/eglext.h>
#include <GLES2/gl2ext.h>
#include <tuple>
#include <unordered_map>

namespace vx::graphics {
namespace {

// The initialized display is shared for the lifetime of the backend. Terminating
// it when one guest exits would invalidate every other session's contexts.
struct Device {
  EGLDisplay display = EGL_NO_DISPLAY;
  EGLConfig config = nullptr;

  Device() {
    auto enumerate =
        reinterpret_cast<PFNEGLQUERYDEVICESEXTPROC>(eglGetProcAddress("eglQueryDevicesEXT"));
    EGLDeviceEXT devices[32];
    EGLint count = 0;
    valid(enumerate && enumerate(32, devices, &count), "EGL device enumeration failed");
    for (EGLint i = 0; i < count; ++i) {
      auto d = eglGetPlatformDisplay(EGL_PLATFORM_DEVICE_EXT, devices[i], nullptr);
      if (d == EGL_NO_DISPLAY || !eglInitialize(d, nullptr, nullptr))
        continue;
      auto vendor = eglQueryString(d, EGL_VENDOR);
      if (vendor && std::string_view(vendor).starts_with("NVIDIA")) {
        display = d;
        break;
      }
      eglTerminate(d);
    }
    valid(display != EGL_NO_DISPLAY, "NVIDIA EGL device unavailable");
    const EGLint attrs[] = {EGL_SURFACE_TYPE,
                            EGL_PBUFFER_BIT,
                            EGL_RENDERABLE_TYPE,
                            EGL_OPENGL_ES2_BIT,
                            EGL_RED_SIZE,
                            8,
                            EGL_GREEN_SIZE,
                            8,
                            EGL_BLUE_SIZE,
                            8,
                            EGL_ALPHA_SIZE,
                            8,
                            EGL_DEPTH_SIZE,
                            24,
                            EGL_STENCIL_SIZE,
                            8,
                            EGL_NONE};
    EGLint n;
    valid(eglChooseConfig(display, attrs, &config, 1, &n) && n == 1,
          "NVIDIA EGL pbuffer configuration unavailable");
    for (EGLint i = 4; attrs[i] != EGL_NONE; i += 2) {
      EGLint value;
      valid(eglGetConfigAttrib(display, config, attrs[i], &value) && value == attrs[i + 1],
            "unexpected EGL pbuffer format");
    }
    EGLint samples;
    valid(eglGetConfigAttrib(display, config, EGL_SAMPLES, &samples) && samples == 0,
          "unexpected multisampling");
  }
};
Device &device() {
  static Device gpu;
  return gpu;
}

struct Target {
  EGLDisplay display;
  EGLContext context;
  EGLSurface surface;
  u32 width, height;
  bool broken = false;

  Target(u32 w, u32 h) : display(device().display), width(w), height(h) {
    valid(w && h && w <= MaxDimension && h <= MaxDimension, "pbuffer dimensions");
    valid(eglBindAPI(EGL_OPENGL_ES_API), "eglBindAPI");
    const EGLint attrs[] = {EGL_CONTEXT_CLIENT_VERSION, 2, EGL_NONE};
    context = eglCreateContext(display, device().config, EGL_NO_CONTEXT, attrs);
    valid(context != EGL_NO_CONTEXT, "eglCreateContext");
    const EGLint dims[] = {EGL_WIDTH, EGLint(w), EGL_HEIGHT, EGLint(h), EGL_NONE};
    surface = eglCreatePbufferSurface(display, device().config, dims);
    if (surface == EGL_NO_SURFACE) {
      eglDestroyContext(display, context);
      throw std::runtime_error("eglCreatePbufferSurface");
    }
  }
  ~Target() {
    eglDestroySurface(display, surface);
    eglDestroyContext(display, context);
  }
};

struct Current {
  Target &target;
  explicit Current(Target &t) : target(t) {
    valid(!t.broken && eglBindAPI(EGL_OPENGL_ES_API) &&
              eglMakeCurrent(t.display, t.surface, t.surface, t.context),
          "cannot bind NVIDIA context");
  }
  ~Current() {
    if (!eglMakeCurrent(target.display, EGL_NO_SURFACE, EGL_NO_SURFACE, EGL_NO_CONTEXT))
      target.broken = true;
  }
};

std::string driverString(GLenum key) {
  auto value = glGetString(key);
  valid(value, "missing GLES string");
  return reinterpret_cast<const char *>(value);
}

GLenum drain() {
  GLenum first = glGetError();
  // A lost context can report a persistent error. Only drain ordinary ES2
  // flags, and give priority to driver failures that invalidate the state.
  if (first != GL_NO_ERROR && errorCode(first)) {
    for (auto e = glGetError(); e != GL_NO_ERROR; e = glGetError()) {
      if (!errorCode(e))
        return e;
      if (e == GL_OUT_OF_MEMORY)
        first = e;
    }
  }
  return first;
}
void checkDriver() {
  auto e = drain();
  if (e)
    throw Fault{e, e == GL_OUT_OF_MEMORY || !errorCode(e)};
}

// The pack expansion is sequenced left-to-right by list initialization.
template <class T> T scalar(Reader &in) {
  if constexpr (std::is_same_v<T, GLfloat>)
    return in.f();
  else
    return static_cast<T>(in.u());
}
template <class... T> void call(Reader &in, void (*fn)(T...)) {
  std::tuple<T...> args{scalar<T>(in)...};
  in.end();
  std::apply(fn, args);
}
template <size_t N> std::array<u32, N> words(Reader &in) {
  std::array<u32, N> args;
  for (auto &arg : args)
    arg = in.u();
  in.end();
  return args;
}

struct Name {
  Kind kind;
  GLuint real;
  bool deleted = false;
  Bytes bytes; // Buffer contents for bounds checks and indexed client arrays.
  // A deleted texture/renderbuffer may remain attached to a non-current
  // framebuffer, even after the driver reuses its native name.
  std::array<GLuint, 3> attachments{};
};
size_t attachmentIndex(GLenum attachment) {
  switch (attachment) {
  case GL_COLOR_ATTACHMENT0:
    return 0;
  case GL_DEPTH_ATTACHMENT:
    return 1;
  case GL_STENCIL_ATTACHMENT:
    return 2;
  default:
    throw Fault{GL_INVALID_ENUM};
  }
}
struct Entry {
  Bytes request, result;
};
} // namespace

struct Context::State {
  Target target;
  std::string driver;
  std::unordered_map<GLuint, Name> names;
  GLuint next = 1, array = 0, element = 0, framebuffer = 0;
  size_t bufferBytes = 0;
  std::array<Attribute, MaxAttributes> attributes;
  u32 pack = 4, unpack = 4;
  GLenum pending = GL_NO_ERROR;
  std::vector<Entry> journal;
  size_t journalBytes = 0;
  bool replayable = true;

  State(u32 width, u32 height) : target(width, height) {
    Current bound(target);
    valid(driverString(GL_VENDOR).starts_with("NVIDIA"), "non-NVIDIA GLES context");
    driver = driverString(GL_RENDERER) + " / " + driverString(GL_VERSION);
    GLint count;
    glGetIntegerv(GL_MAX_VERTEX_ATTRIBS, &count);
    valid(count >= GLint(MaxAttributes), "insufficient vertex attributes");
    // Start the replay from a defined pbuffer, including depth and stencil.
    glClear(GL_COLOR_BUFFER_BIT | GL_DEPTH_BUFFER_BIT | GL_STENCIL_BUFFER_BIT);
    valid(!drain(), "initializing GLES state");
  }

  Name &lookup(Kind kind, GLuint id) {
    auto it = names.find(id);
    check(it != names.end());
    check(it->second.kind == kind, GL_INVALID_OPERATION);
    return it->second;
  }
  GLuint real(Kind kind, GLuint id) { return id ? lookup(kind, id).real : 0; }
  GLuint guest(Kind kind, GLuint id) const {
    if (!id)
      return 0;
    for (const auto &[key, value] : names)
      if (value.real == id && value.kind == kind)
        return key;
    throw Fault{GL_INVALID_OPERATION};
  }
  void room(u32 n) const {
    check(n <= MaxObjects && names.size() + n <= MaxObjects && n <= u32(INT32_MAX) - next,
          GL_OUT_OF_MEMORY);
  }
  GLuint add(Kind kind, GLuint id) {
    check(id != 0, GL_OUT_OF_MEMORY);
    names.emplace(next, Name{kind, id, false, {}});
    return next++;
  }
  void collect() {
    // Deleting an attached shader or the current program defers destruction.
    std::erase_if(names, [](const auto &item) {
      const auto &name = item.second;
      return name.deleted &&
             !(name.kind == Kind::Shader ? glIsShader(name.real) : glIsProgram(name.real));
    });
  }
  void objects(Cmd cmd, Reader &in, Packet &out);
  void shaders(Cmd cmd, Reader &in, Packet &out);
  void draw(Cmd cmd, Reader &in, Packet &out);
  void images(Cmd cmd, Reader &in, Packet &out);
  void query(Cmd cmd, Reader &in, Packet &out);
  void execute(Cmd cmd, Reader &in, Packet &out);
  void discardJournal() noexcept {
    replayable = false;
    journal.clear();
  }
  void remember(View request, View result);
  std::array<Byte, 32> pixels();
};

void Context::State::objects(Cmd cmd, Reader &in, Packet &out) {
  if (cmd == Cmd::CreateProgram || cmd == Cmd::CreateShader) {
    GLenum type = cmd == Cmd::CreateShader ? in.u() : 0;
    in.end();
    room(1);
    bool shader = cmd == Cmd::CreateShader;
    if (shader)
      check(type == GL_VERTEX_SHADER || type == GL_FRAGMENT_SHADER, GL_INVALID_ENUM);
    GLuint name = shader ? glCreateShader(type) : glCreateProgram();
    checkDriver();
    out.u(add(shader ? Kind::Shader : Kind::Program, name));
    return;
  }
  if (cmd == Cmd::BufferData || cmd == Cmd::BufferSubData) {
    GLenum target = in.u();
    check(target == GL_ARRAY_BUFFER || target == GL_ELEMENT_ARRAY_BUFFER, GL_INVALID_ENUM);
    GLuint id = target == GL_ARRAY_BUFFER ? array : element;
    check(id != 0, GL_INVALID_OPERATION);
    auto &data = lookup(Kind::Buffer, id).bytes;
    u32 size = in.u();
    if (cmd == Cmd::BufferData) {
      GLenum usage = in.u();
      check(in.data.empty() || size <= Transfer, GL_OUT_OF_MEMORY);
      check(usage == GL_STATIC_DRAW || usage == GL_DYNAMIC_DRAW || usage == GL_STREAM_DRAW,
            GL_INVALID_ENUM);
      check(bufferBytes - data.size() + size <= MaxBuffers, GL_OUT_OF_MEMORY);
      Bytes bytes(size);
      if (!in.data.empty()) {
        auto input = in.take(size);
        std::copy(input.begin(), input.end(), bytes.begin());
      }
      in.end();
      glBufferData(target, size, bytes.data(), usage);
      checkDriver();
      bufferBytes = bufferBytes - data.size() + size;
      data.swap(bytes);
    } else {
      u32 offset = in.u();
      check(size <= Transfer, GL_OUT_OF_MEMORY);
      check(offset <= data.size() && size <= data.size() - offset);
      auto bytes = in.take(size);
      in.end();
      glBufferSubData(target, offset, size, bytes.data());
      checkDriver();
      std::copy(bytes.begin(), bytes.end(), data.begin() + offset);
    }
    return;
  }
  Kind kind = Kind(in.u());
  valid(kind >= Kind::Buffer && kind <= Kind::Program);
  if (cmd == Cmd::Generate) {
    auto [n] = words<1>(in);
    room(n);
    std::vector<GLuint> ids(n);
    switch (kind) {
    case Kind::Buffer:
      glGenBuffers(n, ids.data());
      break;
    case Kind::Texture:
      glGenTextures(n, ids.data());
      break;
    case Kind::Framebuffer:
      glGenFramebuffers(n, ids.data());
      break;
    case Kind::Renderbuffer:
      glGenRenderbuffers(n, ids.data());
      break;
    default:
      valid(false);
    }
    checkDriver();
    for (auto id : ids)
      out.u(add(kind, id));
  } else if (cmd == Cmd::Is) {
    auto [id] = words<1>(in);
    auto it = names.find(id);
    if (it == names.end() || it->second.kind != kind) {
      out.u(0);
      return;
    }
    GLuint name = it->second.real;
    switch (kind) {
    case Kind::Buffer:
      out.u(glIsBuffer(name));
      break;
    case Kind::Texture:
      out.u(glIsTexture(name));
      break;
    case Kind::Framebuffer:
      out.u(glIsFramebuffer(name));
      break;
    case Kind::Renderbuffer:
      out.u(glIsRenderbuffer(name));
      break;
    case Kind::Shader:
      out.u(glIsShader(name));
      break;
    case Kind::Program:
      out.u(glIsProgram(name));
      break;
    }
  } else if (cmd == Cmd::Bind) {
    auto [target, id] = words<2>(in);
    GLuint name = real(kind, id);
    switch (kind) {
    case Kind::Buffer:
      check(target == GL_ARRAY_BUFFER || target == GL_ELEMENT_ARRAY_BUFFER, GL_INVALID_ENUM);
      glBindBuffer(target, name);
      checkDriver();
      (target == GL_ARRAY_BUFFER ? array : element) = id;
      break;
    case Kind::Texture:
      check(target == GL_TEXTURE_2D || target == GL_TEXTURE_CUBE_MAP, GL_INVALID_ENUM);
      glBindTexture(target, name);
      break;
    case Kind::Framebuffer:
      check(target == GL_FRAMEBUFFER, GL_INVALID_ENUM);
      glBindFramebuffer(target, name);
      checkDriver();
      framebuffer = id;
      break;
    case Kind::Renderbuffer:
      check(target == GL_RENDERBUFFER, GL_INVALID_ENUM);
      glBindRenderbuffer(target, name);
      break;
    default:
      valid(false);
    }
  } else {
    u32 count = in.u();
    valid(count <= MaxObjects);
    bool single = kind == Kind::Program || kind == Kind::Shader;
    valid(!single || count == 1);
    std::vector<u32> ids(count);
    for (auto &id : ids) {
      id = in.u();
      if (id && (single || names.contains(id)))
        lookup(kind, id);
    }
    in.end();
    for (auto id : ids) {
      auto it = names.find(id);
      if (it == names.end())
        continue; // ES ignores 0 and unused buffer/texture/FBO/RBO names.
      auto name = it->second.real;
      switch (kind) {
      case Kind::Buffer:
        glDeleteBuffers(1, &name);
        if (id == array)
          array = 0;
        if (id == element)
          element = 0;
        for (auto &attribute : attributes)
          attribute.detach(id);
        bufferBytes -= it->second.bytes.size();
        break;
      case Kind::Texture:
        glDeleteTextures(1, &name);
        break;
      case Kind::Framebuffer:
        glDeleteFramebuffers(1, &name);
        if (framebuffer == id)
          framebuffer = 0;
        break;
      case Kind::Renderbuffer:
        glDeleteRenderbuffers(1, &name);
        break;
      case Kind::Shader:
        glDeleteShader(name);
        break;
      case Kind::Program:
        glDeleteProgram(name);
        break;
      }
      if (framebuffer && (kind == Kind::Texture || kind == Kind::Renderbuffer)) {
        for (auto &slot : lookup(Kind::Framebuffer, framebuffer).attachments)
          if (slot == id)
            slot = 0;
      }
      if (single) {
        it->second.deleted = true;
        collect();
      } else {
        names.erase(it);
      }
    }
  }
}

namespace {
void uploadUniform(Reader &in) {
  GLint location = in.u();
  GLenum type = in.u();
  u32 count = in.u();
  u64 size = u64(count) * uniformComponents(type) * sizeof(GLint);
  check(size <= Transfer);
  auto bytes = in.take(size);
  in.end();
  // The request can begin at an unaligned address in a checkpoint or packet.
  std::vector<GLint> ints;
  std::vector<GLfloat> floats;
  auto i = [&] {
    ints.resize(size / sizeof(GLint));
    if (size)
      memcpy(ints.data(), bytes.data(), size);
    return ints.data();
  };
  auto f = [&] {
    floats.resize(size / sizeof(GLfloat));
    if (size)
      memcpy(floats.data(), bytes.data(), size);
    return floats.data();
  };
  switch (type) {
  case GL_FLOAT:
    glUniform1fv(location, count, f());
    break;
  case GL_FLOAT_VEC2:
    glUniform2fv(location, count, f());
    break;
  case GL_FLOAT_VEC3:
    glUniform3fv(location, count, f());
    break;
  case GL_FLOAT_VEC4:
    glUniform4fv(location, count, f());
    break;
  case GL_INT:
    glUniform1iv(location, count, i());
    break;
  case GL_INT_VEC2:
    glUniform2iv(location, count, i());
    break;
  case GL_INT_VEC3:
    glUniform3iv(location, count, i());
    break;
  case GL_INT_VEC4:
    glUniform4iv(location, count, i());
    break;
  case GL_FLOAT_MAT2:
    glUniformMatrix2fv(location, count, GL_FALSE, f());
    break;
  case GL_FLOAT_MAT3:
    glUniformMatrix3fv(location, count, GL_FALSE, f());
    break;
  case GL_FLOAT_MAT4:
    glUniformMatrix4fv(location, count, GL_FALSE, f());
    break;
  default:
    throw Fault{GL_INVALID_ENUM};
  }
}

// glGetUniform* has no caller-supplied capacity. Reflect the requested element
// so a scalar query never overwrites its caller's next 15 words.
u32 uniformWidth(GLuint program, GLint location) {
  check(location >= 0, GL_INVALID_OPERATION);
  GLint count = 0, longest = 0;
  glGetProgramiv(program, GL_ACTIVE_UNIFORMS, &count);
  glGetProgramiv(program, GL_ACTIVE_UNIFORM_MAX_LENGTH, &longest);
  checkDriver();
  check(longest >= 0 && longest <= GLint(MaxSource));
  std::vector<GLchar> name(longest);
  for (GLint index = 0; index < count; ++index) {
    GLint size;
    GLenum type;
    glGetActiveUniform(program, index, longest, nullptr, &size, &type, name.data());
    checkDriver();
    if (glGetUniformLocation(program, name.data()) == location)
      return uniformComponents(type);
    if (size > 1) {
      std::string base(name.data());
      size_t start = base.find("[0]");
      if (start == std::string::npos)
        continue;
      for (GLint j = 1; j < size; ++j) {
        auto element = base;
        element.replace(start + 1, 1, std::to_string(j));
        if (glGetUniformLocation(program, element.c_str()) == location)
          return uniformComponents(type);
      }
    }
  }
  throw Fault{GL_INVALID_OPERATION};
}
} // namespace

void Context::State::shaders(Cmd cmd, Reader &in, Packet &out) {
  if (cmd == Cmd::Uniform)
    return uploadUniform(in);
  if (cmd == Cmd::GetPrecision) {
    auto [stage, format] = words<2>(in);
    GLint range[2]{}, precision = 0;
    glGetShaderPrecisionFormat(stage, format, range, &precision);
    out.u(range[0]).u(range[1]).u(precision);
    return;
  }
  bool shader = cmd == Cmd::ShaderSource || cmd == Cmd::CompileShader || cmd == Cmd::GetShader ||
                cmd == Cmd::GetShaderLog || cmd == Cmd::GetShaderSource;
  GLuint id = in.u();
  GLuint name = real(shader ? Kind::Shader : Kind::Program, id);
  if (cmd != Cmd::UseProgram)
    check(id != 0);
  GLint value = 0;
  switch (cmd) {
  case Cmd::ShaderSource: {
    check(in.data.size() <= MaxSource);
    const GLchar *source = in.data.empty() ? "" : reinterpret_cast<const GLchar *>(in.data.data());
    GLint length = in.data.size();
    in.take(length);
    glShaderSource(name, 1, &source, &length);
    break;
  }
  case Cmd::CompileShader:
    in.end();
    glCompileShader(name);
    glGetShaderiv(name, GL_COMPILE_STATUS, &value);
    out.u(value);
    break;
  case Cmd::LinkProgram:
  case Cmd::ValidateProgram:
    in.end();
    if (cmd == Cmd::LinkProgram) {
      glLinkProgram(name);
      glGetProgramiv(name, GL_LINK_STATUS, &value);
    } else {
      glValidateProgram(name);
      glGetProgramiv(name, GL_VALIDATE_STATUS, &value);
    }
    out.u(value);
    break;
  case Cmd::UseProgram:
    in.end();
    glUseProgram(name);
    checkDriver();
    collect();
    break;
  case Cmd::AttachShader:
  case Cmd::DetachShader: {
    auto [other] = words<1>(in);
    auto s = real(Kind::Shader, other);
    check(s != 0);
    if (cmd == Cmd::AttachShader)
      glAttachShader(name, s);
    else {
      glDetachShader(name, s);
      checkDriver();
      collect();
    }
    break;
  }
  case Cmd::BindAttrib:
  case Cmd::AttribLocation:
  case Cmd::UniformLocation: {
    u32 index = cmd == Cmd::BindAttrib ? in.u() : 0;
    auto key = in.text();
    in.end();
    if (cmd == Cmd::BindAttrib) {
      check(index < MaxAttributes);
      glBindAttribLocation(name, index, key.c_str());
    } else {
      out.u(cmd == Cmd::AttribLocation ? glGetAttribLocation(name, key.c_str())
                                       : glGetUniformLocation(name, key.c_str()));
    }
    break;
  }
  case Cmd::GetShader:
  case Cmd::GetProgram: {
    auto [key] = words<1>(in);
    if (shader) {
      check(key == GL_SHADER_TYPE || key == GL_DELETE_STATUS || key == GL_COMPILE_STATUS ||
                key == GL_INFO_LOG_LENGTH || key == GL_SHADER_SOURCE_LENGTH,
            GL_INVALID_ENUM);
      glGetShaderiv(name, key, &value);
    } else {
      check(key == GL_DELETE_STATUS || key == GL_LINK_STATUS || key == GL_VALIDATE_STATUS ||
                key == GL_INFO_LOG_LENGTH || key == GL_ATTACHED_SHADERS ||
                key == GL_ACTIVE_ATTRIBUTES || key == GL_ACTIVE_ATTRIBUTE_MAX_LENGTH ||
                key == GL_ACTIVE_UNIFORMS || key == GL_ACTIVE_UNIFORM_MAX_LENGTH,
            GL_INVALID_ENUM);
      glGetProgramiv(name, key, &value);
    }
    out.u(value);
    break;
  }
  case Cmd::GetShaderSource:
  case Cmd::GetShaderLog:
  case Cmd::GetProgramLog: {
    auto [capacity] = words<1>(in);
    check(capacity <= MaxSource + 1);
    std::vector<GLchar> text(capacity);
    GLsizei length = 0;
    if (cmd == Cmd::GetShaderSource)
      glGetShaderSource(name, capacity, &length, text.data());
    else if (cmd == Cmd::GetShaderLog)
      glGetShaderInfoLog(name, capacity, &length, text.data());
    else
      glGetProgramInfoLog(name, capacity, &length, text.data());
    checkDriver();
    valid(u32(length) <= capacity);
    out.raw(text.data(), length);
    break;
  }
  case Cmd::GetAttached: {
    auto [capacity] = words<1>(in);
    check(capacity <= MaxObjects);
    std::vector<GLuint> list(capacity);
    GLsizei count = 0;
    glGetAttachedShaders(name, capacity, &count, list.data());
    checkDriver();
    for (GLsizei i = 0; i < count; ++i)
      out.u(guest(Kind::Shader, list[i]));
    break;
  }
  case Cmd::GetActiveUniform:
  case Cmd::GetActiveAttrib: {
    auto [index, capacity] = words<2>(in);
    check(capacity <= MaxSource + 1);
    std::vector<GLchar> text(capacity);
    GLsizei length = 0;
    GLenum type = 0;
    auto fn = cmd == Cmd::GetActiveUniform ? glGetActiveUniform : glGetActiveAttrib;
    fn(name, index, capacity, &length, &value, &type, text.data());
    checkDriver();
    valid(u32(length) <= capacity);
    out.u(value).u(type).raw(text.data(), length);
    break;
  }
  case Cmd::GetUniform: {
    auto [location, type] = words<2>(in);
    auto width = uniformWidth(name, location);
    if (type == GL_FLOAT) {
      GLfloat result[16]{};
      glGetUniformfv(name, location, result);
      out.raw(result, width * sizeof(GLfloat));
    } else {
      valid(type == GL_INT);
      GLint result[16]{};
      glGetUniformiv(name, location, result);
      out.raw(result, width * sizeof(GLint));
    }
    break;
  }
  default:
    valid(false);
  }
}

void Context::State::draw(Cmd cmd, Reader &in, Packet &out) {
  if (cmd == Cmd::VertexEnable) {
    auto [i, enable] = words<2>(in);
    check(i < MaxAttributes);
    (enable ? glEnableVertexAttribArray : glDisableVertexAttribArray)(i);
    checkDriver();
    attributes[i].enabled = enable;
    return;
  }
  if (cmd == Cmd::VertexPointer) {
    auto [i, size, type, normalized, stride, offset] = words<6>(in);
    check(i < MaxAttributes && size >= 1 && size <= 4 && stride <= INT32_MAX);
    componentBytes(type);
    check(array ? offset <= MaxBuffers : !offset, GL_INVALID_OPERATION);
    glVertexAttribPointer(i, size, type, normalized, stride,
                          reinterpret_cast<const void *>(uintptr_t(offset)));
    checkDriver();
    attributes[i] = {attributes[i].enabled, array,           GLint(size), type,
                     GLboolean(normalized), GLsizei(stride), offset};
    return;
  }
  if (cmd == Cmd::GetVertex) {
    auto [i, key, type] = words<3>(in);
    check(i < MaxAttributes);
    const auto &a = attributes[i];
    if (key == GL_CURRENT_VERTEX_ATTRIB) {
      if (type == GL_FLOAT) {
        GLfloat values[4]{};
        glGetVertexAttribfv(i, key, values);
        out.raw(values, sizeof(values));
      } else {
        valid(type == GL_INT);
        GLint values[4]{};
        glGetVertexAttribiv(i, key, values);
        out.raw(values, sizeof(values));
      }
      return;
    }
    GLint value;
    switch (key) {
    case GL_VERTEX_ATTRIB_ARRAY_BUFFER_BINDING:
      value = a.buffer;
      break;
    case GL_VERTEX_ATTRIB_ARRAY_ENABLED:
      value = a.enabled;
      break;
    case GL_VERTEX_ATTRIB_ARRAY_SIZE:
      value = a.size;
      break;
    case GL_VERTEX_ATTRIB_ARRAY_STRIDE:
      value = a.stride;
      break;
    case GL_VERTEX_ATTRIB_ARRAY_TYPE:
      value = a.type;
      break;
    case GL_VERTEX_ATTRIB_ARRAY_NORMALIZED:
      value = a.normalized;
      break;
    default:
      throw Fault{GL_INVALID_ENUM};
    }
    if (type == GL_FLOAT)
      out.f(value);
    else
      out.u(value);
    return;
  }

  bool indexed = cmd != Cmd::DrawArrays;
  GLenum mode = in.u();
  u32 count = in.u();
  u32 firstOrType = in.u();
  check(mode <= GL_TRIANGLE_FAN, GL_INVALID_ENUM);
  check(count <= INT32_MAX);
  u64 vertices;
  const void *indices = nullptr;
  if (indexed) {
    u32 offset = in.u();
    u32 width = indexBytes(firstOrType);
    check(count <= (element ? MaxBuffers : Transfer) / width, GL_OUT_OF_MEMORY);
    size_t size = count * width;
    View data;
    if (element) {
      View buffer = lookup(Kind::Buffer, element).bytes;
      check(offset <= buffer.size() && size <= buffer.size() - offset && offset % width == 0,
            GL_INVALID_OPERATION);
      data = buffer.subspan(offset, size);
      indices = reinterpret_cast<const void *>(uintptr_t(offset));
    } else {
      valid(!offset && cmd != Cmd::IndexRange);
      data = in.take(size);
      indices = data.data();
    }
    vertices = vertexCount(data, width);
    if (cmd == Cmd::IndexRange) {
      in.end();
      out.put(vertices);
      return;
    }
  } else {
    check(firstOrType <= INT32_MAX);
    vertices = count ? u64(firstOrType) + count : 0;
  }

  // Consume and check the entire draw before installing any temporary client
  // pointers. A malformed packet must never leave a dangling driver pointer.
  std::array<View, MaxAttributes> clients{};
  bool hasClients = false;
  for (u32 i = 0; i < MaxAttributes && vertices; ++i) {
    const auto &a = attributes[i];
    if (!a.enabled)
      continue;
    check(!a.detached, GL_INVALID_OPERATION);
    u64 size = a.bytes(vertices);
    if (a.buffer) {
      const auto &buffer = lookup(Kind::Buffer, a.buffer).bytes;
      check(a.pointer <= buffer.size() && size <= buffer.size() - a.pointer, GL_INVALID_OPERATION);
    } else {
      check(size <= Transfer, GL_OUT_OF_MEMORY);
      clients[i] = in.take(size);
      hasClients = true;
    }
  }
  in.end();
  GLuint saved = real(Kind::Buffer, array);
  auto setPointers = [&](bool install) {
    glBindBuffer(GL_ARRAY_BUFFER, 0);
    for (u32 i = 0; i < MaxAttributes; ++i) {
      if (clients[i].empty())
        continue;
      const auto &a = attributes[i];
      glVertexAttribPointer(i, a.size, a.type, a.normalized, a.stride,
                            install ? clients[i].data() : nullptr);
    }
    glBindBuffer(GL_ARRAY_BUFFER, saved);
  };
  if (hasClients)
    setPointers(true);
  if (indexed)
    glDrawElements(mode, count, firstOrType, indices);
  else
    glDrawArrays(mode, firstOrType, count);
  if (hasClients)
    setPointers(false);
}

void Context::State::images(Cmd cmd, Reader &in, Packet &out) {
  if (cmd == Cmd::PixelStore) {
    auto [key, value] = words<2>(in);
    check(key == GL_PACK_ALIGNMENT || key == GL_UNPACK_ALIGNMENT, GL_INVALID_ENUM);
    check(value == 1 || value == 2 || value == 4 || value == 8);
    glPixelStorei(key, value);
    checkDriver();
    (key == GL_PACK_ALIGNMENT ? pack : unpack) = value;
    return;
  }
  if (cmd == Cmd::ReadPixels) {
    auto [x, y, w, h, format, type] = words<6>(in);
    check(h <= MaxDimension && w <= MaxDimension);
    check(format == GL_RGBA || format == GL_RGB, GL_INVALID_ENUM);
    size_t size = rows(w, format, type, pack).bytes(h);
    if (format != GL_RGBA || type != GL_UNSIGNED_BYTE) {
      GLint preferredFormat = 0, preferredType = 0;
      glGetIntegerv(GL_IMPLEMENTATION_COLOR_READ_FORMAT, &preferredFormat);
      glGetIntegerv(GL_IMPLEMENTATION_COLOR_READ_TYPE, &preferredType);
      checkDriver();
      check(format == GLenum(preferredFormat) && type == GLenum(preferredType),
            GL_INVALID_OPERATION);
    }
    check(size <= Transfer, GL_OUT_OF_MEMORY);
    out.data.resize(size);
    glReadPixels(x, y, w, h, format, type, out.data.data());
    return;
  }
  GLenum target = in.u();
  GLint value = 0;
  switch (cmd) {
  case Cmd::TexImage:
  case Cmd::TexSubImage: {
    GLint level = in.u(), a = in.u(), b = in.u();
    u32 w = in.u(), h = in.u(), format = in.u(), type = in.u();
    check(w <= MaxDimension && h <= MaxDimension);
    size_t size = rows(w, format, type, unpack).bytes(h);
    Bytes zero;
    const void *pixels;
    if (in.data.empty() && cmd == Cmd::TexImage) {
      // Defined initial data keeps partial updates and framebuffer replay stable.
      zero.resize(size);
      pixels = zero.data();
    } else {
      check(size <= Transfer, GL_OUT_OF_MEMORY);
      pixels = in.take(size).data();
    }
    in.end();
    if (cmd == Cmd::TexImage) {
      check(GLenum(a) == format, GL_INVALID_OPERATION);
      glTexImage2D(target, level, a, w, h, b, format, type, pixels);
    } else {
      glTexSubImage2D(target, level, a, b, w, h, format, type, pixels);
    }
    break;
  }
  case Cmd::CopyTexImage: {
    auto [level, format, x, y, w, h, border] = words<7>(in);
    check(w <= MaxDimension && h <= MaxDimension);
    rows(w, format, GL_UNSIGNED_BYTE, 1);
    glCopyTexImage2D(target, level, format, x, y, w, h, border);
    break;
  }
  case Cmd::CopyTexSubImage: {
    auto [level, dx, dy, x, y, w, h] = words<7>(in);
    check(w <= MaxDimension && h <= MaxDimension);
    glCopyTexSubImage2D(target, level, dx, dy, x, y, w, h);
    break;
  }
  case Cmd::TexParameter:
  case Cmd::GetTexture: {
    GLenum key = in.u();
    GLenum type = in.u();
    check(texParameter(key), GL_INVALID_ENUM);
    valid(type == GL_INT || type == GL_FLOAT);
    if (cmd == Cmd::TexParameter) {
      auto [bits] = words<1>(in);
      if (type == GL_FLOAT)
        glTexParameterf(target, key, std::bit_cast<float>(bits));
      else
        glTexParameteri(target, key, bits);
    } else {
      in.end();
      if (type == GL_FLOAT) {
        GLfloat f = 0;
        glGetTexParameterfv(target, key, &f);
        out.f(f);
      } else {
        glGetTexParameteriv(target, key, &value);
        out.u(value);
      }
    }
    break;
  }
  case Cmd::CheckFramebuffer:
    in.end();
    check(target == GL_FRAMEBUFFER, GL_INVALID_ENUM);
    out.u(glCheckFramebufferStatus(target));
    break;
  case Cmd::AttachRenderbuffer:
  case Cmd::AttachTexture: {
    check(target == GL_FRAMEBUFFER, GL_INVALID_ENUM);
    GLenum attachment = in.u(), type = in.u();
    auto slot = attachmentIndex(attachment);
    check(framebuffer != 0, GL_INVALID_OPERATION);
    GLuint id = in.u();
    if (cmd == Cmd::AttachTexture) {
      auto [level] = words<1>(in);
      glFramebufferTexture2D(target, attachment, type, real(Kind::Texture, id), level);
    } else {
      in.end();
      glFramebufferRenderbuffer(target, attachment, type, real(Kind::Renderbuffer, id));
    }
    checkDriver();
    lookup(Kind::Framebuffer, framebuffer).attachments[slot] = id;
    break;
  }
  case Cmd::RenderbufferStorage: {
    auto [format, w, h] = words<3>(in);
    check(w <= MaxDimension && h <= MaxDimension);
    check(format == GL_RGB565 || format == GL_RGBA4 || format == GL_RGB5_A1 ||
              format == GL_DEPTH_COMPONENT16 || format == GL_STENCIL_INDEX8,
          GL_INVALID_ENUM);
    glRenderbufferStorage(target, format, w, h);
    break;
  }
  case Cmd::GetRenderbuffer: {
    auto [key] = words<1>(in);
    glGetRenderbufferParameteriv(target, key, &value);
    out.u(value);
    break;
  }
  case Cmd::GetAttachment: {
    auto [attachment, key] = words<2>(in);
    check(target == GL_FRAMEBUFFER, GL_INVALID_ENUM);
    auto slot = attachmentIndex(attachment);
    check(framebuffer != 0, GL_INVALID_OPERATION);
    glGetFramebufferAttachmentParameteriv(target, attachment, key, &value);
    checkDriver();
    if (key == GL_FRAMEBUFFER_ATTACHMENT_OBJECT_NAME && value) {
      value = lookup(Kind::Framebuffer, framebuffer).attachments[slot];
      check(value != 0, GL_INVALID_OPERATION);
    }
    out.u(value);
    break;
  }
  default:
    valid(false);
  }
}

namespace {
// Restrict native state queries to ES2 names with known output cardinality.
// A driver may also accept ES3/extension keys with variable-size results.
u32 stateWidth(GLenum key) {
  switch (key) {
  case GL_COMPRESSED_TEXTURE_FORMATS:
  case GL_SHADER_BINARY_FORMATS:
    return 0;
  case GL_VIEWPORT:
  case GL_SCISSOR_BOX:
  case GL_BLEND_COLOR:
  case GL_COLOR_CLEAR_VALUE:
  case GL_COLOR_WRITEMASK:
    return 4;
  case GL_ALIASED_LINE_WIDTH_RANGE:
  case GL_ALIASED_POINT_SIZE_RANGE:
  case GL_DEPTH_RANGE:
  case GL_MAX_VIEWPORT_DIMS:
    return 2;
  case GL_ACTIVE_TEXTURE:
  case GL_ALPHA_BITS:
  case GL_ARRAY_BUFFER_BINDING:
  case GL_BLEND:
  case GL_BLEND_DST_ALPHA:
  case GL_BLEND_DST_RGB:
  case GL_BLEND_EQUATION_ALPHA:
  case GL_BLEND_EQUATION_RGB:
  case GL_BLEND_SRC_ALPHA:
  case GL_BLEND_SRC_RGB:
  case GL_BLUE_BITS:
  case GL_CULL_FACE:
  case GL_CULL_FACE_MODE:
  case GL_CURRENT_PROGRAM:
  case GL_DEPTH_BITS:
  case GL_DEPTH_CLEAR_VALUE:
  case GL_DEPTH_FUNC:
  case GL_DEPTH_TEST:
  case GL_DEPTH_WRITEMASK:
  case GL_DITHER:
  case GL_ELEMENT_ARRAY_BUFFER_BINDING:
  case GL_FRAMEBUFFER_BINDING:
  case GL_FRONT_FACE:
  case GL_GENERATE_MIPMAP_HINT:
  case GL_GREEN_BITS:
  case GL_IMPLEMENTATION_COLOR_READ_FORMAT:
  case GL_IMPLEMENTATION_COLOR_READ_TYPE:
  case GL_LINE_WIDTH:
  case GL_MAX_COMBINED_TEXTURE_IMAGE_UNITS:
  case GL_MAX_CLIP_DISTANCES_EXT: // Also queried by ES2 shader runners.
  case GL_MAX_CUBE_MAP_TEXTURE_SIZE:
  case GL_MAX_FRAGMENT_UNIFORM_VECTORS:
  case GL_MAX_RENDERBUFFER_SIZE:
  case GL_MAX_TEXTURE_IMAGE_UNITS:
  case GL_MAX_TEXTURE_SIZE:
  case GL_MAX_VARYING_VECTORS:
  case GL_MAX_VERTEX_ATTRIBS:
  case GL_MAX_VERTEX_TEXTURE_IMAGE_UNITS:
  case GL_MAX_VERTEX_UNIFORM_VECTORS:
  case GL_NUM_COMPRESSED_TEXTURE_FORMATS:
  case GL_NUM_SHADER_BINARY_FORMATS:
  case GL_PACK_ALIGNMENT:
  case GL_POLYGON_OFFSET_FACTOR:
  case GL_POLYGON_OFFSET_FILL:
  case GL_POLYGON_OFFSET_UNITS:
  case GL_RED_BITS:
  case GL_RENDERBUFFER_BINDING:
  case GL_SAMPLE_ALPHA_TO_COVERAGE:
  case GL_SAMPLE_BUFFERS:
  case GL_SAMPLE_COVERAGE:
  case GL_SAMPLE_COVERAGE_INVERT:
  case GL_SAMPLE_COVERAGE_VALUE:
  case GL_SAMPLES:
  case GL_SCISSOR_TEST:
  case GL_SHADER_COMPILER:
  case GL_STENCIL_BACK_FAIL:
  case GL_STENCIL_BACK_FUNC:
  case GL_STENCIL_BACK_PASS_DEPTH_FAIL:
  case GL_STENCIL_BACK_PASS_DEPTH_PASS:
  case GL_STENCIL_BACK_REF:
  case GL_STENCIL_BACK_VALUE_MASK:
  case GL_STENCIL_BACK_WRITEMASK:
  case GL_STENCIL_BITS:
  case GL_STENCIL_CLEAR_VALUE:
  case GL_STENCIL_FAIL:
  case GL_STENCIL_FUNC:
  case GL_STENCIL_PASS_DEPTH_FAIL:
  case GL_STENCIL_PASS_DEPTH_PASS:
  case GL_STENCIL_REF:
  case GL_STENCIL_TEST:
  case GL_STENCIL_VALUE_MASK:
  case GL_STENCIL_WRITEMASK:
  case GL_SUBPIXEL_BITS:
  case GL_TEXTURE_BINDING_2D:
  case GL_TEXTURE_BINDING_CUBE_MAP:
  case GL_UNPACK_ALIGNMENT:
    return 1;
  default:
    throw Fault{GL_INVALID_ENUM};
  }
}
} // namespace

void Context::State::query(Cmd cmd, Reader &in, Packet &out) {
  u32 key = in.u();
  if (cmd == Cmd::GetString) {
    in.end();
    switch (key) {
    case GL_VERSION:
      out.text("OpenGL ES 2.0 Virtax");
      break;
    case GL_SHADING_LANGUAGE_VERSION:
      out.text("OpenGL ES GLSL ES 1.00");
      break;
    case GL_VENDOR:
    case GL_RENDERER:
      out.text(driverString(key));
      break;
    case GL_EXTENSIONS:
      out.text("GL_OES_element_index_uint");
      break;
    default:
      throw Fault{GL_INVALID_ENUM};
    }
    return;
  }
  if (cmd == Cmd::IsEnabled) {
    in.end();
    out.u(glIsEnabled(key));
    return;
  }
  if (cmd == Cmd::GetBuffer) {
    auto [param] = words<1>(in);
    check(key == GL_ARRAY_BUFFER || key == GL_ELEMENT_ARRAY_BUFFER, GL_INVALID_ENUM);
    check(param == GL_BUFFER_SIZE || param == GL_BUFFER_USAGE, GL_INVALID_ENUM);
    GLint value = 0;
    glGetBufferParameteriv(key, param, &value);
    out.u(value);
    return;
  }
  auto [type] = words<1>(in);
  valid(type == GL_INT || type == GL_FLOAT || type == GL_BOOL);
  auto n = stateWidth(key);
  if (!n)
    return;

  GLint value = 0;
  auto binding = [&](Kind kind) {
    glGetIntegerv(key, &value);
    checkDriver();
    return guest(kind, value);
  };
  switch (key) {
  case GL_CURRENT_PROGRAM:
    value = binding(Kind::Program);
    break;
  case GL_ARRAY_BUFFER_BINDING:
    value = array;
    break;
  case GL_ELEMENT_ARRAY_BUFFER_BINDING:
    value = element;
    break;
  case GL_FRAMEBUFFER_BINDING:
    value = framebuffer;
    break;
  case GL_RENDERBUFFER_BINDING:
    value = binding(Kind::Renderbuffer);
    break;
  case GL_TEXTURE_BINDING_2D:
  case GL_TEXTURE_BINDING_CUBE_MAP:
    value = binding(Kind::Texture);
    break;
  case GL_NUM_COMPRESSED_TEXTURE_FORMATS:
  case GL_NUM_SHADER_BINARY_FORMATS:
    break;
  case GL_MAX_TEXTURE_SIZE:
  case GL_MAX_CUBE_MAP_TEXTURE_SIZE:
  case GL_MAX_RENDERBUFFER_SIZE:
    value = MaxDimension;
    break;
  case GL_MAX_VERTEX_ATTRIBS:
    value = MaxAttributes;
    break;
  default:
    if (type == GL_BOOL) {
      GLboolean values[4]{};
      glGetBooleanv(key, values);
      out.raw(values, n);
    } else if (type == GL_FLOAT) {
      GLfloat values[4]{};
      glGetFloatv(key, values);
      out.raw(values, n * sizeof(GLfloat));
    } else {
      GLint values[4]{};
      glGetIntegerv(key, values);
      out.raw(values, n * sizeof(GLint));
    }
    return;
  }
  if (type == GL_BOOL) {
    GLboolean b = value != 0;
    out.raw(&b, sizeof(b));
  } else if (type == GL_FLOAT)
    out.f(value);
  else
    out.u(value);
}

void Context::State::execute(Cmd cmd, Reader &in, Packet &out) {
  switch (cmd) {
  case Cmd::Present:
    in.end();
    valid(eglSwapBuffers(target.display, target.surface), "EGL pbuffer swap failed");
    break;
  case Cmd::Finish:
    call(in, glFinish);
    break;
  case Cmd::Flush:
    call(in, glFlush);
    break;
  case Cmd::ReleaseCompiler:
    call(in, glReleaseShaderCompiler);
    break;
  case Cmd::GetState:
  case Cmd::GetString:
  case Cmd::IsEnabled:
  case Cmd::GetBuffer:
    query(cmd, in, out);
    break;
  case Cmd::CreateShader:
  case Cmd::CreateProgram:
  case Cmd::Generate:
  case Cmd::Delete:
  case Cmd::Is:
  case Cmd::Bind:
  case Cmd::BufferData:
  case Cmd::BufferSubData:
    objects(cmd, in, out);
    break;
  case Cmd::GetShader:
  case Cmd::GetProgram:
  case Cmd::GetShaderSource:
  case Cmd::GetShaderLog:
  case Cmd::GetProgramLog:
  case Cmd::GetPrecision:
  case Cmd::GetAttached:
  case Cmd::GetActiveAttrib:
  case Cmd::GetActiveUniform:
  case Cmd::GetUniform:
  case Cmd::ShaderSource:
  case Cmd::CompileShader:
  case Cmd::AttachShader:
  case Cmd::DetachShader:
  case Cmd::LinkProgram:
  case Cmd::ValidateProgram:
  case Cmd::UseProgram:
  case Cmd::BindAttrib:
  case Cmd::AttribLocation:
  case Cmd::UniformLocation:
  case Cmd::Uniform:
    shaders(cmd, in, out);
    break;
  case Cmd::GetVertex:
  case Cmd::VertexPointer:
  case Cmd::VertexEnable:
  case Cmd::DrawArrays:
  case Cmd::DrawElements:
  case Cmd::IndexRange:
    draw(cmd, in, out);
    break;
  case Cmd::PixelStore:
  case Cmd::TexImage:
  case Cmd::TexSubImage:
  case Cmd::TexParameter:
  case Cmd::CopyTexImage:
  case Cmd::CopyTexSubImage:
  case Cmd::RenderbufferStorage:
  case Cmd::AttachRenderbuffer:
  case Cmd::AttachTexture:
  case Cmd::GetAttachment:
  case Cmd::GetRenderbuffer:
  case Cmd::GetTexture:
  case Cmd::CheckFramebuffer:
  case Cmd::ReadPixels:
    images(cmd, in, out);
    break;
#define VX_GL(name, ...)                                                                           \
  case Cmd::name:                                                                                  \
    call(in, gl##name);                                                                            \
    break;
#include "scalars.inc"
#undef VX_GL
  default:
    valid(false, "unknown graphics command");
  }
  in.end();
  checkDriver();
}

void Context::State::remember(View request, View result) {
  if (!replayable)
    return;
  size_t bytes = request.size() + result.size() + 2 * sizeof(u64);
  if (journal.size() == MaxCommands || bytes > MaxReplay - journalBytes) {
    discardJournal();
    return;
  }
  try {
    journal.push_back({Bytes(request.begin(), request.end()), Bytes(result.begin(), result.end())});
    journalBytes += bytes;
  } catch (const std::bad_alloc &) {
    // The GL operation already succeeded. Keep its result, but never save a
    // journal with this operation missing.
    discardJournal();
  }
}

std::array<Byte, 32> Context::State::pixels() {
  // Read only the default RGBA8 image. Restore the actual pack/FBO state even
  // if the snapshot was taken with a user framebuffer bound.
  Bytes rgba(size_t(target.width) * target.height * 4);
  GLint saved = 0;
  glGetIntegerv(GL_FRAMEBUFFER_BINDING, &saved);
  glBindFramebuffer(GL_FRAMEBUFFER, 0);
  glPixelStorei(GL_PACK_ALIGNMENT, 1);
  glReadPixels(0, 0, target.width, target.height, GL_RGBA, GL_UNSIGNED_BYTE, rgba.data());
  glPixelStorei(GL_PACK_ALIGNMENT, pack);
  glBindFramebuffer(GL_FRAMEBUFFER, saved);
  valid(!drain(), "checkpoint framebuffer read failed");
  Digest hash;
  hash.add(rgba.data(), rgba.size());
  return hash.finish();
}

Context::Context() = default;
Context::~Context() = default;

void Context::dispatch(Reader &in, Packet &out) {
  View request = in.data;
  valid(request.size() <= MaxRequest && in.u() == Protocol, "graphics protocol mismatch");
  auto cmd = Cmd(in.u());
  if (cmd == Cmd::Probe) {
    in.end();
    device();
  } else if (cmd == Cmd::Start) {
    auto [w, h] = words<2>(in);
    valid(!state, "graphics context already active");
    state = std::make_unique<State>(w, h);
  } else if (cmd == Cmd::Stop) {
    in.end();
    state.reset();
  } else {
    valid(bool(state), "missing graphics context");
    if (cmd == Cmd::Error) {
      in.end();
      out.u(GL_NO_ERROR).u(std::exchange(state->pending, GL_NO_ERROR));
      return;
    }
    Packet result;
    try {
      if (cmd == Cmd::Raise) {
        auto [error] = words<1>(in);
        valid(errorCode(error));
        throw Fault{error};
      }
      Current bound(state->target);
      state->execute(cmd, in, result);
      if (recorded(cmd))
        state->remember(request, result.data);
    } catch (const std::bad_alloc &) {
      // Object creation or shadow updates may have reached the driver.
      state->discardJournal();
      throw;
    } catch (Fault e) {
      if (e.undefinedState)
        state->discardJournal();
      // GLES errors are part of context state, distinct from CUDA/transport
      // failures. The caller also needs the status to update its shadows.
      in.take(in.data.size());
      if (state->pending == GL_NO_ERROR)
        state->pending = e.code;
      out.u(e.code);
      return;
    }
    out.u(GL_NO_ERROR).raw(result.data.data(), result.data.size());
    return;
  }
  out.u(GL_NO_ERROR);
}

void Context::save(Out &out) {
  out.put(Protocol);
  out.put(bool(state));
  if (!state)
    return;
  valid(state->replayable, "GLES replay budget exceeded or state unavailable");
  Current bound(state->target);
  glFinish();
  auto digest = state->pixels();
  out.text(state->driver);
  out.put(state->target.width);
  out.put(state->target.height);
  out.put(state->pending);
  out.put(state->journal.size());
  for (const auto &entry : state->journal) {
    out.blob(entry.request);
    out.blob(entry.result);
  }
  out.raw(digest.data(), digest.size());
}

void Context::restore(In &in) {
  valid(in.get() == Protocol, "graphics checkpoint ABI mismatch");
  if (!in.get(1)) {
    state.reset();
    return;
  }
  auto driver = in.text();
  auto width = in.get(MaxDimension);
  auto height = in.get(MaxDimension);
  auto restored = std::make_unique<State>(width, height);
  valid(driver == restored->driver, "different NVIDIA renderer or driver");
  restored->pending = in.get(UINT32_MAX);
  valid(!restored->pending || errorCode(restored->pending));
  auto count = in.get(MaxCommands);
  Current bound(restored->target);
  try {
    for (u64 i = 0; i < count; ++i) {
      auto request = in.blob(MaxRequest);
      auto expected = in.blob(MaxObjects * sizeof(u32));
      Reader args(request);
      valid(args.u() == Protocol);
      auto cmd = Cmd(args.u());
      valid(recorded(cmd), "non-replayable graphics command");
      restored->remember(request, expected);
      valid(restored->replayable, "graphics journal too large to retain");
      Packet result;
      restored->execute(cmd, args, result);
      valid(result.data == expected, "GLES replay returned a different result");
    }
  } catch (Fault) {
    throw std::runtime_error("GLES driver rejected replay");
  }
  std::array<Byte, 32> expected{};
  in.raw(expected.data(), expected.size());
  valid(restored->pixels() == expected, "GLES framebuffer replay mismatch");
  state.swap(restored);
}
} // namespace vx::graphics
