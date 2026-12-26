#include "display.hpp"
#include <GL/gl.h>

namespace vx::virgl {
Display::Display() {
  auto enumerate =
      reinterpret_cast<PFNEGLQUERYDEVICESEXTPROC>(eglGetProcAddress("eglQueryDevicesEXT"));
  EGLDeviceEXT devices[32];
  EGLint count = 0;
  if (!enumerate || !enumerate(32, devices, &count))
    throw std::runtime_error("EGL device enumeration failed");
  for (EGLint i = 0; i < count; ++i) {
    auto d = eglGetPlatformDisplay(EGL_PLATFORM_DEVICE_EXT, devices[i], nullptr);
    if (d == EGL_NO_DISPLAY || !eglInitialize(d, nullptr, nullptr))
      continue;
    auto vendor = eglQueryString(d, EGL_VENDOR);
    if (vendor && std::string_view(vendor).starts_with("NVIDIA")) {
      display_ = d;
      break;
    }
    eglTerminate(d);
  }
  if (display_ == EGL_NO_DISPLAY)
    throw std::runtime_error("NVIDIA EGL device unavailable");
  auto extensions = eglQueryString(display_, EGL_EXTENSIONS);
  const EGLint attrs[] = {EGL_SURFACE_TYPE, EGL_PBUFFER_BIT, EGL_RENDERABLE_TYPE, EGL_OPENGL_BIT,
                          EGL_NONE};
  EGLint n = 0;
  if (!extensions || !strstr(extensions, "EGL_KHR_surfaceless_context") ||
      !eglChooseConfig(display_, attrs, &config_, 1, &n) || n != 1) {
    eglTerminate(display_);
    throw std::runtime_error("NVIDIA EGL has no surfaceless OpenGL configuration");
  }
}

Display::~Display() {
  eglMakeCurrent(display_, EGL_NO_SURFACE, EGL_NO_SURFACE, EGL_NO_CONTEXT);
  eglTerminate(display_);
}

EGLContext Display::create(const virgl_renderer_gl_ctx_param &param) {
  const EGLint attrs[] = {EGL_CONTEXT_MAJOR_VERSION,
                          param.major_ver,
                          EGL_CONTEXT_MINOR_VERSION,
                          param.minor_ver,
                          EGL_CONTEXT_OPENGL_PROFILE_MASK,
                          EGL_CONTEXT_OPENGL_CORE_PROFILE_BIT,
                          EGL_NONE};
  if (!eglBindAPI(EGL_OPENGL_API))
    return EGL_NO_CONTEXT;
  auto context =
      eglCreateContext(display_, config_, param.shared ? root_ : EGL_NO_CONTEXT, attrs);
  if (context != EGL_NO_CONTEXT && !param.shared)
    root_ = context;
  return context;
}

void Display::destroy(EGLContext context) {
  if (context == root_)
    root_ = EGL_NO_CONTEXT;
  eglDestroyContext(display_, context);
}

bool Display::current(EGLContext context) {
  return eglBindAPI(EGL_OPENGL_API) &&
         (context == eglGetCurrentContext() ||
          eglMakeCurrent(display_, EGL_NO_SURFACE, EGL_NO_SURFACE, context));
}

void Display::identify() {
  auto get = reinterpret_cast<decltype(&glGetString)>(eglGetProcAddress("glGetString"));
  auto text = [&](GLenum key) {
    auto value = get ? get(key) : nullptr;
    return std::string(value ? reinterpret_cast<const char *>(value) : "");
  };
  renderer_ = text(GL_RENDERER);
  version_ = text(GL_VERSION);
  if (!text(GL_VENDOR).starts_with("NVIDIA") || renderer_.empty() || version_.empty())
    throw std::runtime_error("the OpenGL context is not NVIDIA's");
}
} // namespace vx::virgl
