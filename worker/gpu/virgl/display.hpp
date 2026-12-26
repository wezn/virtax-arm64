#pragma once
// Headless desktop OpenGL contexts on the NVIDIA EGL device. virglrenderer
// makes them through callbacks, so it needs no DRM render node.
#include "../wire.hpp"
#include <EGL/egl.h>
#include <EGL/eglext.h>
// The library's header has no C++ guards.
extern "C" {
#include <virgl/virglrenderer.h>
}

namespace vx::virgl {
class Display {
public:
  Display();
  ~Display();
  Display(const Display &) = delete;
  Display &operator=(const Display &) = delete;

  EGLContext create(const virgl_renderer_gl_ctx_param &param);
  void destroy(EGLContext context);
  bool current(EGLContext context);

  // Fails unless the current context is NVIDIA's. Records the driver's name.
  void identify();
  const std::string &renderer() const { return renderer_; }
  const std::string &version() const { return version_; }

private:
  EGLDisplay display_ = EGL_NO_DISPLAY;
  EGLConfig config_ = nullptr;
  EGLContext root_ = EGL_NO_CONTEXT; // The share group's first context.
  std::string renderer_, version_;
};
} // namespace vx::virgl
