// Exercise loaders which bring in EGL with RTLD_LOCAL, with no link-time GL
// dependency. Check the pbuffer subset's ownership and advertised failures.
#define EGL_EGLEXT_PROTOTYPES 1
#include <EGL/egl.h>
#include <EGL/eglext.h>
#include <GLES2/gl2.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dlfcn.h>
#include <future>

namespace {
void check(bool ok, const char *reason) {
  if (!ok) {
    std::fprintf(stderr, "EGL test failure: %s\n", reason);
    std::exit(1);
  }
}
} // namespace

int main(int argc, char **) {
  auto library = dlopen("libEGL.so.1", RTLD_NOW | RTLD_LOCAL);
  if (!library) {
    std::fprintf(stderr, "dlopen: %s\n", dlerror());
    return 1;
  }
  auto resolve =
      reinterpret_cast<decltype(&::eglGetProcAddress)>(dlsym(library, "eglGetProcAddress"));
  check(resolve, "missing eglGetProcAddress");
#define PROC(symbol)                                                                               \
  auto symbol = reinterpret_cast<decltype(&::symbol)>(resolve(#symbol));                           \
  check(symbol && dlsym(library, #symbol) == reinterpret_cast<void *>(symbol), #symbol);
#include "../procedures.inc"
#undef PROC
  check(!eglGetProcAddress("glMapBufferOES") && !eglGetProcAddress("eglCreateImageKHR") &&
            !eglGetProcAddress("glDispatchCompute"),
        "unexpected extension");
  EGLDisplay dpy = eglGetDisplay(EGL_DEFAULT_DISPLAY);
  check(dpy, "default display");
  if (argc > 1) {
    check(!eglInitialize(dpy, nullptr, nullptr) && eglGetError() == EGL_NOT_INITIALIZED,
          "unavailable transport accepted");
    std::puts("PASS absent GPU transport fails display initialization");
    return 0;
  }
  EGLint n, major, minor;
  check(!eglGetConfigs(dpy, nullptr, 0, &n) && eglGetError() == EGL_NOT_INITIALIZED,
        "uninitialized display");
  check(eglInitialize(dpy, &major, &minor) && major == 1 && minor == 4, "initialize");
  check(!eglBindAPI(EGL_OPENGL_API) && eglGetError() == EGL_BAD_PARAMETER &&
            eglBindAPI(EGL_OPENGL_ES_API),
        "reject desktop GL");
  EGLConfig config;
  const EGLint window[] = {EGL_SURFACE_TYPE, EGL_WINDOW_BIT, EGL_NONE};
  check(eglChooseConfig(dpy, window, &config, 1, &n) && n == 0, "window config");
  const EGLint match[] = {EGL_SURFACE_TYPE,
                          EGL_PBUFFER_BIT,
                          EGL_RENDERABLE_TYPE,
                          EGL_OPENGL_ES2_BIT,
                          EGL_RED_SIZE,
                          8,
                          EGL_DEPTH_SIZE,
                          24,
                          EGL_STENCIL_SIZE,
                          8,
                          EGL_NONE};
  check(eglChooseConfig(dpy, match, &config, 1, &n) && n == 1, "choose config");
  const EGLint es3[] = {EGL_CONTEXT_CLIENT_VERSION, 3, EGL_NONE};
  check(!eglCreateContext(dpy, config, EGL_NO_CONTEXT, es3) && eglGetError() == EGL_BAD_MATCH,
        "reject ES3");
  check(!eglCreatePlatformWindowSurfaceEXT(dpy, config, nullptr, nullptr) &&
            eglGetError() == EGL_BAD_MATCH,
        "reject windows");
  const EGLint es2[] = {EGL_CONTEXT_CLIENT_VERSION, 2, EGL_NONE};
  const EGLint dims[] = {EGL_WIDTH, 17, EGL_HEIGHT, 9, EGL_NONE};
  auto context = eglCreateContext(dpy, config, EGL_NO_CONTEXT, es2);
  auto surface = eglCreatePbufferSurface(dpy, config, dims);
  auto bind = [&] { return eglMakeCurrent(dpy, surface, surface, context); };
  check(context && surface && bind(), "make current");
  check(!eglCreateContext(dpy, config, context, es2) && eglGetError() == EGL_BAD_MATCH,
        "reject sharing");
  check(!eglCreateContext(dpy, config, EGL_NO_CONTEXT, es2) && eglGetError() == EGL_BAD_ALLOC,
        "reject second context");
  check(eglGetCurrentContext() == context && eglGetCurrentDisplay() == dpy &&
            eglGetCurrentSurface(EGL_READ) == surface && eglGetCurrentSurface(EGL_DRAW) == surface,
        "current handles");
  check(std::strstr(reinterpret_cast<const char *>(glGetString(GL_VENDOR)), "NVIDIA"),
        "hardware vendor");
  glCompressedTexImage2D(GL_TEXTURE_2D, 0, 1, 2, 2, 0, 0, nullptr);
  check(glGetError() == GL_INVALID_ENUM, "compressed format");
  glShaderBinary(0, nullptr, 1, nullptr, 0);
  check(glGetError() == GL_INVALID_ENUM, "binary format");
  std::async(std::launch::async, [&] {
    check(!eglGetCurrentContext() && !bind() && eglGetError() == EGL_BAD_ACCESS,
          "thread exclusion");
    check(!glGetString(GL_VENDOR) && glGetError() == GL_INVALID_OPERATION, "unbound thread");
  }).get();
  check(eglGetError() == EGL_SUCCESS && glGetError() == GL_NO_ERROR, "thread errors leaked");
  auto read = [&] {
    unsigned value = 0;
    glReadPixels(0, 0, 1, 1, GL_RGBA, GL_UNSIGNED_BYTE, &value);
    check(glGetError() == GL_NO_ERROR, "read pixel");
    return value;
  };
  glClearColor(1, 0, 0, 1);
  glClear(GL_COLOR_BUFFER_BIT);
  glPixelStorei(GL_PACK_ALIGNMENT, 3);
  check(eglReleaseThread() && !eglGetCurrentContext(), "release");
  std::async(std::launch::async, [&] {
    check(bind() && glGetError() == GL_INVALID_VALUE && read() == 0xff0000ff, "context migration");
    glClearColor(0, 1, 0, 1);
    glClear(GL_COLOR_BUFFER_BIT);
    check(eglSwapBuffers(dpy, surface), "swap after migration");
    // Thread exits while bound. The TLS destructor must release the context.
  }).get();
  check(bind() && read() == 0xff00ff00, "reacquire");
  check(eglDestroyContext(dpy, context) && eglDestroySurface(dpy, surface) &&
            read() == 0xff00ff00 && eglReleaseThread(),
        "deferred destruction");
  check(!bind() && eglGetError() == EGL_BAD_CONTEXT, "stale handles");
  context = eglCreateContext(dpy, config, EGL_NO_CONTEXT, es2);
  surface = eglCreatePbufferSurface(dpy, config, dims);
  check(context && surface && bind() && !read(), "fresh context");
  check(eglTerminate(dpy) && !eglGetCurrentContext(), "terminate");
  std::puts("PASS RTLD_LOCAL entry points, guest migration, deferred deletion and EGL errors");
}
