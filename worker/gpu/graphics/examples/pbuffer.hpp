#pragma once
// Stock EGL/GLES only. The same application binary runs with the system
// libraries on the GB10 or with the forwarding libraries in a guest.
#include <EGL/egl.h>
#include <EGL/eglext.h>
#include <GLES2/gl2.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <initializer_list>

inline void require(bool ok, const char *what) {
  if (!ok) {
    std::fprintf(stderr, "%s (EGL 0x%x, GL 0x%x)\n", what, eglGetError(), glGetError());
    std::exit(1);
  }
}

struct Pbuffer {
  EGLDisplay display = EGL_NO_DISPLAY;
  EGLConfig config = nullptr;
  EGLSurface surface = EGL_NO_SURFACE;
  EGLContext context = EGL_NO_CONTEXT;

  Pbuffer(int width, int height) {
    auto enumerate =
        reinterpret_cast<PFNEGLQUERYDEVICESEXTPROC>(eglGetProcAddress("eglQueryDevicesEXT"));
    EGLDeviceEXT devices[32];
    EGLint n = 0;
    require(enumerate && enumerate(32, devices, &n), "enumerate EGL devices");
    for (int i = 0; i < n; ++i) {
      auto d = eglGetPlatformDisplay(EGL_PLATFORM_DEVICE_EXT, devices[i], nullptr);
      if (d == EGL_NO_DISPLAY || !eglInitialize(d, nullptr, nullptr))
        continue;
      auto vendor = eglQueryString(d, EGL_VENDOR);
      if (vendor && (std::strstr(vendor, "NVIDIA") || std::strstr(vendor, "Virtax"))) {
        display = d;
        break;
      }
      eglTerminate(d);
    }
    require(display != EGL_NO_DISPLAY, "no NVIDIA or Virtax display");
    require(eglBindAPI(EGL_OPENGL_ES_API), "bind ES");
    EGLint attributes[] = {EGL_SURFACE_TYPE,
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
    require(eglChooseConfig(display, attributes, &config, 1, &n) && n == 1, "choose pbuffer");
    const EGLint dims[] = {EGL_WIDTH, width, EGL_HEIGHT, height, EGL_NONE};
    const EGLint version[] = {EGL_CONTEXT_CLIENT_VERSION, 2, EGL_NONE};
    surface = eglCreatePbufferSurface(display, config, dims);
    context = eglCreateContext(display, config, EGL_NO_CONTEXT, version);
    require(surface && context && eglMakeCurrent(display, surface, surface, context),
            "make pbuffer current");
    auto vendor = reinterpret_cast<const char *>(glGetString(GL_VENDOR));
    require(vendor && std::strstr(vendor, "NVIDIA"), "expected hardware rendering on NVIDIA");
    std::fprintf(stderr, "%s, %s\n", glGetString(GL_RENDERER), glGetString(GL_VERSION));
    glViewport(0, 0, width, height);
  }
  ~Pbuffer() {
    eglMakeCurrent(display, EGL_NO_SURFACE, EGL_NO_SURFACE, EGL_NO_CONTEXT);
    eglDestroyContext(display, context);
    eglDestroySurface(display, surface);
    eglTerminate(display);
  }
  void present() { require(eglSwapBuffers(display, surface), "swap pbuffer"); }
};

inline GLuint compile(GLenum stage, const char *source) {
  GLuint shader = glCreateShader(stage);
  glShaderSource(shader, 1, &source, nullptr);
  glCompileShader(shader);
  GLint ok = 0;
  glGetShaderiv(shader, GL_COMPILE_STATUS, &ok);
  if (!ok) {
    char log[4096]{};
    glGetShaderInfoLog(shader, sizeof(log), nullptr, log);
    require(false, log);
  }
  return shader;
}

inline GLuint program(const char *vs, const char *fs) {
  GLuint id = glCreateProgram();
  for (auto shader : {compile(GL_VERTEX_SHADER, vs), compile(GL_FRAGMENT_SHADER, fs)}) {
    glAttachShader(id, shader);
    glDeleteShader(shader); // GL retains it while attached.
  }
  glBindAttribLocation(id, 0, "position");
  glBindAttribLocation(id, 1, "normal");
  glLinkProgram(id);
  GLint ok = 0;
  glGetProgramiv(id, GL_LINK_STATUS, &ok);
  if (!ok) {
    char log[4096]{};
    glGetProgramInfoLog(id, sizeof(log), nullptr, log);
    require(false, log);
  }
  glUseProgram(id);
  return id;
}
