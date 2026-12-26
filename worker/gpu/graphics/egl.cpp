// Pbuffer-only guest EGL. The actual NVIDIA display/context/surface never
// leave the backend. Locally generated handles distinguish stale objects.
#include "guest.hpp"
#include <EGL/egl.h>
#include <EGL/eglext.h>
#include <mutex>
#include <utility>

using namespace vx::graphics;

namespace {
std::mutex mutex;
int displayToken, configToken, deviceToken;
const EGLDisplay display = &displayToken;
const EGLConfig config = &configToken;
const EGLDeviceEXT device = &deviceToken;
uintptr_t nextHandle = 0x10000;

struct Session {
  bool initialized = false;
  EGLContext context = EGL_NO_CONTEXT;
  EGLSurface surface = EGL_NO_SURFACE;
  EGLint width = 0, height = 0;
  bool started = false, bound = false;
  bool destroyContext = false, destroySurface = false;
};
Session session;
thread_local EGLint error = EGL_SUCCESS;
struct Binding {
  bool current = false;
  ~Binding();
};
thread_local Binding binding;

EGLBoolean fail(EGLint code) {
  error = code;
  return EGL_FALSE;
}
void *failedHandle(EGLint code) {
  fail(code);
  return nullptr;
}
bool ready(EGLDisplay dpy) {
  if (dpy != display)
    return fail(EGL_BAD_DISPLAY);
  return session.initialized || fail(EGL_NOT_INITIALIZED);
}
bool validContext(EGLContext ctx) {
  return (ctx && ctx == session.context && !session.destroyContext) || fail(EGL_BAD_CONTEXT);
}
bool validSurface(EGLSurface surface) {
  return (surface && surface == session.surface && !session.destroySurface) ||
         fail(EGL_BAD_SURFACE);
}
bool collect() {
  if (session.bound)
    return true;
  if (session.destroyContext) {
    if (session.started && !vxGlControl(Cmd::Stop))
      return fail(EGL_CONTEXT_LOST);
    session.started = session.destroyContext = false;
    session.context = EGL_NO_CONTEXT;
  }
  if (session.destroySurface) {
    session.destroySurface = false;
    session.surface = EGL_NO_SURFACE;
  }
  return true;
}
bool release() {
  if (!binding.current)
    return true;
  vxGlCurrent(false);
  session.bound = binding.current = false;
  return collect();
}
Binding::~Binding() {
  if (current) {
    std::lock_guard lock(mutex);
    release();
  }
}

struct Property {
  EGLint key, value;
  enum { Exact, Minimum, Mask, Ignored } match = Exact;
};
constexpr Property properties[] = {
    {EGL_CONFIG_ID, 1},
    {EGL_CONFIG_CAVEAT, EGL_NONE},
    {EGL_LEVEL, 0},
    {EGL_COLOR_BUFFER_TYPE, EGL_RGB_BUFFER},
    {EGL_BUFFER_SIZE, 32, Property::Minimum},
    {EGL_RED_SIZE, 8, Property::Minimum},
    {EGL_GREEN_SIZE, 8, Property::Minimum},
    {EGL_BLUE_SIZE, 8, Property::Minimum},
    {EGL_ALPHA_SIZE, 8, Property::Minimum},
    {EGL_DEPTH_SIZE, 24, Property::Minimum},
    {EGL_STENCIL_SIZE, 8, Property::Minimum},
    {EGL_LUMINANCE_SIZE, 0, Property::Minimum},
    {EGL_ALPHA_MASK_SIZE, 0, Property::Minimum},
    {EGL_SAMPLE_BUFFERS, 0, Property::Minimum},
    {EGL_SAMPLES, 0, Property::Minimum},
    {EGL_MAX_PBUFFER_WIDTH, MaxDimension, Property::Ignored},
    {EGL_MAX_PBUFFER_HEIGHT, MaxDimension, Property::Ignored},
    {EGL_MAX_PBUFFER_PIXELS, MaxDimension *MaxDimension, Property::Ignored},
    {EGL_RENDERABLE_TYPE, EGL_OPENGL_ES2_BIT, Property::Mask},
    {EGL_SURFACE_TYPE, EGL_PBUFFER_BIT, Property::Mask},
    {EGL_CONFORMANT, 0, Property::Mask},
    {EGL_NATIVE_RENDERABLE, EGL_FALSE},
    {EGL_NATIVE_VISUAL_ID, 0, Property::Ignored},
    {EGL_NATIVE_VISUAL_TYPE, EGL_NONE},
    {EGL_TRANSPARENT_TYPE, EGL_NONE},
    {EGL_TRANSPARENT_RED_VALUE, 0},
    {EGL_TRANSPARENT_GREEN_VALUE, 0},
    {EGL_TRANSPARENT_BLUE_VALUE, 0},
    {EGL_BIND_TO_TEXTURE_RGB, EGL_FALSE},
    {EGL_BIND_TO_TEXTURE_RGBA, EGL_FALSE},
    {EGL_MIN_SWAP_INTERVAL, 0},
    {EGL_MAX_SWAP_INTERVAL, 0}};
const Property *property(EGLint key) {
  for (const auto &p : properties)
    if (p.key == key)
      return &p;
  return nullptr;
}

template <typename T> EGLDisplay platformDisplay(EGLenum platform, void *native, const T *attrs) {
  if (attrs && *attrs != EGL_NONE)
    return failedHandle(EGL_BAD_ATTRIBUTE);
  if ((platform == EGL_PLATFORM_DEVICE_EXT && native == device) ||
      (platform == EGL_PLATFORM_SURFACELESS_MESA && !native))
    return display;
  return failedHandle(EGL_BAD_PARAMETER);
}
} // namespace

extern "C" {
EGLint eglGetError() { return std::exchange(error, EGL_SUCCESS); }
EGLDisplay eglGetDisplay(EGLNativeDisplayType native) {
  return native == EGL_DEFAULT_DISPLAY ? display : failedHandle(EGL_BAD_PARAMETER);
}
EGLDisplay eglGetPlatformDisplay(EGLenum platform, void *native, const EGLAttrib *attrs) {
  return platformDisplay(platform, native, attrs);
}
EGLDisplay eglGetPlatformDisplayEXT(EGLenum platform, void *native, const EGLint *attrs) {
  return platformDisplay(platform, native, attrs);
}
EGLBoolean eglQueryDevicesEXT(EGLint max, EGLDeviceEXT *devices, EGLint *count) {
  if (!count || max < 0)
    return fail(EGL_BAD_PARAMETER);
  if (!vxGlControl(Cmd::Probe))
    return fail(EGL_NOT_INITIALIZED);
  *count = !devices || max ? 1 : 0;
  if (devices && max)
    devices[0] = device;
  return EGL_TRUE;
}
EGLBoolean eglInitialize(EGLDisplay dpy, EGLint *major, EGLint *minor) {
  std::lock_guard lock(mutex);
  if (dpy != display)
    return fail(EGL_BAD_DISPLAY);
  if (!session.initialized && !vxGlControl(Cmd::Probe))
    return fail(EGL_NOT_INITIALIZED);
  session.initialized = true;
  if (major)
    *major = 1;
  if (minor)
    *minor = 4;
  return EGL_TRUE;
}
EGLBoolean eglTerminate(EGLDisplay dpy) {
  std::lock_guard lock(mutex);
  if (dpy != display)
    return fail(EGL_BAD_DISPLAY);
  if (session.bound && !binding.current)
    return fail(EGL_BAD_ACCESS);
  session.destroyContext = session.destroySurface = true;
  if (!release() || !collect())
    return EGL_FALSE;
  session = {};
  return EGL_TRUE;
}
const char *eglQueryString(EGLDisplay dpy, EGLint key) {
  std::lock_guard lock(mutex);
  if (dpy == EGL_NO_DISPLAY && key == EGL_EXTENSIONS)
    return "EGL_EXT_client_extensions EGL_EXT_platform_base EGL_EXT_device_enumeration "
           "EGL_EXT_platform_device EGL_MESA_platform_surfaceless";
  if (!ready(dpy))
    return nullptr;
  switch (key) {
  case EGL_VENDOR:
    return "Virtax";
  case EGL_VERSION:
    return "1.4 Virtax pbuffer";
  case EGL_CLIENT_APIS:
    return "OpenGL_ES";
  case EGL_EXTENSIONS:
    return "";
  default:
    fail(EGL_BAD_PARAMETER);
    return nullptr;
  }
}
EGLBoolean eglBindAPI(EGLenum api) {
  return api == EGL_OPENGL_ES_API ? EGL_TRUE : fail(EGL_BAD_PARAMETER);
}
EGLenum eglQueryAPI() { return EGL_OPENGL_ES_API; }

EGLBoolean eglChooseConfig(EGLDisplay dpy, const EGLint *attrs, EGLConfig *configs, EGLint max,
                           EGLint *count) {
  std::lock_guard lock(mutex);
  if (!ready(dpy))
    return EGL_FALSE;
  if (!count || max < 0)
    return fail(EGL_BAD_PARAMETER);
  bool match = true;
  for (auto a = attrs; a && a[0] != EGL_NONE; a += 2) {
    auto p = property(a[0]);
    if (!p) {
      if (a[0] == EGL_MATCH_NATIVE_PIXMAP && a[1] == EGL_NONE)
        continue;
      return fail(EGL_BAD_ATTRIBUTE);
    }
    if (a[1] == EGL_DONT_CARE)
      continue;
    switch (p->match) {
    case Property::Mask:
      match &= (p->value & a[1]) == a[1];
      break;
    case Property::Minimum:
      match &= p->value >= a[1];
      break;
    case Property::Exact:
      match &= p->value == a[1];
      break;
    case Property::Ignored:
      break;
    }
  }
  *count = match && (!configs || max > 0);
  if (configs && *count)
    configs[0] = config;
  return EGL_TRUE;
}
EGLBoolean eglGetConfigs(EGLDisplay dpy, EGLConfig *configs, EGLint max, EGLint *count) {
  return eglChooseConfig(dpy, nullptr, configs, max, count);
}
EGLBoolean eglGetConfigAttrib(EGLDisplay dpy, EGLConfig cfg, EGLint key, EGLint *value) {
  std::lock_guard lock(mutex);
  if (!ready(dpy))
    return EGL_FALSE;
  if (cfg != config)
    return fail(EGL_BAD_CONFIG);
  if (!value)
    return fail(EGL_BAD_PARAMETER);
  auto p = property(key);
  if (!p)
    return fail(EGL_BAD_ATTRIBUTE);
  *value = p->value;
  return EGL_TRUE;
}

EGLContext eglCreateContext(EGLDisplay dpy, EGLConfig cfg, EGLContext share, const EGLint *attrs) {
  std::lock_guard lock(mutex);
  if (!ready(dpy))
    return EGL_NO_CONTEXT;
  if (cfg != config)
    return failedHandle(EGL_BAD_CONFIG);
  if (share)
    return failedHandle(EGL_BAD_MATCH);
  if (session.context)
    return failedHandle(EGL_BAD_ALLOC);
  EGLint version = 1;
  for (auto a = attrs; a && a[0] != EGL_NONE; a += 2) {
    if (a[0] == EGL_CONTEXT_CLIENT_VERSION)
      version = a[1];
    else if (a[0] != EGL_CONTEXT_MINOR_VERSION || a[1])
      return failedHandle(EGL_BAD_ATTRIBUTE);
  }
  if (version != 2)
    return failedHandle(EGL_BAD_MATCH);
  session.context = reinterpret_cast<EGLContext>(nextHandle++);
  return session.context;
}
EGLSurface eglCreatePbufferSurface(EGLDisplay dpy, EGLConfig cfg, const EGLint *attrs) {
  std::lock_guard lock(mutex);
  if (!ready(dpy))
    return EGL_NO_SURFACE;
  if (cfg != config)
    return failedHandle(EGL_BAD_CONFIG);
  if (session.surface || session.started)
    return failedHandle(EGL_BAD_ALLOC);
  EGLint w = 0, h = 0;
  for (auto a = attrs; a && a[0] != EGL_NONE; a += 2) {
    switch (a[0]) {
    case EGL_WIDTH:
      w = a[1];
      break;
    case EGL_HEIGHT:
      h = a[1];
      break;
    case EGL_TEXTURE_FORMAT:
    case EGL_TEXTURE_TARGET:
      if (a[1] != EGL_NO_TEXTURE)
        return failedHandle(EGL_BAD_MATCH);
      break;
    case EGL_MIPMAP_TEXTURE:
    case EGL_LARGEST_PBUFFER:
      if (a[1])
        return failedHandle(EGL_BAD_MATCH);
      break;
    default:
      return failedHandle(EGL_BAD_ATTRIBUTE);
    }
  }
  if (w <= 0 || h <= 0 || w > EGLint(MaxDimension) || h > EGLint(MaxDimension))
    return failedHandle(EGL_BAD_PARAMETER);
  session.width = w;
  session.height = h;
  session.surface = reinterpret_cast<EGLSurface>(nextHandle++);
  return session.surface;
}
EGLBoolean eglDestroyContext(EGLDisplay dpy, EGLContext ctx) {
  std::lock_guard lock(mutex);
  if (!ready(dpy) || !validContext(ctx))
    return EGL_FALSE;
  session.destroyContext = true;
  return collect();
}
EGLBoolean eglDestroySurface(EGLDisplay dpy, EGLSurface surface) {
  std::lock_guard lock(mutex);
  if (!ready(dpy) || !validSurface(surface))
    return EGL_FALSE;
  session.destroySurface = true;
  return collect();
}
EGLBoolean eglMakeCurrent(EGLDisplay dpy, EGLSurface draw, EGLSurface read, EGLContext ctx) {
  std::lock_guard lock(mutex);
  if (!ready(dpy))
    return EGL_FALSE;
  if (!draw && !read && !ctx)
    return release();
  if (!ctx || !draw || read != draw)
    return fail(EGL_BAD_MATCH);
  if (!validContext(ctx) || !validSurface(draw))
    return EGL_FALSE;
  if (session.bound && !binding.current)
    return fail(EGL_BAD_ACCESS);
  if (!session.started && !vxGlControl(Cmd::Start, session.width, session.height))
    return fail(EGL_BAD_ALLOC);
  session.started = session.bound = binding.current = true;
  vxGlCurrent(true);
  return EGL_TRUE;
}
EGLBoolean eglReleaseThread() {
  std::lock_guard lock(mutex);
  return release();
}
EGLContext eglGetCurrentContext() { return binding.current ? session.context : EGL_NO_CONTEXT; }
EGLDisplay eglGetCurrentDisplay() { return binding.current ? display : EGL_NO_DISPLAY; }
EGLSurface eglGetCurrentSurface(EGLint which) {
  if (which != EGL_DRAW && which != EGL_READ)
    return failedHandle(EGL_BAD_PARAMETER);
  return binding.current ? session.surface : EGL_NO_SURFACE;
}
EGLBoolean eglQueryContext(EGLDisplay dpy, EGLContext ctx, EGLint key, EGLint *value) {
  std::lock_guard lock(mutex);
  if (!ready(dpy) || !validContext(ctx))
    return EGL_FALSE;
  if (!value)
    return fail(EGL_BAD_PARAMETER);
  switch (key) {
  case EGL_CONFIG_ID:
    *value = 1;
    break;
  case EGL_CONTEXT_CLIENT_TYPE:
    *value = EGL_OPENGL_ES_API;
    break;
  case EGL_CONTEXT_CLIENT_VERSION:
    *value = 2;
    break;
  case EGL_RENDER_BUFFER:
    *value = session.bound ? EGL_BACK_BUFFER : EGL_NONE;
    break;
  default:
    return fail(EGL_BAD_ATTRIBUTE);
  }
  return EGL_TRUE;
}
EGLBoolean eglQuerySurface(EGLDisplay dpy, EGLSurface surface, EGLint key, EGLint *value) {
  std::lock_guard lock(mutex);
  if (!ready(dpy) || !validSurface(surface))
    return EGL_FALSE;
  if (!value)
    return fail(EGL_BAD_PARAMETER);
  switch (key) {
  case EGL_WIDTH:
    *value = session.width;
    break;
  case EGL_HEIGHT:
    *value = session.height;
    break;
  case EGL_CONFIG_ID:
    *value = 1;
    break;
  case EGL_TEXTURE_FORMAT:
  case EGL_TEXTURE_TARGET:
    *value = EGL_NO_TEXTURE;
    break;
  case EGL_MIPMAP_TEXTURE:
  case EGL_LARGEST_PBUFFER:
    *value = EGL_FALSE;
    break;
  case EGL_MIPMAP_LEVEL:
    *value = 0;
    break;
  case EGL_RENDER_BUFFER:
    *value = EGL_BACK_BUFFER;
    break;
  case EGL_SWAP_BEHAVIOR:
    *value = EGL_BUFFER_PRESERVED;
    break;
  case EGL_MULTISAMPLE_RESOLVE:
    *value = EGL_MULTISAMPLE_RESOLVE_DEFAULT;
    break;
  case EGL_HORIZONTAL_RESOLUTION:
  case EGL_VERTICAL_RESOLUTION:
  case EGL_PIXEL_ASPECT_RATIO:
    *value = EGL_UNKNOWN;
    break;
  default:
    return fail(EGL_BAD_ATTRIBUTE);
  }
  return EGL_TRUE;
}
EGLBoolean eglSwapBuffers(EGLDisplay dpy, EGLSurface surface) {
  std::lock_guard lock(mutex);
  if (!ready(dpy) || !validSurface(surface))
    return EGL_FALSE;
  if (!binding.current)
    return fail(EGL_BAD_CURRENT_SURFACE);
  return vxGlControl(Cmd::Present) || fail(EGL_CONTEXT_LOST);
}
EGLBoolean eglWaitClient() {
  return !binding.current || vxGlControl(Cmd::Finish) || fail(EGL_CONTEXT_LOST);
}
EGLBoolean eglWaitGL() { return eglWaitClient(); }
EGLBoolean eglSwapInterval(EGLDisplay dpy, EGLint) {
  std::lock_guard lock(mutex);
  if (!ready(dpy))
    return EGL_FALSE;
  return binding.current || fail(EGL_BAD_CURRENT_SURFACE); // pbuffer has no swap interval
}

EGLSurface eglCreateWindowSurface(EGLDisplay, EGLConfig, EGLNativeWindowType, const EGLint *) {
  return failedHandle(EGL_BAD_MATCH);
}
EGLSurface eglCreatePixmapSurface(EGLDisplay, EGLConfig, EGLNativePixmapType, const EGLint *) {
  return failedHandle(EGL_BAD_MATCH);
}
EGLSurface eglCreatePlatformWindowSurfaceEXT(EGLDisplay, EGLConfig, void *, const EGLint *) {
  return failedHandle(EGL_BAD_MATCH);
}
EGLSurface eglCreatePlatformPixmapSurfaceEXT(EGLDisplay, EGLConfig, void *, const EGLint *) {
  return failedHandle(EGL_BAD_MATCH);
}
EGLSurface eglCreatePbufferFromClientBuffer(EGLDisplay, EGLenum, EGLClientBuffer, EGLConfig,
                                            const EGLint *) {
  return failedHandle(EGL_BAD_MATCH);
}
EGLBoolean eglCopyBuffers(EGLDisplay, EGLSurface, EGLNativePixmapType) {
  return fail(EGL_BAD_MATCH);
}
EGLBoolean eglBindTexImage(EGLDisplay, EGLSurface, EGLint) { return fail(EGL_BAD_MATCH); }
EGLBoolean eglReleaseTexImage(EGLDisplay, EGLSurface, EGLint) { return fail(EGL_BAD_MATCH); }
EGLBoolean eglSurfaceAttrib(EGLDisplay, EGLSurface, EGLint, EGLint) {
  return fail(EGL_BAD_ATTRIBUTE);
}
EGLBoolean eglWaitNative(EGLint) { return fail(EGL_BAD_PARAMETER); }

__eglMustCastToProperFunctionPointerType eglGetProcAddress(const char *name) {
  if (!name)
    return nullptr;
  // A closed list also works when libEGL itself was dlopen'ed RTLD_LOCAL.
#define PROC(symbol)                                                                               \
  if (std::strcmp(name, #symbol) == 0)                                                             \
    return reinterpret_cast<__eglMustCastToProperFunctionPointerType>(symbol);
#include "procedures.inc"
#undef PROC
  return nullptr;
}
} // extern "C"
