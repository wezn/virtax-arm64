// An ordinary OpenGL 4.3 core application. The same binary runs on NVIDIA's
// driver or on Mesa's virgl driver. Every frame depends on the one before it.
//
//   scene FRAMES > frames.rgba
//   scene compare A B LIMIT    fails if any byte differs by more than LIMIT
#define GL_GLEXT_PROTOTYPES
#include <EGL/egl.h>
#include <EGL/eglext.h>
#include <GL/glcorearb.h>
#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <vector>

namespace {
constexpr int W = 480, H = 320, Points = 512;

void require(bool ok, const char *what) {
  if (!ok) {
    fprintf(stderr, "scene: %s (EGL 0x%x)\n", what, eglGetError());
    exit(1);
  }
}
void clean(const char *where) {
  if (GLenum e = glGetError()) {
    fprintf(stderr, "scene: GL error 0x%x at %s\n", e, where);
    exit(1);
  }
}

GLuint shader(GLenum stage, const char *source) {
  const char *parts[] = {"#version 430 core\n", source};
  GLuint id = glCreateShader(stage);
  glShaderSource(id, 2, parts, nullptr);
  glCompileShader(id);
  GLint ok;
  char log[4096]{};
  glGetShaderiv(id, GL_COMPILE_STATUS, &ok);
  glGetShaderInfoLog(id, sizeof(log), nullptr, log);
  require(ok, log);
  return id;
}
GLuint program(std::initializer_list<GLuint> shaders, const char *feedback = nullptr) {
  GLuint id = glCreateProgram();
  for (auto s : shaders)
    glAttachShader(id, s);
  if (feedback)
    glTransformFeedbackVaryings(id, 1, &feedback, GL_INTERLEAVED_ATTRIBS);
  glLinkProgram(id);
  GLint ok;
  char log[4096]{};
  glGetProgramiv(id, GL_LINK_STATUS, &ok);
  glGetProgramInfoLog(id, sizeof(log), nullptr, log);
  require(ok, log);
  return id;
}
GLuint texture(GLenum format, int w, int h, int levels = 1) {
  GLuint id;
  glGenTextures(1, &id);
  glBindTexture(GL_TEXTURE_2D, id);
  glTexStorage2D(GL_TEXTURE_2D, levels, format, w, h);
  glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_MIN_FILTER,
                  levels > 1 ? GL_LINEAR_MIPMAP_LINEAR : GL_NEAREST);
  glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_MAG_FILTER, GL_NEAREST);
  return id;
}
GLuint buffer(GLenum target, size_t size, const void *data, GLenum usage) {
  GLuint id;
  glGenBuffers(1, &id);
  glBindBuffer(target, id);
  glBufferData(target, GLsizeiptr(size), data, usage);
  return id;
}

EGLDisplay display() {
  // Mesa under the test bridge, or the first NVIDIA device.
  auto platform = getenv("EGL_PLATFORM");
  if (platform && !strcmp(platform, "surfaceless")) {
    auto d = eglGetPlatformDisplay(EGL_PLATFORM_SURFACELESS_MESA, EGL_DEFAULT_DISPLAY, nullptr);
    require(d && eglInitialize(d, nullptr, nullptr), "surfaceless display");
    return d;
  }
  auto enumerate =
      reinterpret_cast<PFNEGLQUERYDEVICESEXTPROC>(eglGetProcAddress("eglQueryDevicesEXT"));
  EGLDeviceEXT devices[16];
  EGLint n = 0;
  require(enumerate && enumerate(16, devices, &n), "EGL devices");
  for (int i = 0; i < n; ++i) {
    auto d = eglGetPlatformDisplay(EGL_PLATFORM_DEVICE_EXT, devices[i], nullptr);
    if (d && eglInitialize(d, nullptr, nullptr) && strstr(eglQueryString(d, EGL_VENDOR), "NVIDIA"))
      return d;
  }
  require(false, "no NVIDIA device");
  return nullptr;
}
} // namespace

int compare(const char *first, const char *second, int limit) {
  auto a = fopen(first, "rb"), b = fopen(second, "rb");
  require(a && b, "cannot open the images");
  long size = 0, differ = 0;
  int most = 0;
  for (int x, y; (x = getc(a), y = getc(b), x != EOF && y != EOF); ++size) {
    differ += x != y;
    most = std::max(most, std::abs(x - y));
  }
  fprintf(stderr, "scene: %ld bytes, %ld differ, by up to %d\n", size, differ, most);
  require(size > 0 && size % (W * H * 4) == 0 && feof(a) && feof(b), "sizes differ");
  return most > limit;
}

int main(int argc, char **argv) {
  if (argc == 5 && !strcmp(argv[1], "compare"))
    return compare(argv[2], argv[3], atoi(argv[4]));
  const int frames = argc > 1 ? atoi(argv[1]) : 10;
  auto dpy = display();
  eglBindAPI(EGL_OPENGL_API);
  const EGLint want[] = {EGL_RENDERABLE_TYPE, EGL_OPENGL_BIT, EGL_SURFACE_TYPE, EGL_PBUFFER_BIT,
                         EGL_NONE};
  const EGLint attrs[] = {EGL_CONTEXT_MAJOR_VERSION, 4, EGL_CONTEXT_MINOR_VERSION, 3, EGL_NONE};
  EGLConfig config;
  EGLint n = 0;
  require(eglChooseConfig(dpy, want, &config, 1, &n) && n == 1, "config");
  auto context = eglCreateContext(dpy, config, nullptr, attrs);
  require(context && eglMakeCurrent(dpy, nullptr, nullptr, context), "OpenGL 4.3 context");
  fprintf(stderr, "scene: %s, %s, %s\n", glGetString(GL_VENDOR), glGetString(GL_RENDERER),
          glGetString(GL_VERSION));

  auto quad = shader(GL_VERTEX_SHADER, "out vec2 uv; void main() {"
                                       "uv = vec2(gl_VertexID & 1, gl_VertexID >> 1);"
                                       "gl_Position = vec4(uv * 2 - 1, 0, 1); }");
  // Instanced, textured, depth-tested cubes with a uniform block.
  auto cubes = program(
      {shader(GL_VERTEX_SHADER,
              "layout(std140, binding = 0) uniform View { mat4 view; vec4 time; };"
              "layout(location = 0) in vec3 position; layout(location = 1) in vec4 place;"
              "out vec3 local; flat out int id; void main() { local = position; id = gl_InstanceID;"
              "float a = time.x + place.w; mat3 r = mat3(cos(a),0,sin(a), 0,1,0, -sin(a),0,cos(a));"
              "gl_Position = view * vec4(r * position * 0.35 + place.xyz, 1); }"),
       shader(GL_FRAGMENT_SHADER,
              "uniform sampler2D image; in vec3 local; flat in int id; out vec4 color;"
              "void main() { vec2 uv = local.xy + local.z * 0.5; color = vec4("
              "texture(image, uv).rgb * (0.4 + 0.6 * fract(vec3(id) * vec3(.31,.57,.83))), 1); }")});
  // Particles advanced on the GPU by transform feedback and drawn as points.
  auto advance = program({shader(GL_VERTEX_SHADER,
                                 "in vec4 state; out vec4 next; void main() {"
                                 "vec2 v = state.zw + 0.02 * vec2(-state.y, state.x);"
                                 "next = vec4(state.xy + v * 0.05, v); }")},
                         "next");
  auto points = program({shader(GL_VERTEX_SHADER, "in vec4 state; void main() {"
                                                  "gl_Position = vec4(state.xy, 0, 1);"
                                                  "gl_PointSize = 3; }"),
                         shader(GL_FRAGMENT_SHADER, "out vec4 color; void main() {"
                                                    "color = vec4(1, .8, .3, .5); }")});
  auto blend = program({quad, shader(GL_FRAGMENT_SHADER,
                                     "uniform sampler2D now, past; in vec2 uv; out vec4 color;"
                                     "void main() { color = mix(texture(now, uv),"
                                     "texture(past, uv.yx), 0.35); }")});
  // Each frame's histogram feeds a colour into the next frame.
  auto count = program({shader(GL_COMPUTE_SHADER,
                               "layout(local_size_x = 8, local_size_y = 8) in;"
                               "layout(rgba16f, binding = 0) uniform readonly image2D image;"
                               "layout(std430, binding = 1) buffer Bins { uint bins[16]; };"
                               "void main() { ivec2 p = ivec2(gl_GlobalInvocationID.xy);"
                               "if (all(lessThan(p, imageSize(image)))) atomicAdd("
                               "bins[int(clamp(imageLoad(image, p).g, 0.0, 0.999) * 16)], 1u); }")});

  const float cube[] = {-1, -1, -1, 1, -1, -1, 1, 1, -1, -1, 1, -1,
                        -1, -1, 1,  1, -1, 1,  1, 1, 1,  -1, 1, 1};
  // One strip per face.
  constexpr GLushort Next = 0xffff;
  const GLushort faces[] = {0, 1, 3, 2, Next, 4, 5, 7, 6, Next, 0, 4, 1, 5, Next,
                            1, 5, 2, 6, Next, 2, 6, 3, 7, Next, 3, 7, 0, 4};
  GLuint vao[2];
  glGenVertexArrays(2, vao);
  glBindVertexArray(vao[0]);
  buffer(GL_ARRAY_BUFFER, sizeof(cube), cube, GL_STATIC_DRAW);
  glVertexAttribPointer(0, 3, GL_FLOAT, GL_FALSE, 0, nullptr);
  glEnableVertexAttribArray(0);
  auto instances = buffer(GL_ARRAY_BUFFER, 40 * 16, nullptr, GL_STREAM_DRAW);
  glVertexAttribPointer(1, 4, GL_FLOAT, GL_FALSE, 0, nullptr);
  glVertexAttribDivisor(1, 1);
  glEnableVertexAttribArray(1);
  buffer(GL_ELEMENT_ARRAY_BUFFER, sizeof(faces), faces, GL_STATIC_DRAW);
  auto uniforms = buffer(GL_UNIFORM_BUFFER, 80, nullptr, GL_DYNAMIC_DRAW);
  auto bins = buffer(GL_SHADER_STORAGE_BUFFER, 64, nullptr, GL_DYNAMIC_COPY);

  std::vector<float> state;
  for (int i = 0; i < Points; ++i) {
    float a = float(i) * 0.1f, r = 0.2f + 0.7f * float(i) / Points;
    state.insert(state.end(), {r * cosf(a), r * sinf(a), -sinf(a), cosf(a)});
  }
  GLuint particles[] = {buffer(GL_ARRAY_BUFFER, state.size() * 4, state.data(), GL_DYNAMIC_COPY),
                        buffer(GL_ARRAY_BUFFER, state.size() * 4, nullptr, GL_DYNAMIC_COPY)};

  auto image = texture(GL_SRGB8_ALPHA8, 256, 256, 9);
  std::vector<GLubyte> texels(256 * 256 * 4);
  for (int y = 0; y < 256; ++y)
    for (int x = 0; x < 256; ++x) {
      auto t = &texels[size_t(y * 256 + x) * 4];
      t[0] = GLubyte(x ^ y), t[1] = GLubyte(x), t[2] = GLubyte(255 - y), t[3] = 255;
    }
  glTexSubImage2D(GL_TEXTURE_2D, 0, 0, 0, 256, 256, GL_RGBA, GL_UNSIGNED_BYTE, texels.data());
  glGenerateMipmap(GL_TEXTURE_2D);

  GLuint fbo[4], multi[2];
  glGenFramebuffers(4, fbo);
  glGenRenderbuffers(2, multi);
  glBindFramebuffer(GL_FRAMEBUFFER, fbo[0]);
  for (int i = 0; i < 2; ++i) {
    glBindRenderbuffer(GL_RENDERBUFFER, multi[i]);
    glRenderbufferStorageMultisample(GL_RENDERBUFFER, 4, i ? GL_DEPTH24_STENCIL8 : GL_RGBA16F, W, H);
    glFramebufferRenderbuffer(GL_FRAMEBUFFER, i ? GL_DEPTH_STENCIL_ATTACHMENT : GL_COLOR_ATTACHMENT0,
                              GL_RENDERBUFFER, multi[i]);
  }
  GLuint target[] = {texture(GL_RGBA16F, W, H), texture(GL_RGBA16F, W, H), texture(GL_RGBA16F, W, H)};
  for (int i = 0; i < 3; ++i) {
    glBindFramebuffer(GL_FRAMEBUFFER, fbo[i + 1]);
    glFramebufferTexture2D(GL_FRAMEBUFFER, GL_COLOR_ATTACHMENT0, GL_TEXTURE_2D, target[i], 0);
    require(glCheckFramebufferStatus(GL_FRAMEBUFFER) == GL_FRAMEBUFFER_COMPLETE, "framebuffer");
    glClearColor(0, 0, 0, 1);
    glClear(GL_COLOR_BUFFER_BIT);
  }
  GLuint query;
  glGenQueries(1, &query);
  glUseProgram(blend);
  glUniform1i(glGetUniformLocation(blend, "past"), 1);
  glViewport(0, 0, W, H);
  glEnable(GL_PROGRAM_POINT_SIZE);
  clean("setup");

  float tint = 0.1f;
  std::vector<GLubyte> pixels(W * H * 4);
  for (int f = 0; f < frames; ++f) {
    const float time = float(f) * 0.05f;
    // Cubes into the multisampled framebuffer.
    glBindFramebuffer(GL_FRAMEBUFFER, fbo[0]);
    glClearColor(tint, 0.1f, 0.2f, 1);
    glClear(GL_COLOR_BUFFER_BIT | GL_DEPTH_BUFFER_BIT | GL_STENCIL_BUFFER_BIT);
    glEnable(GL_DEPTH_TEST);
    glUseProgram(cubes);
    glBindVertexArray(vao[0]);
    glBindBufferBase(GL_UNIFORM_BUFFER, 0, uniforms);
    const float view[] = {0.5f, 0, 0, 0, 0, 0.75f, 0, 0, 0, 0, -0.1f, -0.2f, 0, 0, 0, 1.2f,
                          time, 0, 0, 0};
    glBufferSubData(GL_UNIFORM_BUFFER, 0, sizeof(view), view);
    glBindBuffer(GL_ARRAY_BUFFER, instances);
    auto place = static_cast<float *>(glMapBufferRange(
        GL_ARRAY_BUFFER, 0, 40 * 16, GL_MAP_WRITE_BIT | GL_MAP_INVALIDATE_BUFFER_BIT));
    require(place, "map instances");
    for (int i = 0; i < 40; ++i) {
      place[i * 4] = float(i % 8) * 0.6f - 2.1f;
      place[i * 4 + 1] = float(i / 8) * 0.6f - 1.2f;
      place[i * 4 + 2] = sinf(time * 3 + float(i));
      place[i * 4 + 3] = float(i);
    }
    glUnmapBuffer(GL_ARRAY_BUFFER);
    glActiveTexture(GL_TEXTURE0);
    glBindTexture(GL_TEXTURE_2D, image);
    // A moving, tightly cropped subimage.
    std::vector<GLubyte> patch(37 * 21 * 4, GLubyte(f * 40));
    glTexSubImage2D(GL_TEXTURE_2D, 0, f * 13 % 200, f * 7 % 200, 37, 21, GL_RGBA, GL_UNSIGNED_BYTE,
                    patch.data());
    glBeginQuery(GL_SAMPLES_PASSED, query);
    glEnable(GL_PRIMITIVE_RESTART);
    glPrimitiveRestartIndex(Next);
    glDrawElementsInstanced(GL_TRIANGLE_STRIP, std::size(faces), GL_UNSIGNED_SHORT, nullptr, 40);
    glDisable(GL_PRIMITIVE_RESTART);
    glEndQuery(GL_SAMPLES_PASSED);
    glDisable(GL_DEPTH_TEST);

    // Advance the particles, then draw them if any cube was visible.
    glBindVertexArray(vao[1]);
    glBindBuffer(GL_ARRAY_BUFFER, particles[f & 1]);
    glVertexAttribPointer(0, 4, GL_FLOAT, GL_FALSE, 0, nullptr);
    glEnableVertexAttribArray(0);
    glUseProgram(advance);
    glEnable(GL_RASTERIZER_DISCARD);
    glBindBufferBase(GL_TRANSFORM_FEEDBACK_BUFFER, 0, particles[~f & 1]);
    glBeginTransformFeedback(GL_POINTS);
    glDrawArrays(GL_POINTS, 0, Points);
    glEndTransformFeedback();
    glDisable(GL_RASTERIZER_DISCARD);
    glBindBufferBase(GL_TRANSFORM_FEEDBACK_BUFFER, 0, 0);
    glBindBuffer(GL_ARRAY_BUFFER, particles[~f & 1]);
    glVertexAttribPointer(0, 4, GL_FLOAT, GL_FALSE, 0, nullptr);
    glUseProgram(points);
    glEnable(GL_BLEND);
    glBlendFunc(GL_SRC_ALPHA, GL_ONE_MINUS_SRC_ALPHA);
    glBeginConditionalRender(query, GL_QUERY_NO_WAIT);
    glDrawArrays(GL_POINTS, 0, Points);
    glEndConditionalRender();
    glDisable(GL_BLEND);

    // Resolve, then mix with the previous frame.
    glBindFramebuffer(GL_READ_FRAMEBUFFER, fbo[0]);
    glBindFramebuffer(GL_DRAW_FRAMEBUFFER, fbo[1]);
    glBlitFramebuffer(0, 0, W, H, 0, 0, W, H, GL_COLOR_BUFFER_BIT, GL_NEAREST);
    const int now = 1 + (f & 1), past = 1 + (~f & 1);
    glBindFramebuffer(GL_FRAMEBUFFER, fbo[now + 1]);
    glUseProgram(blend);
    glBindTexture(GL_TEXTURE_2D, target[0]);
    glActiveTexture(GL_TEXTURE1);
    glBindTexture(GL_TEXTURE_2D, target[past]);
    glDrawArrays(GL_TRIANGLE_STRIP, 0, 4);

    glUseProgram(count);
    const GLuint zero[16]{};
    glBindBufferBase(GL_SHADER_STORAGE_BUFFER, 1, bins);
    glBufferSubData(GL_SHADER_STORAGE_BUFFER, 0, sizeof(zero), zero);
    glBindImageTexture(0, target[now], 0, GL_FALSE, 0, GL_READ_ONLY, GL_RGBA16F);
    glDispatchCompute(W / 8, H / 8, 1);
    glMemoryBarrier(GL_ALL_BARRIER_BITS);
    GLuint histogram[16], samples = 0, total = 0;
    glGetBufferSubData(GL_SHADER_STORAGE_BUFFER, 0, sizeof(histogram), histogram);
    for (auto h : histogram)
      total += h;
    require(total == W * H, "compute shader histogram");
    glGetQueryObjectuiv(query, GL_QUERY_RESULT, &samples);
    require(samples > 1000 && samples < W * H * 40, "occlusion query");
    tint = 0.1f + 0.5f * float(histogram[2]) / (W * H) + float(samples % 97) / 970;

    glReadPixels(0, 0, W, H, GL_RGBA, GL_UNSIGNED_BYTE, pixels.data());
    clean("frame");
    require(fwrite(pixels.data(), 1, pixels.size(), stdout) == pixels.size(), "write");
  }
  fprintf(stderr, "scene: %d frames\n", frames);
  eglMakeCurrent(dpy, nullptr, nullptr, nullptr);
  eglDestroyContext(dpy, context);
  eglTerminate(dpy);
}
