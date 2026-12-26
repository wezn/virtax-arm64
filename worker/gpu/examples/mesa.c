// An animated wave drawn by an ordinary desktop OpenGL program.
//
//   mesa --serve DIR [--paused]     animate until DIR/command says otherwise
//   mesa --replay DIR COMMAND...    run the commands, then check, then exit
//
// It uses EGL, GBM and OpenGL 3.3 core from the system's libraries, and opens the
// first render node of the virtio_gpu kernel driver. It knows nothing of Virtax.
//   --surfaceless    no GBM window, draw to framebuffer objects only
//   --software       development only, accept any renderer without a render node
//
// The wave and 2048 riders on it live in GPU objects, the random generator and an
// independent copy of the wave in CPU memory. The wave is integer arithmetic, so
// that copy must match on any GPU. The picture and the riders use floats. They
// depend on every earlier frame, and repeat exactly on one GPU and driver.
//
// Write "SEQUENCE VERB ARGUMENTS" to DIR/command by an atomic rename. The answer
// with the same sequence appears in DIR/reply as one line of JSON.
//   pause | run | step N
//   splash X Y RADIUS HEIGHT    a shader which is first compiled for this command
//   stamp X Y SIZE HEIGHT       a texture upload from CPU memory
//   check                       compare and hash everything, write DIR/picture.ppm
#define _GNU_SOURCE
#define GL_GLEXT_PROTOTYPES
#include <EGL/egl.h>
#include <EGL/eglext.h>
#include <GL/glcorearb.h>
#include <drm/drm.h>
#include <gbm.h>

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <math.h>
#include <signal.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/random.h>
#include <time.h>
#include <unistd.h>

enum { Cells = 256, Riders = 2048, Width = 640, Height = 480, Indices = (Cells - 1) * (Cells - 1) * 6 };

typedef struct {
  int32_t now, before;
} Cell;
typedef struct {
  float view[16]; // column-major
  float light[4];
} Frame;

static const char *directory;
static bool surfaceless, software;
static volatile sig_atomic_t stopping;

static struct {
  int node;
  char path[300], driver[32];
  struct gbm_device *gbm;
  struct gbm_surface *window;
  struct gbm_bo *front;
  EGLDisplay display;
  EGLSurface surface;
  EGLContext context;
} egl = {.node = -1};

static struct {
  GLuint step, splash, ride, land, points, trail;
  GLuint wave[2], waveTarget[2];                  // GL_RG32I, current and previous height
  GLuint riders[2], riderArray[2];                // positions, advanced by transform feedback
  GLuint mesh, meshArray, empty, uniforms;        // uploaded once
  GLuint samples, depth, multisampled;            // 4x MSAA
  GLuint resolved, resolvedTarget, frame[2], frameTarget[2]; // the last two pictures
} gl;

// Everything below is what a restore of guest RAM has to bring back.
static Cell field[Cells * Cells];
static uint64_t steps, nonce;
static uint32_t rng = 0x9e3779b9;

static void die(const char *format, ...) {
  va_list args;
  va_start(args, format);
  fputs("mesa: ", stderr);
  vfprintf(stderr, format, args);
  fputc('\n', stderr);
  exit(1);
}

static void clean(const char *where) {
  GLenum error = glGetError();
  if (error)
    die("OpenGL error 0x%x in %s", error, where);
}

// Shaders.

static const char *quadSource = "void main() {\n"
                                "  gl_Position = vec4(vec2(gl_VertexID & 1, gl_VertexID >> 1) * 4 - 1, 0, 1);\n"
                                "}\n";

// The same rules as advance() below.
static const char *stepSource =
    "uniform isampler2D wave;\n"
    "uniform ivec4 rain;\n"
    "out ivec2 next;\n"
    "int at(ivec2 p) { return texelFetch(wave, clamp(p, ivec2(0), ivec2(255)), 0).r; }\n"
    "void main() {\n"
    "  ivec2 p = ivec2(gl_FragCoord.xy);\n"
    "  ivec2 c = texelFetch(wave, p, 0).rg;\n"
    "  int around = at(p + ivec2(1, 0)) + at(p - ivec2(1, 0)) + at(p + ivec2(0, 1)) + at(p - ivec2(0, 1));\n"
    "  int h = 2 * c.r - c.g + ((around - 4 * c.r) >> 2);\n"
    "  h -= h >> 8;\n"
    "  ivec2 d = p - rain.xy;\n"
    "  h += rain.w * max(0, rain.z * rain.z - d.x * d.x - d.y * d.y);\n"
    "  next = ivec2(h, c.r);\n"
    "}\n";

static const char *splashSource = "uniform isampler2D wave;\n"
                                  "uniform ivec4 rain;\n"
                                  "out ivec2 next;\n"
                                  "void main() {\n"
                                  "  ivec2 p = ivec2(gl_FragCoord.xy), d = p - rain.xy;\n"
                                  "  next = texelFetch(wave, p, 0).rg +\n"
                                  "         rain.w * max(0, rain.z * rain.z - d.x * d.x - d.y * d.y);\n"
                                  "}\n";

#define SCENE                                                                                      \
  "layout(std140) uniform Frame { mat4 view; vec4 light; };\n"                                     \
  "uniform isampler2D wave;\n"                                                                     \
  "float at(ivec2 p) {\n"                                                                          \
  "  return float(texelFetch(wave, clamp(p, ivec2(0), ivec2(255)), 0).r) / 65536.0;\n"             \
  "}\n"                                                                                            \
  "vec2 slope(ivec2 p) {\n"                                                                        \
  "  return vec2(at(p + ivec2(1, 0)) - at(p - ivec2(1, 0)),\n"                                     \
  "              at(p + ivec2(0, 1)) - at(p - ivec2(0, 1)));\n"                                    \
  "}\n"                                                                                            \
  "vec4 place(vec2 p, float h) { return view * vec4(p / 127.5 - 1.0, h * 0.16, 1); }\n"

static const char *rideSource = SCENE
    "layout(location = 0) in vec4 rider;\n"
    "out vec4 moved;\n"
    "void main() {\n"
    "  vec2 speed = rider.zw * 0.98 - slope(ivec2(rider.xy)) * 0.5;\n"
    "  vec2 p = rider.xy + speed;\n"
    "  speed *= mix(vec2(-1), vec2(1), lessThan(abs(p - 127.5), vec2(127.5)));\n"
    "  moved = vec4(clamp(p, 0.0, 255.0), speed);\n"
    "}\n";

static const char *landSource = SCENE
    "out vec3 normal;\n"
    "out float height;\n"
    "void main() {\n"
    "  ivec2 p = ivec2(gl_VertexID & 255, gl_VertexID >> 8);\n"
    "  height = at(p);\n"
    "  normal = vec3(-slope(p) * 6.0, 1);\n"
    "  gl_Position = place(vec2(p), height);\n"
    "}\n";

static const char *landColor =
    "layout(std140) uniform Frame { mat4 view; vec4 light; };\n"
    "in vec3 normal;\n"
    "in float height;\n"
    "out vec4 color;\n"
    "void main() {\n"
    "  vec3 n = normalize(normal);\n"
    "  float lit = max(dot(n, light.xyz), 0.0);\n"
    "  vec3 base = mix(vec3(0.02, 0.12, 0.35), vec3(0.15, 0.75, 0.85), clamp(height * 0.8 + 0.4, 0.0, 1.0));\n"
    "  color = vec4(base * (0.25 + lit) + pow(lit, 40.0) * 0.6, 1);\n"
    "}\n";

static const char *pointSource = SCENE
    "layout(location = 0) in vec4 rider;\n"
    "out vec3 tint;\n"
    "void main() {\n"
    "  tint = mix(vec3(1, 0.75, 0.2), vec3(1, 0.2, 0.3), clamp(length(rider.zw) * 2.0, 0.0, 1.0));\n"
    "  gl_Position = place(rider.xy, at(ivec2(rider.xy)) + 0.06);\n"
    "  gl_PointSize = 3.0;\n"
    "}\n";

static const char *pointColor = "in vec3 tint;\n"
                                "out vec4 color;\n"
                                "void main() { color = vec4(tint, 0.8); }\n";

static const char *trailSource = "uniform sampler2D drawn, last;\n"
                                 "out vec4 color;\n"
                                 "void main() {\n"
                                 "  ivec2 p = ivec2(gl_FragCoord.xy);\n"
                                 "  color = mix(texelFetch(drawn, p, 0), texelFetch(last, p, 0), 0.6);\n"
                                 "}\n";

static GLuint shader(GLenum stage, const char *source) {
  const char *parts[] = {"#version 330 core\n", source};
  GLuint id = glCreateShader(stage);
  glShaderSource(id, 2, parts, NULL);
  glCompileShader(id);
  GLint ok = 0;
  char log[2048] = "";
  glGetShaderiv(id, GL_COMPILE_STATUS, &ok);
  glGetShaderInfoLog(id, sizeof(log), NULL, log);
  if (!ok)
    die("shader compilation failed\n%s\n%s", log, source);
  return id;
}

static GLuint program(const char *vertex, const char *fragment, const char *feedback) {
  GLuint id = glCreateProgram();
  glAttachShader(id, shader(GL_VERTEX_SHADER, vertex));
  if (fragment)
    glAttachShader(id, shader(GL_FRAGMENT_SHADER, fragment));
  if (feedback)
    glTransformFeedbackVaryings(id, 1, &feedback, GL_INTERLEAVED_ATTRIBS);
  glLinkProgram(id);
  GLint ok = 0;
  char log[2048] = "";
  glGetProgramiv(id, GL_LINK_STATUS, &ok);
  glGetProgramInfoLog(id, sizeof(log), NULL, log);
  if (!ok)
    die("program linking failed\n%s", log);
  GLuint block = glGetUniformBlockIndex(id, "Frame");
  if (block != GL_INVALID_INDEX)
    glUniformBlockBinding(id, block, 0);
  return id;
}

// GPU objects.

static GLuint texture(GLenum internal, GLenum format, GLenum type, int width, int height, const void *data) {
  GLuint id;
  glGenTextures(1, &id);
  glBindTexture(GL_TEXTURE_2D, id);
  glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_MIN_FILTER, GL_NEAREST);
  glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_MAG_FILTER, GL_NEAREST);
  glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_MAX_LEVEL, 0);
  glTexImage2D(GL_TEXTURE_2D, 0, (GLint)internal, width, height, 0, format, type, data);
  return id;
}

static GLuint target(GLuint color) {
  GLuint id;
  glGenFramebuffers(1, &id);
  glBindFramebuffer(GL_FRAMEBUFFER, id);
  glFramebufferTexture2D(GL_FRAMEBUFFER, GL_COLOR_ATTACHMENT0, GL_TEXTURE_2D, color, 0);
  if (glCheckFramebufferStatus(GL_FRAMEBUFFER) != GL_FRAMEBUFFER_COMPLETE)
    die("incomplete framebuffer");
  return id;
}

static GLuint renderbuffer(GLenum format, GLenum attachment) {
  GLuint id;
  glGenRenderbuffers(1, &id);
  glBindRenderbuffer(GL_RENDERBUFFER, id);
  glRenderbufferStorageMultisample(GL_RENDERBUFFER, 4, format, Width, Height);
  glFramebufferRenderbuffer(GL_FRAMEBUFFER, attachment, GL_RENDERBUFFER, id);
  return id;
}

static void setup(void) {
  gl.step = program(quadSource, stepSource, NULL);
  gl.ride = program(rideSource, NULL, "moved");
  gl.land = program(landSource, landColor, NULL);
  gl.points = program(pointSource, pointColor, NULL);
  gl.trail = program(quadSource, trailSource, NULL);
  glUseProgram(gl.trail);
  glUniform1i(glGetUniformLocation(gl.trail, "last"), 1);

  glGenVertexArrays(1, &gl.empty);
  for (int i = 0; i < 2; ++i) {
    gl.wave[i] = texture(GL_RG32I, GL_RG_INTEGER, GL_INT, Cells, Cells, field);
    gl.waveTarget[i] = target(gl.wave[i]);
    gl.frame[i] = texture(GL_RGBA8, GL_RGBA, GL_UNSIGNED_BYTE, Width, Height, NULL);
    gl.frameTarget[i] = target(gl.frame[i]);
    glClear(GL_COLOR_BUFFER_BIT);
  }
  gl.resolved = texture(GL_RGBA8, GL_RGBA, GL_UNSIGNED_BYTE, Width, Height, NULL);
  gl.resolvedTarget = target(gl.resolved);
  glGenFramebuffers(1, &gl.multisampled);
  glBindFramebuffer(GL_FRAMEBUFFER, gl.multisampled);
  gl.samples = renderbuffer(GL_RGBA8, GL_COLOR_ATTACHMENT0);
  gl.depth = renderbuffer(GL_DEPTH_COMPONENT24, GL_DEPTH_ATTACHMENT);
  if (glCheckFramebufferStatus(GL_FRAMEBUFFER) != GL_FRAMEBUFFER_COMPLETE)
    die("no 4x multisampling");

  static float riders[Riders][4];
  for (int i = 0; i < Riders; ++i) {
    riders[i][0] = (float)(8 + (i % 64) * 3.8);
    riders[i][1] = (float)(8 + (i / 64) * 7.7);
  }
  glGenBuffers(2, gl.riders);
  glGenVertexArrays(2, gl.riderArray);
  for (int i = 0; i < 2; ++i) {
    glBindVertexArray(gl.riderArray[i]);
    glBindBuffer(GL_ARRAY_BUFFER, gl.riders[i]);
    glBufferData(GL_ARRAY_BUFFER, sizeof(riders), riders, GL_DYNAMIC_COPY);
    glVertexAttribPointer(0, 4, GL_FLOAT, GL_FALSE, 0, NULL);
    glEnableVertexAttribArray(0);
  }

  uint32_t *indices = malloc(Indices * sizeof(*indices)), *next = indices;
  if (!indices)
    die("out of memory");
  for (uint32_t y = 0; y + 1 < Cells; ++y)
    for (uint32_t x = 0; x + 1 < Cells; ++x) {
      uint32_t a = y * Cells + x, corners[] = {a, a + 1, a + Cells, a + Cells, a + 1, a + Cells + 1};
      memcpy(next, corners, sizeof(corners));
      next += 6;
    }
  glGenVertexArrays(1, &gl.meshArray);
  glBindVertexArray(gl.meshArray);
  glGenBuffers(1, &gl.mesh);
  glBindBuffer(GL_ELEMENT_ARRAY_BUFFER, gl.mesh);
  glBufferData(GL_ELEMENT_ARRAY_BUFFER, Indices * sizeof(*indices), indices, GL_STATIC_DRAW);
  free(indices);

  glGenBuffers(1, &gl.uniforms);
  glBindBufferBase(GL_UNIFORM_BUFFER, 0, gl.uniforms);
  glBufferData(GL_UNIFORM_BUFFER, sizeof(Frame), NULL, GL_DYNAMIC_DRAW);
  glEnable(GL_PROGRAM_POINT_SIZE);
  clean("setup");
}

// The simulation, once on the GPU and once in CPU memory.

static int32_t bump(int x, int y, const int drop[4]) {
  int dx = x - drop[0], dy = y - drop[1], left = drop[2] * drop[2] - dx * dx - dy * dy;
  return left > 0 ? drop[3] * left : 0;
}

static void advance(const int rain[4]) {
  static Cell next[Cells * Cells];
#define AT(x, y) field[((y) < 0 ? 0 : (y) > 255 ? 255 : (y)) * Cells + ((x) < 0 ? 0 : (x) > 255 ? 255 : (x))].now
  for (int y = 0; y < Cells; ++y)
    for (int x = 0; x < Cells; ++x) {
      Cell c = field[y * Cells + x];
      int32_t around = AT(x + 1, y) + AT(x - 1, y) + AT(x, y + 1) + AT(x, y - 1);
      int32_t h = 2 * c.now - c.before + ((around - 4 * c.now) >> 2);
      h -= h >> 8;
      next[y * Cells + x] = (Cell){h + bump(x, y, rain), c.now};
    }
#undef AT
  memcpy(field, next, sizeof(field));
}

static uint32_t draw(uint32_t limit) {
  rng ^= rng << 13;
  rng ^= rng >> 17;
  rng ^= rng << 5;
  return rng % limit;
}

// Draw a full-screen triangle which reads one wave texture and writes the other.
static void flow(GLuint id, int from, int to, const int drop[4]) {
  glBindFramebuffer(GL_FRAMEBUFFER, gl.waveTarget[to]);
  glViewport(0, 0, Cells, Cells);
  glUseProgram(id);
  glBindTexture(GL_TEXTURE_2D, gl.wave[from]);
  glUniform4iv(glGetUniformLocation(id, "rain"), 1, drop);
  glBindVertexArray(gl.empty);
  glDrawArrays(GL_TRIANGLES, 0, 3);
}

static void camera(Frame *frame) {
  double turn = 0.6 + (double)steps * 0.004, tilt = 0.95, near = 0.5, far = 8, zoom = 2.1;
  double c = cos(turn), s = sin(turn), ct = cos(tilt), st = sin(tilt);
  // Turn about the vertical, tilt back, move away by 3, then project.
  double rows[3][4] = {{c, -s, 0, 0}, {s * ct, c * ct, st, 0}, {s * st, c * st, -ct, 3}};
  for (int i = 0; i < 4; ++i) {
    double z = rows[2][i];
    frame->view[i * 4 + 0] = (float)(rows[0][i] * zoom * Height / Width);
    frame->view[i * 4 + 1] = (float)(rows[1][i] * zoom);
    frame->view[i * 4 + 2] = (float)(z * (far + near) / (far - near) - (i == 3 ? 2 * far * near / (far - near) : 0));
    frame->view[i * 4 + 3] = (float)z;
  }
  const float light[] = {0.4f, 0.3f, 0.866f, 0};
  memcpy(frame->light, light, sizeof(light));
}

static void present(int latest) {
  if (surfaceless) {
    glFlush();
    return;
  }
  glBindFramebuffer(GL_READ_FRAMEBUFFER, gl.frameTarget[latest]);
  glBindFramebuffer(GL_DRAW_FRAMEBUFFER, 0);
  glBlitFramebuffer(0, 0, Width, Height, 0, 0, Width, Height, GL_COLOR_BUFFER_BIT, GL_NEAREST);
  if (!eglSwapBuffers(egl.display, egl.surface))
    die("eglSwapBuffers failed with 0x%x", eglGetError());
  struct gbm_bo *front = gbm_surface_lock_front_buffer(egl.window);
  if (!front)
    die("GBM has no front buffer");
  if (egl.front)
    gbm_surface_release_buffer(egl.window, egl.front);
  egl.front = front;
}

static void step(void) {
  const int from = (int)(steps & 1), to = !from;
  int rain[4] = {0};
  if (steps % 24 == 0) {
    rain[0] = (int)draw(Cells);
    rain[1] = (int)draw(Cells);
    rain[2] = 6 + (int)draw(10);
    rain[3] = 40 + (int)draw(80);
  }
  glActiveTexture(GL_TEXTURE0);
  flow(gl.step, from, to, rain);
  advance(rain);
  ++steps;

  Frame frame;
  camera(&frame);
  glBindBuffer(GL_UNIFORM_BUFFER, gl.uniforms);
  glBufferSubData(GL_UNIFORM_BUFFER, 0, sizeof(frame), &frame);
  glBindTexture(GL_TEXTURE_2D, gl.wave[to]);

  glUseProgram(gl.ride);
  glBindVertexArray(gl.riderArray[from]);
  glEnable(GL_RASTERIZER_DISCARD);
  glBindBufferBase(GL_TRANSFORM_FEEDBACK_BUFFER, 0, gl.riders[to]);
  glBeginTransformFeedback(GL_POINTS);
  glDrawArrays(GL_POINTS, 0, Riders);
  glEndTransformFeedback();
  glBindBufferBase(GL_TRANSFORM_FEEDBACK_BUFFER, 0, 0);
  glDisable(GL_RASTERIZER_DISCARD);

  glBindFramebuffer(GL_FRAMEBUFFER, gl.multisampled);
  glViewport(0, 0, Width, Height);
  glClearColor(0.01f, 0.01f, 0.03f, 1);
  glClear(GL_COLOR_BUFFER_BIT | GL_DEPTH_BUFFER_BIT);
  glEnable(GL_DEPTH_TEST);
  glUseProgram(gl.land);
  glBindVertexArray(gl.meshArray);
  glDrawElements(GL_TRIANGLES, Indices, GL_UNSIGNED_INT, NULL);
  glEnable(GL_BLEND);
  glBlendFunc(GL_SRC_ALPHA, GL_ONE_MINUS_SRC_ALPHA);
  glUseProgram(gl.points);
  glBindVertexArray(gl.riderArray[to]);
  glDrawArrays(GL_POINTS, 0, Riders);
  glDisable(GL_BLEND);
  glDisable(GL_DEPTH_TEST);

  glBindFramebuffer(GL_READ_FRAMEBUFFER, gl.multisampled);
  glBindFramebuffer(GL_DRAW_FRAMEBUFFER, gl.resolvedTarget);
  glBlitFramebuffer(0, 0, Width, Height, 0, 0, Width, Height, GL_COLOR_BUFFER_BIT, GL_NEAREST);

  glBindFramebuffer(GL_FRAMEBUFFER, gl.frameTarget[to]);
  glUseProgram(gl.trail);
  glBindTexture(GL_TEXTURE_2D, gl.resolved);
  glActiveTexture(GL_TEXTURE1);
  glBindTexture(GL_TEXTURE_2D, gl.frame[from]);
  glActiveTexture(GL_TEXTURE0);
  glBindVertexArray(gl.empty);
  glDrawArrays(GL_TRIANGLES, 0, 3);
  present(to);
  clean("a frame");
}

static void splash(const int drop[4]) {
  if (!gl.splash)
    gl.splash = program(quadSource, splashSource, NULL);
  const int now = (int)(steps & 1);
  glActiveTexture(GL_TEXTURE0);
  // The other texture is free to use, the next step overwrites it.
  flow(gl.splash, now, !now, drop);
  glBindFramebuffer(GL_READ_FRAMEBUFFER, gl.waveTarget[!now]);
  glBindTexture(GL_TEXTURE_2D, gl.wave[now]);
  glCopyTexSubImage2D(GL_TEXTURE_2D, 0, 0, 0, 0, 0, Cells, Cells);
  for (int y = 0; y < Cells; ++y)
    for (int x = 0; x < Cells; ++x) {
      field[y * Cells + x].now += bump(x, y, drop);
      field[y * Cells + x].before += bump(x, y, drop);
    }
  clean("splash");
}

static void stamp(const int box[4]) {
  static Cell pixels[Cells * Cells];
  const int size = box[2];
  if (box[0] < 0 || box[1] < 0 || size < 1 || box[0] + size > Cells || box[1] + size > Cells)
    die("stamp outside of the wave");
  for (int y = 0; y < size; ++y)
    for (int x = 0; x < size; ++x) {
      int32_t h = ((x / 8 + y / 8) & 1) ? box[3] : -box[3];
      pixels[y * size + x] = field[(box[1] + y) * Cells + box[0] + x] = (Cell){h, h};
    }
  glActiveTexture(GL_TEXTURE0);
  glBindTexture(GL_TEXTURE_2D, gl.wave[steps & 1]);
  glTexSubImage2D(GL_TEXTURE_2D, 0, box[0], box[1], size, size, GL_RG_INTEGER, GL_INT, pixels);
  clean("stamp");
}

// Answers.

static uint64_t hash(const void *data, size_t size) { // FNV-1a
  uint64_t value = 0xcbf29ce484222325;
  for (const uint8_t *p = data, *end = p + size; p < end; ++p)
    value = (value ^ *p) * 0x100000001b3;
  return value;
}

static void publish(const char *name, const void *data, size_t size) {
  char path[600], next[620];
  snprintf(path, sizeof(path), "%s/%s", directory, name);
  snprintf(next, sizeof(next), "%s.new", path);
  FILE *file = fopen(next, "wb");
  if (!file || fwrite(data, 1, size, file) != size || fclose(file) || rename(next, path))
    die("cannot write %s", path);
}

// Compare the buffer which a display would scan out with the picture.
static int displayed(const uint8_t *picture) {
  uint32_t stride = 0;
  void *mapping = NULL;
  const uint8_t *data =
      gbm_bo_map(egl.front, 0, 0, Width, Height, GBM_BO_TRANSFER_READ, &stride, &mapping);
  if (!data)
    die("cannot map the front buffer");
  int wrong = 0;
  for (int y = 0; y < Height; ++y)
    for (int x = 0; x < Width; ++x) {
      const uint8_t *shown = data + (size_t)y * stride + x * 4; // B, G, R and a spare byte
      const uint8_t *drawn = picture + ((size_t)y * Width + x) * 3;
      wrong += shown[2] != drawn[0] || shown[1] != drawn[1] || shown[0] != drawn[2];
    }
  gbm_bo_unmap(egl.front, mapping);
  return wrong;
}

static int check(char *out, size_t size) {
  static Cell wave[Cells * Cells];
  static uint8_t pixels[Width * Height * 4];
  static float riders[Riders][4];
  const char head[] = "P6\n640 480\n255\n";
  static uint8_t picture[sizeof(head) - 1 + Width * Height * 3];
  const int now = (int)(steps & 1);

  glPixelStorei(GL_PACK_ALIGNMENT, 1);
  glBindFramebuffer(GL_READ_FRAMEBUFFER, gl.waveTarget[now]);
  glReadPixels(0, 0, Cells, Cells, GL_RG_INTEGER, GL_INT, wave);
  glBindFramebuffer(GL_READ_FRAMEBUFFER, gl.frameTarget[now]);
  glReadPixels(0, 0, Width, Height, GL_RGBA, GL_UNSIGNED_BYTE, pixels);
  glBindBuffer(GL_ARRAY_BUFFER, gl.riders[now]);
  glGetBufferSubData(GL_ARRAY_BUFFER, 0, sizeof(riders), riders);
  clean("check");

  int wrong = 0;
  for (int i = 0; i < Cells * Cells; ++i)
    wrong += wave[i].now != field[i].now || wave[i].before != field[i].before;
  memcpy(picture, head, sizeof(head) - 1);
  uint8_t *rgb = picture + sizeof(head) - 1;
  for (int y = 0; y < Height; ++y) // OpenGL's first row is the bottom one.
    for (int x = 0; x < Width; ++x)
      memcpy(rgb + (y * Width + x) * 3, pixels + ((Height - 1 - y) * Width + x) * 4, 3);
  int hidden = egl.front ? displayed(rgb) : 0;
  publish("picture.ppm", picture, sizeof(picture));
  return snprintf(out, size,
                  ",\"wrong_cells\":%d,\"wrong_pixels\":%d,\"wave\":\"%016llx\",\"cpu\":\"%016llx\","
                  "\"riders\":\"%016llx\",\"picture\":\"%016llx\"",
                  wrong, hidden, (unsigned long long)hash(wave, sizeof(wave)),
                  (unsigned long long)hash(field, sizeof(field)),
                  (unsigned long long)hash(riders, sizeof(riders)),
                  (unsigned long long)hash(picture, sizeof(picture)));
}

static double milliseconds(void) {
  struct timespec now;
  clock_gettime(CLOCK_MONOTONIC, &now);
  return (double)now.tv_sec * 1e3 + (double)now.tv_nsec / 1e6;
}

static bool running = true;

static void obey(long long sequence, const char *text) {
  char verb[16] = "", more[400] = "", reply[900];
  int a[4] = {0};
  const double start = milliseconds();
  const int count = sscanf(text, "%15s %d %d %d %d", verb, a, a + 1, a + 2, a + 3);
  const char *error = "";
  if (!strcmp(verb, "pause") || !strcmp(verb, "run"))
    running = verb[0] == 'r';
  else if (!strcmp(verb, "step") && count == 2)
    for (int i = 0; i < a[0]; ++i)
      step();
  else if (!strcmp(verb, "splash") && count == 5)
    splash(a);
  else if (!strcmp(verb, "stamp") && count == 5)
    stamp(a);
  else if (!strcmp(verb, "check"))
    check(more, sizeof(more));
  else
    error = "unknown command";
  glFinish();
  int size = snprintf(reply, sizeof(reply),
                      "{\"seq\":%lld,\"ok\":%s,\"error\":\"%s\",\"pid\":%d,\"nonce\":\"%016llx\","
                      "\"steps\":%llu,\"rng\":%u,\"ms\":%.3f%s}\n",
                      sequence, *error ? "false" : "true", error, getpid(), (unsigned long long)nonce,
                      (unsigned long long)steps, rng, milliseconds() - start, more);
  publish("reply", reply, (size_t)size);
}

// EGL.

static void open_node(void) {
  for (int i = 128; i < 192; ++i) {
    snprintf(egl.path, sizeof(egl.path), "/dev/dri/renderD%d", i);
    int fd = open(egl.path, O_RDWR | O_CLOEXEC);
    if (fd < 0)
      continue;
    struct drm_version version = {.name = egl.driver, .name_len = sizeof(egl.driver) - 1};
    if (!ioctl(fd, DRM_IOCTL_VERSION, &version) && !strcmp(egl.driver, "virtio_gpu")) {
      egl.node = fd;
      return;
    }
    close(fd);
    memset(egl.driver, 0, sizeof(egl.driver));
  }
  die("no render node of the virtio_gpu driver in /dev/dri");
}

static void open_display(void) {
  if (!software)
    open_node();
  if (surfaceless)
    egl.display = eglGetPlatformDisplay(EGL_PLATFORM_SURFACELESS_MESA, EGL_DEFAULT_DISPLAY, NULL);
  else {
    egl.gbm = gbm_create_device(egl.node);
    if (!egl.gbm)
      die("GBM does not support %s", egl.path);
    egl.display = eglGetPlatformDisplay(EGL_PLATFORM_GBM_KHR, egl.gbm, NULL);
  }
  if (!egl.display || !eglInitialize(egl.display, NULL, NULL) || !eglBindAPI(EGL_OPENGL_API))
    die("EGL initialization failed with 0x%x", eglGetError());

  const EGLint want[] = {EGL_SURFACE_TYPE, surfaceless ? EGL_PBUFFER_BIT : EGL_WINDOW_BIT,
                         EGL_RENDERABLE_TYPE, EGL_OPENGL_BIT, EGL_NONE};
  EGLConfig configs[256], config = NULL;
  EGLint count = 0;
  if (!eglChooseConfig(egl.display, want, configs, 256, &count))
    die("eglChooseConfig failed with 0x%x", eglGetError());
  for (int i = 0; i < count && !config; ++i) {
    EGLint format = 0;
    eglGetConfigAttrib(egl.display, configs[i], EGL_NATIVE_VISUAL_ID, &format);
    if (surfaceless || format == GBM_FORMAT_XRGB8888)
      config = configs[i];
  }
  if (!config)
    die("EGL has no suitable configuration");
  const EGLint version[] = {EGL_CONTEXT_MAJOR_VERSION, 3, EGL_CONTEXT_MINOR_VERSION, 3,
                            EGL_CONTEXT_OPENGL_PROFILE_MASK, EGL_CONTEXT_OPENGL_CORE_PROFILE_BIT,
                            EGL_NONE};
  egl.context = eglCreateContext(egl.display, config, EGL_NO_CONTEXT, version);
  if (!surfaceless) {
    egl.window = gbm_surface_create(egl.gbm, Width, Height, GBM_FORMAT_XRGB8888, GBM_BO_USE_RENDERING);
    if (!egl.window)
      die("GBM cannot create a surface");
    egl.surface = eglCreatePlatformWindowSurface(egl.display, config, egl.window, NULL);
  }
  if (!egl.context || !eglMakeCurrent(egl.display, egl.surface, egl.surface, egl.context))
    die("cannot create an OpenGL 3.3 core context, EGL error 0x%x", eglGetError());
}

static void identify(void) {
  const char *renderer = (const char *)glGetString(GL_RENDERER);
  char text[2000];
  int size = snprintf(text, sizeof(text),
                      "{\"pid\":%d,\"platform\":\"%s\",\"node\":\"%s\",\"kernel_driver\":\"%s\","
                      "\"egl_vendor\":\"%s\",\"egl_version\":\"%s\",\"vendor\":\"%s\",\"renderer\":\"%s\","
                      "\"version\":\"%s\"}\n",
                      getpid(), surfaceless ? "surfaceless" : "gbm", software ? "" : egl.path, egl.driver,
                      eglQueryString(egl.display, EGL_VENDOR), eglQueryString(egl.display, EGL_VERSION),
                      (const char *)glGetString(GL_VENDOR), renderer, (const char *)glGetString(GL_VERSION));
  fputs(text, stderr);
  publish("identity.json", text, (size_t)size);
  if (!software && strncmp(renderer, "virgl", 5))
    die("the renderer is not virgl");
}

static void stop(int number) {
  (void)number;
  stopping = 1;
}

static void serve(void) {
  char path[600], line[300];
  snprintf(path, sizeof(path), "%s/command", directory);
  long long done = 0;
  double next = milliseconds();
  obey(0, running ? "run" : "pause"); // ready
  while (!stopping) {
    FILE *file = fopen(path, "r");
    if (file) {
      long long sequence = 0;
      int at = 0;
      if (fgets(line, sizeof(line), file) && sscanf(line, "%lld %n", &sequence, &at) == 1 && sequence > done) {
        line[strcspn(line, "\n")] = 0;
        obey(sequence, line + at);
        done = sequence;
      }
      fclose(file);
    }
    // At most 30 frames per second. A clone must not catch up on lost time.
    double now = milliseconds();
    if (running && now >= next) {
      step();
      next = now + 1000.0 / 30;
    } else
      usleep(2000);
  }
}

int main(int argc, char **argv) {
  bool replay = false;
  int at = 1;
  for (; at < argc && !strncmp(argv[at], "--", 2); ++at) {
    const char *option = argv[at];
    if ((!strcmp(option, "--serve") || !strcmp(option, "--replay")) && at + 1 < argc) {
      replay = option[2] == 'r';
      directory = argv[++at];
    } else if (!strcmp(option, "--paused"))
      running = false;
    else if (!strcmp(option, "--surfaceless"))
      surfaceless = true;
    else if (!strcmp(option, "--software"))
      software = surfaceless = true;
    else
      die("unknown option %s", option);
  }
  if (!directory || (at < argc && !replay))
    die("usage: mesa [--surfaceless] --serve DIR [--paused] | --replay DIR COMMAND...");
  if (getrandom(&nonce, sizeof(nonce), 0) != sizeof(nonce))
    die("no random numbers");
  signal(SIGTERM, stop);
  signal(SIGINT, stop);
  open_display();
  identify();
  setup();
  if (replay) {
    for (int i = at; i < argc; ++i)
      obey(i - at + 1, argv[i]);
    obey(argc - at + 1, "check");
  } else
    serve();
  return 0;
}
