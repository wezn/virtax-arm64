// One seed, three fates. A real-time scene on a virtual monitor, made to be frozen and branched.
//
//   display --serve DIR [--paused]     animate until DIR/command says otherwise
//   display --replay DIR COMMAND...    run the commands, then check, then exit
//   display --tell DIR COMMAND...      send commands to a --serve and print the answers
//
// Stock Mesa draws through GBM and EGL on the render node of the virtio_gpu kernel driver.
// Each picture is read back once, straight into a dumb framebuffer, and flipped onto a
// 1280x720 monitor of the same device's card node.
//   --offscreen     no monitor, open only the render node
//   --software      development only, accept any renderer without a render node
//   --card PATH     card node, by default the one which belongs to the render node
//   --no-caption    no text in the picture
//
// Every frame advances the scene by 1/60 s, whatever the clock says. The water, 40960
// sparks and the light trails exist only in GPU objects and depend on all earlier frames.
// A run therefore repeats exactly on one GPU and driver.
//
// Write "SEQUENCE VERB ARGUMENTS" to DIR/command by an atomic rename. The answer with the
// same sequence appears in DIR/reply as one line of JSON.
//   pause | run | step N
//   warp N                               advance N frames without drawing them
//   fate calm | bloom | storm | collapse turn to another outcome in four seconds
//   pulse                                a shock wave from the seed
//   check                                hash everything, write DIR/picture.ppm
#define _GNU_SOURCE
#define GL_GLEXT_PROTOTYPES
#include <EGL/egl.h>
#include <EGL/eglext.h>
#include <GL/glcorearb.h>
#include <drm/drm.h>
#include <drm/drm_fourcc.h>
#include <drm/drm_mode.h>
#include <gbm.h>

#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <math.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/random.h>
#include <time.h>
#include <unistd.h>

#include "display_shaders.h"

enum {
  Width = 1280,
  Height = 720,
  Cells = 256,
  Sparks = 40960,
  Levels = 5, // of the glow, each half as large as the one before
  TextWidth = 512,
  TextHeight = 32,
  MostSteps = 36000,
};
enum { NoiseUnit, WaterUnit, ReflectionUnit, DrawnUnit, LastUnit, GlowUnit, CaptionUnit };
enum { Bloom, Storm, Collapse, Fates };

typedef struct {
  float view[16]; // column-major
  float eye[4], right[4], up[4], ahead[4], fate[4], focus[4];
} Frame;

typedef struct {
  GLuint texture, target;
  int width, height;
} Layer;

static const char *directory, *card;
static bool offscreen, software, caption = true;
static volatile sig_atomic_t stopping;

static struct {
  int node;
  char path[64], driver[32];
  EGLDisplay display;
  EGLContext context;
} egl = {.node = -1};

static struct {
  int fd, front;
  uint32_t connector, crtc;
  struct drm_mode_modeinfo mode;
  struct {
    uint32_t handle, id, pitch;
    uint64_t size;
    uint8_t *pixels;
  } buffers[2];
  bool pending;
  uint64_t flips;
  double flipped;
} monitor = {.fd = -1};

static struct {
  GLuint ripple, drift, spark, sky, stone, petal, sea, streak, disk, trail, blur, finish;
  GLuint empty, uniforms, sparks[2], sparkArray[2];
  Layer water[2], trails[2], reflection, resolved, glow[Levels], picture;
  GLuint multisampled, samplesTexture, resolve, noise, caption;
  int samples;
} gl;

// Everything below is what a restore of guest RAM has to bring back.
static uint64_t steps, nonce;
static uint32_t rng = 0x9e3779b9;
static int fate = Fates; // Fates means calm
static float ramp[Fates], flash;
static bool shock;

static void die(const char *format, ...) {
  va_list args;
  va_start(args, format);
  fputs("display: ", stderr);
  vfprintf(stderr, format, args);
  fputc('\n', stderr);
  exit(1);
}

static void clean(const char *where) {
  GLenum error = glGetError();
  if (error)
    die("OpenGL error 0x%x in %s", error, where);
}

static double milliseconds(void) {
  struct timespec now;
  clock_gettime(CLOCK_MONOTONIC, &now);
  return (double)now.tv_sec * 1e3 + (double)now.tv_nsec / 1e6;
}

static uint32_t draw(uint32_t limit) {
  rng ^= rng << 13;
  rng ^= rng >> 17;
  rng ^= rng << 5;
  return rng % limit;
}

// GPU objects.

static GLuint shader(GLenum stage, const char *source) {
  const char *parts[] = {"#version 330 core\n", commonSource, source};
  GLuint id = glCreateShader(stage);
  glShaderSource(id, 3, parts, NULL);
  glCompileShader(id);
  GLint ok = 0;
  char log[2048] = "";
  glGetShaderiv(id, GL_COMPILE_STATUS, &ok);
  glGetShaderInfoLog(id, sizeof(log), NULL, log);
  if (!ok)
    die("shader compilation failed\n%s\n%s", log, source);
  return id;
}

static GLuint program(const char *vertex, const char *fragment) {
  static const char *const names[] = {"noise", "water", "reflection", "drawn", "last", "glow", "caption"};
  static const char *const moved[] = {"newPlace", "newSpeed"};
  GLuint id = glCreateProgram(), stages[2] = {shader(GL_VERTEX_SHADER, vertex)};
  glAttachShader(id, stages[0]);
  if (fragment)
    glAttachShader(id, stages[1] = shader(GL_FRAGMENT_SHADER, fragment));
  else
    glTransformFeedbackVaryings(id, 2, moved, GL_INTERLEAVED_ATTRIBS);
  glLinkProgram(id);
  GLint ok = 0;
  char log[2048] = "";
  glGetProgramiv(id, GL_LINK_STATUS, &ok);
  glGetProgramInfoLog(id, sizeof(log), NULL, log);
  if (!ok)
    die("program linking failed\n%s", log);
  for (int i = 0; i < 2; ++i)
    glDeleteShader(stages[i]);
  GLuint block = glGetUniformBlockIndex(id, "Frame");
  if (block != GL_INVALID_INDEX)
    glUniformBlockBinding(id, block, 0);
  glUseProgram(id);
  for (int i = 0; i < (int)(sizeof(names) / sizeof(*names)); ++i)
    glUniform1i(glGetUniformLocation(id, names[i]), i);
  return id;
}

static GLint uniform(GLuint id, const char *name) { return glGetUniformLocation(id, name); }

static void use(int unit, GLuint texture) {
  glActiveTexture(GL_TEXTURE0 + (GLenum)unit);
  glBindTexture(GL_TEXTURE_2D, texture);
}

static GLuint texture(GLenum internal, GLenum format, GLenum type, int width, int height, GLint wrap,
                      const void *data) {
  GLuint id;
  glGenTextures(1, &id);
  use(DrawnUnit, id);
  glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_MIN_FILTER, GL_LINEAR);
  glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_MAG_FILTER, GL_LINEAR);
  glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_WRAP_S, wrap);
  glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_WRAP_T, wrap);
  glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_MAX_LEVEL, 0);
  glTexImage2D(GL_TEXTURE_2D, 0, (GLint)internal, width, height, 0, format, type, data);
  return id;
}

static void complete(const char *what) {
  if (glCheckFramebufferStatus(GL_FRAMEBUFFER) != GL_FRAMEBUFFER_COMPLETE)
    die("incomplete framebuffer for %s", what);
}

static Layer layer(const char *what, GLenum internal, GLenum format, GLenum type, int width, int height) {
  Layer made = {.width = width, .height = height};
  made.texture = texture(internal, format, type, width, height, GL_CLAMP_TO_EDGE, NULL);
  glGenFramebuffers(1, &made.target);
  glBindFramebuffer(GL_FRAMEBUFFER, made.target);
  glFramebufferTexture2D(GL_FRAMEBUFFER, GL_COLOR_ATTACHMENT0, GL_TEXTURE_2D, made.texture, 0);
  complete(what);
  glClearColor(0, 0, 0, 0);
  glClear(GL_COLOR_BUFFER_BIT);
  return made;
}

static void renderbuffer(int samples, GLenum format, GLenum attachment, int width, int height) {
  GLuint id;
  glGenRenderbuffers(1, &id);
  glBindRenderbuffer(GL_RENDERBUFFER, id);
  glRenderbufferStorageMultisample(GL_RENDERBUFFER, samples, format, width, height);
  glFramebufferRenderbuffer(GL_FRAMEBUFFER, attachment, GL_RENDERBUFFER, id);
}

static void setup(void) {
  gl.ripple = program(quadSource, rippleSource);
  gl.drift = program(driftSource, NULL);
  gl.spark = program(sparkSource, sparkColor);
  gl.sky = program(skyVertex, skyColor);
  gl.stone = program(stoneSource, stoneColor);
  gl.petal = program(petalSource, petalColor);
  gl.sea = program(seaSource, seaColor);
  gl.streak = program(streakSource, streakColor);
  gl.disk = program(diskSource, diskColor);
  gl.trail = program(quadSource, trailSource);
  gl.blur = program(quadSource, blurSource);
  gl.finish = program(quadSource, finishSource);

  // The generator starts at a constant, so all runs begin with the same noise and sparks.
  static uint8_t noise[256 * 256];
  for (size_t i = 0; i < sizeof(noise); ++i)
    noise[i] = (uint8_t)(draw(65536) >> 8);
  glPixelStorei(GL_UNPACK_ALIGNMENT, 1);
  gl.noise = texture(GL_R8, GL_RED, GL_UNSIGNED_BYTE, 256, 256, GL_REPEAT, noise);
  gl.caption = texture(GL_R8, GL_RED, GL_UNSIGNED_BYTE, TextWidth, TextHeight, GL_CLAMP_TO_EDGE, NULL);

  for (int i = 0; i < 2; ++i) {
    gl.water[i] = layer("water", GL_RG32F, GL_RG, GL_FLOAT, Cells, Cells);
    gl.trails[i] = layer("trails", GL_RGBA16F, GL_RGBA, GL_HALF_FLOAT, Width / 2, Height / 2);
  }
  gl.resolved = layer("the resolved scene", GL_RGBA16F, GL_RGBA, GL_HALF_FLOAT, Width, Height);
  gl.picture = layer("the picture", GL_RGBA8, GL_RGBA, GL_UNSIGNED_BYTE, Width, Height);
  gl.reflection = layer("the reflection", GL_RGBA16F, GL_RGBA, GL_HALF_FLOAT, Width / 2, Height / 2);
  renderbuffer(0, GL_DEPTH_COMPONENT24, GL_DEPTH_ATTACHMENT, Width / 2, Height / 2);
  complete("the reflection's depth");
  for (int i = 0; i < Levels; ++i)
    gl.glow[i] = layer("glow", GL_RGBA16F, GL_RGBA, GL_HALF_FLOAT, Width >> (i + 1), Height >> (i + 1));

  glGenFramebuffers(1, &gl.multisampled);
  glBindFramebuffer(GL_FRAMEBUFFER, gl.multisampled);
  GLint most = 0, colors = 0;
  glGetIntegerv(GL_MAX_SAMPLES, &most);
  glGetIntegerv(GL_MAX_COLOR_TEXTURE_SAMPLES, &colors);
  gl.samples = most >= 4 && colors >= 4 ? 4 : 0;
  if (gl.samples) {
    glGenTextures(1, &gl.samplesTexture);
    glBindTexture(GL_TEXTURE_2D_MULTISAMPLE, gl.samplesTexture);
    glTexImage2DMultisample(GL_TEXTURE_2D_MULTISAMPLE, gl.samples, GL_RGBA16F, Width, Height, GL_TRUE);
    glFramebufferTexture2D(GL_FRAMEBUFFER, GL_COLOR_ATTACHMENT0, GL_TEXTURE_2D_MULTISAMPLE, gl.samplesTexture, 0);
    gl.resolve = program(quadSource, resolveSource);
  } else
    renderbuffer(0, GL_RGBA16F, GL_COLOR_ATTACHMENT0, Width, Height);
  renderbuffer(gl.samples, GL_DEPTH_COMPONENT24, GL_DEPTH_ATTACHMENT, Width, Height);
  complete("the multisampled scene");

  static float sparks[Sparks][8];
  for (int i = 0; i < Sparks; ++i) {
    const float a = (float)draw(1 << 20) / (1 << 20), r = 1.7f + 8.5f * (float)draw(1000) / 1000;
    const float turn = (float)draw(6283) / 1000;
    const float start[] = {r * cosf(turn), 3.7f + ((float)draw(1000) / 1000 - 0.5f) * r * 0.4f, r * sinf(turn), a};
    memcpy(sparks[i], start, sizeof(start));
  }
  glGenBuffers(2, gl.sparks);
  glGenVertexArrays(2, gl.sparkArray);
  for (int i = 0; i < 2; ++i) {
    glBindVertexArray(gl.sparkArray[i]);
    glBindBuffer(GL_ARRAY_BUFFER, gl.sparks[i]);
    glBufferData(GL_ARRAY_BUFFER, sizeof(sparks), sparks, GL_DYNAMIC_COPY);
    for (GLuint k = 0; k < 2; ++k) {
      glVertexAttribPointer(k, 4, GL_FLOAT, GL_FALSE, sizeof(*sparks), (void *)(k * 4 * sizeof(float)));
      glEnableVertexAttribArray(k);
    }
  }
  glGenVertexArrays(1, &gl.empty);
  glGenBuffers(1, &gl.uniforms);
  glBindBufferBase(GL_UNIFORM_BUFFER, 0, gl.uniforms);
  glBufferData(GL_UNIFORM_BUFFER, sizeof(Frame), NULL, GL_DYNAMIC_DRAW);
  glEnable(GL_PROGRAM_POINT_SIZE);
  clean("setup");
}

// The scene.

static void full(GLuint id, const Layer *to) {
  glBindFramebuffer(GL_FRAMEBUFFER, to->target);
  glViewport(0, 0, to->width, to->height);
  glUseProgram(id);
  glBindVertexArray(gl.empty);
}

static void triangle(void) { glDrawArrays(GL_TRIANGLES, 0, 3); }

static void normalize3(float *v) {
  const float size = sqrtf(v[0] * v[0] + v[1] * v[1] + v[2] * v[2]);
  for (int i = 0; i < 3; ++i)
    v[i] /= size;
}

static float smooth(float x) { return x * x * (3 - 2 * x); }

static void compose(Frame *f) {
  const double t = (double)steps / 60;
  const float weights[] = {smooth(ramp[Bloom]), smooth(ramp[Storm]), smooth(ramp[Collapse])};
  const double turn = 0.72 + t * 0.045, shake = 0.05 * weights[Storm] + 0.12 * flash;
  const double away = 14.2 + 1.0 * sin(t * 0.07) + 1.6 * weights[Bloom] + 0.8 * weights[Collapse];
  const float eye[] = {(float)(away * sin(turn) + shake * sin(t * 23)),
                       (float)(3.9 + 0.6 * sin(t * 0.11) + 1.9 * weights[Bloom] + 0.9 * weights[Collapse] +
                               shake * sin(t * 29)),
                       (float)(away * cos(turn))};
  const float target[] = {0, 3.35f + 0.25f * weights[Bloom] + 0.35f * weights[Storm], 0};
  const float tangent = 0.44f, aspect = (float)Width / Height, near = 0.2f, far = 900;

  float ahead[3], right[3], up[3];
  for (int i = 0; i < 3; ++i)
    ahead[i] = target[i] - eye[i];
  normalize3(ahead);
  right[0] = -ahead[2], right[1] = 0, right[2] = ahead[0];
  normalize3(right);
  up[0] = right[1] * ahead[2] - right[2] * ahead[1];
  up[1] = right[2] * ahead[0] - right[0] * ahead[2];
  up[2] = right[0] * ahead[1] - right[1] * ahead[0];

  const float *axes[] = {right, up, ahead};
  float rows[3][4];
  for (int i = 0; i < 3; ++i) {
    memcpy(rows[i], axes[i], 3 * sizeof(float));
    rows[i][3] = -(axes[i][0] * eye[0] + axes[i][1] * eye[1] + axes[i][2] * eye[2]);
  }
  for (int i = 0; i < 4; ++i) {
    f->view[i * 4 + 0] = rows[0][i] / (tangent * aspect);
    f->view[i * 4 + 1] = rows[1][i] / tangent;
    f->view[i * 4 + 2] = rows[2][i] * (far + near) / (far - near) - (i == 3 ? 2 * far * near / (far - near) : 0);
    f->view[i * 4 + 3] = rows[2][i];
  }
  memcpy(f->eye, eye, sizeof(eye));
  memcpy(f->right, right, sizeof(right));
  memcpy(f->up, up, sizeof(up));
  memcpy(f->ahead, ahead, sizeof(ahead));
  memcpy(f->fate, weights, sizeof(weights));
  f->eye[3] = (float)t;
  f->right[3] = tangent * aspect;
  f->up[3] = 0;
  f->ahead[3] = tangent;
  f->fate[3] = flash;
  float seed[4];
  for (int i = 0; i < 4; ++i)
    seed[i] = f->view[4 + i] * 3.7f + f->view[12 + i];
  f->focus[0] = seed[0] / seed[3] * 0.5f + 0.5f;
  f->focus[1] = seed[1] / seed[3] * 0.5f + 0.5f;
  f->focus[2] = 0.5f / (seed[3] * tangent);
  f->focus[3] = (float)(steps % 1000000);
}

// Advance everything by one frame. No picture depends on how often this is drawn,
// except through the light trails.
static void simulate(void) {
  const int from = (int)(steps & 1), to = !from;
  for (int i = 0; i < Fates; ++i) {
    ramp[i] += i == fate ? 1.0f / 240 : -1.0f / 240;
    ramp[i] = ramp[i] < 0 ? 0 : ramp[i] > 1 ? 1 : ramp[i];
  }
  flash *= 0.90f;
  float drops[4][4] = {{0}};
  if (steps % 36 == 0) {
    const float drop[] = {(float)(40 + draw(176)), (float)(40 + draw(176)), (float)(2 + draw(3)), 0.10f};
    memcpy(drops[0], drop, sizeof(drop));
  }
  if (steps % 75 == 0) { // the seed's own beat
    const float drop[] = {128, 128, 5, 0.12f + 0.10f * ramp[Bloom]};
    memcpy(drops[1], drop, sizeof(drop));
  }
  if (ramp[Storm] > 0) {
    const float drop[] = {(float)draw(256), (float)draw(256), (float)(2 + draw(4)), 0.16f * ramp[Storm]};
    memcpy(drops[2], drop, sizeof(drop));
    if (draw(70) == 0)
      flash = ramp[Storm];
  }
  if (shock) {
    const float drop[] = {128, 128, 7, 0.22f};
    memcpy(drops[3], drop, sizeof(drop));
    flash = 1;
  }

  Frame frame;
  compose(&frame);
  glBindBuffer(GL_UNIFORM_BUFFER, gl.uniforms);
  glBufferData(GL_UNIFORM_BUFFER, sizeof(frame), &frame, GL_DYNAMIC_DRAW);

  glDisable(GL_BLEND);
  glDisable(GL_DEPTH_TEST);
  use(NoiseUnit, gl.noise);
  use(WaterUnit, gl.water[from].texture);
  full(gl.ripple, &gl.water[to]);
  glUniform4fv(uniform(gl.ripple, "drops"), 4, drops[0]);
  triangle();
  use(WaterUnit, gl.water[to].texture);

  glUseProgram(gl.drift);
  glUniform1f(uniform(gl.drift, "kick"), shock ? 1 : 0);
  glBindVertexArray(gl.sparkArray[from]);
  glEnable(GL_RASTERIZER_DISCARD);
  glBindBufferBase(GL_TRANSFORM_FEEDBACK_BUFFER, 0, gl.sparks[to]);
  glBeginTransformFeedback(GL_POINTS);
  glDrawArrays(GL_POINTS, 0, Sparks);
  glEndTransformFeedback();
  glBindBufferBase(GL_TRANSFORM_FEEDBACK_BUFFER, 0, 0);
  glDisable(GL_RASTERIZER_DISCARD);
  shock = false;
  ++steps;
}

static void instances(GLuint id, int kind, int vertices, int count) {
  glUniform1i(uniform(id, "kind"), kind);
  glDrawArraysInstanced(GL_TRIANGLES, 0, vertices, count);
}

// Everything but the water, upright or upside down for the reflection.
static void scenery(float mirrored, int height) {
  const GLuint programs[] = {gl.sky, gl.stone, gl.petal, gl.streak, gl.disk, gl.spark};
  for (size_t i = 0; i < sizeof(programs) / sizeof(*programs); ++i) {
    glUseProgram(programs[i]);
    glUniform1f(uniform(programs[i], "mirrored"), mirrored);
  }
  glDisable(GL_BLEND);
  glDepthMask(GL_TRUE);
  glClear(GL_COLOR_BUFFER_BIT | GL_DEPTH_BUFFER_BIT);
  glBindVertexArray(gl.empty);
  glDisable(GL_DEPTH_TEST);
  glUseProgram(gl.sky);
  triangle();

  glEnable(GL_DEPTH_TEST);
  glUseProgram(gl.stone);
  instances(gl.stone, 0, 54, 112);
  if (ramp[Bloom] > 0)
    instances(gl.stone, 1, 45, 420);
  if (ramp[Collapse] < 1) {
    instances(gl.stone, 2, 72, 1);
    instances(gl.stone, 3, 72, 70);
  }
  if (ramp[Bloom] > 0) {
    glUseProgram(gl.petal);
    glDrawArraysInstanced(GL_TRIANGLES, 0, 8 * 18 * 6, 36);
  }
  if (ramp[Collapse] > 0) {
    glUseProgram(gl.disk);
    instances(gl.disk, 0, 6, 1);
  }
  if (mirrored > 0) {
    glUseProgram(gl.sea);
    glDrawArrays(GL_TRIANGLES, 0, 160 * 170 * 6);
  }

  glEnable(GL_BLEND);
  glDepthMask(GL_FALSE);
  if (ramp[Collapse] > 0) {
    glBlendFunc(GL_ONE, GL_ONE_MINUS_SRC_ALPHA);
    glUseProgram(gl.disk);
    instances(gl.disk, 1, 720, 1);
  }
  glBlendFunc(GL_ONE, GL_ONE);
  if (ramp[Storm] > 0) {
    glUseProgram(gl.streak);
    instances(gl.streak, 0, 180, 11);
    instances(gl.streak, 1, 6, 2600);
  }
  glUseProgram(gl.spark);
  glUniform1f(uniform(gl.spark, "height"), (float)height);
  glBindVertexArray(gl.sparkArray[steps & 1]);
  glDrawArrays(GL_POINTS, 0, Sparks);
  glDepthMask(GL_TRUE);
  glDisable(GL_BLEND);
  glDisable(GL_DEPTH_TEST);
}

static void write_line(uint8_t *pixels, int row, const char *text) {
  // Columns of five by seven pixels, from the space to Z.
  static const uint8_t font[][5] = {
      {0x00, 0x00, 0x00, 0x00, 0x00}, {0x00, 0x00, 0x5f, 0x00, 0x00}, {0x00, 0x07, 0x00, 0x07, 0x00},
      {0x14, 0x7f, 0x14, 0x7f, 0x14}, {0x24, 0x2a, 0x7f, 0x2a, 0x12}, {0x23, 0x13, 0x08, 0x64, 0x62},
      {0x36, 0x49, 0x55, 0x22, 0x50}, {0x00, 0x05, 0x03, 0x00, 0x00}, {0x00, 0x1c, 0x22, 0x41, 0x00},
      {0x00, 0x41, 0x22, 0x1c, 0x00}, {0x08, 0x2a, 0x1c, 0x2a, 0x08}, {0x08, 0x08, 0x3e, 0x08, 0x08},
      {0x00, 0x50, 0x30, 0x00, 0x00}, {0x08, 0x08, 0x08, 0x08, 0x08}, {0x00, 0x60, 0x60, 0x00, 0x00},
      {0x20, 0x10, 0x08, 0x04, 0x02}, {0x3e, 0x51, 0x49, 0x45, 0x3e}, {0x00, 0x42, 0x7f, 0x40, 0x00},
      {0x42, 0x61, 0x51, 0x49, 0x46}, {0x21, 0x41, 0x45, 0x4b, 0x31}, {0x18, 0x14, 0x12, 0x7f, 0x10},
      {0x27, 0x45, 0x45, 0x45, 0x39}, {0x3c, 0x4a, 0x49, 0x49, 0x30}, {0x01, 0x71, 0x09, 0x05, 0x03},
      {0x36, 0x49, 0x49, 0x49, 0x36}, {0x06, 0x49, 0x49, 0x29, 0x1e}, {0x00, 0x36, 0x36, 0x00, 0x00},
      {0x00, 0x56, 0x36, 0x00, 0x00}, {0x00, 0x08, 0x14, 0x22, 0x41}, {0x14, 0x14, 0x14, 0x14, 0x14},
      {0x41, 0x22, 0x14, 0x08, 0x00}, {0x02, 0x01, 0x51, 0x09, 0x06}, {0x32, 0x49, 0x79, 0x41, 0x3e},
      {0x7e, 0x11, 0x11, 0x11, 0x7e}, {0x7f, 0x49, 0x49, 0x49, 0x36}, {0x3e, 0x41, 0x41, 0x41, 0x22},
      {0x7f, 0x41, 0x41, 0x22, 0x1c}, {0x7f, 0x49, 0x49, 0x49, 0x41}, {0x7f, 0x09, 0x09, 0x09, 0x01},
      {0x3e, 0x41, 0x49, 0x49, 0x7a}, {0x7f, 0x08, 0x08, 0x08, 0x7f}, {0x00, 0x41, 0x7f, 0x41, 0x00},
      {0x20, 0x40, 0x41, 0x3f, 0x01}, {0x7f, 0x08, 0x14, 0x22, 0x41}, {0x7f, 0x40, 0x40, 0x40, 0x40},
      {0x7f, 0x02, 0x0c, 0x02, 0x7f}, {0x7f, 0x04, 0x08, 0x10, 0x7f}, {0x3e, 0x41, 0x41, 0x41, 0x3e},
      {0x7f, 0x09, 0x09, 0x09, 0x06}, {0x3e, 0x41, 0x51, 0x21, 0x5e}, {0x7f, 0x09, 0x19, 0x29, 0x46},
      {0x46, 0x49, 0x49, 0x49, 0x31}, {0x01, 0x01, 0x7f, 0x01, 0x01}, {0x3f, 0x40, 0x40, 0x40, 0x3f},
      {0x1f, 0x20, 0x40, 0x20, 0x1f}, {0x3f, 0x40, 0x38, 0x40, 0x3f}, {0x63, 0x14, 0x08, 0x14, 0x63},
      {0x07, 0x08, 0x70, 0x08, 0x07}, {0x61, 0x51, 0x49, 0x45, 0x43},
  };
  for (int x = 1; *text && x + 5 < TextWidth; ++text, x += 6) {
    const int c = toupper((unsigned char)*text);
    for (int i = 0; c >= ' ' && c <= 'Z' && i < 5; ++i)
      for (int y = 0; y < 7; ++y)
        if (font[c - ' '][i] >> y & 1)
          pixels[(row + y) * TextWidth + x + i] = 255;
  }
}

static const char *const fates[] = {"bloom", "storm", "collapse", "calm"};

static void write_caption(void) {
  static uint8_t pixels[TextWidth * TextHeight];
  char line[200];
  memset(pixels, 0, sizeof(pixels));
  if (caption) {
    write_line(pixels, 1, "ONE SEED, THREE FATES");
    snprintf(line, sizeof(line), "FATE: %s   FRAME %06llu", fate == Fates ? "undecided" : fates[fate],
             (unsigned long long)steps);
    write_line(pixels, 12, line);
    snprintf(line, sizeof(line), "%s", (const char *)glGetString(GL_RENDERER));
    write_line(pixels, 23, line);
  }
  use(CaptionUnit, gl.caption);
  glTexSubImage2D(GL_TEXTURE_2D, 0, 0, 0, TextWidth, TextHeight, GL_RED, GL_UNSIGNED_BYTE, pixels);
}

static void blur(const Layer *from, const Layer *to, float gain) {
  full(gl.blur, to);
  use(DrawnUnit, from->texture);
  glUniform4f(uniform(gl.blur, "reach"), 1.0f / (float)from->width, 1.0f / (float)from->height,
              1.0f / (float)to->width, 1.0f / (float)to->height);
  glUniform1f(uniform(gl.blur, "gain"), gain);
  triangle();
}

static void render(void) {
  const int now = (int)(steps & 1);
  glClearColor(0, 0, 0, 1);
  glBindFramebuffer(GL_FRAMEBUFFER, gl.reflection.target);
  glViewport(0, 0, gl.reflection.width, gl.reflection.height);
  scenery(-1, gl.reflection.height);
  glBindFramebuffer(GL_FRAMEBUFFER, gl.multisampled);
  glViewport(0, 0, Width, Height);
  use(ReflectionUnit, gl.reflection.texture);
  scenery(1, Height);

  // The driver's half-float multisample blit can round differently on GB10.
  // Resolve in a fixed order before feeding the result back into the trails.
  if (gl.samples) {
    full(gl.resolve, &gl.resolved);
    glActiveTexture(GL_TEXTURE0 + DrawnUnit);
    glBindTexture(GL_TEXTURE_2D_MULTISAMPLE, gl.samplesTexture);
    triangle();
  } else {
    glBindFramebuffer(GL_READ_FRAMEBUFFER, gl.multisampled);
    glBindFramebuffer(GL_DRAW_FRAMEBUFFER, gl.resolved.target);
    glBlitFramebuffer(0, 0, Width, Height, 0, 0, Width, Height, GL_COLOR_BUFFER_BIT, GL_NEAREST);
  }

  use(DrawnUnit, gl.resolved.texture);
  use(LastUnit, gl.trails[!now].texture);
  full(gl.trail, &gl.trails[now]);
  triangle();
  blur(&gl.trails[now], &gl.glow[0], 1);
  for (int i = 1; i < Levels; ++i)
    blur(&gl.glow[i - 1], &gl.glow[i], 1);
  glEnable(GL_BLEND);
  for (int i = Levels - 1; i > 0; --i)
    blur(&gl.glow[i], &gl.glow[i - 1], 0.85f);
  glDisable(GL_BLEND);

  write_caption();
  use(DrawnUnit, gl.resolved.texture);
  use(LastUnit, gl.trails[now].texture);
  use(GlowUnit, gl.glow[0].texture);
  full(gl.finish, &gl.picture);
  triangle();
  clean("a frame");
}

// The monitor. Legacy KMS calls, which every version of virtio_gpu has.

static int control(int fd, unsigned long request, void *argument) {
  int result;
  do
    result = ioctl(fd, request, argument);
  while (result < 0 && (errno == EINTR || errno == EAGAIN));
  return result;
}

static bool is_virtio(int fd, char *name, size_t size) {
  struct drm_version version = {.name = name, .name_len = size - 1};
  memset(name, 0, size);
  return !control(fd, DRM_IOCTL_VERSION, &version) && !strcmp(name, "virtio_gpu");
}

static bool find_mode(const struct drm_mode_card_res *all, const uint32_t *connectors, const uint32_t *crtcs,
                      char *seen, size_t size) {
  size_t used = 0;
  seen[0] = 0;
  for (uint32_t i = 0; i < all->count_connectors; ++i) {
    struct drm_mode_modeinfo modes[128];
    uint32_t encoders[16];
    // Asking for no modes makes the kernel probe the connector.
    struct drm_mode_get_connector probe = {.connector_id = connectors[i]}, found = probe;
    if (control(monitor.fd, DRM_IOCTL_MODE_GETCONNECTOR, &probe) || probe.connection != 1)
      continue;
    found.modes_ptr = (uintptr_t)modes;
    found.count_modes = probe.count_modes < 128 ? probe.count_modes : 128;
    found.encoders_ptr = (uintptr_t)encoders;
    found.count_encoders = probe.count_encoders < 16 ? probe.count_encoders : 16;
    const uint32_t room = found.count_modes, most = found.count_encoders;
    if (!room || !most || control(monitor.fd, DRM_IOCTL_MODE_GETCONNECTOR, &found))
      continue;
    const struct drm_mode_modeinfo *best = NULL;
    for (uint32_t k = 0; k < found.count_modes && k < room; ++k) {
      if (used < size)
        used += (size_t)snprintf(seen + used, size - used, " %dx%d", modes[k].hdisplay, modes[k].vdisplay);
      if (modes[k].hdisplay == Width && modes[k].vdisplay == Height &&
          (!best || (modes[k].type & DRM_MODE_TYPE_PREFERRED)))
        best = &modes[k];
    }
    for (uint32_t k = 0; best && k < found.count_encoders && k < most; ++k) {
      struct drm_mode_get_encoder encoder = {.encoder_id = encoders[k]};
      if (control(monitor.fd, DRM_IOCTL_MODE_GETENCODER, &encoder))
        continue;
      for (uint32_t c = 0; c < all->count_crtcs; ++c)
        if (encoder.possible_crtcs & 1u << c) {
          monitor.connector = connectors[i];
          monitor.crtc = crtcs[c];
          monitor.mode = *best;
          return true;
        }
    }
  }
  return false;
}

static void open_monitor(void) {
  static char found[80];
  const char *node = strrchr(egl.path, '/');
  // Both nodes of one device are listed below it. No other card is ever opened.
  for (int i = 0; !card && node && i < 64; ++i) {
    char path[160];
    snprintf(path, sizeof(path), "/sys/class/drm%s/device/drm/card%d", node, i);
    if (!access(path, F_OK)) {
      snprintf(found, sizeof(found), "/dev/dri/card%d", i);
      card = found;
    }
  }
  if (!card)
    die("no card node belongs to %s, use --card PATH or --offscreen", *egl.path ? egl.path : "--software");
  char driver[32];
  monitor.fd = open(card, O_RDWR | O_CLOEXEC);
  if (monitor.fd < 0)
    die("cannot open %s (%s)", card, strerror(errno));
  if (!is_virtio(monitor.fd, driver, sizeof(driver)))
    die("%s belongs to '%s', not virtio_gpu", card, driver);

  uint32_t connectors[32], crtcs[32];
  char seen[600] = "";
  for (int tries = 0;; ++tries) { // the monitor may still be on its way
    struct drm_mode_card_res all = {.connector_id_ptr = (uintptr_t)connectors, .count_connectors = 32,
                                    .crtc_id_ptr = (uintptr_t)crtcs, .count_crtcs = 32};
    if (control(monitor.fd, DRM_IOCTL_MODE_GETRESOURCES, &all))
      die("%s has no KMS (%s). The device was probably created without a monitor", card, strerror(errno));
    if (all.count_connectors > 32 || all.count_crtcs > 32)
      die("%s has too many connectors", card);
    if (find_mode(&all, connectors, crtcs, seen, sizeof(seen)))
      break;
    if (tries == 50 || stopping)
      die("%s has no connected monitor with a mode of %dx%d (modes:%s)", card, Width, Height, *seen ? seen : " none");
    usleep(100000);
  }

  for (int i = 0; i < 2; ++i) {
    struct drm_mode_create_dumb make = {.width = Width, .height = Height, .bpp = 32};
    if (control(monitor.fd, DRM_IOCTL_MODE_CREATE_DUMB, &make))
      die("cannot create a dumb buffer (%s)", strerror(errno));
    struct drm_mode_fb_cmd2 add = {.width = Width, .height = Height, .pixel_format = DRM_FORMAT_XRGB8888,
                                   .handles = {make.handle}, .pitches = {make.pitch}};
    struct drm_mode_map_dumb map = {.handle = make.handle};
    if (make.pitch % 4 || control(monitor.fd, DRM_IOCTL_MODE_ADDFB2, &add) ||
        control(monitor.fd, DRM_IOCTL_MODE_MAP_DUMB, &map))
      die("cannot use a dumb buffer for scanout (%s)", strerror(errno));
    void *pixels = mmap(NULL, make.size, PROT_READ | PROT_WRITE, MAP_SHARED, monitor.fd, (off_t)map.offset);
    if (pixels == MAP_FAILED)
      die("cannot map a dumb buffer (%s)", strerror(errno));
    memset(pixels, 0, make.size);
    monitor.buffers[i].handle = make.handle;
    monitor.buffers[i].id = add.fb_id;
    monitor.buffers[i].pitch = make.pitch;
    monitor.buffers[i].size = make.size;
    monitor.buffers[i].pixels = pixels;
  }
  struct drm_mode_crtc set = {.crtc_id = monitor.crtc, .fb_id = monitor.buffers[0].id, .mode_valid = 1,
                              .set_connectors_ptr = (uintptr_t)&monitor.connector, .count_connectors = 1,
                              .mode = monitor.mode};
  if (control(monitor.fd, DRM_IOCTL_MODE_SETCRTC, &set))
    die("cannot set the mode on %s (%s)%s", card, strerror(errno),
        errno == EACCES || errno == EPERM ? ". Another program controls the monitor" : "");
}

static void finish_flip(void) {
  // Count waits instead of reading the clock, which may jump when a VM is restored.
  for (int waits = 0; monitor.pending;) {
    struct pollfd ready = {.fd = monitor.fd, .events = POLLIN};
    const int count = poll(&ready, 1, 100);
    if (count < 0 && errno != EINTR)
      die("cannot wait for the monitor (%s)", strerror(errno));
    if (++waits > 100)
      die("the monitor did not finish a page flip in 10 seconds");
    if (count <= 0)
      continue;
    _Alignas(struct drm_event) char events[1024];
    const ssize_t size = read(monitor.fd, events, sizeof(events));
    if (size < 0 && errno != EINTR && errno != EAGAIN)
      die("cannot read events of the monitor (%s)", strerror(errno));
    for (ssize_t at = 0; at + (ssize_t)sizeof(struct drm_event) <= size;) {
      const struct drm_event *event = (const void *)(events + at);
      if (event->length < sizeof(*event))
        break;
      if (event->type == DRM_EVENT_FLIP_COMPLETE)
        monitor.pending = false;
      at += event->length;
    }
  }
}

static void flip(int buffer) {
  struct drm_mode_crtc_page_flip next = {.crtc_id = monitor.crtc, .fb_id = monitor.buffers[buffer].id,
                                         .flags = DRM_MODE_PAGE_FLIP_EVENT};
  if (control(monitor.fd, DRM_IOCTL_MODE_PAGE_FLIP, &next))
    die("page flip failed (%s)", strerror(errno));
  monitor.pending = true;
  monitor.front = buffer;
  monitor.flipped = milliseconds();
  ++monitor.flips;
}

static void read_picture(uint8_t *pixels, uint32_t pitch) {
  glBindFramebuffer(GL_READ_FRAMEBUFFER, gl.picture.target);
  glPixelStorei(GL_PACK_ALIGNMENT, 4);
  glPixelStorei(GL_PACK_ROW_LENGTH, (GLint)(pitch / 4));
  glReadPixels(0, 0, Width, Height, GL_RGBA, GL_UNSIGNED_BYTE, pixels);
  glPixelStorei(GL_PACK_ROW_LENGTH, 0);
}

static void present(void) {
  if (offscreen) {
    glFlush();
    return;
  }
  finish_flip(); // Until then the other buffer may still be on the monitor.
  const int back = !monitor.front;
  read_picture(monitor.buffers[back].pixels, monitor.buffers[back].pitch);
  clean("reading the picture");
  flip(back);
}

static void step(void) {
  simulate();
  render();
  present();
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

static void check(char *out, size_t size) {
  static float water[Cells * Cells][2], sparks[Sparks][8];
  static uint16_t trails[Width / 2 * (Height / 2)][4];
  static uint8_t pixels[Width * Height * 4];
  const char head[] = "P6\n1280 720\n255\n";
  static uint8_t picture[sizeof(head) - 1 + Width * Height * 3];
  const int now = (int)(steps & 1);

  glBindFramebuffer(GL_READ_FRAMEBUFFER, gl.water[now].target);
  glReadPixels(0, 0, Cells, Cells, GL_RG, GL_FLOAT, water);
  glBindFramebuffer(GL_READ_FRAMEBUFFER, gl.trails[now].target);
  glReadPixels(0, 0, Width / 2, Height / 2, GL_RGBA, GL_HALF_FLOAT, trails);
  glBindBuffer(GL_ARRAY_BUFFER, gl.sparks[now]);
  glGetBufferSubData(GL_ARRAY_BUFFER, 0, sizeof(sparks), sparks);
  read_picture(pixels, Width * 4);
  clean("check");

  int broken = 0; // A single NaN would spread through the water and the trails.
  for (int i = 0; i < Cells * Cells; ++i)
    broken += !isfinite(water[i][0]) || !isfinite(water[i][1]);
  for (int i = 0; i < Sparks; ++i)
    for (int k = 0; k < 8; ++k)
      broken += !isfinite(sparks[i][k]);
  for (int i = 0; i < Width / 2 * (Height / 2); ++i)
    for (int k = 0; k < 3; ++k)
      broken += (trails[i][k] & 0x7c00) == 0x7c00;

  int wrong = 0;
  if (monitor.flips) {
    finish_flip();
    const uint8_t *shown = monitor.buffers[monitor.front].pixels;
    const uint32_t pitch = monitor.buffers[monitor.front].pitch;
    for (int y = 0; y < Height; ++y)
      for (int x = 0; x < Width; ++x)
        wrong += memcmp(shown + (size_t)y * pitch + x * 4, pixels + ((size_t)y * Width + x) * 4, 3) != 0;
  }
  memcpy(picture, head, sizeof(head) - 1);
  uint8_t *rgb = picture + sizeof(head) - 1;
  for (int i = 0; i < Width * Height; ++i) {
    rgb[i * 3 + 0] = pixels[i * 4 + 2];
    rgb[i * 3 + 1] = pixels[i * 4 + 1];
    rgb[i * 3 + 2] = pixels[i * 4 + 0];
  }
  publish("picture.ppm", picture, sizeof(picture));
  snprintf(out, size,
           ",\"wrong_pixels\":%d,\"broken\":%d,\"water\":\"%016llx\",\"sparks\":\"%016llx\","
           "\"trails\":\"%016llx\",\"picture\":\"%016llx\"",
           wrong, broken, (unsigned long long)hash(water, sizeof(water)),
           (unsigned long long)hash(sparks, sizeof(sparks)), (unsigned long long)hash(trails, sizeof(trails)),
           (unsigned long long)hash(picture, sizeof(picture)));
}

static bool running = true;
static double pace; // average milliseconds between frames while running

static bool obey(long long sequence, const char *text) {
  char verb[16] = "", word[16] = "", more[400] = "", reply[900], extra;
  const double start = milliseconds();
  const int count = sscanf(text, "%15s %15s %c", verb, word, &extra);
  char *end = word;
  const long number = strtol(word, &end, 10);
  const bool counted = count == 2 && !*end && number >= 0 && number <= MostSteps;
  const char *error = "";
  if (count == 1 && (!strcmp(verb, "pause") || !strcmp(verb, "run"))) {
    running = verb[0] == 'r';
    pace = 0;
  } else if ((!strcmp(verb, "step") || !strcmp(verb, "warp")) && counted) {
    for (long i = 0; i < number && !stopping; ++i)
      verb[0] == 's' ? step() : simulate();
  } else if (count == 2 && !strcmp(verb, "fate")) {
    int next = 0;
    while (next <= Fates && strcmp(word, fates[next]))
      ++next;
    if (next <= Fates)
      fate = next;
    else
      error = "unknown fate";
  } else if (count == 1 && !strcmp(verb, "pulse"))
    shock = true;
  else if (count == 1 && !strcmp(verb, "check"))
    check(more, sizeof(more));
  else
    error = "unknown command";
  glFinish();
  int size = snprintf(reply, sizeof(reply),
                      "{\"seq\":%lld,\"ok\":%s,\"error\":\"%s\",\"pid\":%d,\"nonce\":\"%016llx\","
                      "\"steps\":%llu,\"rng\":%u,\"fate\":\"%s\",\"running\":%s,\"flips\":%llu,\"fps\":%.1f,"
                      "\"ms\":%.3f%s}\n",
                      sequence, *error ? "false" : "true", error, getpid(), (unsigned long long)nonce,
                      (unsigned long long)steps, rng, fates[fate], running ? "true" : "false",
                      (unsigned long long)monitor.flips, pace > 0 ? 1000 / pace : 0.0, milliseconds() - start, more);
  publish("reply", reply, (size_t)size);
  return !*error;
}

// EGL.

static void open_node(void) {
  for (int i = 128; i < 192; ++i) {
    snprintf(egl.path, sizeof(egl.path), "/dev/dri/renderD%d", i);
    egl.node = open(egl.path, O_RDWR | O_CLOEXEC);
    if (egl.node < 0)
      continue;
    if (is_virtio(egl.node, egl.driver, sizeof(egl.driver)))
      return;
    close(egl.node);
  }
  die("no render node of the virtio_gpu driver in /dev/dri");
}

static void open_display(void) {
  if (software)
    egl.display = eglGetPlatformDisplay(EGL_PLATFORM_SURFACELESS_MESA, EGL_DEFAULT_DISPLAY, NULL);
  else {
    open_node();
    struct gbm_device *gbm = gbm_create_device(egl.node);
    if (!gbm)
      die("GBM does not support %s", egl.path);
    egl.display = eglGetPlatformDisplay(EGL_PLATFORM_GBM_KHR, gbm, NULL);
  }
  if (!egl.display || !eglInitialize(egl.display, NULL, NULL) || !eglBindAPI(EGL_OPENGL_API))
    die("EGL initialization failed with 0x%x", eglGetError());
  const EGLint want[] = {EGL_SURFACE_TYPE, software ? EGL_PBUFFER_BIT : EGL_WINDOW_BIT,
                         EGL_RENDERABLE_TYPE, EGL_OPENGL_BIT, EGL_NONE};
  const EGLint version[] = {EGL_CONTEXT_MAJOR_VERSION, 3, EGL_CONTEXT_MINOR_VERSION, 3,
                            EGL_CONTEXT_OPENGL_PROFILE_MASK, EGL_CONTEXT_OPENGL_CORE_PROFILE_BIT, EGL_NONE};
  EGLConfig config;
  EGLint count = 0;
  if (!eglChooseConfig(egl.display, want, &config, 1, &count) || !count)
    die("EGL has no suitable configuration");
  egl.context = eglCreateContext(egl.display, config, EGL_NO_CONTEXT, version);
  // All drawing goes to framebuffer objects, so the context needs no surface.
  if (!egl.context || !eglMakeCurrent(egl.display, EGL_NO_SURFACE, EGL_NO_SURFACE, egl.context))
    die("cannot create an OpenGL 3.3 core context, EGL error 0x%x", eglGetError());
}

static void identify(void) {
  const char *renderer = (const char *)glGetString(GL_RENDERER);
  char text[2000], mode[32] = "";
  if (!offscreen)
    snprintf(mode, sizeof(mode), "%dx%d@%u", monitor.mode.hdisplay, monitor.mode.vdisplay, monitor.mode.vrefresh);
  int size = snprintf(text, sizeof(text),
                      "{\"pid\":%d,\"platform\":\"%s\",\"node\":\"%s\",\"kernel_driver\":\"%s\",\"card\":\"%s\","
                      "\"mode\":\"%s\",\"scanout\":\"%s\",\"samples\":%d,\"egl_vendor\":\"%s\","
                      "\"egl_version\":\"%s\",\"vendor\":\"%s\",\"renderer\":\"%s\",\"version\":\"%s\"}\n",
                      getpid(), software ? "surfaceless" : "gbm", egl.path, egl.driver, offscreen ? "" : card, mode,
                      offscreen ? "none" : "dumb", gl.samples, eglQueryString(egl.display, EGL_VENDOR),
                      eglQueryString(egl.display, EGL_VERSION), (const char *)glGetString(GL_VENDOR), renderer,
                      (const char *)glGetString(GL_VERSION));
  fputs(text, stderr);
  publish("identity.json", text, (size_t)size);
}

static void stop(int number) {
  (void)number;
  stopping = 1;
}

static void serve(void) {
  const double period = 1000.0 / 60;
  char path[600], line[300];
  long long done = 0;
  snprintf(path, sizeof(path), "%s/command", directory);
  unlink(path); // left by an earlier process
  step();       // so that a paused start shows something
  double next = milliseconds(), last = next;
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
        last = milliseconds();
      }
      fclose(file);
    }
    double now = milliseconds();
    // The clock of a clone may have jumped either way. Never catch up on lost time.
    if (next < now - period || next > now + period)
      next = now;
    if (running && now >= next) {
      step();
      next += period;
      now = milliseconds();
      pace = pace > 0 ? pace * 0.95 + (now - last) * 0.05 : now - last;
      last = now;
    } else {
      // Show a still picture again now and then. A restored monitor may have lost it.
      if (!running && !offscreen && fabs(now - monitor.flipped) > 500) {
        finish_flip();
        flip(monitor.front);
      }
      const double wait = running ? next - now : 4;
      usleep((useconds_t)(1000 * (wait < 0.1 ? 0.1 : wait > 4 ? 4 : wait)));
    }
  }
}

static bool answered(long long *sequence, char *line, int size) {
  char path[600];
  snprintf(path, sizeof(path), "%s/reply", directory);
  FILE *file = fopen(path, "r");
  if (!file)
    return false;
  const bool ok = fgets(line, size, file) && sscanf(line, "{\"seq\":%lld", sequence) == 1;
  fclose(file);
  return ok;
}

static int tell(int count, char **commands) {
  char line[1000], text[300];
  long long before, now;
  for (int i = 0; i < count; ++i) {
    if (!answered(&before, line, sizeof(line)))
      die("nothing serves %s", directory);
    const int size = snprintf(text, sizeof(text), "%lld %s\n", before + 1, commands[i]);
    if (size >= (int)sizeof(text) || strchr(commands[i], '\n'))
      die("bad command");
    publish("command", text, (size_t)size);
    for (int tries = 0; !answered(&now, line, sizeof(line)) || now <= before; ++tries) {
      if (tries == 12000)
        die("no reply to '%s' in two minutes", commands[i]);
      usleep(10000);
    }
    fputs(line, stdout);
    if (!strstr(line, "\"ok\":true"))
      return 1;
  }
  return 0;
}

int main(int argc, char **argv) {
  char mode = 0;
  int at = 1;
  for (; at < argc && !strncmp(argv[at], "--", 2); ++at) {
    const char *option = argv[at];
    if ((!strcmp(option, "--serve") || !strcmp(option, "--replay") || !strcmp(option, "--tell")) && at + 1 < argc) {
      mode = option[2];
      directory = argv[++at];
    } else if (!strcmp(option, "--card") && at + 1 < argc)
      card = argv[++at];
    else if (!strcmp(option, "--paused"))
      running = false;
    else if (!strcmp(option, "--offscreen"))
      offscreen = true;
    else if (!strcmp(option, "--software"))
      software = true;
    else if (!strcmp(option, "--no-caption"))
      caption = false;
    else
      die("unknown option %s", option);
  }
  if (!mode || (mode == 's') != (at == argc))
    die("usage: display [--offscreen] [--card PATH] [--no-caption]\n"
        "         --serve DIR [--paused] | --replay DIR COMMAND... | --tell DIR COMMAND...");
  if (mode == 't')
    return tell(argc - at, argv + at);
  if (getrandom(&nonce, sizeof(nonce), 0) != sizeof(nonce))
    die("no random numbers");
  signal(SIGTERM, stop);
  signal(SIGINT, stop);
  open_display();
  const char *renderer = (const char *)glGetString(GL_RENDERER);
  if (!software && strncmp(renderer, "virgl", 5))
    die("the renderer is %s, not virgl", renderer);
  setup();
  if (!offscreen)
    open_monitor();
  identify();
  bool ok = true;
  if (mode == 'r') {
    for (int i = at; ok && i < argc && !stopping; ++i)
      ok = obey(i - at + 1, argv[i]);
    if (ok)
      ok = obey(argc - at + 1, "check");
    if (!ok)
      fputs("display: a command failed, see DIR/reply\n", stderr);
  } else
    serve();
  if (monitor.pending)
    finish_flip();
  return ok ? 0 : 1; // Closing the card hands the monitor back to the kernel.
}
