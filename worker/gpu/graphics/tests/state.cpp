// Stock GLES2 code. Run the identical binary with either set of shared libraries.
// Print the color images (including untouched row padding) for exact comparison.
#include "../examples/pbuffer.hpp"
#include <algorithm>
#include <array>
#include <vector>

namespace {
constexpr int W = 65, H = 49, stride = (W * 4 + 7) & ~7;
using Image = std::array<GLubyte, stride * H>;

Image capture() {
  Image image;
  image.fill(0x67);
  glReadPixels(0, 0, W, H, GL_RGBA, GL_UNSIGNED_BYTE, image.data());
  require(glGetError() == GL_NO_ERROR, "read framebuffer");
  for (int y = 0; y < H; ++y)
    for (int x = W * 4; x < stride; ++x)
      require(image[y * stride + x] == 0x67, "pack padding changed");
  require(std::fwrite(image.data(), 1, image.size(), stdout) == image.size(), "emit image");
  return image;
}
GLint integer(GLenum key) {
  GLint value = -1;
  glGetIntegerv(key, &value);
  return value;
}
void nearest() {
  GLint filter = GL_NEAREST;
  glTexParameteriv(GL_TEXTURE_2D, GL_TEXTURE_MIN_FILTER, &filter);
  glTexParameterf(GL_TEXTURE_2D, GL_TEXTURE_MAG_FILTER, GL_NEAREST);
  glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_WRAP_S, GL_CLAMP_TO_EDGE);
  glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_WRAP_T, GL_CLAMP_TO_EDGE);
}
void introspect(GLuint p) {
  require(glIsProgram(p) && glGetAttribLocation(p, "position") == 0 &&
              glGetAttribLocation(p, "normal") == 1 && glGetUniformLocation(p, "missing") == -1,
          "locations");
  GLuint attached[4]{};
  GLsizei n;
  glGetAttachedShaders(p, 4, &n, attached);
  require(n == 2 && glIsShader(attached[0]) && glIsShader(attached[1]), "attached shader names");
  for (int i = 0; i < 2; ++i) {
    GLint flag;
    glGetShaderiv(attached[i], GL_DELETE_STATUS, &flag);
    require(flag, "deferred shader deletion");
    char source[16]{};
    glGetShaderSource(attached[i], 16, &n, source);
    require(n == 15 && !source[15], "shader source truncation");
  }
  GLint count;
  glGetProgramiv(p, GL_ACTIVE_UNIFORMS, &count);
  require(count == 4, "active uniform count");
  for (int i = 0; i < count; ++i) {
    char name[64]{};
    GLint size;
    GLenum type;
    glGetActiveUniform(p, i, sizeof(name), &n, &size, &type, name);
    require(n > 0 && size > 0 && type && glGetUniformLocation(p, name) >= 0, "uniform reflection");
  }
  require(glGetError() == GL_NO_ERROR, "introspection");
}
} // namespace

int main() {
  Pbuffer target(W, H);
  const char *vs = R"(
    attribute vec3 position;
    attribute vec2 normal;
    uniform vec4 delta[2];
    uniform mat4 matrix;
    varying vec2 uv;
    void main() { uv=normal; gl_Position=matrix*vec4(position,1.)+delta[0]+delta[1]; })";
  const char *fs = R"(
    precision mediump float;
    varying vec2 uv;
    uniform sampler2D atlas;
    uniform vec4 tint;
    void main() { gl_FragColor=texture2D(atlas,uv)*tint; })";
  auto p = program(vs, fs);
  introspect(p);
  GLint matrix = glGetUniformLocation(p, "matrix"), delta = glGetUniformLocation(p, "delta");
  GLint tint = glGetUniformLocation(p, "tint"), atlas = glGetUniformLocation(p, "atlas");
  GLfloat m[] = {1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1};
  GLfloat shifts[] = {.125f, 0, 0, 0, -.125f, 0, 0, 0};
  glUniformMatrix4fv(matrix, 1, GL_FALSE, m);
  glUniform4fv(delta, 2, shifts);
  glUniform4f(tint, 1, .75f, .5f, 1);
  glUniform1i(atlas, 1);

  glPixelStorei(GL_PACK_ALIGNMENT, 8);
  glPixelStorei(GL_UNPACK_ALIGNMENT, 8);
  GLuint textures[2], depth, fbo;
  glGenTextures(2, textures);
  glBindTexture(GL_TEXTURE_2D, textures[0]);
  glTexImage2D(GL_TEXTURE_2D, 0, GL_RGBA, W, H, 0, GL_RGBA, GL_UNSIGNED_BYTE, nullptr);
  nearest();
  glGenRenderbuffers(1, &depth);
  glBindRenderbuffer(GL_RENDERBUFFER, depth);
  glRenderbufferStorage(GL_RENDERBUFFER, GL_DEPTH_COMPONENT16, W, H);
  glGenFramebuffers(1, &fbo);
  glBindFramebuffer(GL_FRAMEBUFFER, fbo);
  glFramebufferTexture2D(GL_FRAMEBUFFER, GL_COLOR_ATTACHMENT0, GL_TEXTURE_2D, textures[0], 0);
  glFramebufferRenderbuffer(GL_FRAMEBUFFER, GL_DEPTH_ATTACHMENT, GL_RENDERBUFFER, depth);
  require(glCheckFramebufferStatus(GL_FRAMEBUFFER) == GL_FRAMEBUFFER_COMPLETE,
          "complete framebuffer");
  glActiveTexture(GL_TEXTURE1);
  glBindTexture(GL_TEXTURE_2D, textures[1]);
  GLubyte pixels[41] = {255, 0, 0,   0,   255, 0,  0,   0,   255, 0,   0,   0,   0,  0,
                        0,   0, 255, 255, 0,   0,  255, 255, 255, 0,   255, 0,   0,  0,
                        0,   0, 0,   0,   180, 20, 90,  30,  40,  250, 100, 150, 210};
  glTexImage2D(GL_TEXTURE_2D, 0, GL_RGB, 3, 3, 0, GL_RGB, GL_UNSIGNED_BYTE, pixels);
  GLubyte center[] = {255, 255, 255};
  glTexSubImage2D(GL_TEXTURE_2D, 0, 1, 1, 1, 1, GL_RGB, GL_UNSIGNED_BYTE, center);
  nearest();

  // Mixed client attributes and buffer-backed indices, including a nonzero
  // offset and a post-upload edit. The sentinel index must never be fetched.
  GLfloat positions[] = {-.75f, -.75f, 0, .75f, -.75f, 0, .75f, .75f, 0, -.75f, .75f, 0};
  GLfloat uv[] = {0, 0, 9, 1, 0, 9, 1, 1, 9, 0, 1, 9};
  GLushort indices[] = {65535, 0, 1, 2, 0, 2, 3};
  GLuint buffers[2];
  glGenBuffers(2, buffers);
  glBindBuffer(GL_ARRAY_BUFFER, buffers[0]);
  glBufferData(GL_ARRAY_BUFFER, sizeof(positions), nullptr, GL_DYNAMIC_DRAW);
  glBufferSubData(GL_ARRAY_BUFFER, 0, sizeof(positions), positions);
  glVertexAttribPointer(0, 3, GL_FLOAT, GL_FALSE, 0, nullptr);
  glEnableVertexAttribArray(0);
  glBindBuffer(GL_ARRAY_BUFFER, 0);
  glVertexAttribPointer(1, 2, GL_FLOAT, GL_FALSE, 3 * sizeof(GLfloat), uv);
  glEnableVertexAttribArray(1);
  glBindBuffer(GL_ARRAY_BUFFER, buffers[0]);
  glBindBuffer(GL_ELEMENT_ARRAY_BUFFER, buffers[1]);
  glBufferData(GL_ELEMENT_ARRAY_BUFFER, sizeof(indices), indices, GL_STATIC_DRAW);
  glEnable(GL_DEPTH_TEST);
  glDepthFunc(GL_LESS);
  glClearColor(.0625f, .125f, .25f, 1);
  glClear(GL_COLOR_BUFFER_BIT | GL_DEPTH_BUFFER_BIT);
  auto draw = [] {
    glDrawElements(GL_TRIANGLES, 6, GL_UNSIGNED_SHORT, reinterpret_cast<void *>(2));
  };
  draw();
  auto first = capture();
  auto offset = stride * (H / 2) + W / 2 * 4;
  require(first[offset] == 255 && first[offset + 1] >= 190 && first[offset + 2] >= 127,
          "white texel");
  glEnable(0xffffffff); // Pending driver error at a checkpoint with a user FBO bound.
  target.present();
  require(glGetError() == GL_INVALID_ENUM && glGetError() == GL_NO_ERROR, "pending GL error");
  require(integer(GL_CURRENT_PROGRAM) == GLint(p) &&
              integer(GL_FRAMEBUFFER_BINDING) == GLint(fbo) &&
              integer(GL_RENDERBUFFER_BINDING) == GLint(depth) &&
              integer(GL_ARRAY_BUFFER_BINDING) == GLint(buffers[0]) &&
              integer(GL_ELEMENT_ARRAY_BUFFER_BINDING) == GLint(buffers[1]) &&
              integer(GL_TEXTURE_BINDING_2D) == GLint(textures[1]) &&
              integer(GL_PACK_ALIGNMENT) == 8 && glIsEnabled(GL_DEPTH_TEST),
          "restored bindings");
  GLint value;
  glGetFramebufferAttachmentParameteriv(GL_FRAMEBUFFER, GL_COLOR_ATTACHMENT0,
                                        GL_FRAMEBUFFER_ATTACHMENT_OBJECT_NAME, &value);
  require(value == GLint(textures[0]), "color attachment name");
  glGetFramebufferAttachmentParameteriv(GL_FRAMEBUFFER, GL_DEPTH_ATTACHMENT,
                                        GL_FRAMEBUFFER_ATTACHMENT_OBJECT_NAME, &value);
  require(value == GLint(depth), "depth attachment name");
  glGetVertexAttribiv(0, GL_VERTEX_ATTRIB_ARRAY_BUFFER_BINDING, &value);
  require(value == GLint(buffers[0]), "attribute name");
  void *ptr = nullptr;
  glGetVertexAttribPointerv(1, GL_VERTEX_ATTRIB_ARRAY_POINTER, &ptr);
  require(ptr == uv, "client pointer");
  GLfloat restored[16]{};
  glGetUniformfv(p, matrix, restored);
  require(!std::memcmp(m, restored, sizeof(m)), "matrix value");
  glGetUniformfv(p, glGetUniformLocation(p, "delta[1]"), restored);
  require(!std::memcmp(shifts + 4, restored, 4 * sizeof(GLfloat)), "uniform array element");
  GLint sampler[2] = {-1, 0x1234};
  glGetUniformiv(p, atlas, sampler);
  require(sampler[0] == 1 && sampler[1] == 0x1234, "scalar uniform width");
  require(capture() == first, "restored color");
  // Same depth must be rejected by LESS. Clearing depth permits the new tint.
  glUniform4f(tint, .25f, 1, 1, 1);
  draw();
  require(capture() == first, "restored depth");
  glClear(GL_DEPTH_BUFFER_BIT);
  uv[0] = 1;
  draw();
  auto changed = capture();
  require(changed != first, "new client data and tint");
  target.present();

  // Use the rendered texture in the pbuffer. Exercise client index bytes,
  // stencil, indexed and non-indexed client vertices, and a scissored clear.
  glBindFramebuffer(GL_FRAMEBUFFER, 0);
  glBindBuffer(GL_ELEMENT_ARRAY_BUFFER, 0);
  glBindBuffer(GL_ARRAY_BUFFER, 0);
  glVertexAttribPointer(0, 3, GL_FLOAT, GL_FALSE, 0, positions);
  glUniform1i(atlas, 0);
  glUniform4f(tint, 1, 1, 1, 1);
  glDisable(GL_DEPTH_TEST);
  glEnable(GL_STENCIL_TEST);
  glClearStencil(0);
  glClear(GL_COLOR_BUFFER_BIT | GL_STENCIL_BUFFER_BIT);
  glEnable(GL_SCISSOR_TEST);
  glScissor(0, 0, W / 2, H);
  glClearStencil(5);
  glClear(GL_STENCIL_BUFFER_BIT);
  glDisable(GL_SCISSOR_TEST);
  glStencilFunc(GL_EQUAL, 5, 0xff);
  glDrawElements(GL_TRIANGLES, 6, GL_UNSIGNED_SHORT, indices + 1);
  auto left = capture();
  target.present();
  require(capture() == left, "restored pbuffer");
  glStencilFunc(GL_NOTEQUAL, 5, 0xff);
  glDrawArrays(GL_TRIANGLE_FAN, 0, 4);
  require(capture() != left, "restored stencil");
  introspect(p);
  glDeleteProgram(p);
  require(glIsProgram(p), "current program retained");
  glUseProgram(0);
  require(!glIsProgram(p), "unused deleted program released");
  // Deleting an object attached to an *unbound* FBO releases the public
  // name. The attachment survives, even if NVIDIA reuses the native name.
  glDeleteTextures(2, textures);
  glDeleteRenderbuffers(1, &depth);
  GLuint replacement, color;
  glGenTextures(1, &replacement);
  glBindTexture(GL_TEXTURE_2D, replacement);
  glGenRenderbuffers(1, &color);
  glBindRenderbuffer(GL_RENDERBUFFER, color);
  glBindFramebuffer(GL_FRAMEBUFFER, fbo);
  target.present();
  glGetFramebufferAttachmentParameteriv(GL_FRAMEBUFFER, GL_COLOR_ATTACHMENT0,
                                        GL_FRAMEBUFFER_ATTACHMENT_OBJECT_NAME, &value);
  require(value == GLint(textures[0]), "retained color attachment name");
  glGetFramebufferAttachmentParameteriv(GL_FRAMEBUFFER, GL_DEPTH_ATTACHMENT,
                                        GL_FRAMEBUFFER_ATTACHMENT_OBJECT_NAME, &value);
  require(value == GLint(depth) && capture() == changed, "retained attachments");
  for (GLenum internal : {GL_RGBA4, GL_RGB565, GL_RGB5_A1}) {
    glRenderbufferStorage(GL_RENDERBUFFER, internal, W, H);
    glFramebufferRenderbuffer(GL_FRAMEBUFFER, GL_COLOR_ATTACHMENT0, GL_RENDERBUFFER, color);
    require(glCheckFramebufferStatus(GL_FRAMEBUFFER) == GL_FRAMEBUFFER_COMPLETE, "color buffer");
    glClearColor(.25f, .5f, .75f, 1);
    glClear(GL_COLOR_BUFFER_BIT);
    GLenum format = integer(GL_IMPLEMENTATION_COLOR_READ_FORMAT);
    GLenum type = integer(GL_IMPLEMENTATION_COLOR_READ_TYPE);
    std::array<GLubyte, 48> packed;
    packed.fill(0x42);
    glReadPixels(0, 0, 3, 3, format, type, packed.data());
    require(glGetError() == GL_NO_ERROR && packed.back() == 0x42,
            "preferred read format with padding");
    require(std::fwrite(packed.data(), 1, packed.size(), stdout) == packed.size(), "packed pixels");
  }
  glDeleteFramebuffers(1, &fbo);
  glDeleteRenderbuffers(1, &color);
  glDeleteTextures(1, &replacement);
  glBindBuffer(GL_ARRAY_BUFFER, buffers[0]);
  glVertexAttribPointer(0, 2, GL_FLOAT, GL_FALSE, 0, reinterpret_cast<void *>(8));
  glDeleteBuffers(2, buffers);
  glGetVertexAttribiv(0, GL_VERTEX_ATTRIB_ARRAY_BUFFER_BINDING, &value);
  glGetVertexAttribPointerv(0, GL_VERTEX_ATTRIB_ARRAY_POINTER, &ptr);
  require(!value && ptr == reinterpret_cast<void *>(8), "released attribute binding");
  require(glGetError() == GL_NO_ERROR, "cleanup");
}
