// Ordinary GLES app. Both the image and vertex data span several RPCs.
#include "../examples/pbuffer.hpp"
#include <algorithm>
#include <array>
#include <vector>

int main() {
  Pbuffer target(40, 40);
  glPixelStorei(GL_PACK_ALIGNMENT, 8);
  glPixelStorei(GL_UNPACK_ALIGNMENT, 8);
  // Four bytes of padding between rows. There is no padding after the last.
  constexpr int w = 2049, h = 1025, stride = w * 4 + 4;
  std::vector<GLubyte> pattern(stride * h - 4, 0x99), readback = pattern;
  for (int row = 0; row < h; ++row)
    for (int i = 0; i < w * 4; ++i)
      pattern[row * stride + i] = (row * 57 + i * 11 + (i >> 6)) & 255;

  GLuint texture, fbo;
  glGenTextures(1, &texture);
  glBindTexture(GL_TEXTURE_2D, texture);
  glTexImage2D(GL_TEXTURE_2D, 0, GL_RGBA, w, h, 0, GL_RGBA, GL_UNSIGNED_BYTE, pattern.data());
  glGenFramebuffers(1, &fbo);
  glBindFramebuffer(GL_FRAMEBUFFER, fbo);
  glFramebufferTexture2D(GL_FRAMEBUFFER, GL_COLOR_ATTACHMENT0, GL_TEXTURE_2D, texture, 0);
  require(glCheckFramebufferStatus(GL_FRAMEBUFFER) == GL_FRAMEBUFFER_COMPLETE, "large texture");
  auto checkImage = [&] {
    glReadPixels(0, 0, w, h, GL_RGBA, GL_UNSIGNED_BYTE, readback.data());
    require(glGetError() == GL_NO_ERROR && pattern == readback, "strided image transfer");
  };
  checkImage();
  for (int row = 0; row < h; ++row)
    std::reverse(pattern.begin() + row * stride, pattern.begin() + row * stride + w * 4);
  glTexSubImage2D(GL_TEXTURE_2D, 0, 0, 0, w, h, GL_RGBA, GL_UNSIGNED_BYTE, pattern.data());
  target.present();
  checkImage();
  glBindFramebuffer(GL_FRAMEBUFFER, 0);
  glDeleteFramebuffers(1, &fbo);
  glDeleteTextures(1, &texture);

  GLuint p = program(R"(
    attribute vec2 position;
    attribute vec4 normal;
    varying vec4 color;
    void main() { gl_Position=vec4(position,0.,1.); color=normal; })",
                     R"(
    precision mediump float;
    varying vec4 color;
    void main() { gl_FragColor=color; })");
  constexpr size_t offset = 8 * 1024 * 1024 + 16;
  std::vector<GLubyte> data(offset + 6 * sizeof(GLfloat));
  const GLfloat triangle[] = {-1, -1, 1, -1, 0, 1};
  std::memcpy(data.data() + offset, triangle, sizeof(triangle));
  GLuint buffers[2];
  glGenBuffers(2, buffers);
  glBindBuffer(GL_ARRAY_BUFFER, buffers[0]);
  glBufferData(GL_ARRAY_BUFFER, data.size(), data.data(), GL_DYNAMIC_DRAW);
  glVertexAttribPointer(0, 2, GL_FLOAT, GL_FALSE, 0, reinterpret_cast<void *>(offset));
  glEnableVertexAttribArray(0);
  std::array<GLubyte, 12> colors;
  colors.fill(255);
  glBindBuffer(GL_ARRAY_BUFFER, 0);
  glVertexAttribPointer(1, 4, GL_UNSIGNED_BYTE, GL_TRUE, 0, colors.data());
  glEnableVertexAttribArray(1);
  glBindBuffer(GL_ARRAY_BUFFER, buffers[0]);
  glBindBuffer(GL_ELEMENT_ARRAY_BUFFER, buffers[1]);
  GLuint indices[] = {0, 1, 2};
  glBufferData(GL_ELEMENT_ARRAY_BUFFER, offset + sizeof(indices), nullptr, GL_STATIC_DRAW);
  glBufferSubData(GL_ELEMENT_ARRAY_BUFFER, offset, sizeof(indices), indices);
  auto checkTriangle = [&](GLubyte red) {
    glClear(GL_COLOR_BUFFER_BIT);
    glDrawElements(GL_TRIANGLES, 3, GL_UNSIGNED_INT, reinterpret_cast<void *>(offset));
    std::array<GLubyte, 4> pixel{};
    glReadPixels(20, 20, 1, 1, GL_RGBA, GL_UNSIGNED_BYTE, pixel.data());
    require(glGetError() == GL_NO_ERROR && pixel[0] == red, "buffer range beyond first chunk");
  };
  target.present();
  checkTriangle(255);
  // A request extending past the end must leave every byte untouched.
  std::fill(data.begin(), data.end(), 0);
  glBufferSubData(GL_ARRAY_BUFFER, offset - 4, data.size(), data.data());
  require(glGetError() == GL_INVALID_VALUE, "oversized subrange");
  checkTriangle(255);
  glBufferSubData(GL_ARRAY_BUFFER, 0, data.size(), data.data());
  target.present();
  checkTriangle(0);
  glDeleteBuffers(2, buffers);
  glUseProgram(0);
  glDeleteProgram(p);
  require(glGetError() == GL_NO_ERROR, "cleanup");
  std::puts("PASS split uploads, packed rows, large VBO/EBO offsets and range rejection");
}
