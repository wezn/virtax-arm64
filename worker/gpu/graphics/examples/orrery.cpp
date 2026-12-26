// Clockwork orrery. An ordinary GLES 2.0 program with no Virtax dependencies.
// Usage: orrery output.ppm|- [frames [pause_ms]]
#include "pbuffer.hpp"
#include <array>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <thread>
#include <vector>

namespace {
constexpr int width = 960, height = 640;
constexpr float tau = 6.28318530718f;

struct Vec {
  float x, y, z;
};
struct Matrix {
  float v[16]{};
};
Matrix operator*(const Matrix &a, const Matrix &b) {
  Matrix c;
  for (int x = 0; x < 4; ++x)
    for (int y = 0; y < 4; ++y)
      for (int k = 0; k < 4; ++k)
        c.v[x * 4 + y] += a.v[k * 4 + y] * b.v[x * 4 + k];
  return c;
}
Matrix translate(float x, float y, float z) {
  return {{1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 0, x, y, z, 1}};
}
Matrix scale(float s) { return {{s, 0, 0, 0, 0, s, 0, 0, 0, 0, s, 0, 0, 0, 0, 1}}; }
Matrix turn(int axis, float t) {
  Matrix m = scale(1);
  int a = (axis + 1) % 3, b = (axis + 2) % 3;
  m.v[5 * a] = m.v[5 * b] = std::cos(t);
  m.v[4 * a + b] = std::sin(t);
  m.v[4 * b + a] = -std::sin(t);
  return m;
}

struct Vertex {
  Vec position, normal;
};
struct Shape {
  GLsizei count;
  size_t offset;
};
struct Geometry {
  std::vector<Vertex> vertices;
  std::vector<GLushort> indices;
  Shape quad, sphere, band, wire, base, trim;

  template <class F> Shape surface(int columns, int rows, F point) {
    auto first = indices.size();
    for (int j = 0; j <= rows; ++j) {
      for (int i = 0; i <= columns; ++i) {
        int k = vertices.size();
        if (i && j)
          for (int index : {k - columns - 2, k - 1, k, k - columns - 2, k, k - columns - 1})
            indices.push_back(index);
        vertices.push_back(point(tau * i / columns, j, float(j) / rows));
      }
    }
    require(vertices.size() <= 65535, "too many vertices");
    return {GLsizei(indices.size() - first), first * sizeof(GLushort)};
  }
  Shape torus(float r) {
    return surface(224, 16, [=](float a, int, float v) {
      float c = std::cos(a), s = std::sin(a), h = std::cos(tau * v), y = std::sin(tau * v);
      return Vertex{{(1 + r * h) * c, r * y, (1 + r * h) * s}, {h * c, y, h * s}};
    });
  }
  // Revolve a profile of radius, height and slope of the outward normal.
  Shape lathe(std::initializer_list<Vec> profile) {
    return surface(192, int(profile.size()) - 1, [&](float a, int j, float) {
      auto [r, y, slope] = profile.begin()[j];
      float c = std::cos(a), s = std::sin(a), e = std::cos(slope);
      return Vertex{{r * c, y, r * s}, {e * c, std::sin(slope), e * s}};
    });
  }
  Geometry() {
    quad = surface(1, 1, [](float a, int, float v) {
      return Vertex{{2 * a / tau - 1, 2 * v - 1, 0}, {0, 0, 1}};
    });
    sphere = surface(128, 72, [](float a, int, float v) {
      float b = tau * (v - .5f) / 2;
      Vec p{std::cos(a) * std::cos(b), std::sin(b), std::sin(a) * std::cos(b)};
      return Vertex{p, p};
    });
    band = torus(.023f);
    wire = torus(.006f);
    base = lathe({{0, -2.21f, -1.57f},
                  {1.51f, -2.21f, -1.57f},
                  {1.57f, -2.16f, -.4f},
                  {1.57f, -2.09f, 0},
                  {1.52f, -2.02f, 1},
                  {1.36f, -2, 1.57f},
                  {1.33f, -1.98f, .3f},
                  {1.33f, -1.91f, 0},
                  {1.27f, -1.84f, 1.5f},
                  {.52f, -1.84f, 1.57f},
                  {.36f, -1.78f, .6f},
                  {.25f, -1.56f, .2f},
                  {.21f, -1.52f, 1.57f},
                  {0, -1.52f, 1.57f}});
    trim = lathe({{1.55f, -2.10f, -.9f},
                  {1.58f, -2.09f, -.4f},
                  {1.58f, -2.065f, .3f},
                  {1.55f, -2.05f, 1.0f}});
  }
};

const char *vertex = R"(
attribute vec3 position, normal;
uniform mat4 camera, model;
uniform vec4 material;
varying highp vec3 P, N, local;
void main() {
    local = position;
    P = (model * vec4(position,1.)).xyz;
    N = mat3(model) * normal;
    gl_Position = material.w >= 3. ? vec4(position,1.) : camera * vec4(P,1.);
})";
const char *fragment = R"(
precision highp float;
uniform vec4 material;
uniform sampler2D frame;
varying highp vec3 P, N, local;

float rand(vec2 p) {
    vec3 q = fract(p.xyx*vec3(.1031,.1030,.0973));
    q += dot(q,q.yzx+33.33);
    return fract((q.x+q.y)*q.z);
}
float noise(vec2 p) {
    vec2 i = floor(p), f = fract(p);
    f = f*f*(3.-2.*f);
    return mix(mix(rand(i),rand(i+vec2(1,0)),f.x),
               mix(rand(i+vec2(0,1)),rand(i+1.),f.x),f.y);
}
float cloud(vec2 p) {
    float v = 0., w = .5;
    for(int i=0;i<5;++i) {
        v += w*noise(p);
        p = mat2(1.6,1.2,-1.2,1.6)*p+2.8;
        w *= .5;
    }
    return v;
}
vec3 sky(vec2 uv) {
    vec2 p = uv*vec2(1.5,1.);
    float mist = cloud(p*2.2+vec2(3.,12.));
    float glow = exp(-1.42*dot(p,p));
    vec3 c = mix(vec3(.009,.018,.054),vec3(.016,.14,.21),glow);
    c += vec3(.025,.115,.12)*mist*mist*(glow+.15);
    for(int i=0;i<2;++i) {
        vec2 cell = p*(45.+float(i)*26.);
        float v = rand(floor(cell));
        float s = length(fract(cell)-.5);
        c += step(.955,v)*vec3(.85,.94,1.)*exp(-s*s*120.)*(.2+.8*rand(floor(cell)+5.));
    }
    float floorY = uv.y+.54;
    if (floorY<0.) {
        float r = length(vec2(p.x,(uv.y+.69)*5.));
        float brass = exp(-abs(r-.83)*280.)+.4*exp(-abs(r-.87)*240.);
        vec3 deck = vec3(.028,.085,.11)+vec3(.035,.09,.12)*exp(-p.x*p.x*4.);
        deck += vec3(.78,.45,.13)*brass;
        deck *= smoothstep(.45,.9,r);
        c = mix(c,deck,smoothstep(0.,.2,-floorY));
    }
    return c;
}
vec3 enamel(vec3 p) {
    vec2 uv = vec2(p.x+p.z*.52,p.y)*vec2(3.,6.);
    float t = cloud(uv+cloud(uv+5.));
    float f = cloud(uv*vec2(1.,4.1)+t*3.2);
    float vein = smoothstep(.91,1.,cos(uv.y*5.+t*14.+f*4.));
    vec3 c = mix(vec3(.006,.035,.085),vec3(.04,.7,.64),smoothstep(.18,.73,f));
    c = mix(c,vec3(.7,.99,.83),smoothstep(.54,.8,f));
    return mix(c,vec3(1.,.56,.15),vein*smoothstep(.39,.7,t));
}
void main() {
    float kind = material.w;
    if(kind > 3.5) {
        gl_FragColor = texture2D(frame,local.xy*.5+.5);
        return;
    }
    if(kind > 2.5) {
        gl_FragColor = vec4(sky(local.xy),1.);
        return;
    }
    vec3 n = normalize(N), v = normalize(vec3(0.,1.71,7.64)-P);
    vec3 l = normalize(vec3(-.68,.72,.58));
    vec3 h = normalize(l+v);
    vec3 r = reflect(-v,n);
    float rim = pow(1.-max(dot(v,n),0.),3.);
    float diff = max(0.,dot(l,n));
    vec3 albedo = material.rgb;
    if(kind == 1.) albedo = enamel(normalize(local));
    if(kind == 2.) albedo *= .48+cloud(local.xy*4.+local.z);
    vec3 c = albedo*(vec3(.075,.135,.19)+diff*vec3(1.35,1.16,.95));
    c += vec3(.08,.4,.47)*max(dot(n,normalize(vec3(.7,.45,-.8))),0.);
    if(kind < 1.) {
        float panel = smoothstep(.85,.97,dot(r,normalize(vec3(-.5,.65,.35))));
        float stripe = smoothstep(.10,.16,r.y)*(1.-smoothstep(.19,.23,r.y));
        float edge = smoothstep(.80,.95,dot(r,normalize(vec3(1.,.35,-.3))));
        c += albedo*(.1+panel*3.+stripe*1.8+edge*2.);
        c += vec3(.81,.68,.47)*rim*.8;
    } else {
        c += vec3(.21,.69,1.)*rim*(.4+diff);
    }
    if(kind == .5) {
        float radius = length(P.xz);
        float a = atan(P.z,P.x)/6.2831853;
        float major = smoothstep(.945,.991,cos(a*75.39822));
        float minor = smoothstep(.77,.97,cos(a*376.99112));
        float index = max(major*smoothstep(.97,1.,radius),
                          minor*smoothstep(1.08,1.10,radius));
        float lines = index*(1.-smoothstep(1.145,1.16,radius));
        float rivet = length(vec2(radius-1.235,(fract(a*12.+.5)-.5)*.64));
        float studs = 1.-smoothstep(.022,.033,rivet);
        c *= .45+.065*noise(P.xz*230.);
        c *= .23+.77*smoothstep(.34,.93,radius);
        c += vec3(1.,.65,.22)*(lines+studs)*smoothstep(-1.9,-1.85,P.y);
        c += vec3(.04,.12,.14)*smoothstep(-1.98,-1.84,P.y)*smoothstep(.5,.95,radius);
    }
    c += vec3(1.,.82,.61)*pow(max(0.,dot(n,h)),80.)*1.6;
    c = pow(1.-exp(-c),vec3(.45455));
    gl_FragColor = vec4(c,1.);
})";

struct Orrery {
  Geometry geo;
  GLuint shader = program(vertex, fragment);
  GLint model = glGetUniformLocation(shader, "model");
  GLint material = glGetUniformLocation(shader, "material");
  GLuint fbo, depth, texture, buffers[2];

  Orrery() {
    glGenBuffers(2, buffers);
    glBindBuffer(GL_ARRAY_BUFFER, buffers[0]);
    glBufferData(GL_ARRAY_BUFFER, geo.vertices.size() * sizeof(Vertex), geo.vertices.data(),
                 GL_STATIC_DRAW);
    glBindBuffer(GL_ELEMENT_ARRAY_BUFFER, buffers[1]);
    glBufferData(GL_ELEMENT_ARRAY_BUFFER, geo.indices.size() * sizeof(GLushort), geo.indices.data(),
                 GL_STATIC_DRAW);
    glVertexAttribPointer(0, 3, GL_FLOAT, GL_FALSE, sizeof(Vertex), nullptr);
    glVertexAttribPointer(1, 3, GL_FLOAT, GL_FALSE, sizeof(Vertex),
                          reinterpret_cast<void *>(sizeof(Vec)));
    glEnableVertexAttribArray(0);
    glEnableVertexAttribArray(1);
    glGenTextures(1, &texture);
    glBindTexture(GL_TEXTURE_2D, texture);
    glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_MIN_FILTER, GL_LINEAR);
    glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_MAG_FILTER, GL_LINEAR);
    glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_WRAP_S, GL_CLAMP_TO_EDGE);
    glTexParameteri(GL_TEXTURE_2D, GL_TEXTURE_WRAP_T, GL_CLAMP_TO_EDGE);
    glTexImage2D(GL_TEXTURE_2D, 0, GL_RGBA, 2 * width, 2 * height, 0, GL_RGBA, GL_UNSIGNED_BYTE,
                 nullptr);
    glGenRenderbuffers(1, &depth);
    glBindRenderbuffer(GL_RENDERBUFFER, depth);
    glRenderbufferStorage(GL_RENDERBUFFER, GL_DEPTH_COMPONENT16, 2 * width, 2 * height);
    glGenFramebuffers(1, &fbo);
    glBindFramebuffer(GL_FRAMEBUFFER, fbo);
    glFramebufferTexture2D(GL_FRAMEBUFFER, GL_COLOR_ATTACHMENT0, GL_TEXTURE_2D, texture, 0);
    glFramebufferRenderbuffer(GL_FRAMEBUFFER, GL_DEPTH_ATTACHMENT, GL_RENDERBUFFER, depth);
    require(glCheckFramebufferStatus(GL_FRAMEBUFFER) == GL_FRAMEBUFFER_COMPLETE,
            "scene framebuffer");
    const float f = 2.72f;
    Matrix projection{{f * height / width, 0, 0, 0, 0, f, 0, 0, 0, 0, -1.02f, -1, 0, 0, -.4f, 0}};
    Matrix view = translate(0, .62f, -7.8f) * turn(0, .30f);
    glUniformMatrix4fv(glGetUniformLocation(shader, "camera"), 1, GL_FALSE, (projection * view).v);
    glUniform1i(glGetUniformLocation(shader, "frame"), 0);
    require(glGetError() == GL_NO_ERROR, "initialize meshes");
  }

  void draw(Shape shape, const Matrix &m, Vec color, float kind = 0) {
    glUniformMatrix4fv(model, 1, GL_FALSE, m.v);
    glUniform4f(material, color.x, color.y, color.z, kind);
    glDrawElements(GL_TRIANGLES, shape.count, GL_UNSIGNED_SHORT,
                   reinterpret_cast<void *>(shape.offset));
  }

  void render(float t) {
    glBindFramebuffer(GL_FRAMEBUFFER, fbo);
    glBindTexture(GL_TEXTURE_2D, 0);
    glViewport(0, 0, 2 * width, 2 * height);
    glClear(GL_COLOR_BUFFER_BIT | GL_DEPTH_BUFFER_BIT);
    glDisable(GL_DEPTH_TEST);
    draw(geo.quad, scale(1), {}, 3);
    glEnable(GL_DEPTH_TEST);
    const Vec bronze{.86f, .37f, .066f}, ivory{.98f, .77f, .48f}, obsidian{.012f, .048f, .076f};
    draw(geo.base, scale(1), obsidian, .5f);
    draw(geo.trim, scale(1), bronze);
    draw(geo.band, translate(0, -1.91f, 0) * scale(1.33f), bronze);
    draw(geo.wire, translate(0, -1.84f, 0) * scale(1.18f), ivory);
    draw(geo.wire, translate(0, -1.84f, 0) * scale(.96f), bronze);
    draw(geo.sphere, translate(0, -1.52f, 0) * scale(.21f), bronze);
    auto inner = turn(2, .40f + .19f * std::sin(t)) * turn(0, 1.07f);
    auto middle = turn(2, -.97f + .15f * std::cos(t)) * turn(0, -.78f);
    auto outer = turn(2, .29f + .27f * std::cos(.7f * t)) * turn(0, .18f);
    draw(geo.sphere, turn(2, -.29f) * turn(1, .38f * t) * scale(1.025f), {}, 1);
    draw(geo.band, inner * scale(1.23f), bronze);
    draw(geo.wire, inner * scale(1.29f), ivory);
    draw(geo.band, middle * scale(1.64f), bronze);
    draw(geo.wire, middle * scale(1.56f), ivory);
    draw(geo.band, outer * scale(2.16f), bronze);
    draw(geo.wire, outer * scale(2.26f), ivory);
    auto satellite = [&](Matrix axis, float angle, float radius, float size, Vec color) {
      auto orbit = axis * turn(1, angle) * translate(radius, 0, 0);
      draw(geo.sphere, orbit * scale(size), color, 2);
      draw(geo.band, orbit * turn(2, -.46f) * scale(size * 1.02f), ivory);
    };
    satellite(outer, t - .31f, 2.16f, .285f, {.95f, .19f, .042f});
    satellite(outer, t + 2.91f, 2.16f, .16f, {.36f, .74f, .96f});
    satellite(middle, 1.3f * t - 1.9f, 1.64f, .20f, ivory);
    satellite(inner, -.85f * t + .83f, 1.23f, .118f, {.72f, .96f, 1.f});
    for (int j = 0; j < 8; ++j)
      draw(geo.sphere,
           outer * turn(1, tau * j / 8 + .31f * t) * translate(2.16f, 0, 0) * scale(.073f), ivory);

    // Bilinear sampling at pixel centers resolves each 2x2 block.
    glBindFramebuffer(GL_FRAMEBUFFER, 0);
    glBindTexture(GL_TEXTURE_2D, texture);
    glViewport(0, 0, width, height);
    glDisable(GL_DEPTH_TEST);
    draw(geo.quad, scale(1), {}, 4);
    require(glGetError() == GL_NO_ERROR, "draw orrery");
  }
  ~Orrery() {
    glDeleteFramebuffers(1, &fbo);
    glDeleteRenderbuffers(1, &depth);
    glDeleteTextures(1, &texture);
    glDeleteBuffers(2, buffers);
    glUseProgram(0);
    glDeleteProgram(shader);
  }
};

void ppm(const char *path, const std::vector<GLubyte> &rgba) {
  auto file = std::fopen(path, "wb");
  require(file, "open image");
  std::fprintf(file, "P6\n%d %d\n255\n", width, height);
  std::array<GLubyte, 3 * width> line;
  for (int y = height - 1; y >= 0; --y) {
    for (int x = 0; x < width; ++x)
      std::memcpy(line.data() + 3 * x, rgba.data() + 4 * (y * width + x), 3);
    require(std::fwrite(line.data(), 1, line.size(), file) == line.size(), "write image");
  }
  require(!std::fclose(file), "close image");
}
} // namespace

int main(int argc, char **argv) {
  int frames = argc > 2 ? std::atoi(argv[2]) : 1;
  int pause = argc > 3 ? std::atoi(argv[3]) : 0;
  if (argc < 2 || argc > 4 || frames < 1 || pause < 0) {
    std::fprintf(stderr, "usage: orrery output.ppm|- [frames [pause_ms]]\n");
    return 2;
  }
  bool stream = std::strcmp(argv[1], "-") == 0;
  Pbuffer pbuffer(width, height);
  Orrery scene;
  std::vector<GLubyte> rgba(4 * width * height);
  for (int frame = 0; frame < frames; ++frame) {
    scene.render(frame * .047f);
    pbuffer.present();
    glReadPixels(0, 0, width, height, GL_RGBA, GL_UNSIGNED_BYTE, rgba.data());
    require(glGetError() == GL_NO_ERROR, "read scene");
    if (stream) {
      require(std::fwrite(rgba.data(), 1, rgba.size(), stdout) == rgba.size(), "stream RGBA");
    } else {
      uint64_t hash = 14695981039346656037ULL;
      for (auto byte : rgba)
        hash = (hash ^ byte) * 1099511628211ULL;
      std::printf("frame=%d rgba=%016llx\n", frame, static_cast<unsigned long long>(hash));
    }
    require(!std::fflush(stdout), "flush frame");
    if (pause && frame + 1 < frames)
      std::this_thread::sleep_for(std::chrono::milliseconds(pause));
  }
  if (!stream)
    ppm(argv[1], rgba);
}
