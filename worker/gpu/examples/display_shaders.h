// Shaders of display.c. OpenGL 3.3 core, with GNU C raw strings.
// display.c puts "#version 330 core" in front of each, and commonSource after that.
#pragma once

static const char commonSource[] = R"(
layout(std140) uniform Frame {
  mat4 view;
  vec4 eye;   // w: seconds of simulated time
  vec4 right; // w: aspect ratio times ahead.w
  vec4 up;
  vec4 ahead; // w: tangent of half the vertical field of view
  vec4 fate;  // weights of bloom, storm and collapse, then a flash
  vec4 focus; // the seed on the screen, its size there, and the frame number
};
uniform sampler2D noise, water;
const vec3 Seed = vec3(0, 3.7, 0);
const vec3 DiskAxis = normalize(vec3(0.30, 1.0, 0.16));
const float Pool = 44.0; // side of the simulated water

float calm() { return max(0.0, 1.0 - fate.x - fate.y - fate.z); }
vec3 tone() {
  return calm() * vec3(1.0, 0.66, 0.30) + fate.x * vec3(1.0, 0.30, 0.62) + fate.y * vec3(0.38, 0.55, 1.0) +
         fate.z * vec3(1.0, 0.36, 0.09);
}
float hash(int a, int b) {
  uint h = uint(a) * 374761393u + uint(b) * 668265263u + 1442695041u;
  h = (h ^ (h >> 13)) * 1274126177u;
  h = (h ^ (h >> 16)) * 2246822519u;
  return float((h ^ (h >> 15)) & 0xffffffu) / 16777216.0;
}
float value(vec2 p) {
  vec2 i = floor(p), f = p - i;
  return textureLod(noise, (i + f * f * (3.0 - 2.0 * f) + 0.5) / 256.0, 0.0).r;
}
float fbm(vec2 p) {
  float sum = 0.0, scale = 0.5;
  for (int i = 0; i < 5; ++i) {
    sum += scale * value(p);
    p = mat2(1.6, 1.2, -1.2, 1.6) * p + 17.3;
    scale *= 0.5;
  }
  return sum;
}
mat3 turn(vec3 axis, float angle) {
  float c = cos(angle), s = sin(angle);
  vec3 a = axis, t = (1.0 - c) * axis;
  return mat3(t.x * a.x + c, t.x * a.y + s * a.z, t.x * a.z - s * a.y, t.y * a.x - s * a.z, t.y * a.y + c,
              t.y * a.z + s * a.x, t.z * a.x + s * a.y, t.z * a.y - s * a.x, t.z * a.z + c);
}

float surface(vec2 p) {
  float t = eye.w, r = length(p);
  float edge = 1.0 - smoothstep(Pool * 0.36, Pool * 0.48, max(abs(p.x), abs(p.y)));
  float h = textureLod(water, p / Pool + 0.5, 0.0).r * edge;
  float swell = 0.42 * sin(dot(p, vec2(0.33, 0.21)) + t * 1.5) + 0.27 * sin(dot(p, vec2(-0.41, 0.52)) + t * 2.1) +
                0.14 * sin(dot(p, vec2(1.1, 0.35)) - t * 2.9);
  h += fate.y * swell / (1.0 + r * 0.012);
  return h + fate.z * (2.3 * exp(-r * r * 0.45) - 0.35 * exp(-r * r * 0.03));
}

// The sky without its small features, also used as the colour of the haze.
vec3 haze(vec3 d) {
  float h = pow(clamp(d.y, 0.0, 1.0), 0.5);
  vec3 low = calm() * vec3(0.020, 0.062, 0.088) + fate.x * vec3(0.105, 0.030, 0.100) +
             fate.y * vec3(0.018, 0.027, 0.046) + fate.z * vec3(0.085, 0.017, 0.007);
  vec3 high = calm() * vec3(0.004, 0.010, 0.030) + fate.x * vec3(0.010, 0.012, 0.050) +
              fate.y * vec3(0.012, 0.015, 0.030) + fate.z * vec3(0.004, 0.002, 0.006);
  return mix(low, high, h) + fate.w * vec3(0.035, 0.05, 0.10) * fate.y;
}

vec3 sky(vec3 d) {
  float t = eye.w;
  vec3 color = haze(d);
  float open = smoothstep(0.0, 0.22, d.y);

  // Stars, one candidate in each cell of a grid of angles.
  vec2 grid = vec2(atan(d.z, d.x) * 70.0, asin(clamp(d.y, -1.0, 1.0)) * 90.0);
  ivec2 cell = ivec2(floor(grid));
  float pick = hash(cell.x, cell.y);
  vec2 at = vec2(hash(cell.y, cell.x + 91), hash(cell.x + 37, cell.y)) * 0.6 + 0.2;
  float star = smoothstep(0.13, 0.0, length(fract(grid) - at)) * step(0.72, pick) * pow(pick, 14.0);
  star *= 0.75 + 0.25 * sin(t * (1.0 + 3.0 * at.x) + pick * 90.0);
  color += star * open * (1.0 - 0.95 * fate.y) * mix(vec3(0.6, 0.8, 1.3), vec3(1.4, 1.0, 0.7), at.y) * 2.2;

  // A dome projection for everything that drifts.
  vec2 dome = d.xz / (max(d.y, 0.0) + 0.28);
  float cloud = fbm(dome * 1.7 + vec2(t * 0.012, 3.0));
  float dust = fbm(dome * 4.1 - vec2(1.7, t * 0.01));
  vec3 nebula = calm() * vec3(0.025, 0.080, 0.150) + fate.x * vec3(0.15, 0.035, 0.18) + fate.z * vec3(0.16, 0.028, 0.012);
  color += nebula * smoothstep(0.42, 0.85, cloud) * (0.35 + 1.3 * dust) * open;

  // Curtains of light.
  float fold = fbm(dome * 0.9 + vec2(t * 0.025, -t * 0.013));
  float ridge = pow(max(0.0, 1.0 - abs(fold - 0.5) * 7.0), 3.0);
  float rays = 0.55 + 0.45 * value(vec2(atan(d.z, d.x) * 24.0 + fold * 9.0, t * 0.25));
  vec3 curtain = mix(vec3(0.06, 0.85, 0.48), vec3(0.45, 0.16, 0.90), smoothstep(0.15, 0.62, d.y));
  color += curtain * ridge * rays * smoothstep(0.03, 0.20, d.y) * (0.11 * calm() + 0.70 * fate.x);

  // A ringed planet, always across the pool from the first camera.
  vec3 px = normalize(vec3(-0.62, 0.0, 0.78)), pz = normalize(vec3(-0.80, 0.235, -0.60));
  px = normalize(px - pz * dot(px, pz));
  vec3 py = cross(px, pz);
  py *= sign(py.y);
  float front = dot(d, pz);
  if (front > 0.3 && fate.y < 0.99) {
    vec2 p = vec2(dot(d, px), dot(d, py)) / front / 0.145;
    vec2 tilted = mat2(0.91, -0.42, 0.42, 0.91) * p;
    float r = length(p), ring = length(tilted * vec2(1.0, 4.2));
    float disc = smoothstep(1.0, 0.985, r);
    vec3 n = vec3(p, sqrt(max(0.0, 1.0 - r * r)));
    float day = max(0.0, dot(n, normalize(vec3(-0.75, 0.45, 0.35))));
    float bands = 0.6 + 0.6 * value(vec2(tilted.x * 0.7, tilted.y * 6.0 + value(tilted * 4.0)));
    vec3 body = mix(vec3(0.42, 0.55, 0.62), vec3(0.95, 0.28, 0.12), fate.z) * day * bands * 0.55;
    body += vec3(0.10, 0.22, 0.32) * pow(1.0 - n.z, 3.0) * 0.5 * disc;
    vec3 with = mix(color, body, disc);
    float band = smoothstep(1.35, 1.45, ring) * smoothstep(2.35, 2.2, ring) * (0.35 + 0.65 * value(vec2(ring * 22.0, 1.0)));
    band *= 1.0 - disc * step(0.0, tilted.y); // the far half passes behind the planet
    with += band * mix(vec3(0.22, 0.27, 0.30), vec3(0.5, 0.15, 0.05), fate.z);
    color = mix(color, with, (1.0 - fate.y) * smoothstep(0.02, 0.10, d.y));
  }

  // Storm clouds wind about the zenith and light up from inside.
  if (fate.y > 0.0) {
    float r = length(dome), a = 2.6 / (r + 0.35) + t * 0.07;
    vec2 q = mat2(cos(a), sin(a), -sin(a), cos(a)) * dome;
    float deck = fbm(q * 1.9 + 5.0), under = fbm(q * 4.6 + deck * 2.0);
    vec3 lit = vec3(0.020, 0.028, 0.048) * (0.25 + 1.9 * deck * under * 2.0);
    float cell = value(q * 1.3 + floor(focus.w / 9.0) * 3.7);
    lit += vec3(0.42, 0.50, 1.0) * fate.w * pow(cell, 4.0) * (0.3 + under) * 0.8;
    lit += vec3(0.08, 0.12, 0.34) * exp(-r * r * 2.2);
    color = mix(color, lit, fate.y * smoothstep(-0.02, 0.16, d.y) * 0.94);
  }
  return color;
}

vec3 fog(vec3 color, vec3 from, vec3 at) {
  vec3 d = at - from;
  float far = length(d);
  return mix(haze(d / far), color, exp(-far * (0.011 + 0.010 * fate.y)));
}
)";

static const char quadSource[] = R"(
void main() { gl_Position = vec4(vec2(gl_VertexID & 1, gl_VertexID >> 1) * 4.0 - 1.0, 0, 1); }
)";

// Water. A damped wave equation in a float texture.

static const char rippleSource[] = R"(
uniform vec4 drops[4]; // x and y in cells, radius, height
out vec2 next;
float at(ivec2 p) { return texelFetch(water, clamp(p, ivec2(0), ivec2(255)), 0).r; }
void main() {
  ivec2 p = ivec2(gl_FragCoord.xy);
  vec2 c = texelFetch(water, p, 0).rg;
  float around = at(p + ivec2(1, 0)) + at(p - ivec2(1, 0)) + at(p + ivec2(0, 1)) + at(p - ivec2(0, 1));
  float h = 2.0 * c.r - c.g + 0.22 * (around - 4.0 * c.r);
  h = mix(h, c.r, 0.004) * 0.9965;
  for (int i = 0; i < 4; ++i) {
    vec2 d = (gl_FragCoord.xy - drops[i].xy) / max(drops[i].z, 1.0);
    h += drops[i].w * exp(-dot(d, d) * 3.0);
  }
  next = vec2(clamp(h, -2.0, 2.0), c.r);
}
)";

// Sparks. Transform feedback, the only copy of them is in GPU buffers.

static const char driftSource[] = R"(
layout(location = 0) in vec4 place; // w: constant random number of this spark
layout(location = 1) in vec4 speed; // w: heat
uniform float kick;
out vec4 newPlace;
out vec4 newSpeed;
void main() {
  const float dt = 1.0 / 60.0;
  vec3 p = place.xyz, v = speed.xyz;
  float a = place.w, b = fract(a * 57.31), c = fract(a * 191.7), t = eye.w;
  float r = max(length(p.xz), 0.05);
  vec3 away = vec3(p.x, 0, p.z) / r, along = vec3(-away.z, 0, away.x), high = vec3(0, 1, 0);

  float home = 1.7 + 8.5 * b * b, level = Seed.y + (c - 0.5) * (0.5 + home * 0.34) + 0.3 * sin(t * 0.5 + a * 40.0);
  if (c > 0.82) // some stay low over the water
    level = 0.25 + 0.5 * a + 0.2 * sin(t * 0.8 + b * 40.0);
  vec3 want = calm() * (along * 1.7 / sqrt(r) + away * (home - r) * 0.9 + high * (level - p.y) * 0.9);

  want += fate.x * (high * (0.35 + 1.5 * b) + away * (0.15 + 0.75 * c) + along * 0.55);

  float funnel = 0.5 + 0.40 * p.y * (0.55 + 0.9 * c);
  want += fate.y * (along * (4.5 + 3.5 * b) + away * (funnel - r) * 4.0 + high * (1.2 + 3.4 * c));

  vec3 d = p - Seed;
  float off = dot(d, DiskAxis);
  vec3 flat_ = d - DiskAxis * off;
  float rr = max(length(flat_), 0.1);
  vec3 spin = cross(DiskAxis, flat_ / rr);
  want += fate.z * (spin * 7.5 / sqrt(rr) - flat_ / rr * (0.35 + 0.8 * b) - DiskAxis * off * 2.5);

  want += 0.45 * vec3(sin(p.y * 1.7 + t + a * 9.0), sin(p.z * 1.3 + t * 0.7 + b * 9.0), sin(p.x * 1.5 - t + c * 9.0));
  v += (want - v) * dt * (2.0 + 3.0 * fate.y + 1.5 * fate.z);
  v += d / max(dot(d, d), 0.6) * kick * (4.0 + 8.0 * a);
  p += v * dt;

  float angle = a * 251.3;
  if (fate.x > 0.5 && (p.y > 5.0 + 9.0 * b || r > 15.0)) {
    p = Seed + vec3(cos(angle) * 1.2 * c, -1.0, sin(angle) * 1.2 * c);
    v = high;
  }
  if (fate.y > 0.5 && p.y > 13.0)
    p = vec3(cos(angle), 0.1, sin(angle)) * (0.4 + c);
  if (fate.z > 0.5 && rr < 1.15)
    p = Seed + flat_ / rr * (6.0 + 5.0 * c) + DiskAxis * off;
  p.y = max(p.y, 0.05);
  newPlace = vec4(p, a);
  newSpeed = vec4(v, mix(speed.w, min(length(v) * 0.12, 1.0), 0.1));
}
)";

static const char sparkSource[] = R"(
layout(location = 0) in vec4 place;
layout(location = 1) in vec4 speed;
uniform float mirrored;
uniform float height; // of the target, in pixels
out vec3 tint;
void main() {
  vec3 p = place.xyz;
  gl_Position = view * vec4(p.x, p.y * mirrored, p.z, 1);
  float a = place.w, b = fract(a * 31.7), depth = max(gl_Position.w, 0.1);
  float big = 0.017 + 0.045 * pow(b, 18.0);
  gl_PointSize = clamp(big * height / depth / ahead.w, 1.0, 26.0);
  vec3 hot = mix(tone(), vec3(1.0, 0.93, 0.82), (0.25 + 0.5 * speed.w * (1.0 - fate.y)) * (1.0 - 0.6 * fate.z));
  hot = mix(hot, vec3(0.25, 1.0, 0.70), step(0.62, b) * (0.85 * fate.x + 0.55 * calm()));
  float blink = 0.6 + 0.4 * sin(eye.w * (2.0 + 5.0 * b) + a * 300.0);
  tint = hot * blink * (0.45 + 1.1 * speed.w) * min(1.0, depth * 0.25) * (1.0 - 0.72 * fate.y);
  tint *= mix(0.25, 1.0, smoothstep(1.0, 4.5, length(p - Seed))) * (1.0 - fate.z) + fate.z;
  tint *= smoothstep(0.0, 0.3, p.y) * (1.0 - 0.62 * fate.z);
}
)";

static const char sparkColor[] = R"(
in vec3 tint;
out vec4 color;
void main() {
  vec2 p = gl_PointCoord * 2.0 - 1.0;
  float glow = max(0.0, 1.0 - dot(p, p));
  color = vec4(tint * glow * glow, 1);
}
)";

// Sky, drawn first without depth.

static const char skyVertex[] = R"(
uniform float mirrored;
out vec3 ray;
void main() {
  vec2 p = vec2(gl_VertexID & 1, gl_VertexID >> 1) * 4.0 - 1.0;
  ray = ahead.xyz + right.xyz * right.w * p.x + up.xyz * ahead.w * p.y;
  ray.y *= mirrored;
  gl_Position = vec4(p, 0, 1);
}
)";

static const char skyColor[] = R"(
in vec3 ray;
out vec4 color;
void main() { color = vec4(sky(normalize(ray)), 1); }
)";

// Columns, crystals and the seed are all prisms made from the vertex number.

static const char stoneSource[] = R"(
uniform int kind; // 0 columns, 1 crystals, 2 the seed, 3 its fragments
uniform float mirrored;
out vec3 at;
out vec3 local;
flat out vec4 trait;
void main() {
  const int side[9] = int[9](0, 1, 1, 0, 1, 0, 0, 1, 0);
  const int level[9] = int[9](0, 0, 1, 0, 1, 1, 1, 1, 2);
  int n = gl_InstanceID, corner = gl_VertexID % 9, sides = kind == 0 ? 6 : kind == 1 ? 5 : 8;
  int edge = (gl_VertexID / 9 + side[corner]) % sides, l = level[corner];
  float a = hash(n, kind * 7 + 1), b = hash(n, kind * 7 + 2), c = hash(n, kind * 7 + 3), t = eye.w;
  float angle = 6.2831853 * (float(edge) + 0.35 * hash(n * 16 + edge, 77) * float(kind != 2)) / float(sides);
  vec2 rim = vec2(cos(angle), sin(angle));
  vec3 p;
  trait = vec4(a, b, c, 1);

  if (kind == 0) {
    bool distant = n >= 64;
    float around = float(n) * 2.3999632, r = distant ? 27.0 + 26.0 * a : 6.0 + 5.5 * a;
    float tall = distant ? 3.0 + 17.0 * b * b * b : 0.4 + 2.5 * b * b, wide = distant ? 1.0 + 1.5 * c : 0.30 + 0.36 * c;
    p = l == 2 ? vec3(0, tall + 0.10, 0)
               : vec3(rim.x * wide, l == 0 ? -4.0 : tall + 0.22 * (rim.x * (a - 0.5) + rim.y * (b - 0.5)) * wide, rim.y * wide);
    local = vec3(edge, p.y, tall);
    float lift = fate.z * (distant ? 0.35 : 1.0);
    vec3 axis = normalize(vec3(b - 0.5, 0.3, c - 0.5));
    // Torn out, broken off and drawn into an orbit.
    p.y += 1.2 * lift;
    p = turn(axis, lift * (0.5 + 0.8 * a) * (1.0 + 0.10 * t * c)) * p * (1.0 - (distant ? 0.35 : 0.66) * lift);
    around += lift * 0.05 * t;
    r *= 1.0 - (distant ? 0.0 : 0.15) * lift;
    p += vec3(cos(around) * r, lift * ((distant ? 2.0 : 0.6) + 6.5 * c * c + 0.3 * sin(t * 0.7 + a * 20.0)), sin(around) * r);
  } else if (kind == 1) {
    // A spiral which unfolds from the middle outwards.
    float order = float(n) / 420.0, around = float(n) * 2.3999632, r = 1.5 + 12.0 * sqrt(order);
    float grow = smoothstep(order * 0.65, order * 0.65 + 0.35, fate.x);
    float tall = grow * (0.35 + 2.1 * a * a + 1.1 * step(0.93, b)) * (1.25 - 0.55 * order), wide = 0.045 * grow + tall * (0.05 + 0.05 * c);
    p = l == 2 ? vec3(0, tall, 0) : vec3(rim * wide * (l == 0 ? 1.0 : 0.72), l == 0 ? -0.5 : tall * 0.42).xzy;
    local = vec3(edge, p.y, tall);
    p = turn(normalize(vec3(sin(around), 0, -cos(around))), 0.55 * (a - 0.25)) * p;
    vec2 q = vec2(cos(around), sin(around)) * r;
    p += vec3(q.x, surface(q) * 0.5, q.y);
    trait.w = grow;
  } else {
    vec3 shape = l == 2 ? vec3(0, 1.45, 0) : l == 1 ? vec3(rim.x * 0.62, 0.22, rim.y * 0.62) : vec3(0, -1.45, 0);
    local = vec3(edge, shape.y, 1);
    if (kind == 2) {
      float beat = 1.0 + 0.025 * sin(t * 2.0) + 0.10 * fate.w;
      p = turn(vec3(0, 1, 0), t * 0.35) * shape * beat * (1.0 - fate.z) * (1.0 - 0.35 * fate.x);
      p.xz += fate.y * 0.05 * vec2(sin(t * 31.0), sin(t * 37.0));
      p += Seed + vec3(0, 0.75 * fate.x, 0);
    } else {
      float r = 1.5 + 1.4 * b, around = a * 6.2831853 + t * (0.5 + 0.5 * c) / r;
      r += fate.x * 1.8 + fate.y * 1.4 * sin(t * 2.0 + a * 9.0);
      p = turn(normalize(vec3(a, b, c) - 0.45), t * (0.6 + b)) * shape * (0.06 + 0.13 * c * c) * (1.0 - fate.z);
      p += Seed + vec3(cos(around) * r, (b - 0.5) * 1.7 + 0.7 * sin(around + a * 6.0) , sin(around) * r);
    }
  }
  at = p;
  gl_Position = view * vec4(p.x, p.y * mirrored, p.z, 1);
}
)";

static const char stoneColor[] = R"(
uniform int kind;
uniform float mirrored;
in vec3 at;
in vec3 local;
flat in vec4 trait;
out vec4 color;
void main() {
  if (mirrored < 0.0 && at.y < 0.0)
    discard;
  if (kind == 1 && trait.w < 0.01)
    discard;
  vec3 from = eye.xyz * vec3(1, mirrored, 1), v = normalize(from - at);
  vec3 n = normalize(cross(dFdx(at), dFdy(at)));
  n *= dot(n, v) < 0.0 ? -1.0 : 1.0;
  float rim = pow(1.0 - max(dot(n, v), 0.0), 3.0);
  vec3 l = Seed - at;
  float far = length(l), lamp = max(dot(n, l / far), 0.0) * 9.0 / (1.0 + far * far * 0.22);
  vec3 light = tone(), c;
  if (kind == 0) {
    vec2 q = vec2(local.x * 3.1 + trait.x * 40.0, local.y);
    float grain = fbm(q * vec2(1.0, 1.4) * 2.0 + n.xz * 3.0);
    vec3 rock = mix(vec3(0.020, 0.026, 0.034), vec3(0.085, 0.092, 0.105), grain);
    c = rock * (light * lamp * 1.6 + haze(vec3(0, 0.25, 0)) * 3.0 * (0.4 + 0.6 * n.y));
    c += haze(reflect(-v, n)) * rim * 0.8;
    // Glowing cracks run up from the water.
    float crack = 1.0 - smoothstep(0.0, 0.05, abs(value(q * vec2(1.7, 2.1) + 7.0) + 0.3 * value(q * 4.3) - 0.65));
    float pulse = 0.5 + 0.5 * sin(at.y * 1.3 - eye.w * 1.4 + trait.y * 6.0);
    float reach = smoothstep(local.z, local.z * 0.1, local.y);
    c += light * crack * pulse * reach * (0.55 + 0.9 * fate.z + 0.5 * fate.y) * step(trait.z, 0.7 + fate.z);
    c += vec3(0.5, 0.6, 1.0) * fate.w * fate.y * (0.05 + 0.25 * max(n.y, 0.0));
  } else if (kind == 1) {
    vec3 hue = mix(vec3(0.10, 0.95, 0.72), vec3(0.95, 0.22, 0.75), smoothstep(0.25, 0.75, trait.x));
    hue = mix(hue, vec3(0.30, 0.45, 1.0), step(0.78, trait.z));
    float height = clamp(local.y / max(local.z, 0.01), 0.0, 1.0);
    float facet = 0.55 + 0.45 * hash(int(local.x + 0.5) + int(trait.x * 999.0), 5);
    c = hue * (0.012 + 1.5 * pow(height, 4.0) + 0.10 * exp(-6.0 * height)) * facet;
    c += hue * light * lamp * 0.25 + (hue + 0.4) * rim * 0.4;
  } else {
    float facet = pow(max(dot(n, v), 0.0), 1.5);
    vec3 core = mix(light, vec3(1.0, 0.95, 0.88), 0.45);
    float veins = smoothstep(0.35, 0.75, fbm(vec2(local.x * 2.0 + at.y, at.y * 2.0 - eye.w * 0.35) * 1.6));
    c = kind == 2 ? core * (0.55 + 2.3 * facet * (0.35 + veins)) + light * rim * 2.4 + fate.w * 1.5 * light
                  : light * (0.12 + 0.35 * lamp) + vec3(0.9, 0.95, 1.0) * (0.10 * facet + rim * 0.5);
  }
  color = vec4(fog(c, from, at), 1);
}
)";

// Petals of light around the seed.

static const char petalSource[] = R"(
uniform float mirrored;
out vec3 at;
out vec3 normal;
out vec3 local;
vec3 shape(float u, float v, int layer, float unfold) {
  float size = (4.6 - 0.75 * float(layer)) * (0.25 + 0.75 * unfold);
  float open = mix(0.02, 1.45 - 0.42 * float(layer), unfold) + 0.05 * sin(eye.w * 0.8 + float(layer));
  float a = open * 0.45, b = open * 0.85 + 0.001 - 0.55 * unfold * v * v;
  // Follow an arc from the middle outwards and up.
  float bend = a + b * v, r = size * v * sin(a + b * 0.5 * v), y = size * v * cos(a + b * 0.5 * v);
  float wide = size * 0.31 * pow(sin(3.14159 * pow(v * 0.985 + 0.012, 0.72)), 0.85) * (1.0 - 0.25 * v);
  float cup = u * u * wide * 0.55;
  return vec3(u * wide, y + cup * sin(bend), 0.28 * unfold + r - cup * cos(bend));
}
void main() {
  const ivec2 corners[6] = ivec2[6](ivec2(0, 0), ivec2(1, 0), ivec2(0, 1), ivec2(0, 1), ivec2(1, 0), ivec2(1, 1));
  int quad = gl_VertexID / 6;
  ivec2 k = ivec2(quad % 8, quad / 8) + corners[gl_VertexID % 6];
  float u = float(k.x) / 4.0 - 1.0, v = float(k.y) / 18.0;
  int layer = gl_InstanceID / 12, n = gl_InstanceID % 12;
  float unfold = smoothstep(0.08 + 0.12 * float(2 - layer), 0.75 + 0.12 * float(2 - layer), fate.x);
  vec3 p = shape(u, v, layer, unfold);
  vec3 du = shape(u + 0.05, v, layer, unfold) - shape(u - 0.05, v, layer, unfold);
  vec3 dv = shape(u, min(v + 0.02, 1.0), layer, unfold) - shape(u, max(v - 0.02, 0.0), layer, unfold);
  mat3 spin = turn(vec3(0, 1, 0), (float(n) + 0.5 * float(layer)) * 0.5235988 + eye.w * 0.05);
  at = Seed + vec3(0, -1.9, 0) + spin * p * smoothstep(0.0, 0.12, fate.x);
  normal = spin * cross(dv, du);
  local = vec3(u, v, layer);
  gl_Position = view * vec4(at.x, at.y * mirrored, at.z, 1);
}
)";

static const char petalColor[] = R"(
uniform float mirrored;
in vec3 at;
in vec3 normal;
in vec3 local;
out vec4 color;
void main() {
  if (mirrored < 0.0 && at.y < 0.0)
    discard;
  vec3 from = eye.xyz * vec3(1, mirrored, 1), v = normalize(from - at), n = normalize(normal + 1e-5);
  float face = abs(dot(n, v)), rim = pow(1.0 - face, 2.5);
  float u = local.x, w = local.y;
  float vein = 0.5 + 0.5 * cos((u * (9.0 - 3.0 * w)) * 3.14159 + 0.6 * sin(w * 9.0));
  float mid = exp(-u * u * 60.0) * (1.0 - w);
  vec3 base = mix(vec3(1.0, 0.72, 0.46), vec3(0.92, 0.13, 0.46), smoothstep(0.0, 0.55, w));
  base = mix(base, vec3(0.42, 0.10, 0.80), smoothstep(0.55, 1.0, w) * 0.85);
  float inside = 1.35 * exp(-w * 2.4) + 0.17;
  float edge = smoothstep(0.86, 1.0, abs(u)) + smoothstep(0.93, 1.0, w);
  vec3 c = base * inside * (0.55 + 0.45 * vein) * (0.55 + 0.45 * face) + base * mid * 0.9;
  c += vec3(1.0, 0.62, 0.86) * (edge * 0.30 + rim * 0.16);
  float flow = pow(value(vec2(u * 5.0 + local.z * 9.0, w * 7.0 - eye.w * 1.4)), 5.0);
  c += vec3(1.0, 0.75, 0.55) * flow * 1.1 * (1.0 - w * 0.5);
  color = vec4(fog(c, from, at), 1);
}
)";

// The surface of the water. Rings of quads which become longer towards the horizon.

static const char seaSource[] = R"(
out vec3 at;
void main() {
  const ivec2 corners[6] = ivec2[6](ivec2(0, 0), ivec2(1, 0), ivec2(0, 1), ivec2(0, 1), ivec2(1, 0), ivec2(1, 1));
  int quad = gl_VertexID / 6;
  ivec2 k = ivec2(quad % 160, quad / 160) + corners[gl_VertexID % 6];
  float ring = float(k.y), r = ring <= 130.0 ? ring * 0.17 : 22.1 * exp((ring - 130.0) * 0.1);
  float a = float(k.x % 160) * 6.2831853 / 160.0;
  vec2 p = vec2(cos(a), sin(a)) * r;
  at = vec3(p.x, surface(p), p.y);
  gl_Position = view * vec4(at, 1);
}
)";

static const char seaColor[] = R"(
uniform sampler2D reflection;
in vec3 at;
out vec4 color;
void main() {
  vec2 p = at.xz;
  vec3 v = eye.xyz - at;
  float far = length(v), e = 0.12 + far * 0.004, r = length(p);
  v /= far;
  vec2 slope = vec2(surface(p + vec2(e, 0)) - surface(p - vec2(e, 0)), surface(p + vec2(0, e)) - surface(p - vec2(0, e))) / (2.0 * e);
  vec2 q = p * 1.7 + eye.w * vec2(0.23, 0.17), s = p * 3.9 - eye.w * vec2(0.31, -0.12);
  vec2 fine = vec2(value(q) - value(q + vec2(0.35, 0)), value(q) - value(q + vec2(0, 0.35))) +
              0.5 * vec2(value(s) - value(s + vec2(0.35, 0)), value(s) - value(s + vec2(0, 0.35)));
  slope += fine * (0.13 + 0.55 * fate.y) / (1.0 + far * 0.05);
  vec3 n = normalize(vec3(-slope.x, 1, -slope.y));
  vec3 level = normalize(vec3(ahead.x, 0, ahead.z));
  vec2 shift = vec2(dot(n.xz, right.xyz.xz), -dot(n.xz, level.xz)) * vec2(0.30, 0.55) / (1.0 + far * 0.02);
  vec2 uv = gl_FragCoord.xy / vec2(1280, 720) + shift;
  vec3 mirror = texture(reflection, clamp(uv, 0.002, 0.998)).rgb;
  float facing = max(dot(n, v), 0.0), fresnel = mix(0.16, 1.0, pow(1.0 - facing, 4.0));
  vec3 light = tone(), l = Seed - at;
  float lamp = 1.0 / (1.0 + dot(l, l) * 0.16);
  vec3 deep = haze(vec3(0, 0.35, 0)) * 0.35 + light * lamp * (0.06 + 0.10 * fbm(p * 0.8 + n.xz * 2.0 + eye.w * 0.05));
  // Light from below follows the crests.
  deep += light * lamp * smoothstep(0.02, 0.30, at.y) * 0.5 * (1.0 - fate.z);
  vec3 c = mix(deep, mirror, fresnel);
  c += light * pow(max(dot(n, normalize(normalize(l) + v)), 0.0), 260.0) * lamp * 9.0;
  float foam = smoothstep(0.42, 0.85, at.y + 0.5 * fbm(p * 2.6 + eye.w * 0.2)) * fate.y;
  c = mix(c, vec3(0.06, 0.08, 0.12) * (1.0 + 2.0 * fate.w) + light * lamp * 0.4, foam * 0.55 / (1.0 + far * 0.03));
  // The hollow below the collapsed seed glows.
  c += vec3(1.0, 0.30, 0.06) * fate.z * exp(-r * r * 0.35) * (0.10 + 0.5 * pow(value(vec2(atan(p.y, p.x) * 5.0, at.y * 3.0 - eye.w * 2.0)), 3.0));
  color = vec4(fog(c, eye.xyz, at), 1);
}
)";

// Bolts and rain. Thin quads which face the camera.

static const char streakSource[] = R"(
uniform int kind; // 0 bolts, 1 rain
uniform float mirrored;
out vec3 tint;
out float across;
vec3 path(int n, int epoch, float s) {
  float a = hash(n, epoch * 3 + 11) * 6.2831853, r = 3.0 + 8.0 * hash(n, epoch * 3 + 12);
  vec3 from = Seed, to = vec3(cos(a) * r, 0.0, sin(a) * r);
  if (n % 3 == 0) // from the clouds
    from = vec3(cos(a + 1.0) * 5.0, 17.0, sin(a + 1.0) * 5.0), to = n == 0 ? Seed : to * 2.2;
  float k = s * 10.0, m = s * 29.0;
  int i = int(floor(k)), j = int(floor(m));
  vec3 rough = mix(vec3(hash(n * 64 + i, epoch), hash(n * 64 + i, epoch + 1), hash(n * 64 + i, epoch + 2)),
                   vec3(hash(n * 64 + i + 1, epoch), hash(n * 64 + i + 1, epoch + 1), hash(n * 64 + i + 1, epoch + 2)), fract(k)) - 0.5;
  vec3 small = vec3(hash(n * 99 + j, epoch + 5), hash(n * 99 + j, epoch + 6), hash(n * 99 + j, epoch + 7)) - 0.5;
  return mix(from, to, s) + (rough * 0.27 + small * 0.10) * length(to - from) * sqrt(max(0.0, s * (1.0 - s))) * 1.6;
}
void main() {
  const ivec2 corners[6] = ivec2[6](ivec2(0, 0), ivec2(1, 0), ivec2(0, 1), ivec2(0, 1), ivec2(1, 0), ivec2(1, 1));
  ivec2 k = corners[gl_VertexID % 6];
  int n = gl_InstanceID;
  vec3 a, b;
  float wide;
  if (kind == 0) {
    int epoch = int(focus.w) / 7 + n * 131;
    float s = float(gl_VertexID / 6), live = step(hash(n, epoch), 0.42), fade = 1.0 - float(int(focus.w) % 7) / 9.0;
    a = path(n, epoch, s / 30.0);
    b = path(n, epoch, (s + 1.0) / 30.0);
    wide = 0.034 * live * fate.y;
    tint = vec3(0.60, 0.72, 1.0) * 4.5 * fade * fate.y;
  } else {
    vec3 cell = vec3(hash(n, 1), hash(n, 2), hash(n, 3));
    float fall = fract(cell.y - eye.w * (0.9 + 0.3 * cell.z));
    a = vec3(cell.x * 34.0 - 17.0, fall * 15.0, cell.z * 34.0 - 17.0);
    b = a + vec3(0.10, 0.75, 0.04);
    wide = 0.010 * fate.y;
    tint = vec3(0.16, 0.20, 0.30) * (0.5 + 2.5 * fate.w) * fate.y;
  }
  vec3 from = eye.xyz * vec3(1, mirrored, 1);
  vec3 side = normalize(cross(b - a, from - a) + 1e-6);
  across = float(k.x) * 2.0 - 1.0;
  vec3 p = (k.y == 0 ? a : b) + side * across * wide * (kind == 0 ? 1.6 : 1.0);
  gl_Position = view * vec4(p.x, p.y * mirrored, p.z, 1);
  if (wide == 0.0)
    gl_Position = vec4(2, 2, 2, 1);
}
)";

static const char streakColor[] = R"(
in vec3 tint;
in float across;
out vec4 color;
void main() { color = vec4(tint * pow(max(0.0, 1.0 - abs(across)), 2.0), 1); }
)";

// The collapsed seed, a black ball with a disk of hot gas.

static const char diskSource[] = R"(
uniform float mirrored;
uniform int kind; // 0 ball, 1 disk
out vec3 at;
out vec2 local;
void main() {
  const ivec2 corners[6] = ivec2[6](ivec2(0, 0), ivec2(1, 0), ivec2(0, 1), ivec2(0, 1), ivec2(1, 0), ivec2(1, 1));
  ivec2 k = corners[gl_VertexID % 6];
  if (kind == 0) {
    vec3 from = eye.xyz * vec3(1, mirrored, 1), f = normalize(from - Seed), s = normalize(cross(vec3(0, 1, 0), f));
    local = vec2(k) * 2.0 - 1.0;
    at = Seed + (s * local.x + cross(f, s) * local.y) * 0.95 * fate.z;
  } else {
    float a = float(gl_VertexID / 6 + k.x) * 6.2831853 / 120.0;
    vec3 x = normalize(cross(DiskAxis, vec3(0, 0, 1))), z = cross(x, DiskAxis);
    local = vec2(a, mix(1.15, 5.6, float(k.y)));
    at = Seed + (x * cos(a) + z * sin(a)) * local.y * fate.z;
  }
  gl_Position = view * vec4(at.x, at.y * mirrored, at.z, 1);
}
)";

static const char diskColor[] = R"(
uniform int kind;
uniform float mirrored;
in vec3 at;
in vec2 local;
out vec4 color;
void main() {
  if (mirrored < 0.0 && at.y < 0.0)
    discard;
  if (kind == 0) {
    if (dot(local, local) > 1.0)
      discard;
    color = vec4(0, 0, 0, 1);
    return;
  }
  float r = local.y, gas = 0.0;
  // The inside turns faster, which would wind the gas up forever. Two layers take turns instead.
  for (int i = 0; i < 2; ++i) {
    float age = fract(eye.w / 7.0 + 0.5 * float(i)), a = local.x + (age * 7.0 + 2.0) * 3.2 / (r * sqrt(r)) + float(i) * 2.0;
    vec2 q = vec2(cos(a), sin(a)) * 2.6; // around the circle without a seam
    gas += (1.0 - abs(2.0 * age - 1.0)) *
           (fbm(q + vec2(r * 2.6, -r * 1.9)) * 0.65 + 0.35 * value(vec2(r * 11.0, 3.0) + q * 0.7));
  }
  float body = smoothstep(1.15, 1.45, r) * smoothstep(5.6, 2.4, r);
  vec3 way = cross(DiskAxis, normalize(at - Seed));
  float beam = pow(1.0 + 0.55 * dot(way, normalize(eye.xyz - at)), 3.0); // brighter where it approaches
  float heat = clamp(1.9 / r, 0.0, 1.4);
  vec3 c = mix(vec3(0.85, 0.10, 0.02), vec3(1.0, 0.80, 0.50), heat * heat * 0.8) * (0.25 + 3.4 * heat * heat);
  float dense = body * smoothstep(0.22, 0.72, gas);
  color = vec4(c * dense * beam * 0.62, clamp(dense * 1.2, 0.0, 0.92) * fate.z); // premultiplied
}
)";

// Afterwards.

static const char resolveSource[] = R"(
uniform sampler2DMS drawn;
out vec4 color;
void main() {
  ivec2 p = ivec2(gl_FragCoord.xy);
  color = 0.25 * (texelFetch(drawn, p, 0) + texelFetch(drawn, p, 1) +
                  texelFetch(drawn, p, 2) + texelFetch(drawn, p, 3));
}
)";

static const char trailSource[] = R"(
uniform sampler2D drawn, last;
out vec4 color;
void main() {
  vec2 uv = gl_FragCoord.xy / vec2(640, 360);
  vec3 c = clamp(texture(drawn, uv).rgb, 0.0, 24.0);
  float bright = max(c.r, max(c.g, c.b));
  c *= smoothstep(0.55, 1.6, bright);
  vec3 before = texelFetch(last, ivec2(gl_FragCoord.xy), 0).rgb;
  color = vec4(max(c, before * 0.90 - 0.0015), 1);
}
)";

static const char blurSource[] = R"(
uniform sampler2D drawn;
uniform vec4 reach; // texel of the source, texel of the target
uniform float gain;
out vec4 color;
void main() {
  vec2 uv = gl_FragCoord.xy * reach.zw, d = reach.xy;
  vec3 c = texture(drawn, uv).rgb * 4.0;
  c += (texture(drawn, uv + d * vec2(1, 0)).rgb + texture(drawn, uv - d * vec2(1, 0)).rgb +
        texture(drawn, uv + d * vec2(0, 1)).rgb + texture(drawn, uv - d * vec2(0, 1)).rgb) * 2.0;
  c += texture(drawn, uv + d).rgb + texture(drawn, uv - d).rgb + texture(drawn, uv + d * vec2(1, -1)).rgb +
       texture(drawn, uv + d * vec2(-1, 1)).rgb;
  color = vec4(c / 16.0 * gain, 1);
}
)";

// The last pass writes rows from the top and swaps red and blue. Its bytes are
// then those of a DRM XRGB8888 framebuffer, and can be read straight into one.
static const char finishSource[] = R"(
uniform sampler2D drawn, last, glow, caption;
out vec4 color;
vec3 film(vec3 x) { return clamp(x * (2.51 * x + 0.03) / (x * (2.43 * x + 0.59) + 0.14), 0.0, 1.0); }
void main() {
  vec2 pixel = vec2(gl_FragCoord.x, 720.0 - gl_FragCoord.y), uv = pixel / vec2(1280, 720);
  vec2 wide = vec2(16.0 / 9.0, 1), d = (uv - focus.xy) * wide;
  float r = max(length(d), 1e-4), ball = focus.z * 0.95 * fate.z, halo = 0.0, edge = 0.0;
  if (fate.z > 0.0) {
    // Bend light around the ball, but leave what crosses in front of it.
    float ring = ball * 1.4, bend = ring * ring / max(r, ball * 0.5) * smoothstep(0.75, 0.2, r);
    uv = focus.xy + d / r * (r - bend) / wide;
    edge = ball * 1.98; // where the bent ball ends
    halo = exp(-pow((r / max(edge, 1e-4) - 1.0) * 34.0, 2.0)) * fate.z;
    uv = 1.0 - abs(1.0 - abs(uv)); // reflect at the borders
  }
  vec2 split = (uv - 0.5) * dot(uv - 0.5, uv - 0.5) * 0.006;
  vec3 c = vec3(texture(drawn, uv + split).r, texture(drawn, uv).g, texture(drawn, uv - split).b);
  c = min(c, 24.0);
  c += texture(last, uv).rgb * 0.10 + texture(glow, uv).rgb * 0.17;
  // Shafts of light from the seed.
  vec3 shaft = vec3(0);
  float dither = hash(int(pixel.x), int(pixel.y));
  for (int i = 0; i < 24; ++i)
    shaft += texture(glow, mix(uv, focus.xy, (float(i) + dither) / 26.0)).rgb * (1.0 - float(i) / 30.0);
  c += shaft / 24.0 * (0.11 + 0.05 * fate.x) * (1.0 - 0.6 * fate.z);
  c *= mix(1.0, smoothstep(edge * 0.94, edge, r), fate.z);
  c += vec3(1.0, 0.66, 0.34) * halo * 1.3 + tone() * fate.w * 0.05;
  vec2 corner = pixel / vec2(1280, 720) - 0.5;
  c *= 1.0 - 0.85 * dot(corner, corner);
  c = film(c * 1.05);
  c = pow(c, vec3(1.0 / 2.2));
  c = mix(vec3(dot(c, vec3(0.3, 0.6, 0.1))), c, 1.08);
  // Two pixels for each one of the caption, with a shadow.
  ivec2 text = ivec2(pixel.x - 40.0, pixel.y - 34.0) / 2;
  text.y = 31 - text.y;
  if (pixel.x >= 40.0 && text.x < 512 && text.y >= 0 && pixel.y >= 34.0) {
    float ink = texelFetch(caption, text, 0).r;
    float shade = texelFetch(caption, max(text - 1, 0), 0).r;
    c = mix(c * (1.0 - 0.6 * step(0.1, shade)), vec3(0.93, 0.96, 1.0), ink);
  }
  c += (hash(int(pixel.x) + int(focus.w) * 71, int(pixel.y)) - 0.5) / 110.0;
  color = vec4(clamp(c, 0.0, 1.0).bgr, 1);
}
)";
