// A wave simulation whose state can be forked with its virtual machine.
//
//   nvcc -std=c++20 -O2 -arch=native --cudart shared fork.cu -lcublas -o fork
//   ./fork                          run and verify a short simulation
//   ./fork --serve DIR [--paused]   simulate until DIR/command says otherwise
//
// The field, a ring of nodes linked by pointers which a kernel generated, and
// the per-cell gains live on the GPU. The random generator, the choice of the
// current buffer and an independent copy of everything live in CPU memory.
// All arithmetic is exact. A fork has to preserve both sides to stay correct,
// and equal commands give equal digests in a VM, its forks and a native run.
//
// Write "SEQUENCE VERB ARGUMENTS" to DIR/command by an atomic rename. The
// answer with the same sequence appears in DIR/reply as one line of JSON.
//   pause | run | step N | check | picture
//   tune OFFSET COUNT VALUE         cudaMemcpy into the gains
//   scale FACTOR                    cuBLAS on the gains, FACTOR is an integer
//   splash X Y RADIUS HEIGHT        a kernel that nothing else launches
#include <cublas_v2.h>
#include <cuda_runtime.h>

#include <unistd.h>

#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using u32 = uint32_t;
using u64 = uint64_t;

constexpr int Width = 2048, Height = 1024, Cells = Width * Height; // 8 MiB per buffer
constexpr int Nodes = 1 << 17, Riders = 256;                       // 2 MiB of nodes
constexpr int Gains = Cells / 4;                                   // one 2 MiB page
constexpr int Probe = 64, Traces = 256;
constexpr int DotSize = 256; // Short enough for an exact float sum.

struct Node {
  Node *next;
  int cell, visits;
};
static_assert(sizeof(Node) == 16);

__constant__ int coupling;
__device__ u64 stepsOnDevice;

// The same rules run in kernels and on the CPU copy. Unsigned sums may wrap.
__host__ __device__ inline int successor(int i) {
  return (u32(i) * 1664525u + 1013904223u) & (Nodes - 1); // one ring through every node
}
__host__ __device__ inline int cellOf(int i) {
  return i * (Cells / Nodes) + ((u32(i) * 2654435761u) >> 28);
}
__host__ __device__ inline int waveAt(const int *now, int before, int x, int y, int shift) {
  const int at = y * Width + x;
  u32 around = (x ? now[at - 1] : 0) + u32(x + 1 < Width ? now[at + 1] : 0) +
               u32(y ? now[at - Width] : 0) + u32(y + 1 < Height ? now[at + Width] : 0);
  int bend = int(around - 4u * u32(now[at]));
  return int(2u * u32(now[at]) - u32(before) + u32((bend + (1 << (shift - 1))) >> shift));
}
__host__ __device__ inline int splashAt(float gain, int dx, int dy, int radius, int height) {
  long long inside = (long long)radius * radius - (long long)dx * dx - (long long)dy * dy;
  return inside <= 0 ? 0 : int((long long)height * int(gain) * inside / ((long long)radius * radius));
}

__global__ void connect(Node *nodes, Node **cursors) {
  int i = blockIdx.x * blockDim.x + threadIdx.x;
  nodes[i] = {nodes + successor(i), cellOf(i), 0};
  if (i < Riders)
    cursors[i] = nodes + i * (Nodes / Riders);
}

// Every rider follows its pointer to the next node and disturbs one cell.
// The ring is a permutation, so riders never meet.
__global__ void ride(Node **cursors, int *now, int height) {
  int rider = threadIdx.x;
  Node *node = cursors[rider];
  now[node->cell] += rider & 1 ? -height : height;
  ++node->visits;
  cursors[rider] = node->next;
  if (!rider)
    ++stepsOnDevice;
}

__global__ void wave(int *before, const int *now) {
  int x = blockIdx.x * blockDim.x + threadIdx.x, y = blockIdx.y * blockDim.y + threadIdx.y;
  int &cell = before[y * Width + x];
  cell = waveAt(now, cell, x, y, coupling);
}

__global__ void splash(int *now, const float *gains, int cx, int cy, int radius, int height) {
  int x = blockIdx.x * blockDim.x + threadIdx.x, y = blockIdx.y * blockDim.y + threadIdx.y;
  int at = y * Width + x;
  now[at] += splashAt(gains[at / 4], x - cx, y - cy, radius, height);
}

static void check(cudaError_t status, const char *what) {
  if (status != cudaSuccess)
    throw std::runtime_error(std::string(what) + " failed with " + cudaGetErrorName(status));
}
static void check(cublasStatus_t status, const char *what) {
  if (status != CUBLAS_STATUS_SUCCESS)
    throw std::runtime_error(std::string(what) + " failed with " + cublasGetStatusName(status));
}
#define CHECK(expr) check((expr), #expr)

struct Digest {
  u64 value = 0xcbf29ce484222325ULL;
  void add(u64 word) {
    value = (value ^ word) * 0x100000001b3ULL;
    value ^= value >> 29;
  }
  void add(const std::vector<int> &words) {
    for (int word : words)
      add(u32(word));
  }
  std::string text() const {
    char out[17];
    std::snprintf(out, sizeof out, "%016llx", (unsigned long long)value);
    return out;
  }
};

struct Checked {
  std::string state, cpu; // Digests of device memory without raw addresses, and of CPU state.
  u64 mismatches = 0;
  Node *pointer = nullptr; // Read from device memory, where a kernel wrote it.
  float dot = 0;
};

class Simulation {
public:
  int steps = 0;
  u64 launches = 0, allocated = 0;
  double gpuMs = 0; // between device events
  Node *nodes;

  Simulation() : random(20240607) {
    CHECK(cudaSetDevice(0));
    now = allocate<int>(Cells);
    before = allocate<int>(Cells);
    nodes = allocate<Node>(Nodes);
    gains = allocate<float>(Gains);
    cursors = allocate<Node *>(Riders);
    traces = allocate<int>(Traces * Probe);
    CHECK(cudaStreamCreateWithFlags(&compute, cudaStreamNonBlocking));
    CHECK(cudaStreamCreate(&copies));
    CHECK(cudaEventCreate(&begin));
    CHECK(cudaEventCreate(&done));
    CHECK(cublasCreate(&blas));
    CHECK(cublasSetStream(blas, compute));

    const int shift = 2;
    CHECK(cudaMemcpyToSymbol(coupling, &shift, sizeof shift));
    CHECK(cudaMemsetAsync(now, 0, Cells * sizeof(int), compute));
    CHECK(cudaMemcpyAsync(before, now, Cells * sizeof(int), cudaMemcpyDeviceToDevice, compute));
    CHECK(cudaMemsetAsync(traces, 0, Traces * Probe * sizeof(int), compute));
    cpuGains.resize(Gains);
    for (int i = 0; i < Gains; ++i)
      cpuGains[i] = float(i % 97 + 1);
    CHECK(cudaMemcpyAsync(gains, cpuGains.data(), Gains * sizeof(float), cudaMemcpyHostToDevice, compute));
    connect<<<Nodes / 256, 256, 0, compute>>>(nodes, cursors);
    launched();
    CHECK(cudaStreamSynchronize(compute));

    cpuNow.resize(Cells);
    cpuBefore.resize(Cells);
    cpuTraces.resize(Traces * Probe);
    cpuVisits.resize(Nodes);
    for (int i = 0; i < Riders; ++i)
      cpuCursors.push_back(i * (Nodes / Riders));
  }

  void step() {
    const int height = (1 << 20) + int(random() % (1 << 20));
    CHECK(cudaEventRecord(begin, compute));
    ride<<<1, Riders, 0, compute>>>(cursors, now, height);
    launched();
    wave<<<dim3(Width / 64, Height / 8), dim3(64, 8), 0, compute>>>(before, now);
    launched();
    CHECK(cudaEventRecord(done, compute));
    std::swap(now, before);

    // Another stream waits for the kernels, then keeps a trace of one place.
    const int slot = steps % Traces * Probe, place = Height / 2 * Width + Width / 2;
    int probe[Probe];
    CHECK(cudaStreamWaitEvent(copies, done, 0));
    CHECK(cudaMemcpyAsync(traces + slot, now + place, sizeof probe, cudaMemcpyDeviceToDevice, copies));
    CHECK(cudaMemcpyAsync(probe, traces + slot, sizeof probe, cudaMemcpyDeviceToHost, copies));
    CHECK(cudaStreamSynchronize(copies));
    float ms;
    CHECK(cudaEventSynchronize(done));
    CHECK(cudaEventElapsedTime(&ms, begin, done));
    gpuMs += ms;

    for (int i = 0; i < Riders; ++i) {
      int &cell = cpuNow[cellOf(cpuCursors[i])];
      cell = int(u32(cell) + u32(i & 1 ? -height : height));
      ++cpuVisits[cpuCursors[i]];
      cpuCursors[i] = successor(cpuCursors[i]);
    }
    for (int y = 0; y < Height; ++y)
      for (int x = 0; x < Width; ++x)
        cpuBefore[y * Width + x] = waveAt(cpuNow.data(), cpuBefore[y * Width + x], x, y, 2);
    std::swap(cpuNow, cpuBefore);
    std::memcpy(&cpuTraces[slot], &cpuNow[place], sizeof probe);
    ++steps;
    if (std::memcmp(probe, &cpuTraces[slot], sizeof probe))
      throw std::runtime_error("the GPU left the expected trajectory at step " + std::to_string(steps));
  }

  // The size of this write is known before it runs, unlike that of a kernel.
  void tune(int offset, int count, float value) {
    if (offset < DotSize || count < 1 || count > Gains - offset || value != int(value))
      throw std::invalid_argument("tune arguments are out of range");
    std::vector<float> patch(count, value);
    CHECK(cudaMemcpy(gains + offset, patch.data(), count * sizeof(float), cudaMemcpyHostToDevice));
    std::copy(patch.begin(), patch.end(), cpuGains.begin() + offset);
  }

  void scale(float factor) {
    if (factor != int(factor) || factor < 1 || factor > 8)
      throw std::invalid_argument("scale by an integer from 1 to 8");
    CHECK(cublasSscal(blas, Gains, &factor, gains, 1));
    CHECK(cudaStreamSynchronize(compute));
    for (float &gain : cpuGains)
      gain *= factor;
  }

  void drop(int cx, int cy, int radius, int height) {
    if (radius < 1 || radius > Height)
      throw std::invalid_argument("splash radius is out of range");
    splash<<<dim3(Width / 64, Height / 8), dim3(64, 8), 0, compute>>>(now, gains, cx, cy, radius, height);
    launched();
    CHECK(cudaStreamSynchronize(compute));
    for (int y = 0; y < Height; ++y)
      for (int x = 0; x < Width; ++x) {
        int &cell = cpuNow[y * Width + x];
        cell = int(u32(cell) + u32(splashAt(cpuGains[(y * Width + x) / 4], x - cx, y - cy, radius, height)));
      }
  }

  // Only reads device memory. Compares every byte with the CPU's expectation.
  Checked verify() {
    Checked out;
    Digest device;
    auto compare = [&](const auto &actual, const auto &expected) {
      for (size_t i = 0; i < actual.size(); ++i)
        out.mismatches += actual[i] != expected[i];
    };
    for (auto [source, expected] : {std::pair(now, &cpuNow), std::pair(before, &cpuBefore)}) {
      auto actual = download(source, Cells);
      compare(actual, *expected);
      device.add(actual);
    }
    auto actualTraces = download(traces, Traces * Probe);
    compare(actualTraces, cpuTraces);
    device.add(actualTraces);
    auto actualGains = download(gains, Gains);
    compare(actualGains, cpuGains);
    for (float gain : actualGains)
      device.add(u64(gain));
    auto ring = download(nodes, Nodes);
    for (int i = 0; i < Nodes; ++i) {
      const auto next = ring[i].next - nodes;
      out.mismatches += next != successor(i) || ring[i].cell != cellOf(i) || ring[i].visits != cpuVisits[i];
      device.add(u64(next));
      device.add(u64(ring[i].cell) << 32 | u32(ring[i].visits));
    }
    auto riders = download(cursors, Riders);
    for (int i = 0; i < Riders; ++i) {
      out.mismatches += riders[i] != nodes + cpuCursors[i];
      device.add(u64(riders[i] - nodes));
    }
    u64 count;
    CHECK(cudaMemcpyFromSymbol(&count, stepsOnDevice, sizeof count));
    out.mismatches += count != u64(steps);
    device.add(count);

    float expected = 0;
    for (int i = 0; i < DotSize; ++i)
      expected += cpuGains[i] * cpuGains[i];
    CHECK(cublasSdot(blas, DotSize, gains, 1, gains, 1, &out.dot));
    out.mismatches += out.dot != expected;

    out.pointer = riders[0];
    out.state = device.text();
    std::ostringstream generator;
    generator << random << ' ' << steps;
    Digest cpu;
    for (unsigned char c : generator.str())
      cpu.add(c);
    cpu.add(cpuNow);
    cpu.add(cpuVisits);
    out.cpu = cpu.text();
    return out;
  }

  void picture(const std::string &path) {
    auto field = download(now, Cells);
    std::string pixels;
    for (int y = 0; y < Height; y += 2)
      for (int x = 0; x < Width; x += 2) {
        double v = field[y * Width + x];
        v /= std::abs(v) + 1.5e6;
        const double warm = v > 0 ? v : 0, cool = v < 0 ? -v : 0;
        pixels += char(12 + 240 * warm);
        pixels += char(18 + 150 * warm + 130 * cool);
        pixels += char(34 + 40 * warm + 215 * cool);
      }
    std::ofstream out(path, std::ios::binary);
    out << "P6\n" << Width / 2 << ' ' << Height / 2 << "\n255\n" << pixels;
    if (!out.flush())
      throw std::runtime_error("cannot write the picture");
  }

private:
  template <class T> T *allocate(size_t count) {
    void *out;
    CHECK(cudaMalloc(&out, count * sizeof(T)));
    allocated += count * sizeof(T);
    return static_cast<T *>(out);
  }
  template <class T> std::vector<T> download(const T *source, size_t count) {
    std::vector<T> out(count);
    CHECK(cudaMemcpyAsync(out.data(), source, count * sizeof(T), cudaMemcpyDeviceToHost, copies));
    CHECK(cudaStreamSynchronize(copies));
    return out;
  }
  void launched() {
    CHECK(cudaGetLastError());
    ++launches;
  }

  int *now, *before, *traces;
  float *gains;
  Node **cursors;
  cudaStream_t compute, copies;
  cudaEvent_t begin, done;
  cublasHandle_t blas;

  std::mt19937_64 random;
  std::vector<int> cpuNow, cpuBefore, cpuTraces, cpuVisits, cpuCursors;
  std::vector<float> cpuGains;
};

class Service {
public:
  Service(std::string directory, bool paused) : directory(std::move(directory)), running(!paused) {
    std::random_device entropy;
    Digest digest;
    for (int i = 0; i < 4; ++i)
      digest.add(entropy());
    nonce = digest.text(); // Proves that a fork continues this very process.
  }

  int loop() {
    reply(0, "ready", "", 0);
    for (;;) {
      std::ifstream file(directory + "/command");
      u64 sequence = 0;
      std::string verb;
      if (file >> sequence >> verb && sequence > last) {
        last = sequence;
        std::string error;
        const auto start = std::chrono::steady_clock::now();
        bool fatal = false;
        try {
          run(verb, file);
          if (checked.mismatches)
            error = std::to_string(checked.mismatches) + " values differ from the CPU copy";
        } catch (const std::invalid_argument &e) {
          error = e.what();
        } catch (const std::exception &e) {
          error = e.what();
          fatal = true;
        }
        const std::chrono::duration<double, std::milli> ms = std::chrono::steady_clock::now() - start;
        reply(sequence, verb, error, ms.count());
        checked = {};
        if (fatal)
          return 1;
      } else if (running) {
        simulation.step();
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
      } else {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
      }
    }
  }

private:
  void run(const std::string &verb, std::istream &in) {
    auto number = [&] {
      int value;
      if (!(in >> value))
        throw std::invalid_argument(verb + " needs another integer");
      return value;
    };
    if (verb == "pause") {
      running = false;
    } else if (verb == "run") {
      running = true;
    } else if (verb == "step") {
      for (int i = number(); i > 0; --i)
        simulation.step();
    } else if (verb == "check") {
      checked = simulation.verify();
    } else if (verb == "picture") {
      simulation.picture(directory + "/field.ppm");
    } else if (verb == "tune") {
      int offset = number(), count = number(), value = number();
      simulation.tune(offset, count, float(value));
    } else if (verb == "scale") {
      simulation.scale(float(number()));
    } else if (verb == "splash") {
      int x = number(), y = number(), radius = number(), height = number();
      simulation.drop(x, y, radius, height);
    } else {
      throw std::invalid_argument("unknown verb " + verb);
    }
  }

  void reply(u64 sequence, const std::string &verb, const std::string &error, double ms) {
    const std::string path = directory + "/reply";
    {
      std::ofstream out(path + ".new");
      // Verbs and errors can repeat input. Keep the line valid JSON.
      out << "{\"seq\":" << sequence << ",\"ok\":" << (error.empty() ? "true" : "false")
          << ",\"verb\":" << std::quoted(clean(verb)) << ",\"error\":" << std::quoted(clean(error))
          << ",\"pid\":" << getpid() << ",\"nonce\":\"" << nonce << "\",\"running\":"
          << (running ? "true" : "false") << ",\"steps\":" << simulation.steps
          << ",\"launches\":" << simulation.launches << ",\"allocated\":" << simulation.allocated
          << ",\"nodes\":" << u64(simulation.nodes) << ",\"pointer\":" << u64(checked.pointer)
          << ",\"state\":\"" << checked.state << "\",\"cpu\":\"" << checked.cpu
          << "\",\"mismatches\":" << checked.mismatches << ",\"dot\":" << checked.dot
          << ",\"gpu_ms\":" << simulation.gpuMs << ",\"ms\":" << ms << "}\n";
      if (!out.flush())
        throw std::runtime_error("cannot write " + path);
    }
    if (std::rename((path + ".new").c_str(), path.c_str()))
      throw std::runtime_error("cannot publish " + path);
    if (!error.empty())
      std::cerr << verb << ": " << error << std::endl;
  }
  static std::string clean(std::string text) {
    for (char &c : text)
      if (c < ' ' || c > '~')
        c = '?';
    return text;
  }

  std::string directory, nonce;
  bool running;
  u64 last = 0;
  Checked checked;
  Simulation simulation;
};

static int demo() {
  Simulation simulation;
  auto verified = [&](const char *what) {
    auto result = simulation.verify();
    std::printf("%-34s step %3d  state %s  %llu mismatches\n", what, simulation.steps,
                result.state.c_str(), (unsigned long long)result.mismatches);
    return !result.mismatches;
  };
  for (int i = 0; i < 60; ++i)
    simulation.step();
  bool ok = verified("riders followed GPU pointers");
  simulation.tune(4096, 1024, 40);
  simulation.scale(2);
  ok &= verified("cudaMemcpy and cuBLAS wrote gains");
  simulation.drop(700, 400, 120, 40000);
  for (int i = 0; i < 40; ++i)
    simulation.step();
  ok &= verified("splash used the new gains");
  std::printf("%.1f MiB on the device, %llu kernels, %.2f ms on the GPU\n", simulation.allocated / 1048576.0,
              (unsigned long long)simulation.launches, simulation.gpuMs);
  return !ok;
}

int main(int argc, char **argv) try {
  if (argc == 1)
    return demo();
  const bool paused = argc == 4 && !std::strcmp(argv[3], "--paused");
  if (std::strcmp(argv[1], "--serve") || (argc != 3 && !paused)) {
    std::cerr << "Usage: fork [--serve DIR [--paused]]\n";
    return 2;
  }
  // As a machine's main process this is PID 1 of its namespace, which ignores
  // signals that have no handler.
  for (int number : {SIGTERM, SIGINT})
    std::signal(number, [](int) { _exit(0); });
  return Service(argv[2], paused).loop();
} catch (const std::exception &e) {
  std::cerr << "fork: " << e.what() << std::endl;
  return 1;
}
