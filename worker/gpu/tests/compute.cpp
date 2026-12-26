// Exercises Compute on the real GPU. Built and run by compute.sh. Checkpoints
// are restored in new processes, as for a VM. The parent never touches CUDA.
#include "../host/compute.hpp"
#include <cmath>
#include <cstdio>
#include <fstream>
#include <functional>
#include <iterator>
#include <sys/wait.h>

using namespace vx;
namespace {
int failures = 0;
#define CHECK(x) \
  do { \
    if (!(x)) { \
      printf("  FAILED %s:%d: %s\n", __FILE__, __LINE__, #x); \
      ++failures; \
    } \
  } while (0)

std::string dir;
std::string point(const char *name) { return dir + "/" + name; }
constexpr u64 Limit = 256ULL << 20;

Bytes file(const std::string &name) {
  std::ifstream f(dir + "/" + name, std::ios::binary);
  valid(f.is_open(), name.c_str());
  return Bytes((std::istreambuf_iterator<char>(f)), {});
}

struct Session : Compute {
  explicit Session(u32 slot = 0, u64 limit = Limit, int pool = -1)
      : Compute(slot, pool, limit) {}

  Bytes call(Op op, const Packet &p = {}) {
    Reader in(p.data);
    Packet out;
    dispatch(op, in, out);
    return out.data;
  }
  // CUDA_SUCCESS, the thrown CUresult, or -1 for a malformed request.
  int status(Op op, const Packet &p = {}) {
    try {
      call(op, p);
      return 0;
    } catch (CUresult r) {
      return r;
    } catch (const std::invalid_argument &) {
      return -1;
    }
  }
  template <class T = u64> T get(Op op, const Packet &p = {}) {
    auto data = call(op, p);
    Reader r(data);
    T value = r.value<T>();
    return value;
  }
  template <class T> void put(u64 dst, const std::vector<T> &v) {
    call(Op::Upload, Packet{}.put(dst).raw(v.data(), v.size() * sizeof(T)));
  }
  template <class T> std::vector<T> read(u64 src, size_t n) {
    auto data = call(Op::Download, Packet{}.put(src).put(n * sizeof(T)));
    std::vector<T> v(n);
    CHECK(data.size() == n * sizeof(T));
    memcpy(v.data(), data.data(), data.size());
    return v;
  }
  u64 alloc(u64 n) { return get(Op::New, Packet{}.put(n)); }
  u64 module(const std::string &name) {
    return get(Op::Load, Packet{file(name)});
  }
  u64 function(u64 m, const char *name) {
    return get(Op::Function, Packet{}.put(m).text(name));
  }
  std::pair<u64, u64> global(u64 m, const char *name) {
    auto data = call(Op::Global, Packet{}.put(m).text(name));
    Reader r(data);
    u64 ptr = r.get();
    return {ptr, r.get()};
  }
  static Packet launch(u64 f, u32 blocks = 1, u32 threads = 1, u64 stream = 0) {
    return Packet{}.put(f).u(blocks).u(1).u(1).u(threads).u(1).u(1).u(0).put(stream);
  }
  std::vector<int> mutate(u64 f, u64 out) {
    call(Op::Launch, launch(f).put(out));
    return read<int>(out, 8);
  }
};

// Why f fails, or nothing.
std::string refusal(const std::function<void()> &f) {
  try {
    f();
  } catch (const std::invalid_argument &e) {
    return e.what();
  } catch (CUresult r) {
    return "CUDA " + std::to_string(r);
  }
  return "";
}

void memoryOps() {
  Session s;
  auto info = s.call(Op::Info);
  Reader r(info);
  auto name = r.text();
  CHECK(!name.empty() && r.get() == Limit);
  CHECK(r.data.size() == 12 * 4 + 16);
  CHECK(s.get<u32>(Op::DriverVersion) >= 13000);
  CHECK(s.get<u32>(Op::Attribute, Packet{}.u(CU_DEVICE_ATTRIBUTE_WARP_SIZE)) == 32);
  CHECK(!s.get<u32>(Op::Attribute, Packet{}.u(CU_DEVICE_ATTRIBUTE_MANAGED_MEMORY)));
  CHECK(s.status(Op::Attribute, Packet{}.u(99999)) == CUDA_ERROR_INVALID_VALUE);

  u64 p = s.alloc(4096), q = s.alloc(3 * MiB);
  CHECK(p >= Base && p < Base + Arena);
  s.call(Op::Fill, Packet{}.put(p).put(1024).u(4).u(0x01020304));
  s.call(Op::Fill, Packet{}.put(p + 2).put(3).u(2).u(0xabcd));
  s.call(Op::Fill, Packet{}.put(p + 9).put(1).u(1).u(0xff));
  auto v = s.read<u32>(p, 3);
  CHECK(v[0] == 0xabcd0304 && v[1] == 0xabcdabcd && v[2] == 0x0102ff04);
  s.call(Op::Copy, Packet{}.put(q + 3 * MiB - 4096).put(p).put(4096));
  CHECK(s.read<u32>(q + 3 * MiB - 4096, 1024)[1023] == 0x01020304);
  std::vector<Byte> big(3 * MiB);
  for (size_t i = 0; i < big.size(); ++i)
    big[i] = i * 31 >> 4;
  s.put(q, big);
  CHECK(s.read<Byte>(q, big.size()) == big);

  const int bad = CUDA_ERROR_INVALID_VALUE;
  CHECK(s.status(Op::Fill, Packet{}.put(p).put(1025).u(4).u(0)) == bad);
  CHECK(s.status(Op::Fill, Packet{}.put(p).put(1ULL << 63).u(4).u(0)) == bad);
  CHECK(s.status(Op::Fill, Packet{}.put(p + 1).put(1).u(4).u(0)) == bad);
  CHECK(s.status(Op::Fill, Packet{}.put(p).put(1).u(3).u(0)) == bad);
  CHECK(s.status(Op::Upload, Packet{}.put(p + 4095).raw("ab", 2)) == bad);
  CHECK(s.status(Op::Download, Packet{}.put(p - 1).put(1)) == bad);
  CHECK(s.status(Op::Download, Packet{}.put(0x1000).put(8)) == bad);
  CHECK(s.status(Op::Download, Packet{}.put(q).put(Transfer + 1ULL)) == -1);
  CHECK(s.status(Op::Copy, Packet{}.put(p).put(q).put(UINT64_MAX)) == bad);
  CHECK(s.status(Op::Copy, Packet{}.put(p).put(q)) == -1);
  CHECK(s.status(Op::Free, Packet{}.put(p).put(0)) == -1);
  CHECK(s.status(Op::Free, Packet{}.put(p + 512)) == bad);
  CHECK(s.status(Op::New, Packet{}.put(0)) == bad);
  CHECK(s.status(Op::New, Packet{}.put(Limit)) == CUDA_ERROR_OUT_OF_MEMORY);
  CHECK(s.status(Op::New, Packet{}.put(UINT64_MAX)) == CUDA_ERROR_OUT_OF_MEMORY);
  auto m = s.call(Op::Memory);
  Reader mr(m);
  u64 free = mr.get();
  CHECK(free <= Limit - 3 * MiB - 4096 && mr.get() == Limit);
  CHECK(s.stats().allocated == 3 * MiB + 4096);
  s.call(Op::Free, Packet{}.put(p));
  CHECK(s.status(Op::Free, Packet{}.put(p)) == bad);
  CHECK(s.status(Op::Download, Packet{}.put(p).put(1)) == bad);
  CHECK(s.status(Op::Open) == -1 && s.status(Op::Gl) == -1);
}

void images() {
  for (auto name : {"kernels.cubin", "kernels.ptx", "sibling.cubin", "plain.fatbin",
                    "zstd.fatbin", "ptx-zstd.fatbin", "ptx-lz4.fatbin", "mixed.fatbin"}) {
    Session s;
    u64 used = s.stats().allocated;
    u64 m = s.module(name), out = s.alloc(64);
    auto counter = s.global(m, "counter"), hidden = s.global(m, "hidden");
    CHECK(counter.second == 4 && counter.first >= Base);
    auto v = s.mutate(s.function(m, "mutate"), out);
    std::vector<int> expected{5, 9, 30, 6, 6, 3};
    v.resize(6);
    if (v != expected)
      printf("  %s: %d %d %d %d %d %d\n", name, v[0], v[1], v[2], v[3], v[4], v[5]);
    CHECK(v == expected);
    CHECK(s.read<u64>(out + 24, 1)[0] == counter.first);
    CHECK(s.read<int>(counter.first, 1)[0] == 6 && s.read<int>(hidden.first, 1)[0] == 9);
    CHECK(s.global(m, "aligned").first % 4096 == 0);
    s.call(Op::Unload, Packet{}.put(m));
    s.call(Op::Free, Packet{}.put(out));
    CHECK(s.stats().allocated == used);
  }
  Session s;
  CHECK(s.status(Op::Load) == CUDA_ERROR_INVALID_IMAGE);
  CHECK(s.status(Op::Load, Packet{}.text("this is not PTX")) != 0);
  CHECK(s.status(Op::Load, Packet{file("old.fatbin")}) == CUDA_ERROR_NO_BINARY_FOR_GPU);
  CHECK(s.status(Op::Load, Packet{file("managed.cubin")}) == CUDA_ERROR_NOT_SUPPORTED);
  // Damaged containers must fail cleanly, not crash the backend.
  for (auto name : {"kernels.cubin", "zstd.fatbin", "ptx-lz4.fatbin"}) {
    auto whole = file(name);
    for (size_t n = 0; n < whole.size(); n += whole.size() / 23 + 1) {
      Bytes cut(whole.begin(), whole.begin() + n);
      CHECK(s.status(Op::Load, Packet{cut}) != 0);
    }
  }
  CHECK(!s.stats().allocated);
}

void modules() {
  Session s;
  u64 m = s.module("kernels.cubin"), n = s.module("kernels.cubin");
  u64 f = s.function(m, "mutate"), out = s.alloc(4096);
  CHECK(f == s.function(m, "mutate") && f != s.function(n, "mutate"));
  auto described = s.call(Op::Function, Packet{}.put(m).text("saxpy"));
  Reader r(described);
  u64 saxpy = r.get();
  CHECK(r.u() == 5);
  std::vector<u32> layout;
  while (!r.data.empty())
    layout.push_back(r.u());
  CHECK((layout == std::vector<u32>{0, 4, 8, 8, 16, 8, 24, 1, 28, 4}));

  // Two modules of one image have their own globals.
  s.mutate(f, out);
  CHECK(s.mutate(f, out)[0] == 6 && s.mutate(s.function(n, "mutate"), out)[0] == 5);
  auto counter = s.global(m, "counter").first, scale = s.global(m, "scale").first;
  s.put<int>(counter, {100});
  s.put<int>(scale, {5, 7});
  auto v = s.mutate(f, out);
  CHECK(v[0] == 100 && v[3] == 35 && v[4] == 101);
  s.call(Op::Fill, Packet{}.put(scale + 4).put(1).u(4).u(9));
  CHECK(s.mutate(f, out)[3] == 45);
  CHECK(s.read<int>(s.global(m, "zeroed").first, 3) == std::vector<int>(3));

  // Device code can dispatch through objects and stored pointers.
  s.call(Op::Launch, Session::launch(s.function(m, "construct")).put(out).u(1));
  s.call(Op::Launch, Session::launch(s.function(m, "sides")).put(out + 64).put(out));
  CHECK(s.read<int>(out + 64, 1)[0] == 4);

  std::vector<float> x(1000), y(1000);
  for (int i = 0; i < 1000; ++i)
    x[i] = i, y[i] = 2 * i;
  u64 dx = s.alloc(4000), dy = s.alloc(4000);
  s.put(dx, x);
  s.put(dy, y);
  auto packet = Session::launch(saxpy, 8, 128).f(0.5f).u(0).put(dx).put(dy).u(3).u(1000);
  s.call(Op::Launch, packet);
  auto sum = s.read<float>(dy, 1000);
  for (int i = 0; i < 1000; ++i)
    CHECK(sum[i] == 2.5f * i + 3);

  s.call(Op::Launch, Session::launch(s.function(m, "empty")));
  s.call(Op::Launch, Session::launch(s.function(m, "say")).u(42));
  s.call(Op::Fill, Packet{}.put(out).put(1).u(4).u(0));
  s.call(Op::Cooperative, Session::launch(s.function(m, "rendezvous"), 4, 32).put(out));
  CHECK(s.read<int>(out, 1)[0] == 128);

  CHECK(s.get<u32>(Op::FuncAttribute,
                   Packet{}.put(f).u(CU_FUNC_ATTRIBUTE_MAX_THREADS_PER_BLOCK)) == 1024);
  CHECK(s.get<u32>(Op::Occupancy, Packet{}.put(f).u(256).put(0)) > 0);

  const int handle = CUDA_ERROR_INVALID_HANDLE, bad = CUDA_ERROR_INVALID_VALUE;
  CHECK(s.status(Op::Launch, Session::launch(m).put(out)) == handle);
  CHECK(s.status(Op::Launch, Session::launch(f, 1, 1, 999).put(out)) == handle);
  CHECK(s.status(Op::Launch, Session::launch(f, 0).put(out)) == bad);
  CHECK(s.status(Op::Launch, Session::launch(f, 1, 1 << 20).put(out)) != 0);
  CHECK(s.status(Op::Launch, Session::launch(f)) == bad);
  CHECK(s.status(Op::Launch, Session::launch(f).put(out).u(0)) == bad);
  CHECK(s.status(Op::Function, Packet{}.put(m).text("nothing")) == CUDA_ERROR_NOT_FOUND);
  CHECK(s.status(Op::Global, Packet{}.put(m).text("nothing")) == CUDA_ERROR_NOT_FOUND);
  CHECK(s.status(Op::Download, Packet{}.put(counter).put(8)) == bad); // the next global
  CHECK(s.status(Op::Free, Packet{}.put(counter & ~511ULL)) == bad);
  s.call(Op::Unload, Packet{}.put(m));
  CHECK(s.status(Op::Launch, Session::launch(f).put(out)) == handle);
  CHECK(s.status(Op::Download, Packet{}.put(counter).put(4)) == bad);
  CHECK(s.status(Op::Unload, Packet{}.put(m)) == handle);
  CHECK(s.mutate(s.function(n, "mutate"), out)[0] == 6);
}

void linked() {
  Session s;
  u64 m = s.module("linked.cubin"), out = s.alloc(8), run = s.function(m, "run");
  for (int i = 0; i < 2; ++i) {
    s.call(Op::Launch, Session::launch(run).put(out));
    CHECK((s.read<int>(out, 2) == std::vector<int>{200 + 2 + i + 40 + i, 1 + 10 * (i + 1)}));
  }
  CHECK(s.read<int>(s.global(m, "common").first, 1)[0] == 42);
  // Runs, with its globals wherever the driver put them, but cannot be saved.
  u64 n = s.module("address.cubin"), common = s.global(n, "common").first;
  s.put<int>(common, {50});
  s.call(Op::Launch, Session::launch(s.function(n, "run")).put(out));
  CHECK(s.read<int>(out, 1)[0] == 252 && s.read<int>(common, 1)[0] == 51);
  CHECK(s.status(Op::Fill, Packet{}.put(common).put(1 << 20).u(4).u(0)) ==
        CUDA_ERROR_INVALID_VALUE);
  auto save = [&] {
    Out o(point("linked").c_str());
    s.save(o);
  };
  CHECK(refusal(save) == "cannot checkpoint a GPU module with kernels that take the address "
                         "of a function");
  s.call(Op::Unload, Packet{}.put(n));
  save();
}

void streams() {
  Session s;
  u64 m = s.module("kernels.cubin"), f = s.function(m, "empty");
  u64 q = s.get(Op::StreamNew, Packet{}.u(0).u(0));
  u64 low = s.get(Op::StreamNew, Packet{}.u(CU_STREAM_NON_BLOCKING).u(-1));
  u64 a = s.get(Op::EventNew, Packet{}.u(0)), b = s.get(Op::EventNew, Packet{}.u(0));
  u64 untimed = s.get(Op::EventNew, Packet{}.u(CU_EVENT_DISABLE_TIMING));
  std::vector<u64> ids{m, f, q, low, a, b, untimed};
  std::sort(ids.begin(), ids.end());
  CHECK(ids[0] >= 3 && std::adjacent_find(ids.begin(), ids.end()) == ids.end());
  const int handle = CUDA_ERROR_INVALID_HANDLE;
  auto pair = [](u64 x, u64 y) { return Packet{}.put(x).put(y); };
  CHECK(s.status(Op::Elapsed, pair(a, b)) == handle);
  s.call(Op::Record, pair(a, q));
  for (u64 stream : {0ULL, 1ULL, 2ULL, (unsigned long long)q, (unsigned long long)low})
    s.call(Op::Launch, Session::launch(f, 1, 1, stream));
  s.call(Op::Wait, pair(low, a));
  s.call(Op::Record, pair(b, low));
  s.call(Op::Record, pair(untimed, 0));
  float ms = s.get<float>(Op::Elapsed, pair(a, b));
  CHECK(ms > 0 && ms < 10000);
  CHECK(s.status(Op::Elapsed, pair(a, untimed)) == handle);
  CHECK(s.status(Op::Record, pair(q, a)) == handle);
  CHECK(s.status(Op::StreamSync, Packet{}.put(a)) == handle);
  CHECK(s.status(Op::StreamDrop, Packet{}.put(2)) == handle);
  CHECK(s.status(Op::StreamNew, Packet{}.u(64).u(0)) == CUDA_ERROR_INVALID_VALUE);
  CHECK(s.status(Op::EventNew, Packet{}.u(CU_EVENT_INTERPROCESS | CU_EVENT_DISABLE_TIMING)) ==
        CUDA_ERROR_NOT_SUPPORTED);
  for (auto op : {Op::EventSync, Op::EventDrop})
    s.call(op, Packet{}.put(a));
  CHECK(s.status(Op::EventSync, Packet{}.put(a)) == handle);
  s.call(Op::StreamSync, Packet{}.put(q));
  s.call(Op::StreamDrop, Packet{}.put(q));
  CHECK(s.status(Op::StreamSync, Packet{}.put(q)) == handle);
  s.call(Op::Sync);
}

void blas() {
  Session s;
  const int m = 13, n = 9, k = 7, lda = 17, ldb = 19, ldc = 23;
  std::vector<float> data(4096);
  for (size_t i = 0; i < data.size(); ++i)
    data[i] = int(i * 7 % 23) - 11;
  u64 bytes = data.size() * 4, a = s.alloc(bytes), b = s.alloc(bytes), c = s.alloc(bytes);
  auto fill = [&] {
    for (u64 p : {a, b, c})
      s.put(p, data);
  };
  auto request = [&](u32 ta, u32 tb, float alpha, float beta) {
    return Packet{}.u(ta).u(tb).u(m).u(n).u(k).f(alpha).put(a).u(lda).put(b).u(ldb).f(beta)
        .put(c).u(ldc).put(0);
  };
  // The reference result, for batches at the given strides.
  auto expected = [&](u32 ta, u32 tb, float alpha, float beta, int count, int sa, int sb, int sc) {
    auto out = data;
    for (int batch = 0; batch < count; ++batch)
      for (int j = 0; j < n; ++j)
        for (int i = 0; i < m; ++i) {
          float sum = 0;
          for (int l = 0; l < k; ++l)
            sum += data[batch * sa + (ta ? l + i * lda : i + l * lda)] *
                   data[batch * sb + (tb ? j + l * ldb : l + j * ldb)];
          float &x = out[batch * sc + i + j * ldc];
          x = alpha * sum + beta * x;
        }
    return out;
  };
  for (u32 ta : {0, 1, 2})
    for (u32 tb : {0, 1}) {
      fill();
      s.call(Op::BlasGemm, request(ta, tb, 2, -1));
      CHECK(s.read<float>(c, data.size()) == expected(ta, tb, 2, -1, 1, 0, 0, 0));
    }
  fill();
  s.call(Op::BlasGemmBatched, request(0, 1, 1, 0).put(300).put(0).put(250).u(4));
  CHECK(s.read<float>(c, data.size()) == expected(0, 1, 1, 0, 4, 300, 0, 250));

  s.call(Op::BlasScale, Packet{}.u(5).f(3).put(a).u(2).put(0));
  s.call(Op::BlasAxpy, Packet{}.u(4).f(2).put(a).u(-1).put(b).u(3).put(0));
  auto x = data, y = data;
  for (int i = 0; i < 5; ++i)
    x[2 * i] *= 3;
  for (int i = 0; i < 4; ++i)
    y[3 * i] += 2 * x[3 - i];
  CHECK(s.read<float>(a, data.size()) == x && s.read<float>(b, data.size()) == y);
  float dot = 0;
  for (int i = 0; i < 100; ++i)
    dot += x[i] * y[2 * i];
  auto dotRequest = [&](u32 count, u64 p, u64 q) {
    return Packet{}.u(count).put(p).u(1).put(q).u(2).put(0);
  };
  CHECK(s.get<float>(Op::BlasDot, dotRequest(100, a, b)) == dot);
  CHECK(s.get<float>(Op::BlasDot, dotRequest(0, a, b)) == 0);

  const int bad = CUDA_ERROR_INVALID_VALUE;
  u64 end = bytes - 4;
  CHECK(s.status(Op::BlasDot, dotRequest(2, a + end, b)) == bad);
  CHECK(s.status(Op::BlasDot, dotRequest(1, a + 2, b)) == bad);
  CHECK(s.status(Op::BlasDot, dotRequest(-1, a, b)) == bad);
  CHECK(s.status(Op::BlasScale, Packet{}.u(INT_MAX).f(1).put(a).u(INT_MAX).put(0)) == bad);
  CHECK(s.status(Op::BlasAxpy, Packet{}.u(4).f(2).put(a).u(1).put(b + end).u(1).put(0)) == bad);
  auto gemm = [&](u32 op, int lda2, u64 out) {
    return Packet{}.u(op).u(0).u(m).u(n).u(k).f(1).put(a).u(lda2).put(b).u(ldb).f(0).put(out)
        .u(ldc).put(0);
  };
  CHECK(s.status(Op::BlasGemm, gemm(3, lda, c)) == bad);
  CHECK(s.status(Op::BlasGemm, gemm(0, m - 1, c)) == bad);
  CHECK(s.status(Op::BlasGemm, gemm(0, lda, c + end)) == bad);
  CHECK(s.status(Op::BlasGemm, gemm(0, INT_MAX, c)) == bad);
  auto batch = [&](u64 sa, u64 sc, u32 count) {
    return request(0, 0, 1, 0).put(sa).put(0).put(sc).u(count);
  };
  CHECK(s.status(Op::BlasGemmBatched, batch(1ULL << 62, 250, 4)) == bad);
  CHECK(s.status(Op::BlasGemmBatched, batch(300, 0, 4)) == bad);
  CHECK(s.status(Op::BlasGemmBatched, batch(-1, 250, 4)) == CUDA_ERROR_NOT_SUPPORTED);
  CHECK(s.status(Op::BlasGemmBatched, batch(300, 250, 1000)) == bad);
}

// The part of a guest's memory that refers to GPU objects.
struct Guest {
  u64 dropped, m, mutate, sides, chase, out, counter, scale, stream, a, b, late;
};
template <class T> void keep(const char *name, const T &value) {
  std::ofstream(point(name), std::ios::binary).write((const char *)&value, sizeof value);
}
template <class T> T recall(const char *name) {
  T value;
  std::ifstream(point(name), std::ios::binary).read((char *)&value, sizeof value);
  return value;
}

void checkpoint() {
  Session s(3);
  Guest g{};
  g.dropped = s.module("kernels.cubin"); // so that a restore loads fewer
  g.m = s.module("kernels.ptx");
  g.mutate = s.function(g.m, "mutate");
  g.sides = s.function(g.m, "sides");
  g.chase = s.function(g.m, "chase");
  g.out = s.alloc(4096);
  g.counter = s.global(g.m, "counter").first;
  g.scale = s.global(g.m, "scale").first;
  g.stream = s.get(Op::StreamNew, Packet{}.u(CU_STREAM_NON_BLOCKING).u(-1));
  g.a = s.get(Op::EventNew, Packet{}.u(0));
  g.b = s.get(Op::EventNew, Packet{}.u(0));
  g.late = s.get(Op::EventNew, Packet{}.u(0));
  s.call(Op::Unload, Packet{}.put(g.dropped));
  s.call(Op::Record, Packet{}.put(g.a).put(0));
  s.mutate(g.mutate, g.out);
  s.put<int>(g.scale, {4, 5});
  CHECK(s.mutate(g.mutate, g.out)[3] == 20);
  s.put<int>(g.scale, {6, 7}); // not in the constant bank yet
  s.call(Op::Launch, Session::launch(s.function(g.m, "construct")).put(g.out + 256).u(0));
  s.call(Op::Record, Packet{}.put(g.b).put(g.stream));
  u64 dx = s.alloc(16);
  s.put<float>(dx, {1, 2, 3, 4});
  CHECK(s.get<float>(Op::BlasDot, Packet{}.u(4).put(dx).u(1).put(dx).u(1).put(0)) == 30);
  keep("elapsed", s.get<float>(Op::Elapsed, Packet{}.put(g.a).put(g.b)));
  keep("guest", g);
  Out out(point("state").c_str());
  s.save(out);
  out.finish();
  // The original carries on without affecting the point.
  CHECK(s.mutate(g.mutate, g.out)[0] == 7);
}

void branch(int steps) {
  auto g = recall<Guest>("guest");
  Session other(0); // moves whatever the driver places
  other.module("kernels.cubin");
  Session s(3);
  In in(point("state").c_str());
  s.restore(in);
  in.end();
  CHECK(s.read<int>(g.counter, 1)[0] == 7);
  CHECK(s.read<u64>(g.out + 24, 1)[0] == g.counter);
  CHECK(s.global(g.m, "counter").first == g.counter && s.function(g.m, "mutate") == g.mutate);
  // An object made before the checkpoint still has its class.
  s.call(Op::Launch, Session::launch(g.sides, 1, 1, g.stream).put(g.out + 512).put(g.out + 256));
  CHECK(s.read<int>(g.out + 512, 1)[0] == 3);
  s.call(Op::Launch, Session::launch(g.chase).put(g.out + 512).put(g.out + 24));
  CHECK(s.read<int>(g.out + 512, 1)[0] == 7);
  for (int i = 0; i < steps; ++i) {
    auto v = s.mutate(g.mutate, g.out);
    CHECK(v[0] == 7 + i && v[1] == 13 + 2 * i && v[2] == 30 && v[3] == 42 && v[4] == 8 + i);
  }
  float before = recall<float>("elapsed");
  float ms = s.get<float>(Op::Elapsed, Packet{}.put(g.a).put(g.b));
  CHECK(std::abs(ms - before) < 0.01f + before * 0.01f);
  CHECK(s.status(Op::Elapsed, Packet{}.put(g.a).put(g.late)) == CUDA_ERROR_INVALID_HANDLE);
  s.call(Op::Record, Packet{}.put(g.late).put(g.stream));
  float later = s.get<float>(Op::Elapsed, Packet{}.put(g.a).put(g.late));
  CHECK(later > ms && later < ms + 10000);
  CHECK(s.status(Op::Launch, Session::launch(g.dropped).put(g.out)) == CUDA_ERROR_INVALID_HANDLE);
  CHECK(s.get(Op::EventNew, Packet{}.u(0)) > g.late); // never reuses a handle
  // A branch can be a point of its own.
  auto path = point("second");
  Out out(path.c_str());
  s.save(out);
  out.finish();
}

void rejections() {
  {
    Session s(3);
    u64 m = s.module("heap.cubin"), out = s.alloc(8);
    auto save = [&] {
      Out o(point("heap").c_str());
      s.save(o);
    };
    save(); // nothing is on the heap yet
    s.call(Op::Launch, Session::launch(s.function(m, "run")).put(out));
    CHECK(s.read<u64>(out, 1)[0]);
    CHECK(refusal(save) == "cannot checkpoint a GPU program that used malloc in a kernel");
  }
  auto restore = [&](u32 slot, u64 limit, const char *name, bool used = false) {
    Session t(slot, limit);
    if (used)
      t.alloc(4);
    return refusal([&] {
      In in(point(name).c_str());
      t.restore(in);
      in.end();
    });
  };
  CHECK(restore(3, Limit, "state") == "");
  CHECK(restore(4, Limit, "state") == "GPU memory of another slot");
  CHECK(restore(3, 4096, "state") == "CUDA 2");
  CHECK(restore(3, Limit, "state", true) == "GPU session is not empty");
  auto data = file("state");
  data[data.size() / 2] ^= 1;
  std::ofstream(point("damaged"), std::ios::binary).write((char *)data.data(), data.size());
  CHECK(restore(3, Limit, "damaged") == "GPU checkpoint checksum mismatch");
}

// A fault is the end of a CUDA context, so also of the VM's backend.
void fault() {
  Session s;
  u64 m = s.module("kernels.cubin"), f = s.function(m, "mutate");
  CHECK(s.status(Op::Launch, Session::launch(f).put(Base + Arena / 2)) ==
        CUDA_ERROR_ILLEGAL_ADDRESS);
  CHECK(s.status(Op::New, Packet{}.put(8 * MiB)) != 0);
  CHECK(s.status(Op::Sync) == CUDA_ERROR_ILLEGAL_ADDRESS);
  CHECK(refusal([&] {
    Out o(point("fault").c_str());
    s.save(o);
  }) != "");
}

void constantAddress() {
  Session s(3);
  u64 m = s.module("constant.cubin"), out = s.alloc(8);
  s.call(Op::Launch, Session::launch(s.function(m, "run")).put(out).u(2));
  keep("constant-guest", std::pair{s.function(m, "chase"), out});
  Out o(point("constant").c_str());
  s.save(o);
  o.finish();
}
void constantRestored() {
  auto [chase, out] = recall<std::pair<u64, u64>>("constant-guest");
  {
    Session s(3);
    In in(point("constant").c_str());
    s.restore(in);
    s.call(Op::Launch, Session::launch(chase).put(out).put(out));
    CHECK(s.read<int>(out, 1)[0] == 3);
  }
  Session other(0);
  for (int i = 0; i < 3; ++i)
    other.module("kernels.cubin");
  Session s(3);
  auto why = refusal([&] {
    In in(point("constant").c_str());
    s.restore(in);
  });
  CHECK(why.starts_with("GPU checkpoint has kernels that use addresses of constants"));
}

// Two branches run next to the original, all on the same pages at first. Their
// kernels write to globals in those pages.
void shared(int role, int pool, int in, int out) {
  auto signal = [&] { CHECK(write(out, "", 1) == 1); };
  auto wait = [&] {
    char c;
    CHECK(read(in, &c, 1) == 1);
  };
  Session s(3, Limit, pool);
  auto step = [&](const Guest &g, int start, int scale) {
    for (int i = 0; i < 3; ++i) {
      auto v = s.mutate(g.mutate, g.out);
      CHECK(v[0] == start + i && v[3] == scale && v[4] == start + 1 + i);
    }
  };
  constexpr u64 bytes = 16 * MiB;
  if (!role) {
    Guest g{};
    g.m = s.module("kernels.cubin");
    g.mutate = s.function(g.m, "mutate");
    g.out = s.alloc(4096);
    g.scale = s.global(g.m, "scale").first;
    g.a = s.alloc(bytes);
    s.call(Op::Fill, Packet{}.put(g.a).put(bytes).u(1).u(0x5a));
    s.mutate(g.mutate, g.out);
    keep("shared-guest", g);
    Out o(point("shared").c_str());
    s.save(o);
    o.finish();
    CHECK(s.stats().shared == s.stats().mapped);
    signal(), signal();
    wait(), wait();
    step(g, 6, 6); // unaffected by its branches
    return;
  }
  wait();
  auto g = recall<Guest>("shared-guest");
  In point(::point("shared").c_str());
  s.restore(point);
  point.end();
  auto before = s.stats();
  CHECK(before.imported == before.mapped && !before.cow && before.mapped >= bytes);
  CHECK(s.read<Byte>(g.a + bytes - 1, 1)[0] == 0x5a);
  s.put<int>(g.scale, {role, 10});
  CHECK(s.stats().cow && s.stats().cow < bytes); // only what the host wrote
  step(g, 6, role * 10);
  CHECK(!s.stats().shared); // a kernel could write anywhere
  s.call(Op::Fill, Packet{}.put(g.a).put(bytes).u(1).u(role));
  CHECK(s.read<Byte>(g.a, 1)[0] == role);
  signal();
}

// Each part gets a process, hence a driver, of its own.
int part(const char *name, const std::function<void()> &run) {
  fflush(stdout);
  pid_t child = fork();
  if (!child) {
    alarm(120);
    try {
      CUcontext context;
      if (cuInit(0) || cuDevicePrimaryCtxRetain(&context, 0) || cuCtxSetCurrent(context))
        throw std::runtime_error("no CUDA device");
      run();
    } catch (CUresult r) {
      printf("  FAILED with CUDA error %d\n", r);
      ++failures;
    } catch (const std::exception &e) {
      printf("  FAILED: %s\n", e.what());
      ++failures;
    }
    fflush(stdout);
    _exit(failures != 0);
  }
  int status = -1;
  waitpid(child, &status, 0);
  printf("%s %s\n", status ? "FAIL" : "ok  ", name);
  return status != 0;
}
} // namespace

int main(int argc, char **argv) {
  if (argc == 6) { // from compute_pool.py
    dir = argv[1];
    int n[4];
    for (int i = 0; i < 4; ++i)
      n[i] = atoi(argv[i + 2]);
    return part(n[0] ? "branch with shared pages" : "original with shared pages",
                [&] { shared(n[0], n[1], n[2], n[3]); });
  }
  if (argc != 2)
    return 2;
  dir = argv[1];
  int failed = part("memory", memoryOps) + part("images", images) + part("modules", modules) +
               part("linked modules", linked) + part("streams and events", streams) + part("cuBLAS", blas) +
               part("checkpoint", checkpoint) + part("restore", [] { branch(1); }) +
               part("restore again", [] { branch(3); }) + part("rejections", rejections) +
               part("constant addresses", constantAddress) +
               part("constant addresses restored", constantRestored) + part("fault", fault);
  return failed != 0;
}
