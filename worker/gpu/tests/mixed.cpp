// FP16 and BF16 matrix products with FP32 compute. See mixed.md. The same
// binary runs on NVIDIA's cuBLAS and, with --guest, on the guest libraries.
#include <cublas_v2.h>
#include <cuda_runtime.h>

#include <algorithm>
#include <array>
#include <bit>
#include <climits>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <limits>
#include <random>
#include <string>
#include <vector>

namespace {
#define EXPECT(expr) do { if (!(expr)) { \
  std::fprintf(stderr, "line %d failed %s\n", __LINE__, #expr); std::exit(1); \
} } while (0)
#define CHECK(expr) do { auto rc = (expr); if (rc != 0) { \
  std::fprintf(stderr, "line %d failed %s (%d)\n", __LINE__, #expr, int(rc)); std::exit(1); \
} } while (0)

using Bytes = std::vector<unsigned char>;
constexpr auto N = CUBLAS_OP_N, T = CUBLAS_OP_T, H = CUBLAS_OP_C;
constexpr auto F16 = CUDA_R_16F, BF16 = CUDA_R_16BF, F32 = CUDA_R_32F;
constexpr auto Strict = CUBLAS_MATH_DISALLOW_REDUCED_PRECISION_REDUCTION;
constexpr float NaN = std::numeric_limits<float>::quiet_NaN();

size_t width(cudaDataType type) { return type == F32 ? 4 : 2; }

// Every finite value in these tests is exactly representable in its type.
void store(void *p, cudaDataType type, float value) {
  if (type == F32) {
    memcpy(p, &value, 4);
    return;
  }
  uint32_t bits = std::bit_cast<uint32_t>(value);
  uint16_t half = bits >> 16;
  if (type == F16) {
    int exponent = int(bits >> 23 & 255) - 127 + 15;
    half = bits >> 16 & 0x8000;
    if (value != value)
      half |= 0x7e00;
    else if (value) {
      EXPECT(exponent > 0 && exponent < 31 && !(bits & 0x1fff));
      half |= exponent << 10 | (bits >> 13 & 0x3ff);
    }
  } else {
    EXPECT(value != value || !(bits & 0xffff));
  }
  memcpy(p, &half, 2);
}
float load(const void *p, cudaDataType type) {
  if (type == F32) {
    float value;
    memcpy(&value, p, 4);
    return value;
  }
  uint16_t half;
  memcpy(&half, p, 2);
  if (type == BF16)
    return std::bit_cast<float>(uint32_t(half) << 16);
  int exponent = half >> 10 & 31, fraction = half & 0x3ff;
  float value = exponent == 31 ? (fraction ? NaN : INFINITY)
                : exponent     ? std::ldexp(1024.f + fraction, exponent - 25)
                               : std::ldexp(float(fraction), -24);
  return half & 0x8000 ? -value : value;
}

struct Buffer {
  char *ptr;
  cudaDataType type;
  size_t count;

  Buffer(cudaDataType type, const std::vector<float> &values) : type(type), count(values.size()) {
    CHECK(cudaMalloc(&ptr, count * width(type)));
    put(values);
  }
  Buffer(const Buffer &) = delete;
  ~Buffer() { CHECK(cudaFree(ptr)); }
  void put(const std::vector<float> &values) {
    Bytes raw(count * width(type));
    for (size_t i = 0; i < count; ++i)
      store(&raw[i * width(type)], type, values[i]);
    CHECK(cudaMemcpy(ptr, raw.data(), raw.size(), cudaMemcpyHostToDevice));
  }
  Bytes raw() const {
    Bytes out(count * width(type));
    CHECK(cudaDeviceSynchronize());
    CHECK(cudaMemcpy(out.data(), ptr, out.size(), cudaMemcpyDeviceToHost));
    return out;
  }
  std::vector<float> get() const {
    auto bytes = raw();
    std::vector<float> out(count);
    for (size_t i = 0; i < count; ++i)
      out[i] = load(&bytes[i * width(type)], type);
    return out;
  }
};

bool same(const std::vector<float> &a, const std::vector<float> &b) {
  return std::equal(a.begin(), a.end(), b.begin(), b.end(),
                    [](float x, float y) { return x == y || (x != x && y != y); });
}

std::vector<float> integers(size_t count, int seed) {
  std::vector<float> out(count);
  for (size_t i = 0; i < count; ++i)
    out[i] = int((i * 7 + seed) * (i + 3) % 5) - 2;
  return out;
}

enum class Form { Single, Strided, Pointers };

// Small integers with exact results, padded columns and gaps between products.
// Everything outside the products must keep its contents.
void product(cublasHandle_t h, cudaDataType in, cudaDataType out, cublasOperation_t ta,
             cublasOperation_t tb, float alpha, float beta, Form form, bool guest, int k = 7) {
  const int m = 13, n = 9, lda = 17, ldb = 19, ldc = 15, count = form == Form::Single ? 1 : 3;
  const long long sa = 300, sb = 0, sc = 140;
  auto av = integers(1000, 1), bv = integers(400, 2), cv = integers(500, 3);
  if (!beta) // must not be read
    for (int batch = 0; batch < count; ++batch)
      cv[batch * sc] = NaN;
  Buffer a(in, av), b(in, bv), c(out, cv);
  auto expected = cv;
  for (int batch = 0; batch < count; ++batch)
    for (int j = 0; j < n; ++j)
      for (int i = 0; i < m; ++i) {
        float sum = 0;
        for (int l = 0; l < k; ++l)
          sum += av[batch * sa + (ta ? l + i * lda : i + l * lda)] *
                 bv[batch * sb + (tb ? j + l * ldb : l + j * ldb)];
        float &x = expected[batch * sc + i + j * ldc];
        x = (k ? alpha * sum : 0) + (beta ? beta * x : 0);
      }
  // The guest promises not to access A and B without a product. NVIDIA's
  // cuBLAS 13.1 can read them for a zero alpha.
  const bool unused = guest && !(alpha && k);
  void *ap = unused ? nullptr : a.ptr, *bp = unused ? nullptr : b.ptr;
  if (form == Form::Single) {
    CHECK(cublasGemmEx(h, ta, tb, m, n, k, &alpha, ap, in, lda, bp, in, ldb, &beta, c.ptr, out,
                       ldc, CUBLAS_COMPUTE_32F, CUBLAS_GEMM_DEFAULT_TENSOR_OP));
  } else if (form == Form::Strided) {
    CHECK(cublasGemmStridedBatchedEx(h, ta, tb, m, n, k, &alpha, ap, in, lda, sa, bp, in, ldb, sb,
                                     &beta, c.ptr, out, ldc, sc, count, CUBLAS_COMPUTE_32F,
                                     CUBLAS_GEMM_DEFAULT));
  } else {
    std::vector<void *> lists;
    for (int i = 0; i < count; ++i)
      lists.push_back(a.ptr + i * sa * width(in));
    for (int i = 0; i < count; ++i)
      lists.push_back(b.ptr + i * sb * width(in));
    for (int i = 0; i < count; ++i)
      lists.push_back(c.ptr + i * sc * width(out));
    void **p;
    CHECK(cudaMalloc(&p, lists.size() * sizeof *p));
    CHECK(cudaMemcpy(p, lists.data(), lists.size() * sizeof *p, cudaMemcpyHostToDevice));
    CHECK(cublasGemmBatchedEx(h, ta, tb, m, n, k, &alpha, p, in, lda, p + count, in, ldb, &beta,
                              p + 2 * count, out, ldc, count, CUBLAS_COMPUTE_32F,
                              CUBLAS_GEMM_DEFAULT));
    CHECK(cudaDeviceSynchronize());
    CHECK(cudaFree(p));
  }
  if (!same(c.get(), expected)) {
    std::fprintf(stderr, "wrong product: types %d to %d, ops %d %d, alpha %g, beta %g, form %d, k %d\n",
                 in, out, ta, tb, alpha, beta, int(form), k);
    std::exit(1);
  }
}

// The remaining entry points and device scalars, on a stream of their own.
void entries(cublasHandle_t h, cudaDataType in) {
  cudaStream_t stream;
  CHECK(cudaStreamCreateWithFlags(&stream, cudaStreamNonBlocking));
  CHECK(cublasSetStream(h, stream));
  Buffer a(in, {1, 2, 3, 4}), b(in, {5, 6, 7, 8}), c(in, {1, 1, 1, 1}), wide(F32, {1, 1, 1, 1});
  Buffer scalars(F32, {2, 3});
  auto alpha = reinterpret_cast<float *>(scalars.ptr);
  float two = 2, three = 3;
  const std::vector<float> expected{49, 71, 65, 95};
  CHECK(cublasSetPointerMode(h, CUBLAS_POINTER_MODE_DEVICE));
  CHECK(cublasGemmEx_64(h, N, N, 2, 2, 2, alpha, a.ptr, in, 2, b.ptr, in, 2, alpha + 1, c.ptr, in,
                        2, CUBLAS_COMPUTE_32F, CUBLAS_GEMM_DEFAULT));
  CHECK(cublasGemmStridedBatchedEx_64(h, N, N, 2, 2, 2, alpha, a.ptr, in, 2, 4, b.ptr, in, 2, 4,
                                      alpha + 1, wide.ptr, F32, 2, 4, 1, CUBLAS_COMPUTE_32F,
                                      CUBLAS_GEMM_DEFAULT));
  CHECK(cublasSetPointerMode(h, CUBLAS_POINTER_MODE_HOST));
  EXPECT(same(c.get(), expected) && same(wide.get(), expected));
  c.put({1, 1, 1, 1});
  CHECK(cublasSgemmEx(h, N, N, 2, 2, 2, &two, a.ptr, in, 2, b.ptr, in, 2, &three, c.ptr, in, 2));
  EXPECT(same(c.get(), expected));
  CHECK(cublasSetStream(h, nullptr));
  CHECK(cudaStreamDestroy(stream));
}

// Sums that FP16 or BF16 accumulation would round or overflow.
void accumulation(cublasHandle_t h) {
  const int k = 8192;
  float one = 1, zero = 0;
  for (auto in : {F16, BF16}) {
    Buffer a(in, std::vector<float>(k, 1)), c(F32, {NaN});
    CHECK(cublasGemmEx(h, T, N, 1, 1, k - 1, &one, a.ptr, in, k, a.ptr, in, k, &zero, c.ptr, F32,
                       1, CUBLAS_COMPUTE_32F, CUBLAS_GEMM_DEFAULT));
    EXPECT(c.get()[0] == k - 1);
  }
  // The partial sums reach 131072, beyond FP16, and cancel to 32.
  std::vector<float> x(k, 4), y(k, 8);
  std::fill(y.begin() + k / 2, y.end(), -8);
  y[0] = 16;
  cublasMath_t mode;
  CHECK(cublasSetMathMode(h, Strict));
  CHECK(cublasGetMathMode(h, &mode));
  EXPECT(mode == Strict);
  Buffer a(F16, x), b(F16, y), c(F16, {NaN});
  CHECK(cublasGemmEx(h, T, N, 1, 1, k, &one, a.ptr, F16, k, b.ptr, F16, k, &zero, c.ptr, F16, 1,
                     CUBLAS_COMPUTE_32F, CUBLAS_GEMM_DEFAULT));
  EXPECT(c.get()[0] == 32);
  CHECK(cublasSetMathMode(h, CUBLAS_DEFAULT_MATH));
}

// Inexact products of common shapes. cuBLAS repeats them bit for bit on the
// same GPU, so the files from a native and a forwarded run must be equal.
void dump(cublasHandle_t h, const char *path) {
  std::ofstream file(path, std::ios::binary);
  for (auto in : {F16, BF16})
    for (auto out : {in, F32})
      for (auto mode : {CUBLAS_DEFAULT_MATH, Strict}) {
        std::mt19937 random(7);
        for (auto [m, n, k, count] : {std::array{256, 384, 512, 1}, {1, 1000, 768, 1},
                                      {32, 16, 4096, 1}, {96, 96, 64, 12}, {33, 65, 17, 5}}) {
          // Random bits below a sign and exponent near one.
          auto fill = [&](size_t size) {
            std::vector<float> v(size);
            for (auto &x : v)
              x = std::ldexp(float(int(random() % 256) - 128), -7);
            return v;
          };
          Buffer a(in, fill(size_t(m) * k * count)), b(in, fill(size_t(k) * n * count)),
              c(out, fill(size_t(m) * n * count));
          float alpha = 0.3f, beta = 0.7f;
          CHECK(cublasSetMathMode(h, mode));
          if (count == 1)
            CHECK(cublasGemmEx(h, N, T, m, n, k, &alpha, a.ptr, in, m, b.ptr, in, n, &beta, c.ptr,
                               out, m, CUBLAS_COMPUTE_32F, CUBLAS_GEMM_DEFAULT));
          else
            CHECK(cublasGemmStridedBatchedEx(h, T, N, m, n, k, &alpha, a.ptr, in, k, m * k, b.ptr,
                                             in, k, k * n, &beta, c.ptr, out, m, m * n, count,
                                             CUBLAS_COMPUTE_32F, CUBLAS_GEMM_DEFAULT));
          auto raw = c.raw();
          file.write(reinterpret_cast<char *>(raw.data()), raw.size());
        }
      }
  CHECK(cublasSetMathMode(h, CUBLAS_DEFAULT_MATH));
  file.close();
  EXPECT(file);
}

// Requests that the guest must refuse without changing C.
void rejections(cublasHandle_t h) {
  const auto initial = integers(64, 5);
  Buffer a(F16, initial), b(F16, initial), c(F16, initial);
  const float one = 1;
  auto call = [&](cudaDataType at, cudaDataType bt, cudaDataType ct,
                  cublasComputeType_t compute = CUBLAS_COMPUTE_32F,
                  cublasGemmAlgo_t algo = CUBLAS_GEMM_DEFAULT) {
    return cublasGemmEx(h, N, N, 4, 4, 4, &one, a.ptr, at, 4, b.ptr, bt, 4, &one, c.ptr, ct, 4,
                        compute, algo);
  };
  const auto unsupported = CUBLAS_STATUS_NOT_SUPPORTED, invalid = CUBLAS_STATUS_INVALID_VALUE;
  EXPECT(call(F16, BF16, F32) == unsupported);
  EXPECT(call(F16, F16, BF16) == unsupported);
  EXPECT(call(F32, F32, F16) == unsupported);
  EXPECT(call(F16, F32, F32) == unsupported);
  EXPECT(call(CUDA_R_8I, CUDA_R_8I, F32) == unsupported);
  EXPECT(call(F16, F16, F16, CUBLAS_COMPUTE_16F) == unsupported);
  EXPECT(call(F16, F16, F16, CUBLAS_COMPUTE_32F_PEDANTIC) == unsupported);
  EXPECT(call(F32, F32, F32, CUBLAS_COMPUTE_32F_FAST_16F) == unsupported);
  EXPECT(call(F16, F16, F16, CUBLAS_COMPUTE_32F, CUBLAS_GEMM_AUTOTUNE) == unsupported);
  for (int mode : {1, 2, 3, 4, 8, 16 | 2, 16 | 3, 32})
    EXPECT(cublasSetMathMode(h, cublasMath_t(mode)) == unsupported);

  auto gemm = [&](char *ap, int lda, char *cp, cudaDataType ct, int ldc) {
    return cublasGemmEx(h, N, N, 4, 4, 4, &one, ap, F16, lda, b.ptr, F16, 4, &one, cp, ct, ldc,
                        CUBLAS_COMPUTE_32F, CUBLAS_GEMM_DEFAULT);
  };
  EXPECT(gemm(a.ptr, 3, c.ptr, F16, 4) == invalid);
  EXPECT(gemm(a.ptr, 4, c.ptr, F16, 3) == invalid);
  EXPECT(gemm(a.ptr + 1, 4, c.ptr, F16, 4) == invalid);
  EXPECT(gemm(a.ptr, 4, c.ptr + 2, F32, 4) == invalid);
  EXPECT(gemm(a.ptr + 2 * 49, 4, c.ptr, F16, 4) == invalid); // one element too far
  EXPECT(gemm(a.ptr, 4, c.ptr + 2 * 49, F16, 4) == invalid);
  EXPECT(gemm(a.ptr, 4, c.ptr, F32, 17) == invalid); // fits FP16 only
  EXPECT(gemm(nullptr, 4, c.ptr, F16, 4) == invalid);
  auto batch = [&](long long sa, long long sc, int count) {
    return cublasGemmStridedBatchedEx(h, N, N, 4, 4, 4, &one, a.ptr, F16, 4, sa, b.ptr, F16, 4, 0,
                                      &one, c.ptr, F16, 4, sc, count, CUBLAS_COMPUTE_32F,
                                      CUBLAS_GEMM_DEFAULT);
  };
  EXPECT(batch(16, 16, 5) == invalid);
  EXPECT(batch(0, 0, 2) == invalid);
  EXPECT(batch(LLONG_MAX, 16, 2) == invalid);
  EXPECT(batch(16, 1LL << 62, 4) == invalid);
  EXPECT(batch(-16, 16, 2) == unsupported);
  EXPECT(same(c.get(), initial));
  CHECK(gemm(a.ptr + 2 * 48, 4, c.ptr, F16, 4));
  CHECK(batch(16, 16, 4));
}
} // namespace

int main(int argc, char **argv) {
  bool guest = false;
  const char *path = nullptr;
  for (int i = 1; i < argc; ++i) {
    if (!std::strcmp(argv[i], "--guest"))
      guest = true;
    else if (!std::strcmp(argv[i], "--output") && i + 1 < argc)
      path = argv[++i];
    else {
      std::fprintf(stderr, "usage: mixed [--guest] [--output FILE]\n");
      return 2;
    }
  }
  cublasHandle_t h;
  CHECK(cublasCreate(&h));
  for (auto in : {F16, BF16}) {
    for (auto out : {in, F32})
      for (auto form : {Form::Single, Form::Strided, Form::Pointers}) {
        for (auto ta : {N, T, H})
          for (auto tb : {N, T, H})
            product(h, in, out, ta, tb, 2, -1, form, guest);
        product(h, in, out, N, T, 1, 0, form, guest);
        product(h, in, out, N, N, 0, 2, form, guest);    // scale C
        product(h, in, out, T, N, 0, 0, form, guest);    // clear C
        product(h, in, out, N, N, 1, 3, form, guest, 0); // scale C
      }
    entries(h, in);
  }
  accumulation(h);
  if (guest)
    rejections(h);
  if (path)
    dump(h, path);
  CHECK(cublasDestroy(h));
  std::puts("Verified FP16 and BF16 products with FP32 compute");
}
