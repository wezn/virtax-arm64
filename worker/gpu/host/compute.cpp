#include "compute.hpp"
#include "compute_image.hpp"
#include <climits>
#include <cublas_v2.h>
#include <cublasLt.h>
#include <nvPTXCompiler.h>

namespace vx {
namespace {
void check(CUresult result) {
  if (result != CUDA_SUCCESS)
    throw result;
}
void ensure(bool ok, CUresult error = CUDA_ERROR_INVALID_VALUE) {
  if (!ok)
    throw error;
}
void check(cublasStatus_t status) {
  switch (status) {
  case CUBLAS_STATUS_SUCCESS: return;
  case CUBLAS_STATUS_ALLOC_FAILED: throw CUDA_ERROR_OUT_OF_MEMORY;
  case CUBLAS_STATUS_INVALID_VALUE: throw CUDA_ERROR_INVALID_VALUE;
  case CUBLAS_STATUS_NOT_SUPPORTED: throw CUDA_ERROR_NOT_SUPPORTED;
  case CUBLAS_STATUS_ARCH_MISMATCH: throw CUDA_ERROR_NO_BINARY_FOR_GPU;
  case CUBLAS_STATUS_MAPPING_ERROR: throw CUDA_ERROR_MAP_FAILED;
  // A driver error is reported ahead of this, and CUDA_ERROR_LAUNCH_FAILED
  // would tell the server that the context is lost.
  default: throw CUDA_ERROR_UNKNOWN;
  }
}
u64 add(u64 a, u64 b) {
  ensure(b <= UINT64_MAX - a);
  return a + b;
}
u64 multiply(u64 a, u64 b) {
  ensure(!b || a <= UINT64_MAX / b);
  return a * b;
}
int integer(Reader &in) { return in.value<int>(); }
int size(Reader &in) {
  int n = integer(in);
  ensure(n >= 0);
  return n;
}
int attribute(int which) {
  int value;
  check(cuDeviceGetAttribute(&value, CUdevice_attribute(which), 0));
  return value;
}

// Host access, managed memory and other sharing the wire cannot express.
bool unavailable(u32 attr) {
  switch (attr) {
  case CU_DEVICE_ATTRIBUTE_CAN_MAP_HOST_MEMORY:
  case CU_DEVICE_ATTRIBUTE_MANAGED_MEMORY:
  case CU_DEVICE_ATTRIBUTE_CONCURRENT_MANAGED_ACCESS:
  case CU_DEVICE_ATTRIBUTE_DIRECT_MANAGED_MEM_ACCESS_FROM_HOST:
  case CU_DEVICE_ATTRIBUTE_PAGEABLE_MEMORY_ACCESS:
  case CU_DEVICE_ATTRIBUTE_PAGEABLE_MEMORY_ACCESS_USES_HOST_PAGE_TABLES:
  case CU_DEVICE_ATTRIBUTE_CAN_USE_HOST_POINTER_FOR_REGISTERED_MEM:
  case CU_DEVICE_ATTRIBUTE_READ_ONLY_HOST_REGISTER_SUPPORTED:
  case CU_DEVICE_ATTRIBUTE_HOST_NATIVE_ATOMIC_SUPPORTED:
  case CU_DEVICE_ATTRIBUTE_CAN_FLUSH_REMOTE_WRITES:
  case CU_DEVICE_ATTRIBUTE_VIRTUAL_MEMORY_MANAGEMENT_SUPPORTED:
  case CU_DEVICE_ATTRIBUTE_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR_SUPPORTED:
  case CU_DEVICE_ATTRIBUTE_MEMPOOL_SUPPORTED_HANDLE_TYPES:
  case CU_DEVICE_ATTRIBUTE_MEMORY_POOLS_SUPPORTED:
  case CU_DEVICE_ATTRIBUTE_GPU_DIRECT_RDMA_SUPPORTED:
  case CU_DEVICE_ATTRIBUTE_DMA_BUF_SUPPORTED:
  case CU_DEVICE_ATTRIBUTE_IPC_EVENT_SUPPORTED:
  case CU_DEVICE_ATTRIBUTE_SPARSE_CUDA_ARRAY_SUPPORTED:
  case CU_DEVICE_ATTRIBUTE_DEFERRED_MAPPING_CUDA_ARRAY_SUPPORTED:
  case CU_DEVICE_ATTRIBUTE_TIMELINE_SEMAPHORE_INTEROP_SUPPORTED:
  case CU_DEVICE_ATTRIBUTE_MULTICAST_SUPPORTED:
    return true;
  default:
    return false;
  }
}

// A driver object with a single owner.
template <class T, auto Drop> struct Owned {
  T value{};
  Owned() = default;
  Owned(Owned &&o) noexcept : value(std::exchange(o.value, T{})) {}
  Owned &operator=(Owned &&o) noexcept {
    std::swap(value, o.value);
    return *this;
  }
  ~Owned() {
    if (value)
      Drop(value);
  }
};

struct Stream {
  Owned<CUstream, cuStreamDestroy> native;
  u32 flags;
  int priority;
};
struct Event {
  Owned<CUevent, cuEventDestroy> native;
  u32 flags;
  bool recorded = false;
  bool current = false; // recorded by this process, so the driver has its time
  double time = 0;      // milliseconds of session time
};
struct Function {
  CUfunction native;
  u64 module;
  std::string name;
  std::vector<std::pair<u32, u32>> params;
  u32 bytes = 0;
};
struct Module {
  Cubin cubin;
  Owned<CUmodule, cuModuleUnload> native{};
  u64 block = 0, base = 0;            // session memory holding its globals
  bool constantsChanged = false;      // the aliases are ahead of the bank
  std::map<std::string, u64> functions{};
  std::map<u64, u64> globals{};       // in driver memory, if they cannot move

  // Session memory is aligned to 512 bytes, and variables may ask for more.
  u64 blockBytes() const {
    return !cubin.bytes ? 0 : cubin.bytes + (cubin.align > 512 ? cubin.align : 0);
  }
  void place(u64 at) {
    block = at;
    base = (at + cubin.align - 1) & ~(cubin.align - 1);
  }
};
constexpr u64 Version = 0x3130657475706d43; // Cmpute01
} // namespace

struct Compute::Impl {
  u64 limit;
  Memory memory;
  u64 nextId = 3; // 1 and 2 are CUDA's stream sentinels
  std::map<u64, Module> modules;
  std::map<u64, u64> blocks; // block address to module
  std::map<u64, Function> functions;
  std::map<u64, Stream> streams;
  std::map<u64, Event> events;
  Owned<cublasHandle_t, cublasDestroy> blas;
  Owned<CUevent, cuEventDestroy> anchor; // recorded at anchorTime
  double anchorTime = 0;
  bool heapUsed = false;

  Impl(u32 slot, int poolFd, u64 limitBytes)
      : limit(limitBytes), memory(slot, poolFd, limitBytes) {}

  template <class T> static T &find(std::map<u64, T> &objects, u64 id) {
    auto it = objects.find(id);
    ensure(it != objects.end(), CUDA_ERROR_INVALID_HANDLE);
    return it->second;
  }
  template <class T> static void room(const std::map<u64, T> &objects) {
    ensure(objects.size() < MaxObjects, CUDA_ERROR_OUT_OF_MEMORY);
  }
  CUstream stream(u64 id) {
    return id <= 2 ? reinterpret_cast<CUstream>(id) : find(streams, id).native.value;
  }

  // Memory

  Module *moduleAt(u64 ptr) {
    auto it = blocks.upper_bound(ptr);
    if (it == blocks.begin())
      return nullptr;
    auto &m = modules.at((--it)->second);
    return ptr - m.block < m.blockBytes() ? &m : nullptr;
  }

  // A range must lie in one allocation or one global.
  void readable(u64 ptr, u64 bytes) {
    if (!bytes)
      return;
    if (memory.contains(ptr, bytes)) {
      auto *m = moduleAt(ptr);
      ensure(!m || std::any_of(m->cubin.symbols.begin(), m->cubin.symbols.end(), [&](auto &s) {
        u64 start = m->base + s.second.offset;
        return ptr >= start && ptr - start <= s.second.bytes &&
               bytes <= s.second.bytes - (ptr - start);
      }));
      return;
    }
    for (auto &[_, m] : modules) {
      auto it = m.globals.upper_bound(ptr);
      if (it != m.globals.begin() && (--it, ptr - it->first <= it->second) &&
          bytes <= it->second - (ptr - it->first))
        return;
    }
    throw CUDA_ERROR_INVALID_VALUE;
  }
  void writable(u64 ptr, u64 bytes) {
    readable(ptr, bytes);
    if (!bytes || !memory.contains(ptr, bytes))
      return;
    memory.writable(ptr, bytes);
    if (auto *m = moduleAt(ptr))
      m->constantsChanged = true;
  }

  u64 allocate(u64 bytes) {
    ensure(bytes);
    u64 used = memory.stats().allocated;
    ensure(used <= limit && bytes <= limit - used, CUDA_ERROR_OUT_OF_MEMORY);
    return memory.allocate(bytes);
  }

  // Modules

  // Loads m.cubin, with its globals in the block at m.block if it has any.
  void bind(Module &m) {
    auto &cubin = m.cubin;
    if (!cubin.obstacle.empty()) {
      check(cuModuleLoadData(&m.native.value, cubin.data.data()));
      return;
    }
    std::vector<const char *> names;
    std::vector<void *> addresses;
    for (auto &[name, s] : cubin.symbols)
      if (!s.constant) {
        names.push_back(name.c_str());
        addresses.push_back(reinterpret_cast<void *>(m.base + s.offset));
      }
    CUjit_option options[]{CU_JIT_GLOBAL_SYMBOL_NAMES, CU_JIT_GLOBAL_SYMBOL_ADDRESSES,
                           CU_JIT_GLOBAL_SYMBOL_COUNT};
    void *values[]{names.data(), addresses.data(), reinterpret_cast<void *>(names.size())};
    check(cuModuleLoadDataEx(&m.native.value, cubin.unbound().data(), names.empty() ? 0 : 3,
                             options, values));
  }

  // Compiles a whole program as nvcc does. Its tables of virtual functions
  // then hold indices, where the driver's linker would put code addresses.
  static bool compile(const Bytes &ptx, u32 arch, Bytes &cubin) {
    Owned<nvPTXCompilerHandle, [](nvPTXCompilerHandle h) { nvPTXCompilerDestroy(&h); }> compiler;
    auto target = "--gpu-name=sm_" + std::to_string(arch);
    const char *options[]{target.c_str()};
    size_t bytes;
    if (nvPTXCompilerCreate(&compiler.value, ptx.size() - 1,
                            reinterpret_cast<const char *>(ptx.data())) ||
        nvPTXCompilerCompile(compiler.value, 1, options) ||
        nvPTXCompilerGetCompiledProgramSize(compiler.value, &bytes) || bytes > MaxImage)
      return false;
    cubin.resize(bytes);
    return !nvPTXCompilerGetCompiledProgram(compiler.value, cubin.data());
  }

  // The driver may know a newer PTX version, and it names errors properly.
  Bytes link(Bytes &ptx, u32 arch) {
    if (Bytes cubin; compile(ptx, arch, cubin))
      return cubin;
    Owned<CUlinkState, cuLinkDestroy> state;
    check(cuLinkCreate(0, nullptr, nullptr, &state.value));
    check(cuLinkAddData(state.value, CU_JIT_INPUT_PTX, ptx.data(), ptx.size(), "module", 0,
                        nullptr, nullptr));
    void *linked;
    size_t bytes;
    check(cuLinkComplete(state.value, &linked, &bytes));
    ensure(bytes <= MaxImage, CUDA_ERROR_INVALID_IMAGE);
    auto p = static_cast<Byte *>(linked);
    return Bytes(p, p + bytes);
  }

  u64 loadModule(View data) {
    room(modules);
    u32 arch = attribute(CU_DEVICE_ATTRIBUTE_COMPUTE_CAPABILITY_MAJOR) * 10 +
               attribute(CU_DEVICE_ATTRIBUTE_COMPUTE_CAPABILITY_MINOR);
    auto choices = candidates(data, arch);
    for (auto &choice : choices) {
      try {
        auto code = choice.expand();
        return addModule(Cubin(choice.ptx ? link(code, arch) : std::move(code)));
      } catch (CUresult error) {
        // Native code for a sibling GPU may still not run here.
        if (error != CUDA_ERROR_NO_BINARY_FOR_GPU || &choice == &choices.back())
          throw;
      }
    }
    throw CUDA_ERROR_NO_BINARY_FOR_GPU;
  }

  u64 addModule(Cubin cubin) {
    u64 block = 0;
    Module m{std::move(cubin)};
    try {
      if (m.cubin.bytes && m.cubin.obstacle.empty()) {
        block = allocate(m.blockBytes());
        m.place(block);
        auto initial = m.cubin.contents(m.base);
        memory.writable(m.base, initial.size());
        check(cuMemcpyHtoD(m.base, initial.data(), initial.size()));
        check(cuStreamSynchronize(nullptr));
        m.constantsChanged = true; // pointers in constants use the aliases
      }
      bind(m);
      u64 id = nextId++;
      auto it = modules.emplace(id, std::move(m)).first;
      try {
        if (block)
          blocks.emplace(block, id);
      } catch (...) {
        modules.erase(it);
        throw;
      }
      return id;
    } catch (...) {
      if (block)
        memory.free(block);
      throw;
    }
  }

  void unload(u64 id) {
    auto &m = find(modules, id);
    check(cuModuleUnload(m.native.value));
    m.native.value = nullptr;
    for (auto &[_, function] : m.functions)
      functions.erase(function);
    u64 block = m.block;
    blocks.erase(block);
    modules.erase(id);
    if (block)
      memory.free(block);
  }

  Function describe(u64 module, const std::string &name) {
    Function f{nullptr, module, name, {}};
    check(cuModuleGetFunction(&f.native, find(modules, module).native.value, name.c_str()));
    for (size_t i = 0;; ++i) {
      size_t offset, bytes;
      auto result = cuFuncGetParamInfo(f.native, i, &offset, &bytes);
      if (result == CUDA_ERROR_INVALID_VALUE)
        break; // past the last one
      check(result);
      ensure(offset <= MaxParams && bytes <= MaxParams - offset, CUDA_ERROR_NOT_SUPPORTED);
      f.params.emplace_back(offset, bytes);
      f.bytes = std::max<u32>(f.bytes, offset + bytes);
    }
    return f;
  }

  u64 function(u64 module, const std::string &name) {
    auto &known = find(modules, module).functions;
    if (auto it = known.find(name); it != known.end())
      return it->second;
    auto f = describe(module, name);
    u64 id = nextId++;
    auto it = known.emplace(name, id).first;
    try {
      functions.emplace(id, std::move(f));
    } catch (...) {
      known.erase(it);
      throw;
    }
    return id;
  }

  std::pair<u64, u64> global(u64 module, const std::string &name) {
    auto &m = find(modules, module);
    if (m.cubin.obstacle.empty()) {
      auto it = m.cubin.symbols.find(name);
      ensure(it != m.cubin.symbols.end() && it->second.bytes, CUDA_ERROR_NOT_FOUND);
      return {m.base + it->second.offset, it->second.bytes};
    }
    CUdeviceptr ptr;
    size_t bytes;
    check(cuModuleGetGlobal(&ptr, &bytes, m.native.value, name.c_str()));
    m.globals[ptr] = bytes;
    return {ptr, bytes};
  }

  template <class F> void constants(Module &m, F visit) {
    if (!m.cubin.obstacle.empty())
      return;
    for (auto &[name, s] : m.cubin.symbols) {
      if (!s.constant || !s.bytes)
        continue;
      CUdeviceptr bank;
      size_t bytes;
      check(cuModuleGetGlobal(&bank, &bytes, m.native.value, name.c_str()));
      ensure(bytes == s.bytes, CUDA_ERROR_INVALID_IMAGE);
      visit(name, bank, s);
    }
  }

  void launch(Reader &in, bool cooperative) {
    auto &f = find(functions, in.get());
    std::array<u32, 6> d;
    for (auto &n : d)
      n = in.u();
    u32 shared = in.u();
    auto queue = stream(in.get());
    ensure(std::find(d.begin(), d.end(), 0) == d.end());
    ensure(in.data.size() == f.bytes);
    auto packed = in.take(f.bytes);
    std::vector<void *> params;
    for (auto [offset, _] : f.params)
      params.push_back(const_cast<Byte *>(packed.data()) + offset);

    // Nothing limits what a kernel may write through a pointer.
    memory.writableAll();
    auto &m = modules.at(f.module);
    if (m.constantsChanged) {
      constants(m, [&](auto &, CUdeviceptr bank, const Symbol &s) {
        check(cuMemcpyDtoD(bank, m.base + s.offset, s.bytes));
      });
      check(cuStreamSynchronize(nullptr));
      m.constantsChanged = false;
    }
    heapUsed |= m.cubin.heap;
    check(cooperative
              ? cuLaunchCooperativeKernel(f.native, d[0], d[1], d[2], d[3], d[4], d[5], shared,
                                          queue, params.data())
              : cuLaunchKernel(f.native, d[0], d[1], d[2], d[3], d[4], d[5], shared, queue,
                               params.data(), nullptr));
    check(cuStreamSynchronize(queue));
  }

  // Streams and events

  Stream makeStream(u32 flags, int priority) {
    Stream s{{}, flags, priority};
    check(cuStreamCreateWithPriority(&s.native.value, flags, priority));
    return s;
  }
  Event makeEvent(u32 flags) {
    ensure(!(flags & CU_EVENT_INTERPROCESS), CUDA_ERROR_NOT_SUPPORTED);
    Event e{{}, flags};
    check(cuEventCreate(&e.native.value, flags));
    return e;
  }

  // Session time continues across a restore, which event times of the driver
  // cannot. It moves its anchor along since the driver reports a float.
  double sinceAnchor(CUevent event) {
    float ms;
    check(cuEventElapsedTime(&ms, anchor.value, event));
    return anchorTime + ms;
  }
  void moveAnchor() {
    Owned<CUevent, cuEventDestroy> next;
    check(cuEventCreate(&next.value, CU_EVENT_DEFAULT));
    check(cuEventRecord(next.value, nullptr));
    check(cuEventSynchronize(next.value));
    if (anchor.value)
      anchorTime = sinceAnchor(next.value);
    std::swap(anchor.value, next.value);
  }
  void record(Event &e, CUstream queue) {
    const bool timed = !(e.flags & CU_EVENT_DISABLE_TIMING);
    if (timed && !anchor.value)
      moveAnchor();
    check(cuEventRecord(e.native.value, queue));
    check(cuEventSynchronize(e.native.value));
    e.recorded = e.current = true;
    if (!timed)
      return;
    e.time = sinceAnchor(e.native.value);
    if (e.time - anchorTime > 1000)
      moveAnchor();
  }
  float elapsed(Event &start, Event &end) {
    for (auto *e : {&start, &end})
      ensure(e->recorded && !(e->flags & CU_EVENT_DISABLE_TIMING), CUDA_ERROR_INVALID_HANDLE);
    if (!start.current || !end.current)
      return end.time - start.time;
    float ms;
    check(cuEventElapsedTime(&ms, start.native.value, end.native.value));
    return ms;
  }

  // cuBLAS

  // The bytes of count elements that are inc apart. A negative increment
  // walks the same range backwards.
  static u64 vector(int count, int inc) {
    if (!count)
      return 0;
    return multiply(add(multiply(count - 1, std::abs(i64(inc))), 1), sizeof(float));
  }
  using i64 = int64_t;
  static void aligned(u64 ptr, u32 width = sizeof(float)) { ensure(!(ptr % width)); }

  cublasHandle_t library(CUstream queue, u32 math = CUBLAS_DEFAULT_MATH) {
    if (!blas.value)
      check(cublasCreate(&blas.value));
    check(cublasSetStream(blas.value, reinterpret_cast<cudaStream_t>(queue)));
    check(cublasSetMathMode(blas.value, cublasMath_t(math)));
    return blas.value;
  }
  void finish(cublasStatus_t status, CUstream queue) {
    // The driver's error says more than cuBLAS's. Wait in either case.
    check(cuStreamSynchronize(queue));
    check(status);
  }

  struct Matrix {
    u64 ptr;
    int ld;
    i64 stride = 0;
    u32 width = sizeof(float);
    float *data() const { return reinterpret_cast<float *>(ptr); }
    // From the first element of the first matrix to the last of the last.
    u64 bytes(int rows, int cols, int count) const {
      u64 n = add(multiply(cols - 1, ld), rows);
      return multiply(add(n, multiply(count - 1, stride)), width);
    }
  };

  // Makes writable what a product stores in c, whose whole range is valid. A
  // gap between columns or products can span shared pages, which stay shared.
  // Steps of at most a page (see memory.hpp) skip none, so those form one run.
  void output(const Matrix &c, int rows, int cols, int count) {
    u64 run = u64(rows) * c.width, column = u64(c.ld) * c.width, product = u64(c.stride) * c.width;
    auto join = [&](int &n, u64 step) {
      if (step <= 2 * MiB) {
        run += (n - 1) * step;
        n = 1;
      }
    };
    join(cols, column);
    join(count, product);
    for (int i = 0; i < count; ++i)
      for (int j = 0; j < cols; ++j)
        writable(c.ptr + i * product + j * column, run);
  }

  // Mixed products have FP16 or BF16 inputs, FP32 scalars and FP32 compute.
  void gemm(Reader &in, bool batched, bool mixed, bool lt = false) {
    u32 ta = in.u(), tb = in.u();
    int m = size(in), n = size(in), k = size(in);
    float alpha = in.f();
    Matrix a{in.get(), size(in)}, b{in.get(), size(in)};
    float beta = in.f();
    Matrix c{in.get(), size(in)};
    auto queue = stream(in.get());
    int count = 1;
    if (batched) {
      for (auto *matrix : {&a, &b, &c}) {
        matrix->stride = in.value<i64>();
        ensure(matrix->stride >= 0, CUDA_ERROR_NOT_SUPPORTED);
      }
      count = size(in);
    }
    u32 inputs = CUDA_R_32F, outputs = CUDA_R_32F, math = CUBLAS_DEFAULT_MATH;
    if (mixed) {
      inputs = in.u();
      outputs = in.u();
      math = in.u();
    }
    u64 bias = 0, source = 0;
    if (lt) {
      inputs = in.u();
      bias = in.get();
      source = in.get();
      ensure(inputs == CUDA_R_32F || inputs == CUDA_R_16F || inputs == CUDA_R_16BF,
             CUDA_ERROR_NOT_SUPPORTED);
      ensure(m && n && k);
      a.width = b.width = c.width = inputs == CUDA_R_32F ? 4 : 2;
      if (bias) {
        aligned(bias, c.width);
        readable(bias, multiply(m, c.width));
      }
    }
    in.end();
    if (mixed) {
      ensure((inputs == CUDA_R_16F || inputs == CUDA_R_16BF) &&
                 (outputs == inputs || outputs == CUDA_R_32F) &&
                 (math == CUBLAS_DEFAULT_MATH ||
                  math == CUBLAS_MATH_DISALLOW_REDUCED_PRECISION_REDUCTION),
             CUDA_ERROR_NOT_SUPPORTED);
      a.width = b.width = 2;
      c.width = outputs == CUDA_R_32F ? 4 : 2;
    }
    ensure(ta <= CUBLAS_OP_C && tb <= CUBLAS_OP_C);
    int aRows = ta ? k : m, aCols = ta ? m : k;
    int bRows = tb ? n : k, bCols = tb ? k : n;
    ensure(a.ld >= std::max(1, aRows) && b.ld >= std::max(1, bRows) && c.ld >= std::max(1, m));
    if (!m || !n || !count)
      return;
    ensure(count == 1 || c.stride); // products cannot share one output
    for (auto &matrix : {a, b, c})
      aligned(matrix.ptr, matrix.width);
    if (lt || (k && alpha)) { // otherwise A and B are not referenced
      readable(a.ptr, a.bytes(aRows, aCols, count));
      readable(b.ptr, b.bytes(bRows, bCols, count));
    }
    u64 bytes = c.bytes(m, n, count);
    readable(c.ptr, bytes);
    auto h = library(queue, math);
    auto opA = cublasOperation_t(ta), opB = cublasOperation_t(tb);
    if (lt) {
      // Only host-created descriptors, matching C/D layouts and no external workspace.
      aligned(source, c.width);
      readable(source, bytes);
      auto disjoint = [&](u64 ptr, u64 length) {
        return add(ptr, length) <= c.ptr || add(c.ptr, bytes) <= ptr;
      };
      ensure(source == c.ptr || disjoint(source, bytes));
      ensure(disjoint(a.ptr, a.bytes(aRows, aCols, 1)));
      ensure(disjoint(b.ptr, b.bytes(bRows, bCols, 1)));
      ensure(!bias || disjoint(bias, multiply(m, c.width)));
      cublasLtMatmulDescOpaque_t desc;
      cublasLtMatrixLayoutOpaque_t x, y, z;
      auto type = cudaDataType(inputs);
      check(cublasLtMatrixLayoutInit(&x, type, aRows, aCols, a.ld));
      check(cublasLtMatrixLayoutInit(&y, type, bRows, bCols, b.ld));
      check(cublasLtMatrixLayoutInit(&z, type, m, n, c.ld));
      check(cublasLtMatmulDescInit(&desc, CUBLAS_COMPUTE_32F, CUDA_R_32F));
      check(cublasLtMatmulDescSetAttribute(&desc, CUBLASLT_MATMUL_DESC_TRANSA, &opA, sizeof(opA)));
      check(cublasLtMatmulDescSetAttribute(&desc, CUBLASLT_MATMUL_DESC_TRANSB, &opB, sizeof(opB)));
      if (bias) {
        auto epilogue = CUBLASLT_EPILOGUE_BIAS;
        check(cublasLtMatmulDescSetAttribute(&desc, CUBLASLT_MATMUL_DESC_EPILOGUE,
                                             &epilogue, sizeof(epilogue)));
        check(cublasLtMatmulDescSetAttribute(&desc, CUBLASLT_MATMUL_DESC_BIAS_POINTER,
                                             &bias, sizeof(bias)));
      }
      output(c, m, n, 1);
      return finish(cublasLtMatmul(reinterpret_cast<cublasLtHandle_t>(h), &desc,
                                  &alpha, a.data(), &x, b.data(), &y, &beta,
                                  reinterpret_cast<const void *>(source), &z, c.data(), &z,
                                  nullptr, nullptr, 0, queue), queue);
    }
    if (mixed) {
      output(c, m, n, count);
      if (!alpha)
        k = 0; // cuBLAS may read A and B for a zero alpha, and they were not checked
      auto from = cudaDataType(inputs), to = cudaDataType(outputs);
      return finish(
          batched ? cublasGemmStridedBatchedEx(
                        h, opA, opB, m, n, k, &alpha, a.data(), from, a.ld, a.stride, b.data(),
                        from, b.ld, b.stride, &beta, c.data(), to, c.ld, c.stride, count,
                        CUBLAS_COMPUTE_32F, CUBLAS_GEMM_DEFAULT)
                  : cublasGemmEx(h, opA, opB, m, n, k, &alpha, a.data(), from, a.ld, b.data(),
                                 from, b.ld, &beta, c.data(), to, c.ld, CUBLAS_COMPUTE_32F,
                                 CUBLAS_GEMM_DEFAULT),
          queue);
    }
    writable(c.ptr, bytes);
    finish(batched
               ? cublasSgemmStridedBatched(h, opA, opB, m, n, k, &alpha, a.data(), a.ld,
                                           a.stride, b.data(), b.ld, b.stride, &beta, c.data(),
                                           c.ld, c.stride, count)
               : cublasSgemm(h, opA, opB, m, n, k, &alpha, a.data(), a.ld, b.data(), b.ld,
                             &beta, c.data(), c.ld),
           queue);
  }

  void vectors(Op op, Reader &in, Packet &out) {
    int n = size(in);
    float alpha = op == Op::BlasDot ? 0 : in.f();
    u64 x = in.get();
    int incx = integer(in);
    u64 y = 0;
    int incy = 0;
    if (op != Op::BlasScale) {
      y = in.get();
      incy = integer(in);
    }
    auto queue = stream(in.get());
    in.end();
    aligned(x);
    aligned(y);
    u64 xs = vector(n, incx), ys = vector(n, incy);
    auto xp = reinterpret_cast<float *>(x), yp = reinterpret_cast<float *>(y);
    readable(x, xs);
    if (op != Op::BlasScale)
      readable(y, ys);
    float dot = 0;
    if (n) {
      auto h = library(queue);
      if (op == Op::BlasScale) {
        writable(x, xs);
        finish(cublasSscal(h, n, &alpha, xp, incx), queue);
      } else if (op == Op::BlasAxpy) {
        writable(y, ys);
        finish(cublasSaxpy(h, n, &alpha, xp, incx, yp, incy), queue);
      } else {
        finish(cublasSdot(h, n, xp, incx, yp, incy, &dot), queue);
      }
    }
    if (op == Op::BlasDot)
      out.f(dot);
  }

  void info(Packet &out) {
    char name[256];
    check(cuDeviceGetName(name, sizeof name, 0));
    CUuuid uuid;
    check(cuDeviceGetUuid(&uuid, 0));
    out.text(name).put(limit);
    for (int attr : {CU_DEVICE_ATTRIBUTE_COMPUTE_CAPABILITY_MAJOR,
                     CU_DEVICE_ATTRIBUTE_COMPUTE_CAPABILITY_MINOR,
                     CU_DEVICE_ATTRIBUTE_MULTIPROCESSOR_COUNT,
                     CU_DEVICE_ATTRIBUTE_MAX_THREADS_PER_BLOCK, CU_DEVICE_ATTRIBUTE_WARP_SIZE,
                     CU_DEVICE_ATTRIBUTE_CLOCK_RATE,
                     CU_DEVICE_ATTRIBUTE_MAX_SHARED_MEMORY_PER_BLOCK,
                     CU_DEVICE_ATTRIBUTE_MAX_REGISTERS_PER_BLOCK,
                     CU_DEVICE_ATTRIBUTE_MAX_THREADS_PER_MULTIPROCESSOR,
                     CU_DEVICE_ATTRIBUTE_L2_CACHE_SIZE,
                     CU_DEVICE_ATTRIBUTE_GLOBAL_MEMORY_BUS_WIDTH,
                     CU_DEVICE_ATTRIBUTE_MEMORY_CLOCK_RATE})
      out.u(attribute(attr));
    out.raw(&uuid, sizeof uuid);
  }

  void dispatch(Op op, Reader &in, Packet &out);
  void save(Out &out);
  void restore(In &in);
};

void Compute::Impl::dispatch(Op op, Reader &in, Packet &out) {
  // Each case reads its whole request before it changes anything.
  auto id = [&] {
    u64 value = in.get();
    in.end();
    return value;
  };
  switch (op) {
  case Op::Info:
    in.end();
    return info(out);
  case Op::Attribute: {
    u32 attr = in.u();
    in.end();
    out.u(unavailable(attr) ? 0 : attribute(attr));
    return;
  }
  case Op::DriverVersion: {
    in.end();
    int version;
    check(cuDriverGetVersion(&version));
    out.u(version);
    return;
  }
  case Op::Memory: {
    in.end();
    size_t free, total;
    check(cuMemGetInfo(&free, &total));
    auto s = memory.stats();
    u64 used = std::min(limit, std::max(s.allocated, s.mapped));
    out.put(std::min<u64>(free, limit - used)).put(limit);
    return;
  }
  case Op::New:
    out.put(allocate(id()));
    return;
  case Op::Free: {
    u64 ptr = id();
    ensure(!blocks.contains(ptr)); // a module's globals
    return memory.free(ptr);
  }
  case Op::Fill: {
    u64 dst = in.get(), count = in.get();
    u32 width = in.u(), value = in.u();
    in.end();
    ensure(width == 1 || width == 2 || width == 4);
    ensure(!(dst % width));
    if (!count)
      return;
    writable(dst, multiply(count, width));
    check(width == 1   ? cuMemsetD8(dst, value, count)
          : width == 2 ? cuMemsetD16(dst, value, count)
                       : cuMemsetD32(dst, value, count));
    return check(cuStreamSynchronize(nullptr));
  }
  case Op::Upload: {
    u64 dst = in.get();
    auto data = in.take(in.data.size());
    valid(data.size() <= Transfer);
    if (data.empty())
      return;
    writable(dst, data.size());
    check(cuMemcpyHtoD(dst, data.data(), data.size()));
    // The driver may return while it still copies from its staging buffer.
    return check(cuStreamSynchronize(nullptr));
  }
  case Op::Download: {
    u64 src = in.get(), bytes = in.get();
    in.end();
    valid(bytes <= Transfer);
    if (!bytes)
      return;
    readable(src, bytes);
    size_t start = out.data.size();
    out.data.resize(start + bytes);
    return check(cuMemcpyDtoH(out.data.data() + start, src, bytes));
  }
  case Op::Copy: {
    u64 dst = in.get(), src = in.get(), bytes = in.get();
    in.end();
    if (!bytes)
      return;
    readable(src, bytes);
    writable(dst, bytes);
    check(cuMemcpyDtoD(dst, src, bytes));
    return check(cuStreamSynchronize(nullptr));
  }
  case Op::Load:
    out.put(loadModule(in.take(in.data.size())));
    return;
  case Op::Unload:
    return unload(id());
  case Op::Function: {
    u64 module = in.get();
    auto name = in.text();
    in.end();
    u64 handle = function(module, name);
    auto &f = functions.at(handle);
    out.put(handle).u(f.params.size());
    for (auto [offset, bytes] : f.params)
      out.u(offset).u(bytes);
    return;
  }
  case Op::Global: {
    u64 module = in.get();
    auto name = in.text();
    in.end();
    auto [ptr, bytes] = global(module, name);
    out.put(ptr).put(bytes);
    return;
  }
  case Op::Launch:
  case Op::Cooperative:
    return launch(in, op == Op::Cooperative);
  case Op::FuncAttribute: {
    auto &f = find(functions, in.get());
    u32 attr = in.u();
    in.end();
    int value;
    check(cuFuncGetAttribute(&value, CUfunction_attribute(attr), f.native));
    out.u(value);
    return;
  }
  case Op::Occupancy: {
    auto &f = find(functions, in.get());
    int block = size(in);
    u64 shared = in.get();
    in.end();
    int blocksPerSM;
    check(cuOccupancyMaxActiveBlocksPerMultiprocessor(&blocksPerSM, f.native, block, shared));
    out.u(blocksPerSM);
    return;
  }
  case Op::Sync:
    in.end();
    return check(cuCtxSynchronize());
  case Op::StreamNew: {
    u32 flags = in.u();
    int priority = integer(in);
    in.end();
    room(streams);
    auto s = makeStream(flags, priority);
    streams.emplace(nextId, std::move(s));
    out.put(nextId++);
    return;
  }
  case Op::StreamDrop: {
    u64 handle = id();
    find(streams, handle);
    streams.erase(handle);
    return;
  }
  case Op::StreamSync:
    return check(cuStreamSynchronize(stream(id())));
  case Op::PriorityRange: {
    in.end();
    int least, greatest;
    check(cuCtxGetStreamPriorityRange(&least, &greatest));
    out.u(least).u(greatest);
    return;
  }
  case Op::StreamPriority: {
    int priority;
    check(cuStreamGetPriority(stream(id()), &priority));
    out.u(priority);
    return;
  }
  case Op::EventNew: {
    u32 flags = in.u();
    in.end();
    room(events);
    auto e = makeEvent(flags);
    events.emplace(nextId, std::move(e));
    out.put(nextId++);
    return;
  }
  case Op::EventDrop: {
    u64 handle = id();
    find(events, handle);
    events.erase(handle);
    return;
  }
  case Op::EventSync:
    return check(cuEventSynchronize(find(events, id()).native.value));
  case Op::Record: {
    auto &e = find(events, in.get());
    return record(e, stream(id()));
  }
  case Op::Wait: {
    auto queue = stream(in.get());
    check(cuStreamWaitEvent(queue, find(events, id()).native.value, CU_EVENT_WAIT_DEFAULT));
    return check(cuStreamSynchronize(queue));
  }
  case Op::Elapsed: {
    auto &start = find(events, in.get());
    out.f(elapsed(start, find(events, id())));
    return;
  }
  case Op::BlasScale:
  case Op::BlasAxpy:
  case Op::BlasDot:
    return vectors(op, in, out);
  case Op::BlasLtMatmul:
    return gemm(in, false, false, true);
  case Op::BlasGemm:
  case Op::BlasGemmBatched:
    return gemm(in, op == Op::BlasGemmBatched, false);
  case Op::BlasGemmEx:
  case Op::BlasGemmStridedBatchedEx:
    return gemm(in, op == Op::BlasGemmStridedBatchedEx, true);
  default:
    throw std::invalid_argument("not a compute operation");
  }
}

void Compute::Impl::save(Out &out) {
  // Refuse before writing anything.
  valid(!heapUsed, "cannot checkpoint a GPU program that used malloc in a kernel");
  for (auto &[_, m] : modules)
    valid(m.cubin.obstacle.empty(), ("cannot checkpoint a GPU module with " +
                                     m.cubin.obstacle).c_str());
  if (anchor.value)
    moveAnchor();

  out.put(Version);
  out.put(attribute(CU_DEVICE_ATTRIBUTE_COMPUTE_CAPABILITY_MAJOR));
  out.put(attribute(CU_DEVICE_ATTRIBUTE_COMPUTE_CAPABILITY_MINOR));
  out.put(nextId);
  out.put(std::bit_cast<u64>(anchorTime));
  memory.save(out);

  out.put(modules.size());
  for (auto &[id, m] : modules) {
    out.put(id);
    out.blob(m.cubin.data);
    out.put(m.block);
    // A kernel may have stored a pointer into the constant bank.
    std::map<std::string, u64> banks;
    if (m.cubin.constantPointers)
      constants(m, [&](auto &name, CUdeviceptr bank, const Symbol &) { banks[name] = bank; });
    out.put(banks.size());
    for (auto &[name, bank] : banks) {
      out.text(name);
      out.put(bank);
    }
    out.put(m.functions.size());
    for (auto &[name, function] : m.functions) {
      out.text(name);
      out.put(function);
    }
  }
  out.put(streams.size());
  for (auto &[id, s] : streams) {
    out.put(id);
    out.put(s.flags);
    out.put(u32(s.priority));
  }
  out.put(events.size());
  for (auto &[id, e] : events) {
    out.put(id);
    out.put(e.flags);
    out.put(e.recorded);
    out.put(std::bit_cast<u64>(e.time));
  }
}

void Compute::Impl::restore(In &in) {
  valid(nextId == 3 && !memory.stats().allocated, "GPU session is not empty");
  valid(in.get() == Version, "unknown GPU compute checkpoint");
  int major = in.get(INT_MAX), minor = in.get(INT_MAX);
  valid(major == attribute(CU_DEVICE_ATTRIBUTE_COMPUTE_CAPABILITY_MAJOR) &&
            minor == attribute(CU_DEVICE_ATTRIBUTE_COMPUTE_CAPABILITY_MINOR),
        "GPU checkpoint is from another GPU architecture");
  nextId = in.get();
  anchorTime = std::bit_cast<double>(in.get());
  memory.restore(in);

  std::set<u64> used;
  auto handle = [&] {
    u64 id = in.get();
    valid(id >= 3 && id < nextId && used.insert(id).second, "invalid GPU checkpoint handle");
    return id;
  };
  for (u64 n = in.get(MaxObjects); n--;) {
    u64 id = handle();
    auto &m = modules.emplace(id, Module{Cubin(in.blob(MaxImage))}).first->second;
    m.place(in.get());
    valid(m.cubin.obstacle.empty(), "invalid GPU checkpoint module");
    valid(m.cubin.bytes ? memory.contains(m.block, m.blockBytes()) &&
                              blocks.emplace(m.block, id).second
                        : !m.block,
          "GPU checkpoint lacks a module's globals");
    bind(m);
    m.constantsChanged = true; // the bank has the contents from the file
    std::map<std::string, u64> banks;
    for (u64 i = in.get(MaxImage); i--;) {
      auto name = in.text();
      banks[name] = in.get();
    }
    if (!banks.empty())
      constants(m, [&](auto &name, CUdeviceptr bank, const Symbol &) {
        auto it = banks.find(name);
        valid(it != banks.end() && it->second == bank,
              "GPU checkpoint has kernels that use addresses of constants, "
              "and the driver placed those elsewhere");
      });
    for (u64 i = in.get(MaxImage); i--;) {
      auto name = in.text();
      u64 function = handle();
      functions.emplace(function, describe(id, name));
      valid(m.functions.emplace(name, function).second, "invalid GPU checkpoint function");
    }
  }
  for (u64 n = in.get(MaxObjects); n--;) {
    u64 id = handle();
    u32 flags = in.get(UINT32_MAX), priority = in.get(UINT32_MAX);
    streams.emplace(id, makeStream(flags, int(priority)));
  }
  for (u64 n = in.get(MaxObjects); n--;) {
    u64 id = handle();
    auto e = makeEvent(in.get(UINT32_MAX));
    e.recorded = in.get(1);
    e.time = std::bit_cast<double>(in.get());
    events.emplace(id, std::move(e));
  }
}

Compute::Compute(u32 slot, int poolFd, u64 limitBytes)
    : impl(std::make_unique<Impl>(slot, poolFd, limitBytes)) {}
Compute::~Compute() = default;
void Compute::dispatch(Op op, Reader &in, Packet &out) { impl->dispatch(op, in, out); }
void Compute::save(Out &out) { impl->save(out); }
void Compute::restore(In &in) { impl->restore(in); }
MemoryStats Compute::stats() const { return impl->memory.stats(); }
} // namespace vx
