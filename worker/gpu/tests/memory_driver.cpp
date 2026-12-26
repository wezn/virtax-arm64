// One GPU backend process for memory_test.py. It reads a command per line and answers with a line.
// The linker sends the driver calls below through here so that a test can make one fail.
#include "../host/checkpoint.hpp"
#include "../host/memory.hpp"
#include <cuda.h>
#include <iostream>
#include <map>
#include <sstream>
#include <sys/resource.h>

namespace {
std::map<std::string, int> failures; // Calls left until the one that fails.
bool fails(const char *name) {
  auto it = failures.find(name);
  if (it == failures.end() || it->second-- > 1)
    return false;
  failures.erase(it);
  return true;
}
} // namespace
#define TEXT_(x) #x
#define TEXT(x) TEXT_(x)
#define JOIN_(a, b) a##b
#define JOIN(a, b) JOIN_(a, b)
#define WRAP(name, parameters, arguments)                                                          \
  extern "C" CUresult JOIN(__real_, name) parameters;                                              \
  extern "C" CUresult JOIN(__wrap_, name) parameters {                                             \
    return fails(TEXT(name)) ? CUDA_ERROR_UNKNOWN : JOIN(__real_, name) arguments;                 \
  }
WRAP(cuMemCreate,
     (CUmemGenericAllocationHandle * h, size_t n, const CUmemAllocationProp *p,
      unsigned long long f),
     (h, n, p, f))
WRAP(cuMemMap,
     (CUdeviceptr p, size_t n, size_t o, CUmemGenericAllocationHandle h, unsigned long long f),
     (p, n, o, h, f))
WRAP(cuMemUnmap, (CUdeviceptr p, size_t n), (p, n))
WRAP(cuMemSetAccess, (CUdeviceptr p, size_t n, const CUmemAccessDesc *d, size_t c), (p, n, d, c))
WRAP(cuMemImportFromShareableHandle,
     (CUmemGenericAllocationHandle * h, void *o, CUmemAllocationHandleType t), (h, o, t))
WRAP(cuMemExportToShareableHandle,
     (void *o, CUmemGenericAllocationHandle h, CUmemAllocationHandleType t, unsigned long long f),
     (o, h, t, f))
WRAP(cuMemcpyDtoD, (CUdeviceptr d, CUdeviceptr s, size_t n), (d, s, n))

namespace {
using namespace vx;
void cu(CUresult r) {
  if (r)
    throw r;
}
// touch follows count pointers stored at list and increments the integer behind each. The host
// cannot know what it writes.
const char *kernels = R"(
.version 7.0
.target sm_75
.address_size 64
.visible .entry touch(.param .u64 list, .param .u32 count) {
  .reg .pred %p;
  .reg .b32 %i, %n, %v;
  .reg .b64 %l, %t;
  ld.param.u64 %l, [list];
  ld.param.u32 %n, [count];
  mov.u32 %i, 0;
next:
  setp.ge.u32 %p, %i, %n;
  @%p bra done;
  ld.global.u64 %t, [%l];
  ld.global.u32 %v, [%t];
  add.u32 %v, %v, 1;
  st.global.u32 [%t], %v;
  add.u64 %l, %l, 8;
  add.u32 %i, %i, 1;
  bra next;
done:
  ret;
}
)";

struct Test {
  int pool;
  CUmodule module{};
  CUfunction touch{};
  std::map<u64, std::unique_ptr<Memory>> sessions;
  Memory *m = nullptr;

  std::string run(std::istringstream &in) {
    std::string op, path;
    in >> op;
    std::ostringstream out;
    auto n = [&] {
      u64 v;
      in >> v;
      valid(!in.fail(), "missing argument");
      return v;
    };
    if (op == "open") {
      u64 slot = n(), limit = n();
      valid(slot >= MaxSessions || !sessions[slot], "test slot is open");
      auto created = std::make_unique<Memory>(slot, pool, limit);
      m = (sessions[slot] = std::move(created)).get();
    } else if (op == "use")
      m = sessions.at(n()).get();
    else if (op == "close") {
      sessions.erase(n());
      m = nullptr;
    } else if (op == "alloc")
      out << m->allocate(n());
    else if (op == "free")
      m->free(n());
    else if (op == "contains") {
      u64 p = n();
      out << m->contains(p, n());
    } else if (op == "fill") { // Address, bytes, value.
      u64 p = n(), bytes = n();
      m->writable(p, bytes);
      cu(cuMemsetD8(p, n(), bytes));
      cu(cuCtxSynchronize());
    } else if (op == "put") { // Address, 64-bit value.
      u64 p = n(), value = n();
      m->writable(p, 8);
      cu(cuMemcpyHtoD(p, &value, 8));
    } else if (op == "get") {
      u64 value;
      cu(cuMemcpyDtoH(&value, n(), 8));
      out << value;
    } else if (op == "same") { // Address, bytes: the value if every byte has it.
      u64 p = n();
      Bytes data(n());
      cu(cuMemcpyDtoH(data.data(), p, data.size()));
      bool same = std::all_of(data.begin(), data.end(), [&](Byte b) { return b == data[0]; });
      out << (same ? int(data[0]) : -1);
    } else if (op == "touch") { // List address, count.
      u64 list = n();
      u32 count = n();
      void *args[] = {&list, &count};
      m->writableAll();
      cu(cuLaunchKernel(touch, 1, 1, 1, 1, 1, 1, 0, nullptr, args, nullptr));
      cu(cuCtxSynchronize());
    } else if (op == "writable") {
      u64 p = n();
      m->writable(p, n());
    } else if (op == "all")
      m->writableAll();
    else if (op == "access") { // 1 for reading only, 3 for writing too.
      unsigned long long flags;
      CUmemLocation device{CU_MEM_LOCATION_TYPE_DEVICE, 0};
      cu(cuMemGetAccess(&flags, &device, n()));
      out << flags;
    } else if (op == "save") {
      in >> path;
      Out file(path.c_str());
      m->save(file);
      file.finish();
    } else if (op == "restore") {
      in >> path;
      In file(path.c_str());
      m->restore(file);
      file.end();
    } else if (op == "stats") {
      auto s = m->stats();
      out << s.allocated << ' ' << s.mapped << ' ' << s.shared << ' ' << s.cow << ' ' << s.imported;
    } else if (op == "fail") {
      in >> path;
      if (auto calls = n())
        failures[path] = calls;
      else
        failures.erase(path);
    } else if (op == "failing")
      out << failures.size();
    else if (op == "files") { // Descriptors this process may open.
      rlimit limit{n(), 0};
      rlimit now;
      getrlimit(RLIMIT_NOFILE, &now);
      limit.rlim_max = now.rlim_max;
      valid(!setrlimit(RLIMIT_NOFILE, &limit), "setrlimit");
    } else if (op == "kill")
      _exit(9);
    else
      throw std::invalid_argument("unknown test command");
    return out.str();
  }
};
} // namespace

int main(int argc, char **argv) {
  CUcontext context;
  Test test{argc > 1 ? atoi(argv[1]) : -1, {}, {}, {}, nullptr};
  try {
    cu(cuInit(0));
    cu(cuDevicePrimaryCtxRetain(&context, 0));
    cu(cuCtxSetCurrent(context));
    cu(cuModuleLoadData(&test.module, kernels));
    cu(cuModuleGetFunction(&test.touch, test.module, "touch"));
  } catch (CUresult r) {
    std::cout << "no GPU " << r << std::endl;
    return 1;
  }
  std::cout << "ready" << std::endl;
  for (std::string line; std::getline(std::cin, line);) {
    std::istringstream in(line);
    try {
      auto answer = test.run(in);
      std::cout << "ok " << answer << std::endl;
    } catch (CUresult r) {
      std::cout << "cuda " << r << std::endl;
    } catch (const std::invalid_argument &e) {
      std::cout << "invalid " << e.what() << std::endl;
    } catch (const std::exception &e) {
      std::cout << "error " << e.what() << std::endl;
    }
  }
  test.sessions.clear();
  cuModuleUnload(test.module);
  cuDevicePrimaryCtxRelease(0);
}
