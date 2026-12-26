// Hardware integration test. Run the same executable with native libcuda and
// with the guest DSO and a backend (VIRTAX_GPU_SOCKET or the VM's vsock).
// From worker/gpu, for each format in ptx cubin fatbin:
//   nvcc -arch=native --<format> tests/driver_kernel.cu -o /tmp/kernel.<format>
//   c++ -std=c++20 -I/usr/local/cuda/include tests/driver_native.cpp -lcuda -o /tmp/test-driver
//   /tmp/test-driver /tmp/kernel.ptx /tmp/kernel.cubin /tmp/kernel.fatbin
#ifdef NDEBUG
#undef NDEBUG
#endif
#include <cuda.h>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iterator>
#include <string_view>
#include <vector>

namespace {
void check(CUresult result, const char *expression, int line) {
  if (result == CUDA_SUCCESS)
    return;
  const char *name = nullptr;
  cuGetErrorName(result, &name);
  std::fprintf(stderr, "line %d failed %s (%s, %d)\n", line, expression,
               name ? name : "unknown", result);
  std::exit(1);
}
#define CUDA(expr) check((expr), #expr, __LINE__)

void run(CUmodule module, CUstream stream, bool cooperative) {
  CUfunction fn, nop;
  CUDA(cuModuleGetFunction(&fn, module, "test"));
  CUDA(cuModuleGetFunction(&nop, module, "nop"));
  CUDA(cuLaunchKernel(nop, 1, 1, 1, 1, 1, 1, 0, stream, nullptr, nullptr));
  CUDA(cuStreamSynchronize(stream));

  CUdeviceptr state, base;
  size_t bytes;
  CUDA(cuModuleGetGlobal(&state, &bytes, module, "state"));
  unsigned long long value = 0;
  assert(bytes == sizeof value);
  CUDA(cuMemcpyDtoH(&value, state, bytes));
  assert(value == 7);
  value = 13;
  CUDA(cuMemcpyHtoD(state, &value, bytes));
  CUDA(cuMemAlloc(&base, 3 * bytes));
  CUDA(cuMemsetD8(base, 0, 3 * bytes));
  CUdeviceptr out = base + bytes;
  int a = 9;
  short factor = 2;
  void *params[] = {&a, &out, &factor};
  auto verify = [&] {
    CUDA(cuStreamSynchronize(stream));
    unsigned long long result[3];
    CUDA(cuMemcpyDtoH(result, base, sizeof result));
    assert(!result[0] && result[1] == value + a * factor && !result[2]);
  };
  CUDA(cuLaunchKernel(fn, 1, 1, 1, 1, 1, 1, 0, stream, params, nullptr));
  verify();

  ++a;
  unsigned char packed[18]{};
  const size_t offsets[] = {0, 8, 16};
  const size_t sizes[] = {sizeof a, sizeof out, sizeof factor};
  for (size_t i = 0; i < 3; ++i) {
    size_t offset, size;
    CUDA(cuFuncGetParamInfo(fn, i, &offset, &size));
    assert(offset == offsets[i] && size == sizes[i]);
    std::memcpy(packed + offset, params[i], size);
  }
  size_t length = sizeof packed;
  void *extra[] = {CU_LAUNCH_PARAM_BUFFER_POINTER, packed, CU_LAUNCH_PARAM_BUFFER_SIZE,
                   &length, CU_LAUNCH_PARAM_END};
  CUDA(cuLaunchKernel(fn, 1, 1, 1, 1, 1, 1, 0, stream, nullptr, extra));
  verify();
  if (cooperative) {
    ++factor;
    CUDA(cuLaunchCooperativeKernel(fn, 1, 1, 1, 1, 1, 1, 0, stream, params));
    verify();
  }
  CUDA(cuMemFree(base));
  CUDA(cuModuleUnload(module));
}
} // namespace

int main(int argc, char **argv) {
  if (argc < 2) {
    std::fprintf(stderr, "Pass one or more PTX, CUBIN or fatbin builds of driver_kernel.cu\n");
    return 2;
  }
  CUDA(cuInit(0));
  CUcontext context;
  CUDA(cuCtxCreate(&context, nullptr, 0, 0));
  CUstream stream;
  CUDA(cuStreamCreate(&stream, CU_STREAM_NON_BLOCKING));
  int cooperative;
  CUDA(cuDeviceGetAttribute(&cooperative, CU_DEVICE_ATTRIBUTE_COOPERATIVE_LAUNCH, 0));
  for (int i = 1; i < argc; ++i) {
    CUmodule module;
    CUDA(cuModuleLoad(&module, argv[i]));
    run(module, stream, cooperative);
    std::ifstream input(argv[i], std::ios::binary);
    assert(input);
    std::vector<char> bytes(std::istreambuf_iterator<char>(input), {});
    bytes.push_back(0);
    if (std::string_view(argv[i]).ends_with(".fatbin"))
      CUDA(cuModuleLoadFatBinary(&module, bytes.data()));
    else
      CUDA(cuModuleLoadData(&module, bytes.data()));
    run(module, stream, cooperative);
    std::printf("Verified %s from file and memory (cooperative %d)\n", argv[i], cooperative);
  }
  CUDA(cuStreamDestroy(stream));
  CUDA(cuCtxDestroy(context));
}
