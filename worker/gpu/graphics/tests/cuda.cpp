// Check that a worker thread can alternate CUDA and graphics calls without
// dropping its CUDA context or leaving an EGL context current.
#include "../host.hpp"
#include "../commands.hpp"
#include "../../host/checkpoint.hpp"
#include <EGL/egl.h>
#include <cuda.h>
#include <cstdio>
#include <future>

using namespace vx;
using namespace vx::graphics;

namespace {
void cuda(CUresult result) {
  const char *what = "CUDA failure";
  if (result != CUDA_SUCCESS) {
    cuGetErrorName(result, &what);
    throw std::runtime_error(what);
  }
}
struct Worker {
  CUdevice device;
  CUcontext context;
  CUdeviceptr word;
  Worker() {
    cuda(cuDeviceGet(&device, 0));
    cuda(cuDevicePrimaryCtxRetain(&context, device));
    cuda(cuCtxPushCurrent(context));
    cuda(cuMemAlloc(&word, sizeof(u32)));
    cuda(cuMemsetD32(word, 0xfde4a30b, 1));
    checkCurrent();
  }
  void checkCurrent() {
    CUcontext actual;
    cuda(cuCtxGetCurrent(&actual));
    valid(actual == context, "CUDA context changed");
    valid(eglGetCurrentContext() == EGL_NO_CONTEXT && eglGetCurrentDisplay() == EGL_NO_DISPLAY,
          "EGL context still current");
    u32 value;
    cuda(cuMemcpyDtoH(&value, word, sizeof(value)));
    valid(value == 0xfde4a30b, "CUDA word changed");
  }
  ~Worker() {
    cuMemFree(word);
    CUcontext old;
    cuCtxPopCurrent(&old);
    cuDevicePrimaryCtxRelease(device);
  }
  u32 issue(Context &context, Cmd cmd, std::initializer_list<u32> args = {}) {
    Packet request, response;
    request.u(Protocol).u(u32(cmd));
    for (auto word : args)
      request.u(word);
    Reader in(request.data);
    context.dispatch(in, response);
    checkCurrent();
    Reader result(response.data);
    valid(!result.u(), "GL error");
    return result.data.empty() ? 0 : result.u();
  }
};
} // namespace

int main(int argc, char **argv) {
  valid(argc == 2);
  cuda(cuInit(0));
  Worker origin;
  Context first, second;
  origin.issue(first, Cmd::Start, {64, 64});
  origin.issue(first, Cmd::ClearColor, {0, 0, 0x3f800000, 0x3f800000});
  origin.issue(first, Cmd::Clear, {GL_COLOR_BUFFER_BIT});
  constexpr auto read = Cmd::ReadPixels;
  auto rgba = {0U, 0U, 1U, 1U, u32(GL_RGBA), u32(GL_UNSIGNED_BYTE)};
  auto concurrent = std::async(std::launch::async, [&] {
    Worker other;
    other.issue(second, Cmd::Start, {24, 24});
    other.issue(second, Cmd::ClearColor, {0x3f800000, 0, 0, 0x3f800000});
    other.issue(second, Cmd::Clear, {GL_COLOR_BUFFER_BIT});
    for (int i = 0; i < 16; ++i)
      valid(other.issue(second, read, rgba) == 0xff0000ff);
  });
  for (int i = 0; i < 16; ++i)
    valid(origin.issue(first, read, rgba) == 0xffff0000);
  concurrent.get();
  valid(origin.issue(second, read, rgba) == 0xff0000ff);
  {
    Out point(argv[1]);
    first.save(point);
    point.finish();
    origin.checkCurrent();
    In input(argv[1]);
    second.restore(input);
    input.end();
    origin.checkCurrent();
    std::remove(argv[1]);
  }
  valid(origin.issue(second, read, rgba) == 0xffff0000);
  origin.issue(first, Cmd::Stop);
  origin.issue(second, Cmd::Stop);
  std::puts("PASS NVIDIA CUDA/EGL coexistence, concurrent sessions and thread migration");
}
