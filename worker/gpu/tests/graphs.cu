#include <cuda_runtime.h>
#include <cassert>
#include <cstdio>

__global__ void add(int *x, int value) { *x += value; }

int main() {
  cudaStream_t s, replay;
  assert(cudaStreamCreateWithFlags(&s, cudaStreamNonBlocking) == cudaSuccess);
  assert(cudaStreamCreate(&replay) == cudaSuccess);
  int *p;
  assert(cudaMalloc(&p, 3 * sizeof(int)) == cudaSuccess);
  int values[] = {4, 5, 6};
  assert(cudaMemcpy(p, values, sizeof(values), cudaMemcpyHostToDevice) == cudaSuccess);
  assert(cudaStreamBeginCapture(s, cudaStreamCaptureModeGlobal) == cudaSuccess);
  cudaStreamCaptureStatus status;
  unsigned long long token = 0;
  assert(cudaStreamGetCaptureInfo(s, &status, &token) == cudaSuccess);
  assert(status == cudaStreamCaptureStatusActive && token);
  int delta = 7;
  add<<<1, 1, 0, s>>>(p, delta);
  assert(cudaGetLastError() == cudaSuccess);
  delta = 99;
  assert(cudaMemcpyAsync(p + 1, p, sizeof(int), cudaMemcpyDeviceToDevice, s) == cudaSuccess);
  assert(cudaMemsetAsync(p + 2, 0, sizeof(int), s) == cudaSuccess);
  cudaGraph_t graph;
  assert(cudaStreamEndCapture(s, &graph) == cudaSuccess);
  size_t count;
  assert(cudaGraphGetNodes(graph, nullptr, &count) == cudaSuccess && count == 3);
  cudaGraphExec_t exec;
  assert(cudaGraphInstantiate(&exec, graph, 0) == cudaSuccess);
  assert(cudaGraphDestroy(graph) == cudaSuccess);
  assert(cudaStreamDestroy(s) == cudaSuccess);
  for (int i = 0; i <= 2; ++i) {
    if (i) assert(cudaGraphLaunch(exec, replay) == cudaSuccess);
    assert(cudaStreamSynchronize(replay) == cudaSuccess);
    assert(cudaMemcpy(values, p, sizeof(values), cudaMemcpyDeviceToHost) == cudaSuccess);
    assert(values[0] == 4 + 7 * i && values[1] == (i ? values[0] : 5));
    assert(values[2] == (i ? 0 : 6));
  }
  assert(cudaGraphExecDestroy(exec) == cudaSuccess);
  assert(cudaGraphLaunch(exec, replay) == cudaErrorInvalidResourceHandle);
  assert(cudaStreamBeginCapture(replay, cudaStreamCaptureModeRelaxed) == cudaSuccess);
  assert(cudaMemcpyAsync(values, p, sizeof(values), cudaMemcpyDeviceToHost, replay) ==
         cudaErrorStreamCaptureUnsupported);
  assert(cudaStreamIsCapturing(replay, &status) == cudaSuccess);
  assert(status == cudaStreamCaptureStatusInvalidated);
  assert(cudaMemsetAsync(p, 0, 4, replay) == cudaErrorStreamCaptureInvalidated);
  assert(cudaStreamEndCapture(replay, &graph) == cudaErrorStreamCaptureInvalidated && !graph);
  cudaEvent_t event;
  assert(cudaEventCreate(&event) == cudaSuccess);
  assert(cudaStreamBeginCapture(replay, cudaStreamCaptureModeGlobal) == cudaSuccess);
  assert(cudaMemset(p, 0, sizeof(int)) == cudaErrorStreamCaptureImplicit);
  assert(cudaEventRecord(event, replay) == cudaErrorStreamCaptureUnsupported);
  assert(cudaStreamEndCapture(replay, &graph) == cudaErrorStreamCaptureInvalidated && !graph);
  assert(cudaEventDestroy(event) == cudaSuccess);
  assert(cudaStreamBeginCapture(replay, cudaStreamCaptureModeThreadLocal) == cudaSuccess);
  assert(cudaLaunchHostFunc(replay, [](void *) { assert(false); }, nullptr) ==
         cudaErrorStreamCaptureUnsupported);
  assert(cudaStreamEndCapture(replay, &graph) == cudaErrorStreamCaptureInvalidated && !graph);
  assert(cudaStreamDestroy(replay) == cudaSuccess);
  assert(cudaFree(p) == cudaSuccess);
  puts("Deferred kernel, D2D, memset, replay and invalidation passed");
}
