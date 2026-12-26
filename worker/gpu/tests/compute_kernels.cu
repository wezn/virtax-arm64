// Kernels for compute.cpp, built by compute.sh into every image format.
#include <cstdio>
#include <new>

__device__ int counter = 5;
__device__ int table[4] = {10, 20, 30, 40};
__device__ int *pointer = &table[2]; // an initializer the loader must relocate
__device__ int zeroed[3];
static __device__ int hidden = 7; // only kernels can see this
__device__ __align__(4096) int aligned[2] = {1, 2};
__constant__ int scale[2] = {2, 3};
__constant__ int *constantPointer = &counter;

struct Shape {
  __device__ virtual int sides() const { return 0; }
};
struct Triangle : Shape {
  __device__ int sides() const override { return 3 + counter * 0; }
};
struct Square : Shape {
  __device__ int sides() const override { return 4 + hidden * 0; }
};

extern "C" {
__global__ void mutate(int *out) {
  out[0] = atomicAdd(&counter, 1);
  out[1] = hidden += 2;
  out[2] = *pointer;
  out[3] = scale[0] * scale[1];
  out[4] = *constantPointer;
  out[5] = ++aligned[1];
  *reinterpret_cast<int **>(out + 6) = &counter;
}
__global__ void saxpy(float a, const float *x, float *y, char tag, int n) {
  int i = blockIdx.x * blockDim.x + threadIdx.x;
  if (i < n)
    y[i] += a * x[i] + tag;
}
__global__ void construct(void *memory, int square) {
  if (square)
    new (memory) Square;
  else
    new (memory) Triangle;
}
__global__ void sides(int *out, const Shape *shape) { *out = shape->sides(); }
__global__ void chase(int *out, int **where) { *out = **where; }
__global__ void empty() {}
__global__ void rendezvous(int *sum) {
  // Every block must reach the barrier, so this needs a cooperative launch.
  atomicAdd(sum, 1);
}
__global__ void say(int n) { printf("kernel says %d\n", n); }
}
