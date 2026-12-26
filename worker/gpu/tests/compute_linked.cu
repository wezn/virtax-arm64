// Half of a separately compiled program for compute.cpp. Two files hold a
// static variable of the same name.
static __device__ int same = PART;
#if PART == 1
extern __device__ int other(int);
__device__ int common = 40;
extern "C" __global__ void run(int *out) {
  same += 10;
  out[0] = other(2) + common++;
  out[1] = same;
}
#ifdef ADDRESS
typedef int (*Function)(int);
extern "C" __global__ void address(Function *out) { *out = other; }
#endif
#else
__device__ __noinline__ int other(int x) { return x * 100 + same++; }
#endif
