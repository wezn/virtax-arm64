// Build this same fixture as PTX, CUBIN or fatbin for driver_native.cpp.
extern "C" {
__device__ unsigned long long state = 7;

__global__ void test(int a, unsigned long long *out, short factor) {
  *out = state + a * factor;
}

__global__ void nop() {}
}
