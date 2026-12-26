// Kernels whose state cannot always be checkpointed, for compute.cpp.
#include <cstdlib>
#ifdef HEAP
extern "C" __global__ void run(void **out) { *out = malloc(64); }
#elif defined(MANAGED)
__managed__ int shared = 1;
extern "C" __global__ void run(int *out) { *out = shared; }
#else
__constant__ int values[4] = {1, 2, 3, 4};
extern "C" __global__ void run(const int **out, int i) { *out = &values[i]; }
extern "C" __global__ void chase(int *out, const int **where) { *out = **where; }
#endif
