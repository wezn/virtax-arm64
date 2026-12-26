#pragma once
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

// Exported by libcuda.so.1. All guest libraries must use this same instance.
// replySize is capacity on entry, actual (or required) size on return. A
// short buffer is left untouched. Pass two null pointers for an empty reply.
__attribute__((visibility("default"))) int vxGpuCall(unsigned op, const void *request,
                                                   size_t requestSize, void *reply,
                                                   size_t *replySize);
#ifdef __cplusplus
}
#endif
