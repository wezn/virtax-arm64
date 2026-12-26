#include "blas_lt_bridge.hpp"
#include <cublasLt.h>
#include <cstring>
#include <map>
#include <mutex>

namespace {
using namespace vx::blas;
using Layout = cublasLtMatrixLayout_t;
using Desc = cublasLtMatmulDesc_t;
using Pref = cublasLtMatmulPreference_t;
using Algo = cublasLtMatmulAlgo_t;
using Result = cublasLtMatmulHeuristicResult_t;
using Handle = cublasLtHandle_t;

struct Matrix {
  cudaDataType type;
  int rows, cols, ld;
};
struct Operation {
  int ta = 0, tb = 0, epilogue = CUBLASLT_EPILOGUE_DEFAULT;
  const void *bias = nullptr;
  int biasType = -1;
};

std::mutex mutex;
uintptr_t nextToken = 0xB1A600000000ULL;
std::map<Layout, Matrix> layouts;
std::map<Desc, Operation> operations;
std::map<Pref, bool> preferences;

template<class Key, class Value>
void create(std::map<Key, Value> &objects, Key *out, Value value) {
  require(out);
  std::lock_guard lock(mutex);
  auto token = reinterpret_cast<Key>(nextToken++);
  objects.emplace(token, value);
  *out = token;
}

template<class Map, class Key> auto &lookup(Map &objects, Key key) {
  auto it = objects.find(key);
  require(it != objects.end());
  return it->second;
}

template<class Map, class Key> cublasStatus_t destroy(Map &objects, Key key) {
  return guarded([&] {
    std::lock_guard lock(mutex);
    require(objects.erase(key));
  });
}

void support(bool ok) { require(ok, CUBLAS_STATUS_NOT_SUPPORTED); }

template<class T = int> T readValue(const void *data, size_t size) {
  require(data && size == sizeof(T));
  T value;
  std::memcpy(&value, data, size);
  return value;
}

// Snapshot descriptors together, releasing the registry before a blocking GPU call.
LtProduct plan(Desc desc, Layout A, Layout B, Layout C, Layout D) {
  std::lock_guard lock(mutex);
  auto op = lookup(operations, desc);
  auto a = lookup(layouts, A), b = lookup(layouts, B);
  auto c = lookup(layouts, C), d = lookup(layouts, D);
  support(a.type == b.type && a.type == c.type && a.type == d.type);
  support(c.ld == d.ld && c.rows == d.rows && c.cols == d.cols);
  int k = op.ta ? a.rows : a.cols;
  require((op.ta ? a.cols : a.rows) == c.rows && (op.tb ? b.rows : b.cols) == c.cols &&
          (op.tb ? b.cols : b.rows) == k);
  bool bias = op.epilogue == CUBLASLT_EPILOGUE_BIAS;
  support(!bias || op.biasType == -1 || op.biasType == int(c.type));
  require(!bias || op.bias);
  return {op.ta, op.tb, c.rows, c.cols, k, a.ld, b.ld, c.ld, c.type, bias ? op.bias : nullptr};
}

constexpr Algo automatic{{0x56584c540001}};
cublasHandle_t blas(Handle h) { return reinterpret_cast<cublasHandle_t>(h); }
} // namespace

#pragma GCC visibility push(default)
extern "C" {
const char *cublasLtGetStatusName(cublasStatus_t status) { return cublasGetStatusName(status); }
const char *cublasLtGetStatusString(cublasStatus_t status) { return cublasGetStatusString(status); }
size_t cublasLtGetVersion() { return CUBLAS_VERSION; }
cublasStatus_t cublasLtCreate(Handle *out) {
  if (!out)
    return CUBLAS_STATUS_INVALID_VALUE;
  cublasHandle_t h{};
  auto status = cublasCreate(&h);
  *out = reinterpret_cast<Handle>(h);
  return status;
}
cublasStatus_t cublasLtDestroy(Handle h) { return cublasDestroy(blas(h)); }

cublasStatus_t cublasLtMatrixLayoutCreate(Layout *out, cudaDataType type, uint64_t rows,
                                          uint64_t cols, int64_t ld) {
  return guarded([&] {
    support(type == CUDA_R_32F || type == CUDA_R_16F || type == CUDA_R_16BF);
    support(rows && cols && rows <= INT_MAX && cols <= INT_MAX);
    require(ld >= int64_t(rows));
    create(layouts, out, Matrix{type, int(rows), int(cols), dimension(ld)});
  });
}
cublasStatus_t cublasLtMatrixLayoutDestroy(Layout l) { return destroy(layouts, l); }
cublasStatus_t cublasLtMatrixLayoutSetAttribute(Layout l, cublasLtMatrixLayoutAttribute_t attr,
                                                const void *data, size_t size) {
  return guarded([&] {
    std::lock_guard lock(mutex);
    lookup(layouts, l);
    switch (attr) {
    case CUBLASLT_MATRIX_LAYOUT_ORDER: support(readValue(data, size) == CUBLASLT_ORDER_COL); break;
    case CUBLASLT_MATRIX_LAYOUT_BATCH_COUNT: support(readValue(data, size) == 1); break;
    case CUBLASLT_MATRIX_LAYOUT_STRIDED_BATCH_OFFSET: readValue<int64_t>(data, size); break;
    default: throw CUBLAS_STATUS_NOT_SUPPORTED;
    }
  });
}

cublasStatus_t cublasLtMatmulDescCreate(Desc *out, cublasComputeType_t compute, cudaDataType scale) {
  return guarded([&] {
    support(scale == CUDA_R_32F && (compute == CUBLAS_COMPUTE_32F ||
                                   compute == CUBLAS_COMPUTE_32F_FAST_TF32));
    create(operations, out, Operation{});
  });
}
cublasStatus_t cublasLtMatmulDescDestroy(Desc d) { return destroy(operations, d); }
cublasStatus_t cublasLtMatmulDescSetAttribute(Desc d, cublasLtMatmulDescAttributes_t attr,
                                              const void *data, size_t size) {
  return guarded([&] {
    std::lock_guard lock(mutex);
    auto &op = lookup(operations, d);
    if (attr == CUBLASLT_MATMUL_DESC_BIAS_POINTER) {
      op.bias = readValue<const void *>(data, size);
      return;
    }
    int value = readValue(data, size);
    switch (attr) {
    case CUBLASLT_MATMUL_DESC_TRANSA:
    case CUBLASLT_MATMUL_DESC_TRANSB:
      support(value == CUBLAS_OP_N || value == CUBLAS_OP_T || value == CUBLAS_OP_C);
      (attr == CUBLASLT_MATMUL_DESC_TRANSA ? op.ta : op.tb) = value;
      break;
    case CUBLASLT_MATMUL_DESC_EPILOGUE:
      support(value == CUBLASLT_EPILOGUE_DEFAULT || value == CUBLASLT_EPILOGUE_BIAS);
      op.epilogue = value;
      break;
    case CUBLASLT_MATMUL_DESC_BIAS_DATA_TYPE: op.biasType = value; break;
    case CUBLASLT_MATMUL_DESC_POINTER_MODE: support(value == CUBLASLT_POINTER_MODE_HOST); break;
    default: throw CUBLAS_STATUS_NOT_SUPPORTED;
    }
  });
}

cublasStatus_t cublasLtMatmulPreferenceCreate(Pref *out) {
  return guarded([&] { create(preferences, out, true); });
}
cublasStatus_t cublasLtMatmulPreferenceDestroy(Pref p) { return destroy(preferences, p); }
cublasStatus_t cublasLtMatmulPreferenceSetAttribute(Pref p, cublasLtMatmulPreferenceAttributes_t attr,
                                                    const void *data, size_t size) {
  return guarded([&] {
    std::lock_guard lock(mutex);
    lookup(preferences, p);
    if (attr == CUBLASLT_MATMUL_PREF_MAX_WORKSPACE_BYTES)
      readValue<uint64_t>(data, size);
    else {
      support(attr >= CUBLASLT_MATMUL_PREF_MIN_ALIGNMENT_A_BYTES &&
              attr <= CUBLASLT_MATMUL_PREF_MIN_ALIGNMENT_D_BYTES);
      readValue<uint32_t>(data, size);
    }
  });
}

cublasStatus_t cublasLtMatmulAlgoGetHeuristic(Handle h, Desc d, Layout A, Layout B, Layout C,
                                              Layout D, Pref pref, int count, Result *out, int *found) {
  return guarded([&] {
    require(found && out && count > 0);
    *found = 0;
    cudaStream_t stream;
    auto status = cublasGetStream(blas(h), &stream);
    require(status == CUBLAS_STATUS_SUCCESS, status);
    {
      std::lock_guard lock(mutex);
      lookup(preferences, pref);
    }
    plan(d, A, B, C, D);
    *out = {};
    out->algo = automatic;
    *found = 1;
  });
}

cublasStatus_t cublasLtMatmul(Handle h, Desc d, const void *alpha, const void *a, Layout A,
                              const void *b, Layout B, const void *beta, const void *c, Layout C,
                              void *output, Layout D, const Algo *algo, void *, size_t,
                              cudaStream_t stream) {
  return guarded([&] {
    support(!algo || !std::memcmp(algo, &automatic, sizeof(automatic)));
    auto product = plan(d, A, B, C, D);
    auto status = cublasVxLtProduct(blas(h), &product, alpha, a, b, beta, c, output, stream);
    require(status == CUBLAS_STATUS_SUCCESS, status);
  });
}

// Native algorithm configurations cannot be used with a guest descriptor.
cublasStatus_t cublasLtMatmulAlgoInit(Handle, cublasComputeType_t, cudaDataType, cudaDataType,
                                       cudaDataType, cudaDataType, cudaDataType, int, Algo *) {
  return CUBLAS_STATUS_NOT_SUPPORTED;
}
cublasStatus_t cublasLtMatmulAlgoCheck(Handle, Desc, Layout, Layout, Layout, Layout,
                                        const Algo *, Result *) {
  return CUBLAS_STATUS_NOT_SUPPORTED;
}
cublasStatus_t cublasLtMatmulAlgoConfigGetAttribute(const Algo *, cublasLtMatmulAlgoConfigAttributes_t,
                                                     void *, size_t, size_t *) {
  return CUBLAS_STATUS_NOT_SUPPORTED;
}
cublasStatus_t cublasLtMatmulAlgoConfigSetAttribute(Algo *, cublasLtMatmulAlgoConfigAttributes_t,
                                                     const void *, size_t) {
  return CUBLAS_STATUS_NOT_SUPPORTED;
}
}
#pragma GCC visibility pop
