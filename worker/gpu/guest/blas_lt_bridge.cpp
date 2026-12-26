#include "blas_lt_bridge.hpp"

using namespace vx;
using namespace vx::blas;

cublasStatus_t cublasVxLtProduct(cublasHandle_t handle, const LtProduct *product,
                                 const void *alpha, const void *a, const void *b,
                                 const void *beta, const void *source, void *c, cudaStream_t stream) {
  return guarded([&] {
    require(product);
    auto s = state(handle);
    s.validateStream(stream);
    s.stream = stream;
    s.mode = CUBLAS_POINTER_MODE_HOST;
    const auto &p = *product;
    // Only device virtual addresses belong on the wire. The backend checks
    // the full matrix spans independently before granting write access.
    deviceRange(a, 1);
    deviceRange(b, 1);
    deviceRange(source, 1);
    deviceRange(c, 1);
    if (p.bias)
      deviceRange(p.bias, 1);
    Packet packet;
    packet.u(p.ta).u(p.tb).u(p.m).u(p.n).u(p.k).f(s.scalar(alpha))
        .put(address(a)).u(p.lda).put(address(b)).u(p.ldb)
        .f(s.scalar(beta)).put(address(c)).u(p.ldc).put(s.streamId())
        .u(p.type).put(address(p.bias)).put(address(source));
    send(Op::BlasLtMatmul, packet);
  });
}
