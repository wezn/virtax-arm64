// Included in driver.cpp after the context and stream lookup helpers.
// All graph state lives behind the driver gate, in checkpointed guest RAM.
namespace {
void enqueue(Context &ctx, CUstream stream, Op op, const Packet &packet,
             size_t streamOffset = SIZE_MAX) {
  if (!ctx.capturing(stream)) {
    command(op, packet);
    return;
  }
  auto &capture = *ctx.capture;
  require(!capture.invalid, CUDA_ERROR_STREAM_CAPTURE_INVALIDATED);
  try {
    capture.nodes->push_back({op, packet, streamOffset,
                              reinterpret_cast<CUgraphNode>(driver().nextGraph++)});
  } catch (...) {
    capture.invalid = true;
    throw;
  }
}

template<class Map, class Key>
auto &lookup(Map &map, Key key) {
  auto it = map.find(key);
  require(it != map.end(), CUDA_ERROR_INVALID_HANDLE);
  return it->second;
}
} // namespace

// BLAS shares the transport but submits from a separate DSO. Only intercept
// known layouts. The backend still validates the full packet on every replay.
bool vx::guest::captureBlas(Op op, View bytes) {
  size_t offset;
  switch (op) {
  case Op::BlasScale: offset = 20; break;
  case Op::BlasDot: offset = 28; break;
  case Op::BlasAxpy: offset = 32; break;
  case Op::BlasGemm:
  case Op::BlasGemmBatched:
  case Op::BlasGemmEx:
  case Op::BlasGemmStridedBatchedEx:
  case Op::BlasLtMatmul: offset = 64; break;
  default: return false;
  }
  require(bytes.size() >= offset + sizeof(u64));
  auto stream = reinterpret_cast<CUstream>(Reader(bytes.subspan(offset)).value<u64>());
  auto &ctx = context();
  ctx.stream(stream);
  if (!ctx.capturing(stream))
    return false;
  if (op == Op::BlasDot)
    ctx.reject(stream);
  enqueue(ctx, stream, op, Packet{}.raw(bytes.data(), bytes.size()), offset);
  return true;
}

extern "C" {
CUresult cuStreamBeginCapture_v2(CUstream stream, CUstreamCaptureMode mode) {
  return guarded([&] {
    auto &ctx = context(streamOwner(stream));
    require(id(stream) > 2, CUDA_ERROR_STREAM_CAPTURE_UNSUPPORTED);
    require(mode == CU_STREAM_CAPTURE_MODE_GLOBAL || mode == CU_STREAM_CAPTURE_MODE_THREAD_LOCAL ||
            mode == CU_STREAM_CAPTURE_MODE_RELAXED);
    require(!ctx.capture, CUDA_ERROR_ILLEGAL_STATE);
    ctx.capture.emplace(Capture{stream, mode, gettid(), reinterpret_cast<CUgraph>(driver().nextGraph++)});
  });
}

CUresult cuStreamBeginCapture(CUstream stream) {
  return cuStreamBeginCapture_v2(stream, CU_STREAM_CAPTURE_MODE_GLOBAL);
}

CUresult cuStreamGetCaptureInfo_v3(CUstream stream, CUstreamCaptureStatus *status, cuuint64_t *token,
                                   CUgraph *graph, const CUgraphNode **deps,
                                   const CUgraphEdgeData **edges, size_t *count) {
  return guarded([&] {
    require(status);
    auto &ctx = context(streamOwner(stream));
    if (!ctx.capturing(stream)) {
      *status = CU_STREAM_CAPTURE_STATUS_NONE;
      return;
    }
    auto &c = *ctx.capture;
    *status = c.invalid ? CU_STREAM_CAPTURE_STATUS_INVALIDATED : CU_STREAM_CAPTURE_STATUS_ACTIVE;
    if (token) *token = id(c.graph);
    if (graph) *graph = c.graph;
    bool empty = c.nodes->empty();
    if (count) *count = empty ? 0 : 1;
    if (deps) *deps = empty ? nullptr : &c.nodes->back().handle;
    static const CUgraphEdgeData edge{};
    if (edges) *edges = empty ? nullptr : &edge;
  });
}

CUresult cuStreamGetCaptureInfo_v2(CUstream s, CUstreamCaptureStatus *status, cuuint64_t *token,
                                   CUgraph *graph, const CUgraphNode **deps, size_t *count) {
  return cuStreamGetCaptureInfo_v3(s, status, token, graph, deps, nullptr, count);
}

CUresult cuStreamGetCaptureInfo(CUstream s, CUstreamCaptureStatus *status, cuuint64_t *token) {
  return cuStreamGetCaptureInfo_v2(s, status, token, nullptr, nullptr, nullptr);
}

CUresult cuStreamEndCapture(CUstream stream, CUgraph *graph) {
  return guarded([&] {
    require(graph);
    *graph = nullptr;
    auto &ctx = context(streamOwner(stream));
    require(ctx.capturing(stream), CUDA_ERROR_STREAM_CAPTURE_UNMATCHED);
    auto &c = *ctx.capture;
    require(c.mode == CU_STREAM_CAPTURE_MODE_RELAXED || c.thread == gettid(),
            CUDA_ERROR_STREAM_CAPTURE_WRONG_THREAD);
    if (c.invalid) {
      ctx.capture.reset();
      throw CUDA_ERROR_STREAM_CAPTURE_INVALIDATED;
    }
    ctx.graphs.emplace(c.graph, c.nodes);
    *graph = c.graph;
    ctx.capture.reset();
  });
}

CUresult cuGraphGetNodes(CUgraph graph, CUgraphNode *out, size_t *count) {
  return guarded([&] {
    require(count);
    auto &nodes = *lookup(context().graphs, graph);
    if (out) {
      size_t n = std::min(*count, nodes.size());
      for (size_t i = 0; i < n; ++i) out[i] = nodes[i].handle;
      std::fill(out + n, out + *count, nullptr);
      *count = n;
    } else {
      *count = nodes.size();
    }
  });
}

CUresult cuGraphInstantiateWithFlags(CUgraphExec *out, CUgraph graph, unsigned long long flags) {
  return guarded([&] {
    require(out);
    // Auto-free is vacuous because capture never accepts allocation nodes.
    // A linear graph has no independent ready nodes to prioritize.
    constexpr unsigned long long allowed = CUDA_GRAPH_INSTANTIATE_FLAG_AUTO_FREE_ON_LAUNCH |
                                           CUDA_GRAPH_INSTANTIATE_FLAG_USE_NODE_PRIORITY;
    require(!(flags & ~allowed), CUDA_ERROR_NOT_SUPPORTED);
    auto &ctx = context();
    auto &nodes = lookup(ctx.graphs, graph);
    auto exec = reinterpret_cast<CUgraphExec>(driver().nextGraph++);
    ctx.execs.emplace(exec, nodes);
    *out = exec;
  });
}

CUresult cuGraphLaunch(CUgraphExec exec, CUstream stream) {
  return guarded([&] {
    auto &ctx = context();
    auto streamId = ctx.streamId(stream);
    ctx.reject(stream);
    for (auto &node : *lookup(ctx.execs, exec)) {
      if (node.streamOffset == SIZE_MAX) {
        command(node.op, node.packet);
      } else {
        auto packet = node.packet;
        memcpy(packet.data.data() + node.streamOffset, &streamId, sizeof(streamId));
        command(node.op, packet);
      }
    }
  });
}

CUresult cuGraphDestroy(CUgraph graph) {
  return guarded([&] { require(context().graphs.erase(graph), CUDA_ERROR_INVALID_HANDLE); });
}

CUresult cuGraphExecDestroy(CUgraphExec exec) {
  return guarded([&] { require(context().execs.erase(exec), CUDA_ERROR_INVALID_HANDLE); });
}
} // extern "C"
