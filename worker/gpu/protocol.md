# Virtax GPU protocol, version 1

Each VM gets one trusted GPU backend process. Only opt-in VMs route host CID 2, port 994 to their own Unix data socket through virtio-vsock. GPU control and page sharing are host-only. This backend is for trusted programs. A guest can submit native GPU kernels. Do not run untrusted code on this network.

The byte layout is defined in [wire.hpp](wire.hpp). Little endian. A request is Header and exactly size bytes. A response is Reply and exactly size bytes. Both use Magic, reserved zero. Reply status is the CUDA driver result, zero on success. Errors have no payload. The client serializes commands with a process-wide lock. Each process picks a nonzero random 64-bit session ID, opens at sequence 1 and increments by one per call, including errors. On disconnect or vsock reset it reconnects and resubmits the same uncompleted request with the same sequence. The host retains the most recent response per session so a lost reply cannot execute a launch twice. It rejects skipped or stale sequences. Reopening a lost session implicitly after a VM restore would be incorrect. The last Close can simply release the session. One session per guest process. Sizes are bounded by MaxMessage. Split large transfers into chunks of at most Transfer bytes.

## Optional local guest lifetime tracking

The ARM64 local GPU initramfs starts virtax-gpu-owner before init. The driver connects to the abstract Unix stream socket `@virtax.gpu.owner.v1`. The monitor chooses the ID and completes Open on its own transport before returning two little-endian uint64 values (session ID and CUDA status). This lets it finish an in-flight Open even if the caller dies. The driver starts at sequence 2 and keeps the local descriptor across transport retries. POSIX fork children close their copy and exec closes it automatically. VM pause and restore preserve both local endpoints. Without the listener the driver opens directly as before.

Only an empty Close (opcode 2) with sequence **zero** and nonzero session ID requests unconditional cleanup. It succeeds even if already absent and bypasses replay sequencing. The monitor sends it on local EOF, including after normal sequenced Close, with at most nine attempts over 15 seconds. Older backends reject sequence zero. Cleanup is best effort if the backend stays unavailable. A vsock disconnect or idle interval never expires a session. Opcode 41 remains reserved for cuBLASLt.

Below, q is a uint64 (Packet::put, Reader::get), u a uint32 (u), f float32 (f), t a length-prefixed string (text), b all remaining bytes. Signed CUDA integers use the same bits as u. Arguments in the listed order. A dash means no bytes. All handles except device pointers are opaque, nonzero, session-local q values. The default stream is zero. Device pointers have the same virtual addresses in the guest ABI and its server's reserved GPU range across restores. Kernel parameters use the CUDA driver-reported offsets and sizes.

| Operation | Request | Successful reply |
| --- | --- | --- |
| Open, Close, Sync | – | – |
| Info | – | t deviceName, q memoryLimitBytes, u major, u minor, u SMcount, u maxThreadsPerBlock, u warpSize, u clockKHz, u sharedPerBlock, u regsPerBlock, u maxThreadsPerSM, u L2Bytes, u busWidthBits, u memoryKHz, 16 raw device UUID bytes |
| Attribute | u CUdevice_attribute | u value |
| DriverVersion | – | u version |
| Memory | – | q freeBytes, q totalBytes |
| New | q bytes | q devicePtr |
| Free | q devicePtr | – |
| Fill | q dst, q elementCount, u elementWidthBytes (1/2/4), u value | – |
| Upload | q dst, b contents | – |
| Download | q src, q bytes | b contents |
| Copy | q dst, q src, q bytes | – |
| Load | b module image (PTX with trailing NUL, cubin or CUDA fatbin) | q module |
| Unload | q module | – |
| Function | q module, t symbol | q function, u count, repeated u offset + u size |
| Global | q module, t symbol | q devicePtr, q size |
| Launch, Cooperative | q function, u gx, u gy, u gz, u bx, u by, u bz, u sharedBytes, q stream, b packed parameters | – |
| FuncAttribute | q function, u CUfunction_attribute | u value |
| Occupancy | q function, u blockSize, q sharedBytes | u blocksPerSM |
| StreamNew | u flags, u priority | q stream |
| PriorityRange (39) | – | u least priority, u greatest priority |
| StreamPriority (40) | q stream | u effective priority |
| StreamDrop, StreamSync | q stream | – |
| EventNew | u flags | q event |
| EventDrop, EventSync | q event | – |
| Record | q event, q stream | – |
| Wait | q stream, q event | – |
| Elapsed | q start, q end | f milliseconds |
| BlasScale | u n, f alpha, q x, u incx, q stream | – |
| BlasAxpy | u n, f alpha, q x, u incx, q y, u incy, q stream | – |
| BlasDot | u n, q x, u incx, q y, u incy, q stream | f dot |
| BlasGemm | u transA, u transB, u m, u n, u k, f alpha, q A, u lda, q B, u ldb, f beta, q C, u ldc, q stream | – |
| BlasGemmBatched | BlasGemm request then q strideA, q strideB, q strideC, u batchCount | – |
| Gl | b graphics request | b graphics reply |
| BlasGemmEx | BlasGemm request then u inputType, u outputType, u mathMode | – |
| BlasGemmStridedBatchedEx | BlasGemmBatched request then u inputType, u outputType, u mathMode | – |
| BlasLtMatmul (41) | BlasGemm request with output D in place of C, then u type, q bias or zero, q source C | – |

BlasLtMatmul computes D from A, B and C with optional row bias. The matrices share one type (FP32, FP16 or BF16) and use FP32 compute and scalars. C and D have the same layout and can be identical or disjoint. The server creates the descriptors and selects the algorithm on the host.

BlasGemmEx and BlasGemmStridedBatchedEx use FP32 compute and FP32 alpha and beta. A and B have inputType, a cudaDataType of CUDA_R_16F (2) or CUDA_R_16BF (14). C has outputType, which is inputType or CUDA_R_32F (0). mathMode is a cublasMath_t, either CUBLAS_DEFAULT_MATH (0) or CUBLAS_MATH_DISALLOW_REDUCED_PRECISION_REDUCTION (16). Any other value fails with CUDA_ERROR_NOT_SUPPORTED. Leading dimensions and strides count elements of the matrix's own type. If k or alpha is zero, A and B are not accessed.

The initial implementation may complete operations synchronously. Device and event dependencies still apply. The host uses the actual device for timing. No raw host pointer, filesystem path or command to manage a point is part of a guest request. Nonzero unmapped pointers, invalid handles, out-of-range copies or launches, and objects of the wrong type must not succeed. Each checkpoint must include the allocations, registered modules and functions, other supported object state and last acknowledged operation. A backend that cannot restore a resource must reject that checkpoint.
