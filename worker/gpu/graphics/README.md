# Virtax headless graphics

A guest application links ordinary EGL and GLES libraries and renders into an
offscreen pbuffer. The guest libraries marshal calls over the process's existing
Virtax GPU session. The host executes them on a native NVIDIA EGL device. The
GB10 test machine also has Mesa. The backend checks both EGL and GLES vendors
and fails initialization if NVIDIA is unavailable.

**Trusted workloads only.** The guest supplies GPU work and shader source to the
native driver. The protocol bounds individual transfers and the checkpoint
journal. It does not isolate shader execution, cap total texture memory, or
guarantee a GPU time budget.

## Build and integrate

Run commands from `worker/gpu/graphics`. A native Linux C++20 toolchain, EGL,
GLES2 and Khronos headers, OpenSSL development files and the NVIDIA driver
runtime are required for the host. On Ubuntu or Debian, `make headers` downloads
and extracts the three Khronos header packages under `.build/deps` without
installing them. Run that target first if headers are missing.

```sh
make -j4 all demo
make -j4 test
```

The production artifacts are `.build/host.o`, `.build/guest/libEGL.so.1` and
`.build/guest/libGLESv2.so.2`. The example is `.build/orrery`. The equivalent
build and link flags are shown below. Set `DRIVER_DIR` to the directory with the
Virtax guest driver when linking against it directly.

```sh
mkdir -p .build/guest
flags="-I.build/deps/usr/include -O2 -g -std=c++20 -Wall -Wextra -Wpedantic -fPIC -pthread"
g++ $flags -c host.cpp -o .build/host.o
# Append these to the backend link line after its other object files.
host_graphics=".build/host.o -l:libEGL.so.1 -l:libGLESv2.so.2 -lcrypto -pthread"

g++ $flags -shared -Wl,-soname,libGLESv2.so.2 -Wl,--version-script=gles.map \
    guest.cpp -o .build/guest/libGLESv2.so.2 \
    -L"$DRIVER_DIR" -Wl,--no-as-needed -l:libcuda.so.1 -Wl,--as-needed
g++ $flags -shared -Wl,-soname,libEGL.so.1 -Wl,--version-script=egl.map \
    egl.cpp -o .build/guest/libEGL.so.1 -L.build/guest -l:libGLESv2.so.2
g++ $flags examples/orrery.cpp -o .build/orrery -l:libEGL.so.1 -l:libGLESv2.so.2
```

The Makefile can use the native CUDA driver at **link time** to record the
`libcuda.so.1` dependency. The symbol `vxGpuCall` must resolve from the Virtax
driver **at runtime** in the guest. Override `CUDA_LIBS` to select another
link directory. Put both guest graphics libraries and the Virtax driver in
the guest loader's search path. Keep the backend on the system GLVND and
NVIDIA libraries. Never deploy `.build/test/libcuda.so.1`.

### Backend contract

Include [host.hpp](host.hpp), which needs only the shared wire types. Maintain
one lazily created `vx::graphics::Context` per client session. Serialize calls
to that object together with its session's checkpoint and shutdown. Different
sessions can run concurrently. Worker threads may have a CUDA context current
and should have no EGL context current on entry. Each native GL operation
binds and detaches its own context. The NVIDIA display stays initialized across
session destruction.

* Pass the entire `Op::Gl` payload to `context.dispatch(in, out)` with a fresh
  output packet. Use the outer session's existing sequence and reply cache.
* Persist the presence of the optional object in the enclosing session format.
  Call `context.save(out)` and `context.restore(in)` at corresponding positions
  inside the existing [checkpoint stream](../host/checkpoint.hpp). The caller
  owns `Out::finish()` and `In::end()`. Abort the operation if an exception
  escapes. Never resume from a partially restored session.
* Snapshot the VM's CPU memory and the backend at the same request boundary.
  Guest EGL ownership, client pointers, loaded entry points and CPU-side
  shadows travel in VM memory. If a response is lost, the outer layer must
  return its cached result for the repeated sequence. Re-executing the request
  can duplicate an object creation, draw, or error read.
* To fork, restore the same point into separate sessions with separate
  graphics objects. This is a VM checkpoint operation. Calling POSIX `fork()`
  on a process with a live NVIDIA driver is outside this interface.

### Nested protocol and replay

The guest calls the following C entry point with `op = unsigned(vx::Op::Gl)`.
The reply size starts as capacity and returns the actual byte count. A
nonzero return is a transport or backend failure.

```cpp
extern "C" int vxGpuCall(unsigned op, const void *request, size_t requestSize,
                         void *reply, size_t *replySize);
```

[commands.hpp](commands.hpp) defines the little-endian VGL1 subprotocol.
Requests start with `u32 Protocol, u32 Cmd`. Arguments follow as 32-bit words,
IEEE float bits, length-prefixed names or explicitly sized byte ranges.
Replies begin with a 32-bit GL error, followed by command-specific output on
success. `Error` consumes the first pending GL error. `Raise` records an error
detected by the guest. This separates application errors from the CUDA driver
status. [scalars.inc](scalars.inc) defines the shared fixed-argument commands.
Keep guest, backend and checkpoint ABI in sync when changing the command list.

EGL handles stay in the guest. GLES names are monotonic, typed, session-local
IDs. Raw driver names and guest pointers do not cross the channel. For client
arrays the guest sends the needed attribute and index bytes at draw time. If
indices are in a buffer and attributes are in client memory, `IndexRange`
uses the host's buffer shadow to determine the vertex range. The host verifies
ranges before installing temporary client pointers and clears them after the
draw. Buffer offsets are relative byte counts.

A checkpoint serializes the protocol ID and active flag, followed for an
active context by the renderer/version, dimensions, pending GL error,
journal length, request/result blob pairs and a SHA-256 digest of the default
RGBA8 framebuffer. The host finishes outstanding work and restores the pack
alignment and framebuffer binding after reading the image. The journal records
successful mutations, draws and shader location lookups. This includes failed
compiles and links whose status was returned normally by GL. Observation-only
calls, swaps and GL errors are excluded. Pbuffer swaps preserve its contents.

Restore creates a fresh NVIDIA context, checks the driver string, replays
the bounded journal, and checks recorded results including virtual names,
compile/link/validation statuses and locations. It verifies the default color
digest before replacing the live context. User framebuffer colors, depth and
stencil are reconstructed by replay. Their contents are exercised by the state
test but have no separate digest. Applications must initialize renderbuffers
and avoid undefined results, feedback loops and nondeterministic shaders.
A failed journal allocation or a native driver error that leaves GL state
undefined disables saving that context. A matching renderer and driver are
required. Save cost scales with journal size and readback. Restore cost
includes all recorded rendering.

## Supported subset and limits

This is a headless GLES 2.0 subset with the EGL 1.4 and GLES2 library ABIs.
The guest advertises no EGL conformance bits. A symbol's presence alone does
not imply support for its optional formats, targets or extensions.

| Area | Behavior |
| --- | --- |
| EGL | One fixed-size RGBA8, depth24, stencil8, single-sample pbuffer and one ES2 context per guest process. The read and draw surfaces must match. Recreate the context to change the pbuffer. Release before moving to another guest thread. |
| Display lookup | Default display, EGL device enumeration and device or Mesa surfaceless **platform** lookup. A pbuffer is still required to make the context current. No window system, pixmaps, desktop GL, ES1, ES3, context sharing, EGL images or native fences. |
| Shaders | GLSL ES 1.00 source, compilation, linking, logs, validation, attribute bindings, reflection, scalar/vector/matrix uniforms and arrays. Up to 1 MiB of source per shader and 65,535 bytes per lookup name. No shader binaries. |
| Geometry | Generated buffer names, data and subdata, interleaved and client attributes, constants, indexed and non-indexed draws. Up to 16 attribute slots and 256 MiB total live buffer storage per context. Unsigned byte, short and `GL_OES_element_index_uint` indices. |
| Textures | 2D and cube faces, subimages, framebuffer copies, filters, wraps and mipmaps. ES2 byte and packed 16-bit pixel layouts with pack/unpack alignment. No compressed texture formats. |
| Framebuffers | Color texture or renderbuffer, depth and stencil attachments, clear, blend, depth, stencil, scissor, masks and culling. Read RGBA unsigned bytes or the supported implementation read pair, including packed RGB565 and RGB5_A1. |
| Sizes | Pbuffer, texture and renderbuffer dimensions up to 4096. Up to 4096 live object names total per context. Use generated names. Binding arbitrary application-chosen numeric names is rejected. |
| Transfers | 8 MiB payload chunks. Large buffers and images use multiple calls, with image strips ending at row boundaries. Client indices and the full client attribute ranges for a single draw must fit together in 8 MiB. Use buffers for larger draws. |
| Checkpoints | Up to 262,144 recorded commands and 64 MiB of serialized journal per context, whichever comes first. The bound covers commands since context creation, including deleted resources and prior frames. Crossing it discards the journal and makes save fail until context recreation. Rendering continues. |
| Other | No mapped buffers, CUDA/GL resource sharing, Vulkan, GPU passthrough or display streaming. CUDA and EGL can alternate on a worker thread. The renderer uses the first enumerated NVIDIA EGL device and assumes the single-GPU GB10 configuration. |

Only advertised ES2 operations are intended for use. The host driver may
accept newer enums and shader syntax. The shim does not emulate every
validation rule or driver-specific error priority. It retains the first
pending GL error. Null buffer and texture uploads start zeroed for replay.
A large transfer consists of separate RPCs and can leave a prefix written if a
later RPC fails. The library does not provide a transactional graphics API.

## Run the orrery

[examples/orrery.cpp](examples/orrery.cpp) builds indexed meshes for a
rotating planet, rings, satellite spheres and a graduated base. Perspective
and model matrices drive vertex transforms. The fragment shader lights
the enamel and metal surfaces. The scene renders with depth into a
1920×1280 texture. Bilinear sampling resolves it onto the 960×640 pbuffer.
The executable uses only ordinary EGL/GLES entry points.

```sh
make demo harness
.build/orrery .build/native.ppm 5
.build/run .build replay .build/orrery .build/forwarded.ppm 5
cmp .build/native.ppm .build/forwarded.ppm
make test-demo DEMO_FRAMES=180 REPLAY_EVERY=60
make preview
```

The optional `preview` target uses FFmpeg with libx264 to produce a six-second
silent video in `.build/orrery.mp4` from the forwarded render. The video flips
bottom-up GL rows for viewing. Raw comparison takes place before encoding.

Inside a configured guest, run `orrery output.ppm 180 100` for 180 frames with a
100 ms pause between frames. It flushes a frame index and 64-bit FNV-1a RGBA
hash on stdout after each readback and writes the final PPM at exit. A VM test
can checkpoint while it runs, then compare the remaining frame hashes and final
PPM in each branch with the native run. Use `orrery - 180` for bottom-up RGBA8
bytes from every frame. Diagnostic messages go to stderr.

## Verification

The local harness launches the unmodified executable with guest libraries in a
separate process. [tests/transport.cpp](tests/transport.cpp) provides only the
test `vxGpuCall` transport over a Unix socket pair. [tests/run.cpp](tests/run.cpp)
uses the real backend and recreates its context from disk at selected command
boundaries before returning the reply. These tests do not cover VM boot, vsock,
reconnect, CUDA session persistence or the VM snapshot coordinator.

| Target | Check |
| --- | --- |
| `make test` | Runs the next five targets on an NVIDIA host. |
| `test-host` | Source plus two independent restores, migration between worker threads, validation failures, pending errors, incompatible points and journal exhaustion. |
| `test-egl` | RTLD_LOCAL lookup for all listed procedures, absent transport, unsupported APIs, single-thread ownership, migration on thread exit, stale handles and deferred destruction. |
| `test-state` | Compares native and forwarded images and padding through four restores. Checks attribute and index data, uniforms, object lifetimes, retained attachments, packed reads, depth, stencil and a pending error. |
| `test-transfers` | Compares a 2049×1025 strided image with its input and exercises large VBO and index offsets, invalid ranges and three restores. |
| `test-demo` | Compares every RGBA byte against the same executable on NVIDIA. Defaults to five frames and a restore at every swap. |
| `test-cuda` | Uses CUDA driver APIs on two threads, verifies current CUDA context and device data after GL operations, checks EGL detachment and migrates a session. Set `CUDA_HOME` if needed. |
| `test-piglit` | Requires an actual pass on each path for nine stock GLES2 workloads in the tested package. Five restore after the first draw, before the application checks pixels. |
| `test-piglit-parity` | Compares stock GLSL ES 1.00 compiler and linker outcomes with native NVIDIA after restoring at the first compile or link. A matching failure is reported explicitly. |
| `make test-all` | Runs the core tests, CUDA test and both Piglit targets. |

Run `make piglit-deps` separately to download and locally extract Piglit and
Waffle on Ubuntu. The package expands to about 2 GiB. The Piglit runs set
`__EGL_VENDOR_LIBRARY_FILENAMES` for the native baseline. Set `NVIDIA_EGL_JSON`
to override `/usr/share/glvnd/egl_vendor.d/10_nvidia.json`.

### GB10 reference run

On aarch64, NVIDIA GB10/PCIe driver 580.173.02, the 180-frame comparison made
19,323 forwarded calls and restored at swaps 60, 120 and 180. Both 442,368,000
byte streams had SHA-256
`8d41140cc0177f1333b9ed1a2236ea150b32b7bf8bcd350501bdee09ce2c9b6e`.
Compare against a fresh native reference on the target host. The hash can
depend on driver and build.

Ubuntu Piglit `0~git20231002-24207f5be-1` gave 100 matching outcomes. The
nine main cases passed. Of 82 GLSL ES 1.00 compiler and nine linker cases,
83 passed and eight failed on both paths. The parity target excludes the one
compiler file in that directory tagged for GLSL 1.30. These were the eight
shared failures relative to Piglit's expectations.

```text
compiler/assignment-operators/modulus-assign-00.frag
compiler/precision-qualifiers/precision-struct-01.frag
compiler/redeclaration-disallowed-2.vert
compiler/storage-qualfiers/static-write-attribute-02.vert
compiler/structure-and-array-operations/embedded-struct-01.vert
linker/glsl-fcoord-invariant.shader_test
linker/glsl-mismatched-uniform-precision-used.shader_test
linker/glsl-pcoord-invariant.shader_test
```
