# Virtax virtio-gpu renderer

`virtax-virgl` is the host half of an optional virtio-gpu PCI device. The VMM
implements the device and its queues. This program executes the requests with
[virglrenderer](https://gitlab.freedesktop.org/virgl/virglrenderer) on NVIDIA's
OpenGL driver. An unmodified Linux guest gets a DRM device from its own kernel
driver and OpenGL from its own Mesa.

**Trusted workloads only.** The guest supplies shaders and command streams to
virglrenderer and to NVIDIA's driver, in a process with access to all of the
VM's RAM. The limits below bound memory and catch malformed requests. They do
not make this a security boundary, and a guest can occupy the GPU.

## Build and install

This needs a C++20 toolchain, OpenSSL headers, the NVIDIA driver and the runtime
libraries `libepoxy0`, `libgbm1`, `libdrm2`, `libx11-6` and `libvulkan1`.
Nothing is installed system-wide.

```sh
make -C worker/gpu/virgl deps      # Downloads Ubuntu's packages to .build/deps.
make -C worker/gpu/virgl -j8 all
make -C worker/gpu/virgl test
make -C worker/gpu/virgl install DESTDIR=/path/to/bin
```

`install` puts `virtax-virgl` and its private `libvirglrenderer.so.1` into one
flat directory. The program finds the library next to itself. It uses only
stable virglrenderer 1.0 interfaces and Ubuntu 24.04's build of the library.

## Interface

The VMM starts the program without arguments in the machine directory, which
holds `ram.raw`. Requests arrive on stdin and answers leave on stdout, one at a
time. Both are little endian.

| Request | Answer |
| --- | --- |
| `u32 command, u32 length`, payload | `u32 status, u32 length`, payload |

A nonzero status means that the host failed, and the payload is then a message
in UTF-8. Payloads are at most 32 MiB. The program exits with 0 when stdin
closes between requests. It exits with 1 after a truncated or oversized request
and after a renderer failure it cannot contain, such as a GPU fence that takes
more than 30 seconds.

| Command | Payload | Answer |
| --- | --- | --- |
| 0 Hello | `u32 n`, then n × `u64 address, size, offset` into `ram.raw` | empty |
| 1 Control | A control queue request | The virtio-gpu response |
| 2 Cursor | A cursor queue request | empty |
| 3 Reset | empty | empty |
| 4 Restore | empty | empty |

Hello comes first and only once. Regions must be page-aligned, lie within the
file and not overlap. Guest errors are virtio-gpu error responses with status 0.
The VMM must bound a response by the guest's writable descriptors.

Every command is finished on the GPU before its answer if the guest asked for a
fence. The answer repeats the fence's flag, ID and context, for failed commands
too, because Linux waits for those as well.

`virgl.ctrl` in the machine directory is a Unix socket for the host's user. A
connection carries one byte and returns one line of JSON. `I` reports the
renderer and its counters. `S` saves a checkpoint.

## Device

The VMM should offer `VIRTIO_GPU_F_VIRGL` with one scanout and two capability
sets, VIRGL and VIRGL2. The scanout is always disabled. Rendering is headless,
through a render node or surfaceless EGL. `SET_SCANOUT` and `RESOURCE_FLUSH` are
accepted and show nothing.

With Mesa 25.2 the guest sees OpenGL 4.3 core. Mesa needs 14 uniform blocks per
stage for that. NVIDIA has 14 and virglrenderer uses one itself in most vertex
shaders, so a vertex shader that really has 14 blocks fails to link.

OpenGL contexts come from NVIDIA's EGL device, without `/dev/dri`. The program
refuses to start on any other vendor's driver.

virglrenderer restarts primitives with an NVIDIA extension that a core profile
rejects, and then disables the guest's context. [display.cpp](display.cpp)
replaces those three OpenGL calls with the core ones.

These features are hidden from the guest:

* Buffer storage (persistent mappings), untyped resources and GBM scanout. They
  need blob resources, which the device does not offer.
* Shader clocks, which a checkpoint cannot replay.
* Separable host programs. NVIDIA rejects the shaders that virglrenderer writes
  for them. Guest applications can still use separable programs. Mesa has them
  linked together on the host.
* Copy transfers from the host. virglrenderer 1.0 reads only one layer of a box
  and returns stale memory for the rest. Downloads use virtio-gpu commands,
  where this program reads one layer at a time.

| Limit | Value |
| --- | --- |
| Contexts | 256 |
| Resources | 65,536, with 8 GiB of estimated texture and buffer storage |
| Backing pages | 1,048,576 entries per resource and 4,194,304 per device |
| Command stream | 32 MiB less the headers |

The renderer disables a context after an invalid command, as it does under any
VMM. The other contexts continue. Reset clears everything.

## Checkpoints

OpenGL state cannot be read back from the driver, so the program keeps a journal
and replays it. [The journal](journal.hpp) holds every command that changed the
renderer's state, and a copy of the guest memory that the command read.

`S` writes `virgl.save` through a temporary file, with a SHA-256 checksum. Pause
the VM and drain its queues first, because the file belongs to the RAM of that
moment. The answer is `{"ok":true,"records":N,"bytes":N}` or
`{"ok":false,"error":"..."}`. A failure leaves an earlier `virgl.save` alone.

Command 4 reads `virgl.restore` into an empty device, before the VM runs. The
replay renders everything again on the GPU, with scratch memory in place of
guest pages. Guest RAM keeps its contents. The guest's pages are attached at the
end. Every command must give the same response as the first time, and the final
contexts and resources must match. Otherwise the restore fails, the device is
empty, and the VMM must not resume the guest. The file is left in place.

A restore needs the same NVIDIA driver and GPU name, the same virglrenderer
file, the same capability sets and the same guest memory layout.

### When a checkpoint is refused

`I` reports `checkpointable`, and the reason if it is false. Rendering goes on.

* The journal holds 512 MiB. Contexts and resources that were ever attached to
  each other share their part of it, which is freed once they are all gone. If
  the limit is reached, the largest part is discarded, and no checkpoint is
  possible until its contexts and resources are gone or the device is reset. **An
  application that renders forever gets there eventually.** The test scene needs
  10 KiB per frame, which lasts for 15 minutes at 60 frames per second. Uploads
  count in full.
* A shader-visible buffer received the availability of a query, a GPU time or
  pipeline statistics.

### What a replay cannot promise

Nothing checks pixels after a restore. These can differ from the original:

* Contents that OpenGL leaves undefined, such as new textures that were never
  cleared.
* Shaders whose results depend on the order of invocations, for example through
  atomics or unsynchronized image writes.
* Times from queries that were still open or unread at the checkpoint.

Restore time grows with all rendering in the journal. Conditional rendering and
query buffers always wait for their query, because a replay could not repeat a
decision that depends on timing. Every fenced command also waits for the GPU,
which costs throughput compared with asynchronous fences.

One slow case is known. The test scene counts a histogram with shader atomics in a
buffer that it reads back every frame. That pass takes 35 ms here, while a whole
frame takes about 1 ms on NVIDIA's driver. The driver probably moves the buffer
to host memory after the first read.

## Tests

`make test` needs the NVIDIA GPU and Mesa's virgl driver (`libgl1-mesa-dri`),
but no VM.

| Target | Check |
| --- | --- |
| `test-protocol` | Hello and framing errors, malformed requests of every kind, limits, reset, and transfers on the GPU. Those cover all offered formats and every texture target, with offsets and strides, and compare all bytes including the padding. |
| `test-checkpoint` | Uploads, staging copies, host-side buffers and disabled contexts through three restores, unchanged RAM, journal pruning and exhaustion, and refusal of damaged, foreign or diverging files. |
| `test-scene` | [An OpenGL 4.3 application](tests/scene.cpp) runs on NVIDIA's driver and on Mesa's virgl driver. All frames must agree within 8 of 255 levels. |
| `test-replay` | The scene again, killed and restored every seven command streams. All frames must be identical to the uninterrupted run. |
| `test-install` | Runs the protocol test on an installed copy. |

`make test-piglit` is not part of `make test`. It downloads Ubuntu's Piglit, which
unpacks to about 2 GiB, and runs a sample of it twice: plainly, and with the
program killed and restored after every command stream. Both runs must report the
same. Programs that take more than two minutes with that many restores are listed
as slow. `PIGLIT_STEP=1` runs every shader test, which takes many hours.

[tests/bridge.cpp](tests/bridge.cpp) connects Mesa to the program. Mesa's
`virpipe` winsys sends the same command streams as a guest, and the bridge
issues the virtio-gpu requests that Linux would, with every buffer scattered
over two RAM regions. It does not cover the guest's kernel driver, the VMM's
queues or a VM snapshot.
