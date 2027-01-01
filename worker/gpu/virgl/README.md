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
connection carries one byte. The answer ends with the connection. `I` and `S`
return one line of JSON: `I` reports the renderer and its counters, and `S` saves
a checkpoint. `P` returns [a picture of the monitor](#monitor).

## Device

The VMM should offer `VIRTIO_GPU_F_VIRGL` with one scanout and two capability
sets, VIRGL and VIRGL2. Guests render through a render node or surfaceless
EGL. The scanout is disabled unless the machine has [a monitor](#monitor).
Without one, `SET_SCANOUT` and `RESOURCE_FLUSH` are accepted and show nothing.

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

## Monitor

An empty regular file `virgl.display` in the machine directory, owned by the
helper's user and with no access for others, connects one monitor of 1280x720.
The program looks for it once, at Hello, which fails if the file is anything
else. The guest may choose another mode, such as 1920x1080.

`P` on `virgl.ctrl` returns what the monitor shows as a binary PPM file (`P6`) of
at most 8 MiB, or a JSON object with `"ok":false` and an error. The picture is the
guest's framebuffer, with the top row first and without alpha. It is read
from the live resource when a viewer asks, not copied at every flush. A guest that
draws into its visible buffer can therefore be caught halfway, as on a real
monitor. Reading leaves guest memory and the journal alone.

`N` returns the same picture for a video encoder: `NV12 <width> <height>\n`, every
pixel's luma, then one pair of blue and red for each 2x2 block. The matrix is
BT.601 with limited range, and each pair averages its four pixels. This is half
the size of the PPM file, and the encoder needs no conversion of its own. Width
and height must be even. The [conversion](picture.hpp) runs on the viewer's thread,
so it delays neither the guest nor other viewers.

`I` reports `"display":{"enabled":true,"width":1280,"height":720,"flushes":N}`. The
size is 0x0 while the guest shows nothing. `flushes` counts the guest's updates of
the visible buffer since the program started.

The GL thread takes a picture between two commands, for all waiting viewers at
once. By default, picture starts are at least 15 ms apart, including readback
time. A private high-refresh Gamecast worker can set `VIRTAX_GAMECAST=1` in
the monitor helper's environment to reduce that interval to 6 ms for a
120 Hz game. In both modes the guest gets at least 4 ms before the next picture
can start. The renderer gives up if the GPU needs more than 250 ms to
finish earlier work.
Viewers have their own threads. They wait up to 2 seconds for a picture and
must read it within 5. There can be four at a time.

* Only the primary plane is visible. Cursor commands are accepted and ignored,
  so compositors should draw the cursor themselves.
* The buffer must be a 2D texture with 8 bits per color in BGRA, BGRX, ARGB,
  XRGB, RGBA or RGBX order. `SET_SCANOUT` refuses others.
* virglrenderer 1.0 ignores the orientation of dumb buffers (`Y_0_TOP`) in plain
  copies. A guest that copies between one and a texture of its own on the GPU gets
  the image upside down.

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

With a monitor, the file also says which part of which resource is visible, and
has its own format version. A restore needs `virgl.display` exactly if the
checkpoint was saved with it. Checkpoints without a monitor keep the old format.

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
| `test-display` | The marker file, pictures in all formats and both orientations, their video form against the definition of BT.601, slow and simultaneous viewers, unchanged RAM and journal, and the visible buffer through checkpoints. |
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

## Vulkan development on GB10

### Host protocol test

The first test runs a Mesa Vulkan client and a separate NVIDIA
renderer on the same Linux host. They communicate through a private vtest Unix
socket. This exercises the Venus wire protocol without a VM, a display, or a
running Virtax worker. It is for trusted local testing only.

On Ubuntu 24.04 ARM64, use a host with the NVIDIA and Mesa virtio Vulkan
ICDs, the runtime libraries above, a C compiler, dpkg-dev, pkg-config, curl,
Python 3 and Ninja. From the repository root, run

```sh
make -C worker/gpu/virgl venus-info
make -C worker/gpu/virgl test-venus
```

The first build downloads and extracts Ubuntu packages and a checksum-pinned
virglrenderer 1.3.0 source archive under `.build/venus-lab`. It compiles a
matching private proxy, vtest client endpoint and render server with two jobs.
Neither target installs files or changes the default helper. Each invocation
starts its own temporary server.
The test deliberately rejects native Vulkan, software rendering and non-NVIDIA
devices. It renders an RGBA8 coordinate pattern into a 64 × 64 image. A second
shader reads it as an input attachment and discards mismatched pixels. Precise
occlusion queries must report 4096 matches, 403 inside a 31 × 13 rectangle and
zero when the expected red channel is deliberately wrong.

- With driver 580.173.02 on GB10, the packaged server loaded the NVIDIA driver
  before forking and device creation in the child failed. The private 1.3.0
  build uses the upstream `-Dvulkan-preload=false` option. The host vtest
  client using Ubuntu’s Mesa 25.2.8 reported Vulkan 1.2 via Venus.
- The vtest server rejected opaque file descriptors for mapped feedback buffers.
  The client disables Mesa fence and query feedback for these tests. It still
  submits real GPU work, waits on a fence and reads the query results.
  This exercises device-local images. It leaves CPU mapping and presentation
  untested.

### Disposable VM test

The second test boots Ubuntu 24.04 in a private local worker. It requires
the [local GPU profile](../../local/README.md), its existing network setup
permissions, and a GB10 host with 4 KiB pages. The default profile path is
`~/infrastructure/virtax-gpu`. The test uses its binaries, guest assets and a
copy of the cached Ubuntu base image if present. Its catalog, storage, control
socket and VM are temporary. The guest network has internet access disabled.

Build on Ubuntu 24.04 ARM64 with the host test prerequisites, Rust, uv,
Xvfb, x11-utils, x11-xkb-utils, xkb-data, and the X11, zlib, zstd, expat and
ELF development libraries. Use the repository's normal VMM build prerequisites.

```sh
VIRTAX_NO_HOST_MODULE=1 cargo build --locked -p virtax-vmm
make -C worker/gpu/virgl test-venus-vm
make -C worker/gpu/virgl test-venus-vm HOSTMEM_MIB=2048
```

Use `VMM=/absolute/path/to/virtax-vmm` for a different build. To select another
installed profile, run `make -C worker/gpu/virgl venus-guest` followed by
`python3 worker/gpu/tests/venus_vm.py --home /absolute/path/to/profile`.
[guest.sh](venus/guest.sh) builds the X11 Venus ICD from checksum-pinned
Mesa 26.3.3 and venus-protocol 1.1.3 sources without installing packages.
The guest uses normal Mesa feedback settings. There is no software ICD or
NVIDIA device in it. The test checks the PCI identity and the size and
alignment of BAR2 in the guest, refuses a snapshot,
checks that the guest still runs, repeats the shader checks, presents 30
frames in an XCB window on Xvfb and checks the kernel log. On GB10 with
driver 580.173.02 this path reported Vulkan 1.4.312.

The default run keeps two 64 MiB buffers mapped during a GPU copy, waits
for the fence and checks every 32-bit word on both sides. With a window of
2048 MiB or more, it keeps 18 such buffers mapped at once (1152 MiB) and runs
the check twice in the same VM to exercise reclamation. This exceeds the
default window. Device-local textures alone do not exercise this path.

While those buffers are live, a second process maps another 128 MiB, copies
a distinct pattern and exits. The original client then checks its own copy.
Each process submits a copy that waits for timeline value 1. Its fence must
still be pending before the CPU signals 1. The GPU signals 2 after the copy.
Both the final timeline value and fence have to be visible before readback.

To run two VMs concurrently on the same GPU, allow room for another 2 GiB
guest plus graphics memory and run the following from the repository root.
The second worker has its own catalog and a 1024 MiB window. After it shuts
down, the first guest repeats the full test, including presentation.

```sh
python3 -B worker/gpu/tests/venus_vm.py --hostmem-mib 2048 --check-sharing
```

The `guest()` context manager in [venus_vm.py](../tests/venus_vm.py) is also
used by local application tests. It defaults to 2 CPUs, 2048 MiB RAM, a
4096 MiB temporary disk and a network without internet. The caller can
set `disk` in MiB or supply `internet_via` as a path to an existing trusted
`slirp` directory from the [local worker](../../local/README.md). This
enables the worker's outbound IPv4 mode for that temporary network only.
The normal GPU test always runs offline.

For a supervised offline build, pass `scratch=Path(os.environ["RUNTIME_DIRECTORY"])`
to put the temporary catalog, disks and staging archive together under the
service's private directory. The default parent is `/tmp`. Use a short path
for Unix sockets and a filesystem that permits execution of the private
wrappers. The caller can then reclaim the whole directory after stopping
the service and all its children, even if the builder was killed.

### VMM contract and limitations

Only the temporary VMM wrapper sets `VIRTAX_VENUS_SERVER` to the absolute
path of the private `virgl_render_server`. Its matching
`libvirglrenderer.so.1` must be next to it. Without the setting, the device
still advertises only VirGL and VirGL2. The normal local worker does not
forward arbitrary environment variables to the VMM.

For the optional Gamecast video channel, the private wrapper also sets
`VIRTAX_GAMECAST=1`. The [vsock bridge](../../vmm/src/vm/virtio/vsock/gamecast.rs)
requires an absolute, private `VIRTAX_VIRGL_DIR`. It binds a mode 0600
`gamecast.sock` there for the lifetime of this device. One host encoder at
a time can stream from the VM. While it runs, one waiting encoder can
initialize from a black frame made on the host. The second encoder waits
for the first to disconnect before reaching the VM. Video goes to port 4731 on
**this** guest over virtio-vsock. The guest video relay checks the host CID
and grants a single raw frame for each credit from the encoder. Input and
audio still use the ordinary machine tunnel. Leaving the setting unset
creates no extra listener or thread. This is for trusted local games.

The same private wrapper can add `--gamecast-base /absolute/path/volume.ext4`
when it starts a local player VMM with `--ram-file`. This requires both
Gamecast and Venus. The launcher first boots a separate offline builder,
stops it, detaches its disk and publishes the image as mode 0400. The
player's catalog contains its own copy of a 512-byte ticket. The ticket is
`VIRTAX-GAMECAST-1\n<dev>:<ino>:<size>:<mtime seconds>:<mtime nanoseconds>\n`
in decimal ASCII padded with zeros. All fields must match the opened image.
Only the wrapper supplies the path. Publish replacements by atomic rename
and never modify or truncate an image in use.

The [block device](../../vmm/src/vm/virtio/block/disk.rs) opens the image
read-only and maps it privately. Each VM sees its own writes across queues,
device resets and pause/resume. Stopping the VMM discards all writes,
including flushed ones. Capture is disabled and the ticket contains no
player data to restore. This mode is for disposable game boots. Other
local disks and storage-server volumes keep their usual behavior.

Adding `--gamecast-data /absolute/path/volume.ext4` applies the same rules
to the machine's data disk, which the guest mounts at `/data`. The launcher
uses it for one imported game's files. Their pages stay in the host's page
cache and are shared by every VM of that game. A VM keeps only the pages it
writes, in host memory, up to the free space of the file system in the image.
The data disk needs its own ticket in the catalog. Without the option a data
disk is an ordinary file.

For disposable **VirGL display restores**, a private worker can instead use
`--virgl-checkpoint-base /absolute/path/boot.ext4`. Supply the sealed boot
image of the same unplayed checkpoint and put its one-sector ticket in
the worker's private copy of the point before cloning. The VMM requires
the local gateway's `--ram-file`, VirGL helper and directory, virtual
monitor marker and pending restore state. The option excludes both
Gamecast disk flags. It applies only to the boot disk.

Each clone still needs its own RAM, GPU state and catalog. The ticket and
private writes have the same lifetime and validation rules as above.
Never use this for a persistent disk. For an ordinary copy, omit the flag
and stage the full boot image in a new worker.

* The extra capset is Venus (4). A driver must negotiate context selection
  and blob resources. A prefetchable 64-bit PCI BAR exposes a virtio
  host-visible window. The default size is 1024 MiB. Before boot, the wrapper
  can set `VIRTAX_VENUS_HOSTMEM_MIB` to 1024, 2048, 4096 or 8192 via
  `--hostmem-mib` or `guest(hostmem_mib=...)`. The same size limits the
  sum of live blob sizes. The VMM validates page ranges and maps each live
  region into its own KVM slot. Up to 16 Vulkan contexts and 4096 blobs can
  coexist, subject to the total blob size and host KVM slot limit.
  A rejected blob can appear to the client as `vkMapMemory` returning
  `VK_ERROR_OUT_OF_DEVICE_MEMORY`. The VMM logs `Venus host blob limit reached`
  once per device reset, with the requested size, live bytes and both limits.
  A new VM with a larger window can help when the byte limit was reached.
* The render server executes Vulkan commands. Its proxy in the VMM can also
  load the NVIDIA driver to import opaque memory. The device is for trusted
  local experiments only. The window reserves address space. It neither
  preallocates that amount of RAM nor caps device-local GPU allocations.
* A fenced submit waits for its own ring's completion before returning.
  Host-visible memory and driver state cannot be captured or replayed yet.
  A Venus device rejects capture and restore, even before its first draw.
  Use the default VirGL path for forkable graphics.
* Xvfb exercises window presentation inside the VM. Its pixels are separate
  from the Virtual KMS monitor served on `virgl.ctrl`. This test measures
  neither browser streaming nor application compatibility.
