# One seed, three fates

[examples/display.c](../examples/display.c) draws a real-time scene with Ubuntu's own Mesa and shows it on the virtual monitor of a guest. A glowing seed hangs over dark water. Freeze it, fork the VM, and give each clone another command:

| Command | Outcome |
| --- | --- |
| `fate bloom` | The seed opens into a flower of light, crystals grow out of the water, green curtains in the sky |
| `fate storm` | A whirlwind of sparks, lightning, rain and high waves |
| `fate collapse` | A black hole with a disk of hot gas bends the light and tears the columns out of the water |

The scene and its code are original. It has no assets, sound or network access.

## Stage

```sh
python3 worker/gpu/tests/display_stage.py
```

This needs no root. It takes the packages of [mesa_stage.py](mesa_stage.py) with Ubuntu's signatures and writes `worker/gpu/.build/display/guest.tar` for `/opt/virtax-display`. The first run downloads the packages and headers from snapshot.ubuntu.com. `manifest.json` lists the versions.

## Run it in a guest

Create `/opt/virtax-display` in the guest and copy `guest.tar` into it, for example with `vx machine fs write`. Then run this as root in the guest:

```sh
cd /opt/virtax-display
tar -xf guest.tar --no-same-owner && sha256sum --quiet -c SHA256SUMS
export APT_CONFIG=$PWD/apt.conf DEBIAN_FRONTEND=noninteractive
apt-get -q update
apt-get -q install --yes libegl1 libgbm1 libgl1-mesa-dri libopengl0 mesa-utils-bin
mkdir -p state
setsid ./display --serve state </dev/null >display.log 2>&1 &
```

The guest needs a virtio-gpu with virgl, its render node, and a connected monitor on the card node which offers 1280x720. The program waits five seconds for the monitor. No display server may run on it.

Send commands with the program itself:

```sh
./display --tell state pause check           # freeze, now fork the VM
./display --tell state "fate bloom" run      # in the first clone
./display --tell state "fate storm" run      # in the second
./display --tell state "fate collapse" run   # in the third
```

or with nothing but a shell. The number must be larger than that of the last command, and the answer has the same one. This is the protocol of [examples/mesa.c](../examples/mesa.c), so `ASK` and `READY` in [mesa_vm.py](mesa_vm.py) work unchanged.

```sh
cd state
echo '7 fate storm' > command.new && mv command.new command
cat reply
```

| Command | Effect |
| --- | --- |
| `pause`, `run` | Freeze and continue |
| `step N` | Draw N frames as fast as possible, at most 36000 |
| `warp N` | Advance N frames without drawing. The monitor follows with the next `step` or `run` |
| `fate calm\|bloom\|storm\|collapse` | Turn to an outcome in 240 frames, from any other one |
| `pulse` | A shock wave from the seed in the next frame |
| `check` | Hash all GPU state, compare the monitor's framebuffer, write `state/picture.ppm` |

A command changes the picture only with the next frame, so a `fate` alone leaves a frozen scene as it is.

| Option | Use |
| --- | --- |
| `--serve DIR [--paused]` | Run until SIGTERM. Paused, it draws one frame and waits |
| `--replay DIR COMMAND...` | Run the commands and a final `check`, then exit |
| `--offscreen` | Use only the render node, no monitor |
| `--card PATH` | Another card node than the one of the render node's device |
| `--no-caption` | No title, frame number and renderer in the picture |

## How it reaches the monitor

The program opens the first render node whose kernel driver is `virtio_gpu` and creates an OpenGL 3.3 core context through GBM and EGL. It exits unless the renderer is virgl, so it never falls back to drawing on the CPU. The card node is the one which sysfs lists for the same device.

The last pass writes the bytes of an XRGB8888 framebuffer, top row first. One `glReadPixels` copies them into the hidden one of two mapped dumb buffers, and a page flip shows it. Buffers of the GPU are not scanned out directly. That would need a virtual device which can show a virgl resource, and the guest gets no error when the device cannot.

The scene runs at up to 60 frames per second and slows down rather than skip frames. The `fps` of a reply is measured while running. A frozen picture is flipped again twice per second, so that a restored monitor shows it even if the framebuffer's last transfer was lost.

## What a fork has to preserve

The water (a float texture), 40960 sparks (transform feedback) and the light trails (a feedback texture) exist only in GPU objects, and each frame depends on all earlier ones. The frame number, random generator and turn of fate are in CPU memory. Time in the scene is the frame number, never the clock.

`steps`, `rng`, `fate`, `water`, `sparks`, `trails` and `picture` in the reply to `check` must therefore be equal in the source and its clones, and equal to a control run of the same commands on the same GPU and driver. `pid` and `nonce` show that it is still the same process. `wrong_pixels` counts differences between the monitor's framebuffer and the picture, `broken` counts values which are not finite. Both must be 0. `--serve` draws one frame before its first command, so its control run is `--replay DIR "step 1" COMMAND...`.

`wrong_pixels` ends at guest memory. Only a capture of the monitor on the host can show that the device displays it.

## Test a fork on the host GPU

With a display-capable local GPU profile and Python Pillow on the host, run

```sh
python3 worker/gpu/tests/display_vm.py --home ~/infrastructure/virtax-gpu --pictures /tmp/fates
```

The test uses the private worker and Ubuntu Mesa checks of [mesa_vm.py](mesa_vm.py).
It boots a source and a separate control, captures a new point and restores three
clones. It checks that anonymous monitor access returns HTTP 401 and saves the
authenticated PNGs directly from the worker. Every decoded pixel must match the
guest framebuffer and an uninterrupted replay in the control VM. The test also
compares GPU state hashes and process identity across the fork, advances each
fate by 300 frames, checks that the source stayed frozen, then resumes it and the bloom clone.
The private worker and its catalog are removed on exit.

## Test without a VM

```sh
python3 worker/gpu/tests/display_test.py
python3 worker/gpu/tests/display_test.py --pictures /tmp/fates
```

The tests take about a minute with three threads at low priority. They need `gcc` and the host's Mesa, but no root, GPU or monitor. Mesa draws in software, which only the `--software` option of the tests allows. [display_kms.c](display_kms.c) is preloaded. It hides `/dev/dri` of the host, even from Mesa, and pretends to be the monitor. The tests prove that runs repeat exactly, that the fates differ, that the last picture is what the pretend monitor shows, and that faults end with a message. They prove nothing about virgl, the real KMS driver, a fork or the speed on a GPU.

## If it fails

| Message | Look at |
| --- | --- |
| `no render node of the virtio_gpu driver` | Guest modules, or a machine without virgl |
| `the renderer is ..., not virgl` | Capability sets. Mesa fell back to another driver |
| `has no KMS` | The device has no scanouts |
| `no connected monitor with a mode of 1280x720` | The device's display information or EDID. The message lists the modes |
| `Another program controls the monitor` | A display server or a second copy of this program |
| `did not finish a page flip` | The device does not complete commands of the control queue |
| `shader compilation failed`, `OpenGL error`, `incomplete framebuffer` | A capability that the host's renderer offers but does not implement |
