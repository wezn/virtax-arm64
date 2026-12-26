# Fork a VM while Mesa renders in it

[mesa_vm.py](mesa_vm.py) boots Ubuntu 24.04 guests on a `--vgpu --virgl` network and installs Ubuntu's own Mesa in them. It runs [examples/mesa.c](../examples/mesa.c), an ordinary EGL, GBM and desktop OpenGL 3.3 program, forks the VM and compares every pixel of every branch with a control run. The guest has no NVIDIA library, no library of ours and no software renderer in use.

## Run it

Install the profile with `worker/local/install --gpu --virgl`. The installed worker may be running or stopped. Then run this as the same user.

```sh
python3 worker/gpu/tests/mesa_stage.py        # optional, the test does it when needed
python3 worker/gpu/tests/mesa_vm.py
python3 worker/gpu/tests/mesa_vm.py --live --pictures /tmp/mesa-branches
```

The exit status is zero only if every check passed and everything was removed. The test needs Python 3.11, `gcc`, about 8 GiB of available memory, internet access for the image and the first staging, and the noninteractive sudo which the worker uses for its private network.

| Option | Use |
| --- | --- |
| `--home DIR` | Another installed profile. The default is `~/infrastructure/virtax-gpu` |
| `--stage DIR` | Another output of `mesa_stage.py`. The default is `worker/gpu/.build/mesa` |
| `--live` | Also capture while frames are being drawn |
| `--pictures DIR` | Save the source and both branches as PNG |
| `--surfaceless` | Use EGL without a GBM window, to tell a GBM problem from a rendering problem |
| `--gpu REGEX` | Expected OpenGL renderer of the host. The default requires a GB10 |
| `--cpus`, `--memory`, `--image` | Shape and image of the machines |

The script starts its own worker with a new catalog in `/tmp/virtax-mesa-*/home` and never contacts the installed one. On success, failure, Ctrl-C, SIGTERM or SIGHUP it removes its machines, snapshots, disks and networks, and stops the worker. Anything left is reported as `CLEANUP` and fails the test.

## Mesa in the guest

[mesa_stage.py](mesa_stage.py) needs no root and installs nothing on the host. It downloads the packages and their whole dependency closure, including libc, from a dated archive on snapshot.ubuntu.com. A run therefore always uses the same versions. Change `SNAPSHOT` to move to newer ones.

The result, `guest.tar`, is a partial copy of that archive with Ubuntu's signed `InRelease` files. `apt` checks the signatures and indices on the host, and again in the guest with the keyring of the guest's image. It then installs what the image lacks. The headers for the build come from the same archive and are not sent to the guest. The guest needs no internet access.

## What the test proves

| Claim | Check |
| --- | --- |
| Real virtio-gpu device | The program has `/dev/dri/renderD*` open. The kernel names its driver `virtio_gpu` and its PCI ID is 1af4:1050 |
| Mesa's virgl driver on the GB10 | `GL_RENDERER` is `virgl (NAME)`. NAME must equal what the VM's helper on the host reports for its own OpenGL context, and match `--gpu` |
| Work reaches the host | The helper counts at least one more submission per frame |
| Stock Mesa | Every mapped library belongs to an Ubuntu package, `dpkg --verify` finds no change, and the Mesa version is the staged one. No environment variable overrides a driver |
| Any program works | Ubuntu's `eglinfo` reports the same renderer |
| No NVIDIA in the guest | No device, PCI function, `/proc/driver/nvidia` or mapped library |

`libLLVM` is mapped because Mesa links it into `libgallium`. That does not mean llvmpipe is in use.

## What survives a fork

The program simulates a wave in integer textures and keeps an independent copy in CPU memory. Transform feedback moves 2048 riders over it. Each frame draws a lit mesh with a depth buffer and 4x multisampling, blends the riders and mixes in the previous frame. The mesh, shaders and most buffers are uploaded once. The picture is shown through a GBM window surface.

`check` reads everything back. The wave must equal the CPU copy, the GBM front buffer must equal the picture, and the script compares the picture's bytes, not only a hash.

| Step | Expected |
| --- | --- |
| Animate, pause, 60 more frames | Equal to the control run |
| Capture, clone to `left` and `right` | The same process and pixels before anything new is drawn |
| `left` compiles a new shader, `right` uploads a texture | Each equals its own control run. They differ at the same frame number. The source is unchanged |
| Clone a clone, continue the source | Each equals its control run, the others are unchanged |
| Stop everything, restore both snapshots | The same pixels. Repeating `left` gives its old result |
| `--live` | Both sides continue and equal control runs |

The control is a second VM that is never captured. It repeats the commands of a branch from the first frame in one uninterrupted process, on the same GPU and Mesa. Pictures use float arithmetic, so they are not comparable between different GPUs or drivers. The wave is.

## Test without a VM

```sh
python3 worker/gpu/tests/mesa_test.py
```

This takes about three minutes and needs neither a GPU nor root. It runs the scenario against native processes on the host's llvmpipe with replayed fake clones, injects faults, and requires the identity check to reject llvmpipe. It also runs the guest's inspection scripts on the host and tampers with the staged archive. It uses `--software`, which only this test passes. It proves nothing about virgl, GBM or a VM.

To look at the program alone on a development host:

```sh
mkdir -p /tmp/mesa-frame
LIBGL_ALWAYS_SOFTWARE=1 __EGL_VENDOR_LIBRARY_FILENAMES=/usr/share/glvnd/egl_vendor.d/50_mesa.json \
    worker/gpu/.build/mesa/mesa --software --replay /tmp/mesa-frame "step 200" "splash 90 60 24 200" "step 30"
```

## If it fails

The end of the logs of the worker and each VMM, which include the helper's messages, follows the error.

| Message | Look at |
| --- | --- |
| `no render node of the virtio_gpu driver` | Guest modules, or the network lacks `virgl` |
| `the renderer is ...`, `renders in software` | Capability sets. Mesa fell back to another driver |
| `OpenGL error`, `shader compilation failed` | A capability that the helper offers but does not implement |
| `wrong pixels in the GBM front buffer` | Transfers of a shared resource from a second context |
| `after the fork: N of 307200 pixels differ` | The helper's checkpoint |
| `against the control run` | State which the checkpoint restored wrongly but which was not visible until later |
