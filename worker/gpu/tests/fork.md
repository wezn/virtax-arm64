# Fork a VM with live CUDA state

[fork_vm.py](fork_vm.py) boots an Ubuntu 24.04 guest, runs [examples/fork.cu](../examples/fork.cu) in it as an ordinary CUDA process, forks the VM at a branch point and checks every branch. The guest has no NVIDIA device or driver.

## Run it

Install the GPU profile with `worker/local/install --gpu`. The installed worker may be running or stopped. Then run this from the repository as the same user.

```sh
python3 worker/gpu/tests/fork_vm.py
python3 worker/gpu/tests/fork_vm.py --live --transfer --pictures /tmp/branches --json /tmp/fork.json
```

The exit status is zero only if every check passed and everything was removed. The script needs Python 3.11, CUDA 13 in `/usr/local/cuda`, noninteractive sudo for the worker's private network namespace, internet access for the image, and about 7 GiB of available memory.

| Option | Use |
| --- | --- |
| `--home DIR` | Another installed profile. The default is `~/infrastructure/virtax-gpu` |
| `--bundle DIR` | Copy a staged `vgpu` directory (`make -C worker/gpu bundle`) instead of running `vx-gpu guest install` |
| `--program FILE` | Use a prebuilt program instead of running `nvcc` |
| `--live` | Also capture while kernels and transfers are in progress |
| `--transfer` | Export and import a complete point, reject a truncated copy, then resume on another temporary worker on this host without sharing any page handles |
| `--pictures DIR` | Save the field of four branches as PNG |
| `--json FILE` | Write the measurements as JSON |
| `--no-native` | Skip the reference runs on the host GPU |
| `--cpus`, `--memory`, `--image` | Shape and glibc image of the machines |

### Isolation

The script starts its own worker on a free loopback port with a new catalog in `/tmp/virtax-fork-*/home`. The programs, guest kernel and console of the installed profile are symlinked and only read. `vx-gpu` is copied instead, since it finds its worker from its real path. The installed worker, its machines and its service are never contacted.

On success, failure, Ctrl-C, SIGTERM or SIGHUP the script removes its machines, snapshots, disks and networks through its worker. It then stops the worker, ends any process that was started from its directory, and deletes the directory. A resource that could not be removed is reported as `CLEANUP` and fails the test. SIGKILL prevents cleanup. In that case look for processes with `pgrep -af /tmp/virtax-fork-`.

## The program

The simulation is a wave on a 2048 by 1024 grid. It holds 20 MiB on the GPU in six allocations. Kernels follow pointers that another kernel stored in GPU memory. The random generator and the choice of the current buffer are in CPU memory, along with an independent copy of all the data. All arithmetic is exact, so equal commands give equal digests on any machine.

```sh
nvcc -std=c++20 -O2 -arch=native --cudart shared worker/gpu/examples/fork.cu -lcublas -o fork
LD_LIBRARY_PATH=/usr/local/cuda/lib64 ./fork
```

Without arguments it runs and verifies a short simulation. With `--serve DIR` it simulates continuously and obeys commands from files. Write a sequence number and a command to a new file, then rename it to `DIR/command`. The answer with that number appears in `DIR/reply`.

```sh
echo "1 pause" > DIR/command.new && mv DIR/command.new DIR/command
cat DIR/reply
```

Sequence numbers must increase, also in a clone. The commands are `pause`, `run`, `step N`, `check`, `picture`, `tune OFFSET COUNT VALUE`, `scale FACTOR` and `splash X Y RADIUS HEIGHT`. To try your own branches, start the program in a machine on a `--vgpu` network, pause it, capture and clone the machine, and give each clone different commands.

## What the test checks

Page counts below refer to *P*, the number of 2 MiB pages behind the program's GPU memory. It was 11 with the backend at the time of writing. The script reads *P* from the backend.

| Step | Data and process | Page counters |
| --- | --- | --- |
| Autonomous run, `pause` | Equal to a native run. Only the forwarding libraries are loaded | All *P* private |
| Capture | Unchanged | *P* shared, none copied |
| Clone to `left` and `right` | Same digests, process nonce and GPU pointers | Each imports *P*. The keeper has *P* pages with 3*P* references |
| Read all GPU memory | Matches the CPU copy | Unchanged |
| `cudaMemcpy`, then cuBLAS on the same page | Branches differ, source unchanged | One page copied, *P* - 1 shared |
| A kernel first used after the fork | Uses the new data in that page | All *P* private, exactly one launch counted |
| 40 and 25 more steps | Each equal to its own native run | No further copies, source still shares *P* |
| Capture `left`, clone to `leaf` | Same as `left`, then diverges alone | A second generation of *P* pages |
| Continue the source | Equal to its native run, clones unchanged | Source copies *P* |
| Stop everything, restore both snapshots | Same digests and nonce. Replaying `left` gives its old result | Keeper empty first, then no imports |
| Clone the cold restore | Unchanged | Imports *P* from it |
| `--live` | Both sides continue and equal native runs | Not checked |

`check` compares every value in device memory with the CPU copy in the guest and hashes both. The native runs use NVIDIA's libraries on the host and were never captured or virtualized.

The report shows the time of each operation, the size of each snapshot, and GPU memory. *Mapped* is what full copies would need. *Physical* counts a shared page once. Host overhead of the backend processes is not included. Times of guest operations are measured inside the guest. The first boot includes the image download.

## Test without a VM

```sh
cd worker/gpu
python3 tests/fork_mock.py
python3 tests/fork_backend.py --gpud .build/virtax-gpud --bundle .build/vgpu
```

Both need the host GPU and take less than two minutes.

* `fork_mock.py` tests the script. It runs `fork_vm.py` unmodified against a fake worker whose machines are native CUDA processes. A fake clone replays its source's commands and the page counters are calculated. It also injects 13 faults, such as a write that reaches the source or a lost page, and requires each to fail for its own reason. It proves nothing about the real backend or a VM.
* `fork_backend.py` tests the GPU half with the real `virtax-gpud`, keeper and guest libraries after `make -C worker/gpu`. One live process reconnects to backends restored from its captures. It checks the same data and page counters, but the process itself is not cloned and there is no vsock.

## If it fails

The message names the branch and the value that differs. The end of the logs of the worker, each running VMM (`vmm.log`) and each GPU backend (`gpu.log`) follows, before cleanup removes them.

| Message | Look at |
| --- | --- |
| `... lacks bin/virtax-gpud ...` | The installed profile has no GPU backend. Rebuild and install with `--gpu` |
| `page counters` with too many copies after `tune` or `scale` | A known write was treated like a kernel |
| `page counters` with shared pages after `splash` | A kernel ran while pages were still shared. This can corrupt other branches |
| `state` differs | GPU contents were lost or shared wrongly |
| `cpu` or `nonce` differs | Guest RAM was not restored, or the process restarted |
| `no reply to ...` | The process is stuck in a GPU call. Check vsock and `gpu.log` |

The page counters assume protocol 1 behaviour. Uploads, copies, fills and cuBLAS make only the pages they write private. A launch makes all of them private. Reads make none private.
