//! Headless virtio-gpu for trusted local guests. Both queues share one
//! synchronous renderer, which keeps its contexts while the CPUs are paused.

mod renderer;
mod venus;

use std::os::fd::AsRawFd;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use anyhow::ensure;
use kvm_ioctls::{Kvm, VmFd};
use tokio::sync::mpsc::UnboundedSender;
use virtio_bindings::virtio_gpu::{VIRTIO_GPU_F_VIRGL, virtio_gpu_ctrl_hdr};
use virtio_queue::desc::split::Descriptor;
use virtio_queue::{Queue, QueueT};
use vm_memory::{Bytes, GuestMemoryBackend, GuestMemoryMmap};

use super::ring::{self, Stop};
use super::{Activation, Backend, Ending, Position, Positions, RING_EVENT_IDX, VERSION_1};
use crate::proto::saved;
use crate::vm::{self, Backing, bus::lock};
use renderer::{LIMIT, Op, Renderer};

const QUEUES: [Op; 2] = [Op::Control, Op::Cursor];
// events_read, events_clear, num_scanouts, num_capsets (VIRGL and VIRGL2).
const CONFIG: [u8; 16] = [0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0];

struct Worker {
    stop: Stop,
    thread: JoinHandle<anyhow::Result<Positions>>,
}

pub struct Gpu {
    renderer: Arc<Mutex<Renderer>>,
    endings: UnboundedSender<vm::Ending>,
    worker: Option<Worker>,
    venus_window: Option<u64>,
}

impl Gpu {
    pub fn configured(
        backing: &Backing,
        memory: &GuestMemoryMmap,
        endings: &UnboundedSender<vm::Ending>,
        kvm: &Kvm,
        vm: &Arc<VmFd>,
    ) -> anyhow::Result<Option<Self>> {
        let server = std::env::var_os("VIRTAX_VENUS_SERVER");
        let Some(mut renderer) = Renderer::configured(backing, memory)? else {
            ensure!(server.is_none(), "Venus requires a configured VirGL device");
            return Ok(None);
        };
        if let Some(server) = server {
            // RAM occupies slots 0..num_regions, followed by optional assets.
            let first = u32::try_from(memory.num_regions() + 1)?;
            let end = u32::try_from(kvm.get_nr_memslots())?;
            renderer.venus = Some(venus::Venus::new(server.as_ref(), vm.clone(), first..end)?);
        }
        Ok(Some(Self {
            venus_window: renderer.venus.as_ref().map(|v| v.window_size),
            renderer: Arc::new(Mutex::new(renderer)),
            endings: endings.clone(),
            worker: None,
        }))
    }
}

impl Backend for Gpu {
    fn id(&self) -> u16 {
        16
    }

    fn class(&self) -> u32 {
        0x03_80_00
    }

    fn features(&self) -> u64 {
        VERSION_1
            | RING_EVENT_IDX
            | (1 << VIRTIO_GPU_F_VIRGL)
            | if self.venus_window.is_some() {
                venus::FEATURES
            } else {
                0
            }
    }

    fn shared_memory(&self) -> Option<(u8, u64)> {
        self.venus_window.map(|size| (1, size))
    }

    fn locate_shared_memory(&mut self, base: u64) -> anyhow::Result<()> {
        lock(&self.renderer)
            .venus
            .as_mut()
            .expect("Venus backend")
            .locate(base)
    }

    fn queues(&self) -> u16 {
        QUEUES.len() as u16
    }

    fn queue_size(&self) -> u16 {
        256
    }

    fn read_config(&self, offset: u64, data: &mut [u8]) {
        data.fill(0);
        let mut config = CONFIG;
        if self.venus_window.is_some() {
            config[12] = 3;
        }
        if let Some(source) = config.get(offset as usize..) {
            let count = source.len().min(data.len());
            data[..count].copy_from_slice(&source[..count]);
        }
    }

    fn activate(&mut self, activation: Activation) -> anyhow::Result<()> {
        ensure!(self.worker.is_none(), "GPU queues already running");
        if self.venus_window.is_some() {
            ensure!(
                activation.features & venus::FEATURES == venus::FEATURES,
                "Venus requires blob and context support"
            );
        }
        lock(&self.renderer).check()?;
        let stop = Stop::new()?;
        let stopping = stop.clone();
        let renderer = self.renderer.clone();
        let endings = self.endings.clone();
        let thread = std::thread::Builder::new()
            .name("virtax-gpu".into())
            .spawn(move || {
                let mut renderer = lock(&renderer);
                let result = run(&mut renderer, activation, &stopping);
                if let Err(error) = &result {
                    tracing::error!(error = %format!("{error:#}"), "GPU queues failed");
                    renderer.failed = true;
                    let _ =
                        endings.send(vm::Ending::Crash(format!("GPU queues failed: {error:#}")));
                }
                result
            })?;
        self.worker = Some(Worker { stop, thread });
        Ok(())
    }

    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        let positions = if let Some(worker) = self.worker.take() {
            worker.stop.set();
            worker
                .thread
                .join()
                .map_err(|_| anyhow::anyhow!("the GPU queue thread panicked"))??
        } else {
            vec![None; QUEUES.len()]
        };
        lock(&self.renderer).check()?;
        Ok(positions)
    }

    fn shutdown(&mut self) -> Ending {
        let mut ending = Ending::default();
        if let Some(worker) = self.worker.take() {
            worker.stop.set();
            ending.join(worker.thread);
        }
        ending
    }

    fn reset(&mut self) -> Ending {
        let mut ending = self.shutdown();
        let renderer = self.renderer.clone();
        let endings = self.endings.clone();
        ending.then(move || {
            let result = lock(&renderer).call(Op::Reset, &[]);
            if let Err(error) = result {
                let _ = endings.send(vm::Ending::Crash(format!("GPU reset failed: {error:#}")));
            }
        });
        ending
    }

    fn restore_more(&mut self, device: &saved::Device) -> anyhow::Result<()> {
        ensure!(
            self.venus_window.is_none() && device.device_config.starts_with(&CONFIG),
            "incompatible saved GPU configuration"
        );
        lock(&self.renderer).call(Op::Restore, &[])?;
        Ok(())
    }
}

impl Drop for Gpu {
    fn drop(&mut self) {
        self.shutdown().end();
    }
}

/// A synchronous queue can only be saved between requests. Resuming
/// elsewhere could repeat a command already in the renderer checkpoint.
pub(super) fn validate(
    memory: &GuestMemoryMmap,
    queue: Option<&Queue>,
    position: Option<Position>,
) -> anyhow::Result<()> {
    use std::sync::atomic::Ordering::Acquire;
    if let Some(queue) = queue {
        let used = queue.used_idx(memory, Acquire)?.0;
        ensure!(
            position == Some(Position::settled(used)),
            "inconsistent saved GPU queue position"
        );
        ensure!(
            queue.avail_idx(memory, Acquire)?.0.wrapping_sub(used) <= queue.size(),
            "invalid saved GPU ring"
        );
    } else {
        ensure!(
            position.is_none(),
            "disabled GPU queue has a saved position"
        );
    }
    Ok(())
}

fn run(
    renderer: &mut Renderer,
    mut activation: Activation,
    stop: &Stop,
) -> anyhow::Result<Positions> {
    let queues = &mut activation.queues;
    let poll = |fd| libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    let mut fds = [
        poll(stop.fd()),
        poll(renderer.socket.as_raw_fd()),
        poll(-1),
        poll(-1),
    ];
    for (fd, active) in fds[2..].iter_mut().zip(queues.iter()) {
        if let Some(active) = active {
            fd.fd = active.kick.as_raw_fd();
        }
    }
    while !stop.is_set() {
        // Inspect both rings before the first wait, including on resume:
        // a request left waiting at a pause need not get another kick.
        let mut again = false;
        for (op, active) in QUEUES.into_iter().zip(queues.iter_mut()) {
            if let Some(active) = active {
                again |= serve(
                    renderer,
                    op,
                    &activation.memory,
                    &mut active.queue,
                    stop,
                    || active.interrupt.trigger(),
                )?;
            }
        }
        if again || stop.is_set() {
            continue;
        }
        // SAFETY: fds is a live array of pollfd for the duration of the call.
        if unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) } < 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error.into());
        }
        ensure!(
            fds[1].revents == 0,
            "the virgl renderer disconnected or sent unsolicited data"
        );
        for (fd, active) in fds[2..].iter().zip(queues.iter()) {
            if fd.revents != 0
                && let Some(active) = active
            {
                active.kick.read()?;
            }
        }
    }
    Ok(queues
        .iter()
        .map(|active| active.as_ref().map(|a| Position::of(&a.queue)))
        .collect())
}

fn serve(
    renderer: &mut Renderer,
    op: Op,
    memory: &GuestMemoryMmap,
    queue: &mut Queue,
    stop: &Stop,
    notify: impl Fn(),
) -> anyhow::Result<bool> {
    let mut pass = ring::Pass::budgeted(stop, queue);
    loop {
        if !ring::reachable(queue, memory) {
            return Ok(false);
        }
        queue.disable_notification(memory)?;
        while let Some(chain) = pass.next(queue, memory) {
            let head = chain.head_index();
            let Some(parts) = ring::parts(chain, queue.size()) else {
                ring::wrong(queue, "too many parts in a GPU command");
                return Ok(false);
            };
            let written = answer(renderer, op, memory, &parts)?;
            queue.add_used(memory, head, written)?;
            if queue.needs_notification(memory)? {
                notify();
            }
        }
        if pass.spent() || stop.is_set() || !queue.enable_notification(memory)? {
            return Ok(pass.spent());
        }
    }
}

fn answer(
    renderer: &mut Renderer,
    op: Op,
    memory: &GuestMemoryMmap,
    parts: &[Descriptor],
) -> anyhow::Result<u32> {
    let split = parts.iter().take_while(|d| !d.is_write_only()).count();
    let (input, output) = parts.split_at(split);
    let length: usize = input.iter().map(|d| d.len() as usize).sum();
    // Check the entire chain before submitting anything with side effects.
    if length > LIMIT
        || length < size_of::<virtio_gpu_ctrl_hdr>()
        || parts.last().is_none_or(Descriptor::has_next)
        || output.iter().any(|d| !d.is_write_only())
        || parts
            .iter()
            .any(|d| !memory.check_range(d.addr(), d.len() as usize))
    {
        return Ok(0);
    }
    let mut request = vec![0; length];
    let mut rest = request.as_mut_slice();
    for part in input {
        let (bytes, next) = rest.split_at_mut(part.len() as usize);
        memory.read_slice(bytes, part.addr())?;
        rest = next;
    }
    let reply = renderer.call(op, &request)?;
    let mut rest = reply.as_slice();
    for part in output {
        if rest.is_empty() {
            break;
        }
        let (bytes, next) = rest.split_at(rest.len().min(part.len() as usize));
        memory.write_slice(bytes, part.addr())?;
        rest = next;
    }
    Ok(u32::try_from(reply.len() - rest.len())?)
}

#[cfg(test)]
mod tests;
