use std::fs::File;
use std::os::fd::AsRawFd;
use std::path::Path;
use std::sync::Arc;
use std::thread::JoinHandle;

use virtax_machine::BlockName;
use virtio_queue::{Queue, QueueT};
use vm_memory::{Address, Bytes, GuestAddress, GuestMemoryBackend, GuestMemoryMmap};

use super::ring::{self, Stop};
use super::{
    Activation, Active, Backend, Ending, Interrupt, Position, Positions, RING_EVENT_IDX,
    RING_INDIRECT_DESC, VERSION_1,
};
use disk::Disk;

const SECTOR: u64 = 512;
const QUEUE_SIZE: u16 = 256;
const SEG_MAX: u64 = 1 << 2;
const BLK_SIZE: u64 = 1 << 6;
const FLUSH: u64 = 1 << 9;
const MQ: u64 = 1 << 12;
const ID_BYTES: usize = 20;
/// The bytes of a request's header: its kind, a reserved word, its sector.
const HEADER: u32 = 16;

mod disk;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Request {
    In,
    Out,
    Flush,
    Id,
    Other,
}

impl From<u32> for Request {
    fn from(kind: u32) -> Self {
        match kind {
            0 => Self::In,
            1 => Self::Out,
            4 => Self::Flush,
            8 => Self::Id,
            _ => Self::Other,
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Status {
    Done = 0,
    Failed = 1,
    Unsupported = 2,
}

struct Worker {
    index: usize,
    stop: Stop,
    thread: JoinHandle<Queue>,
}

pub struct Block {
    id: [u8; ID_BYTES],
    disk: Arc<Disk>,
    sectors: u64,
    queues: u16,
    workers: Vec<Worker>,
}

impl Block {
    pub fn new(
        name: &BlockName,
        file: File,
        queues: u16,
        gamecast_base: Option<&Path>,
    ) -> std::io::Result<Self> {
        let disk = Disk::open(name.as_str(), file, gamecast_base)?;
        let sectors = disk.len()? / SECTOR;
        let mut id = [0; ID_BYTES];
        let bytes = name.as_str().as_bytes();
        let length = bytes.len().min(ID_BYTES);
        id[..length].copy_from_slice(&bytes[..length]);
        Ok(Self {
            id,
            disk: Arc::new(disk),
            sectors,
            queues: queues.max(1),
            workers: Vec::new(),
        })
    }
}

impl Backend for Block {
    fn id(&self) -> u16 {
        2
    }

    fn class(&self) -> u32 {
        0x01_80_00
    }

    fn features(&self) -> u64 {
        VERSION_1 | RING_EVENT_IDX | RING_INDIRECT_DESC | SEG_MAX | BLK_SIZE | FLUSH | MQ
    }

    fn queues(&self) -> u16 {
        self.queues
    }

    fn queue_size(&self) -> u16 {
        QUEUE_SIZE
    }

    fn volatile_disk(&self) -> bool {
        matches!(&*self.disk, Disk::Private(_))
    }

    fn read_config(&self, offset: u64, data: &mut [u8]) {
        let mut config = [0u8; 0x24];
        config[0..8].copy_from_slice(&self.sectors.to_le_bytes());
        config[12..16].copy_from_slice(&u32::from(QUEUE_SIZE - 2).to_le_bytes());
        config[20..24].copy_from_slice(&(SECTOR as u32).to_le_bytes());
        config[34..36].copy_from_slice(&self.queues.to_le_bytes());
        for (index, byte) in data.iter_mut().enumerate() {
            *byte = usize::try_from(offset)
                .ok()
                .and_then(|offset| config.get(offset + index))
                .copied()
                .unwrap_or(0);
        }
    }

    fn activate(&mut self, activation: Activation) -> anyhow::Result<()> {
        self.reset().end();
        for (index, active) in activation.queues.into_iter().enumerate() {
            let Some(active) = active else {
                continue;
            };
            let stop = Stop::new()?;
            let serving = Serving {
                memory: activation.memory.clone(),
                disk: self.disk.clone(),
                sectors: self.sectors,
                id: self.id,
                stop: stop.clone(),
                active,
            };
            let thread = std::thread::Builder::new()
                .name("virtax-block".into())
                .spawn(move || serving.run())?;
            self.workers.push(Worker {
                index,
                stop,
                thread,
            });
        }
        Ok(())
    }

    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        let mut positions = vec![None; usize::from(self.queues)];
        for worker in self.workers.drain(..) {
            worker.stop.set();
            let queue = worker
                .thread
                .join()
                .map_err(|_| anyhow::anyhow!("a block queue's thread panicked"))?;
            if let Some(position) = positions.get_mut(worker.index) {
                *position = Some(Position::of(&queue));
            }
        }
        Ok(positions)
    }

    fn reset(&mut self) -> Ending {
        let mut ending = Ending::default();
        for worker in self.workers.drain(..) {
            worker.stop.set();
            ending.join(worker.thread);
        }
        ending
    }
}

impl Drop for Block {
    fn drop(&mut self) {
        self.reset().end();
    }
}

struct Serving {
    memory: GuestMemoryMmap,
    disk: Arc<Disk>,
    sectors: u64,
    id: [u8; ID_BYTES],
    stop: Stop,
    active: Active,
}

impl Serving {
    fn run(mut self) -> Queue {
        if let Err(error) = self.serve() {
            tracing::warn!(%error, "a block queue failed");
        }
        loop {
            let mut polled = [
                libc::pollfd {
                    fd: self.active.kick.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: self.stop.fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            // SAFETY: polled is a valid array of two pollfd that outlives the call.
            let ready = unsafe { libc::poll(polled.as_mut_ptr(), 2, -1) };
            if ready < 0 {
                if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
            if polled[1].revents != 0 {
                break;
            }
            if polled[0].revents != 0 {
                let _ = self.active.kick.read();
                if let Err(error) = self.serve() {
                    tracing::warn!(%error, "a block queue failed");
                    break;
                }
            }
        }
        self.active.queue
    }

    fn serve(&mut self) -> Result<(), virtio_queue::Error> {
        let memory = &self.memory;
        let queue: &mut Queue = &mut self.active.queue;
        loop {
            queue.disable_notification(memory)?;
            if !ring::reachable(queue, memory) {
                return Ok(());
            }
            let mut pass = ring::Pass::new(&self.stop);
            while let Some(chain) = pass.next(queue, memory) {
                let head = chain.head_index();
                let Some(descriptors) = ring::parts(chain, queue.size()) else {
                    ring::wrong(
                        queue,
                        "a request links more parts than the queue has places",
                    );
                    return Ok(());
                };
                let written = handle(memory, &self.disk, self.sectors, &self.id, &descriptors);
                queue.add_used(memory, head, written)?;
            }
            if self.stop.is_set() {
                break;
            }
            if !queue.enable_notification(memory)? {
                break;
            }
        }
        if queue.needs_notification(memory)? {
            notify(&self.active.interrupt);
        }
        Ok(())
    }
}

fn notify(interrupt: &Interrupt) {
    interrupt.trigger();
}

fn handle(
    memory: &GuestMemoryMmap,
    file: &Disk,
    sectors: u64,
    id: &[u8; ID_BYTES],
    descriptors: &[virtio_queue::desc::split::Descriptor],
) -> u32 {
    let Some((header, rest)) = descriptors.split_first() else {
        return 0;
    };
    let Some((status, data)) = rest.split_last() else {
        return 0;
    };
    // A request is answered only through a header the device reads, of a
    // whole kind and sector, and a status byte it writes: any other chain is
    // left unanswered, and nothing is written into the machine.
    if header.len() < HEADER
        || header.is_write_only()
        || status.len() == 0
        || !status.is_write_only()
    {
        return 0;
    }
    let (Some(sector_at), Some(status_at)) = (
        header.addr().checked_add(8),
        status.addr().checked_add(u64::from(status.len() - 1)),
    ) else {
        return 0;
    };
    let (Ok(kind), Ok(sector)) = (
        memory.read_obj::<u32>(header.addr()),
        memory.read_obj::<u64>(sector_at),
    ) else {
        return 0;
    };
    let mut written = 0u32;
    let outcome = match Request::from(kind) {
        Request::In => transfer(memory, file, sectors, sector, data, Direction::In)
            .inspect(|count| written = *count),
        Request::Out => transfer(memory, file, sectors, sector, data, Direction::Out).map(|_| 0),
        Request::Flush => file.sync_data().map(|()| 0).map_err(|_| Status::Failed),
        Request::Id => match data.first() {
            Some(descriptor) if descriptor.is_write_only() => {
                let length = (descriptor.len() as usize).min(ID_BYTES);
                memory
                    .write_slice(&id[..length], descriptor.addr())
                    .map(|()| {
                        written = length as u32;
                        0
                    })
                    .map_err(|_| Status::Failed)
            }
            _ => Err(Status::Failed),
        },
        Request::Other => Err(Status::Unsupported),
    };
    let code = match outcome {
        Ok(_) => Status::Done,
        Err(status) => status,
    };
    let _ = memory.write_obj(code as u8, status_at);
    written.saturating_add(1)
}

#[derive(Clone, Copy)]
enum Direction {
    In,
    Out,
}

fn transfer(
    memory: &GuestMemoryMmap,
    file: &Disk,
    sectors: u64,
    sector: u64,
    data: &[virtio_queue::desc::split::Descriptor],
    direction: Direction,
) -> Result<u32, Status> {
    // Into the machine only through descriptors it writes, out of it only
    // through those it does not.
    let writes = matches!(direction, Direction::In);
    if data
        .iter()
        .any(|descriptor| descriptor.is_write_only() != writes)
    {
        return Err(Status::Failed);
    }
    let total: u64 = data
        .iter()
        .map(|descriptor| u64::from(descriptor.len()))
        .sum();
    let end = sector
        .checked_mul(SECTOR)
        .and_then(|start| start.checked_add(total))
        .ok_or(Status::Failed)?;
    if end > sectors * SECTOR {
        return Err(Status::Failed);
    }
    let mut position = sector * SECTOR;
    for descriptor in data {
        let length = descriptor.len() as usize;
        let mut done = 0;
        while done < length {
            let address: GuestAddress = descriptor
                .addr()
                .checked_add(done as u64)
                .ok_or(Status::Failed)?;
            let slice = memory
                .get_slice(address, length - done)
                .map_err(|_| Status::Failed)?;
            let moved = file.transfer(position, slice, direction)?;
            if moved == 0 {
                return Err(Status::Failed);
            }
            done += moved;
            position += moved as u64;
        }
    }
    u32::try_from(total).map_err(|_| Status::Failed)
}

#[cfg(test)]
#[path = "block_tests.rs"]
mod tests;
