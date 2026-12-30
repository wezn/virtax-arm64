//! A device that stands in for one a machine's state has and its record no
//! longer does, as a state kept by a build before while the device's unplug
//! was still under way: it takes the device's place in the state, as the
//! guest knew it, and does nothing until the worker takes it away. A block
//! fails every request; a net carries nothing, and answers its driver's
//! commands so that the driver never waits on them.

use std::os::fd::AsRawFd;
use std::thread::JoinHandle;

use anyhow::Context;
use virtio_queue::{Queue, QueueT};
use vm_memory::{Address, Bytes, GuestMemoryBackend, GuestMemoryMmap};

use super::ring::{self, Stop};
use super::{Activation, Active, Backend, Ending, Interrupt, Position, Positions, VERSION_1};
use crate::proto::saved;

const QUEUE_SIZE: u16 = 256;
/// The net's driver has a queue for its commands, the last of its queues.
const CONTROL_QUEUE: u64 = 1 << 17;
/// What a block answers each request with: an I/O error.
const FAILED: u8 = 1;
/// What a net answers each command of its driver with: done.
const DONE: u8 = 0;

/// What a queue of the stand-in does with what its driver puts on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    /// A block's request: answered failed.
    Fails,
    /// A net's command: answered done, and nothing done.
    Answers,
    /// A packet a net sends: taken, and sent nowhere.
    Drops,
    /// A buffer a net receives into: kept, and never filled.
    Keeps,
}

struct Worker {
    index: usize,
    stop: Stop,
    thread: JoinHandle<Queue>,
}

pub struct StandIn {
    kind: saved::Kind,
    features: u64,
    queues: u16,
    queue_size: u16,
    config: Vec<u8>,
    workers: Vec<Worker>,
}

impl StandIn {
    /// One for `device` as the state has it: offering what its driver took,
    /// with its queues and its configuration.
    pub fn of(device: &saved::Device) -> anyhow::Result<Self> {
        let kind = device.kind();
        anyhow::ensure!(
            matches!(kind, saved::Kind::Block | saved::Kind::Net),
            "nothing stands in for the {kind:?} {}",
            device.name
        );
        let transport = device
            .transport
            .as_ref()
            .with_context(|| format!("the state of {} has no transport", device.name))?;
        let queue_size = transport
            .queues
            .iter()
            .filter_map(|queue| u16::try_from(queue.size).ok())
            .max()
            .filter(|size| *size > 0)
            .unwrap_or(QUEUE_SIZE);
        Ok(Self {
            kind,
            features: transport.driver_features | VERSION_1,
            queues: u16::try_from(transport.queues.len())
                .context("the state's device has too many queues")?,
            queue_size,
            config: device.device_config.clone(),
            workers: Vec::new(),
        })
    }

    fn role(&self, index: usize) -> Role {
        match self.kind {
            saved::Kind::Net
                if self.features & CONTROL_QUEUE != 0 && index + 1 == usize::from(self.queues) =>
            {
                Role::Answers
            }
            saved::Kind::Net if index % 2 == 1 => Role::Drops,
            saved::Kind::Net => Role::Keeps,
            _ => Role::Fails,
        }
    }
}

impl Backend for StandIn {
    fn id(&self) -> u16 {
        match self.kind {
            saved::Kind::Net => 1,
            _ => 2,
        }
    }

    fn class(&self) -> u32 {
        match self.kind {
            saved::Kind::Net => 0x02_00_00,
            _ => 0x01_80_00,
        }
    }

    fn features(&self) -> u64 {
        self.features
    }

    fn queues(&self) -> u16 {
        self.queues
    }

    fn queue_size(&self) -> u16 {
        self.queue_size
    }

    fn read_config(&self, offset: u64, data: &mut [u8]) {
        for (index, byte) in data.iter_mut().enumerate() {
            *byte = usize::try_from(offset)
                .ok()
                .and_then(|offset| self.config.get(offset + index))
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
                role: self.role(index),
                stop: stop.clone(),
                active,
            };
            let thread = std::thread::Builder::new()
                .name("virtax-stand-in".into())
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
                .map_err(|_| anyhow::anyhow!("a stand-in queue's thread panicked"))?;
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

impl Drop for StandIn {
    fn drop(&mut self) {
        self.reset().end();
    }
}

struct Serving {
    memory: GuestMemoryMmap,
    role: Role,
    stop: Stop,
    active: Active,
}

impl Serving {
    fn run(mut self) -> Queue {
        if let Err(error) = self.serve() {
            tracing::warn!(%error, "a stand-in queue failed");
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
                    tracing::warn!(%error, "a stand-in queue failed");
                    break;
                }
            }
        }
        self.active.queue
    }

    fn serve(&mut self) -> Result<(), virtio_queue::Error> {
        if self.role == Role::Keeps {
            return Ok(());
        }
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
                let written = answer(memory, self.role, &descriptors);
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

/// What the stand-in answers a request of `role`, made of `descriptors`, and
/// how many bytes of it it wrote: a block's status and a net command's
/// answer are the last byte of the request's last part the driver lets the
/// device write, wherever the driver laid the rest; a packet sent is taken
/// and nothing is written.
fn answer(
    memory: &GuestMemoryMmap,
    role: Role,
    descriptors: &[virtio_queue::desc::split::Descriptor],
) -> u32 {
    let said = match role {
        Role::Fails => FAILED,
        Role::Answers => DONE,
        Role::Drops | Role::Keeps => return 0,
    };
    let Some(last) = descriptors
        .last()
        .filter(|last| last.is_write_only() && last.len() > 0)
    else {
        return 0;
    };
    // Its last byte, only where the whole of the part lies in the guest's
    // memory: a part whose end wraps past the top of the address space, or
    // runs off the memory, is no part to answer in.
    let Some(at) = last
        .addr()
        .checked_add(u64::from(last.len() - 1))
        .filter(|_| {
            memory.check_range(
                last.addr(),
                usize::try_from(last.len()).unwrap_or(usize::MAX),
            )
        })
    else {
        return 0;
    };
    match memory.write_obj(said, at) {
        Ok(()) => 1,
        Err(_) => 0,
    }
}

fn notify(interrupt: &Interrupt) {
    interrupt.trigger();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn device(kind: saved::Kind, queues: usize, features: u64) -> saved::Device {
        saved::Device {
            kind: kind.into(),
            name: String::from("data"),
            transport: Some(saved::Transport {
                driver_features: features,
                queues: (0..queues)
                    .map(|_| saved::Queue {
                        size: 128,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }),
            device_config: vec![7, 0, 0, 0, 0, 0, 0, 0],
            ..Default::default()
        }
    }

    #[test]
    fn a_stand_in_offers_what_its_driver_took_with_its_queues_and_configuration() {
        let block = StandIn::of(&device(saved::Kind::Block, 2, 1 << 9)).unwrap();
        assert_eq!(
            (
                block.id(),
                block.features(),
                block.queues(),
                block.queue_size()
            ),
            (2, (1 << 9) | VERSION_1, 2, 128)
        );
        let mut config = [0u8; 8];
        block.read_config(0, &mut config);
        assert_eq!(config, [7, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!((block.role(0), block.role(1)), (Role::Fails, Role::Fails));
    }

    #[test]
    fn a_stand_in_net_keeps_its_receive_queues_drops_what_it_sends_and_answers_commands() {
        let net = StandIn::of(&device(saved::Kind::Net, 5, CONTROL_QUEUE)).unwrap();
        assert_eq!(net.id(), 1);
        assert_eq!(
            (0..5).map(|index| net.role(index)).collect::<Vec<_>>(),
            [
                Role::Keeps,
                Role::Drops,
                Role::Keeps,
                Role::Drops,
                Role::Answers
            ]
        );
        let plain = StandIn::of(&device(saved::Kind::Net, 2, 0)).unwrap();
        assert_eq!((plain.role(0), plain.role(1)), (Role::Keeps, Role::Drops));
    }

    use vm_memory::GuestAddress;

    const TABLE: u64 = 0x1000;
    const AVAILABLE: u64 = 0x2000;
    const USED: u64 = 0x3000;
    const SIZE: u16 = 16;
    const WRITE: u16 = 2;
    const NEXT: u16 = 1;

    /// Writes descriptor `index` of the table.
    fn descriptor(memory: &GuestMemoryMmap, index: u64, at: u64, len: u32, flags: u16, next: u16) {
        let place = GuestAddress(TABLE + index * 16);
        memory.write_obj(at, place).unwrap();
        memory.write_obj(len, GuestAddress(place.0 + 8)).unwrap();
        memory.write_obj(flags, GuestAddress(place.0 + 12)).unwrap();
        memory.write_obj(next, GuestAddress(place.0 + 14)).unwrap();
    }

    /// What the stand-in answers, as `role`, the one request whose parts
    /// are `parts` (where, how long, writable), and the guest's memory then.
    fn answered(role: Role, parts: &[(u64, u32, bool)]) -> (u32, GuestMemoryMmap) {
        let memory = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x20000)]).unwrap();
        for (index, (at, len, writable)) in parts.iter().enumerate() {
            let last = index + 1 == parts.len();
            let flags = if *writable { WRITE } else { 0 } | if last { 0 } else { NEXT };
            descriptor(&memory, index as u64, *at, *len, flags, index as u16 + 1);
            memory
                .write_slice(&vec![0xAA; *len as usize], GuestAddress(*at))
                .unwrap();
        }
        let mut queue = virtio_queue::Queue::new(SIZE).unwrap();
        queue.set_desc_table_address(Some(TABLE as u32), Some(0));
        queue.set_avail_ring_address(Some(AVAILABLE as u32), Some(0));
        queue.set_used_ring_address(Some(USED as u32), Some(0));
        queue.set_ready(true);
        memory.write_obj(0u16, GuestAddress(AVAILABLE + 4)).unwrap();
        memory.write_obj(1u16, GuestAddress(AVAILABLE + 2)).unwrap();
        let stop = Stop::new().unwrap();
        let mut pass = ring::Pass::new(&stop);
        let chain = pass.next(&mut queue, &memory).expect("a request");
        let descriptors = ring::parts(chain, queue.size()).expect("its parts");
        (answer(&memory, role, &descriptors), memory)
    }

    fn byte(memory: &GuestMemoryMmap, at: u64) -> u8 {
        memory.read_obj(GuestAddress(at)).unwrap()
    }

    #[test]
    fn a_block_s_request_fails_in_its_status_byte_wherever_the_driver_laid_it() {
        // Header, data and a status byte of their own, as Linux lays them.
        let (written, memory) = answered(
            Role::Fails,
            &[(0x8000, 16, false), (0x9000, 512, true), (0xa000, 1, true)],
        );
        assert_eq!((written, byte(&memory, 0xa000)), (1, FAILED));
        // The data and the status in one part: the status is its last byte,
        // and the data before it is left as the guest's buffer had it.
        let (written, memory) = answered(Role::Fails, &[(0x8000, 16, false), (0x9000, 513, true)]);
        assert_eq!(
            (written, byte(&memory, 0x9000 + 512), byte(&memory, 0x9000)),
            (1, FAILED, 0xAA),
            "the status is the last byte of the last part, never its first"
        );
    }

    #[test]
    fn a_net_s_command_is_answered_done_and_a_packet_it_sends_is_taken_and_written_nothing() {
        let (written, memory) = answered(Role::Answers, &[(0x8000, 2, false), (0x8100, 1, true)]);
        assert_eq!((written, byte(&memory, 0x8100)), (1, DONE));
        let (written, memory) = answered(Role::Answers, &[(0x8000, 2, false), (0x8100, 8, true)]);
        assert_eq!(
            (written, byte(&memory, 0x8107), byte(&memory, 0x8100)),
            (1, DONE, 0xAA),
            "a command's answer is the last byte of its last part"
        );
        let (written, memory) = answered(Role::Drops, &[(0x8000, 64, false)]);
        assert_eq!(
            (written, byte(&memory, 0x8000)),
            (0, 0xAA),
            "a packet sent is dropped"
        );
    }

    #[test]
    fn nothing_stands_in_for_a_device_of_another_kind() {
        assert!(StandIn::of(&device(saved::Kind::Vsock, 3, 0)).is_err());
    }

    #[test]
    fn a_stand_in_answers_only_in_a_part_wholly_in_the_guest_s_memory() {
        use vm_memory::GuestAddress;
        let memory = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x20000)]).unwrap();
        memory.write_slice(&[0xff; 0x20], GuestAddress(0)).unwrap();
        let writes = virtio_bindings::virtio_ring::VRING_DESC_F_WRITE as u16;
        let part =
            |at: u64, len: u32| virtio_queue::desc::split::Descriptor::new(at, len, writes, 0);
        assert_eq!(
            answer(&memory, Role::Answers, &[part(u64::MAX - 0xe, 0x20)]),
            0,
            "a part whose end wraps is no part to answer in"
        );
        assert_eq!(
            answer(&memory, Role::Answers, &[part(0x1_fff0, 0x20)]),
            0,
            "nor one off the memory"
        );
        let mut low = [0u8; 0x20];
        memory.read_slice(&mut low, GuestAddress(0)).unwrap();
        assert_eq!(
            low, [0xff; 0x20],
            "nothing is written where a wrapped sum would land"
        );
        assert_eq!(answer(&memory, Role::Answers, &[part(0x1000, 4)]), 1);
        assert_eq!(memory.read_obj::<u8>(GuestAddress(0x1003)).unwrap(), DONE);
    }
}
