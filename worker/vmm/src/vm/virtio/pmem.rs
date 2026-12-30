use std::os::fd::AsRawFd;
use std::thread::JoinHandle;

use virtio_queue::{Queue, QueueT};
use vm_memory::{Bytes, GuestMemoryMmap};

use super::ring::{self, Stop};
use super::{
    Activation, Active, Backend, Ending, Position, Positions, RING_EVENT_IDX, RING_INDIRECT_DESC,
    VERSION_1,
};

const QUEUE_SIZE: u16 = 256;
const FLUSH: u32 = 0;
const DONE: u32 = 0;
const FAILED: u32 = 1;

struct Worker {
    stop: Stop,
    thread: JoinHandle<Queue>,
}

pub struct Pmem {
    start: u64,
    size: u64,
    worker: Option<Worker>,
}

impl Pmem {
    pub fn new(start: u64, size: u64) -> Self {
        Self {
            start,
            size,
            worker: None,
        }
    }
}

impl Backend for Pmem {
    fn id(&self) -> u16 {
        27
    }

    fn class(&self) -> u32 {
        0x05_80_00
    }

    fn features(&self) -> u64 {
        VERSION_1 | RING_EVENT_IDX | RING_INDIRECT_DESC
    }

    fn queues(&self) -> u16 {
        1
    }

    fn queue_size(&self) -> u16 {
        QUEUE_SIZE
    }

    fn read_config(&self, offset: u64, data: &mut [u8]) {
        let mut config = [0u8; 16];
        config[0..8].copy_from_slice(&self.start.to_le_bytes());
        config[8..16].copy_from_slice(&self.size.to_le_bytes());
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
        let Some(active) = activation.queues.into_iter().next().flatten() else {
            return Ok(());
        };
        let stop = Stop::new()?;
        let serving = Serving {
            memory: activation.memory,
            stop: stop.clone(),
            active,
        };
        let thread = std::thread::Builder::new()
            .name("virtax-pmem".into())
            .spawn(move || serving.run())?;
        self.worker = Some(Worker { stop, thread });
        Ok(())
    }

    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        let Some(worker) = self.worker.take() else {
            return Ok(vec![None]);
        };
        worker.stop.set();
        let queue = worker
            .thread
            .join()
            .map_err(|_| anyhow::anyhow!("the assets' queue thread panicked"))?;
        Ok(vec![Some(Position::of(&queue))])
    }

    fn reset(&mut self) -> Ending {
        let mut ending = Ending::default();
        if let Some(worker) = self.worker.take() {
            worker.stop.set();
            ending.join(worker.thread);
        }
        ending
    }
}

impl Drop for Pmem {
    fn drop(&mut self) {
        self.reset().end();
    }
}

struct Serving {
    memory: GuestMemoryMmap,
    stop: Stop,
    active: Active,
}

impl Serving {
    fn run(mut self) -> Queue {
        if let Err(error) = self.serve() {
            tracing::warn!(%error, "the assets' queue failed");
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
                    tracing::warn!(%error, "the assets' queue failed");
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
                let written = answer(memory, &descriptors);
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
            self.active.interrupt.trigger();
        }
        Ok(())
    }
}

/// The bytes of a request and of its response: a little-endian u32 each.
const WORD: u32 = 4;

/// Answers a chain whose first buffer the driver gave to be read, at least a
/// request long, and whose last it gave to be written, at least a response
/// long; any other chain is answered with nothing, and no memory of the
/// guest is read or written for it.
fn answer(memory: &GuestMemoryMmap, descriptors: &[virtio_queue::desc::split::Descriptor]) -> u32 {
    let (Some(request), Some(response)) = (descriptors.first(), descriptors.last()) else {
        return 0;
    };
    if descriptors.len() < 2
        || request.is_write_only()
        || request.len() < WORD
        || !response.is_write_only()
        || response.len() < WORD
    {
        return 0;
    }
    let code = match memory.read_obj::<u32>(request.addr()).map(u32::from_le) {
        Ok(FLUSH) => DONE,
        Ok(_) | Err(_) => FAILED,
    };
    match memory.write_obj(code.to_le(), response.addr()) {
        Ok(()) => WORD,
        Err(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use virtio_queue::Queue;
    use vm_memory::{Address, GuestAddress, GuestMemoryMmap};
    use vmm_sys_util::eventfd::EventFd;

    use super::super::{Activated, Activation, Active, Backend, Interrupt, VERSION_1};
    use super::*;

    use virtio_queue::desc::split::Descriptor;

    const WRITES: u16 = virtio_bindings::virtio_ring::VRING_DESC_F_WRITE as u16;

    /// A request that asks a flush at 0x100, its response's word at 0x200
    /// filled with 0xff first: what the device left there, and how many
    /// bytes it said it wrote.
    fn answered(chain: &[Descriptor]) -> (u32, [u8; 8]) {
        let memory =
            GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x1000)]).expect("memory");
        memory
            .write_obj(FLUSH.to_le(), GuestAddress(0x100))
            .unwrap();
        memory.write_slice(&[0xff; 8], GuestAddress(0x200)).unwrap();
        let written = answer(&memory, chain);
        let mut left = [0u8; 8];
        memory.read_slice(&mut left, GuestAddress(0x200)).unwrap();
        (written, left)
    }

    #[test]
    fn a_flush_asked_in_a_readable_request_is_answered_in_a_writable_response() {
        let (written, left) = answered(&[
            Descriptor::new(0x100, 4, 0, 0),
            Descriptor::new(0x200, 4, WRITES, 0),
        ]);
        assert_eq!(written, 4);
        assert_eq!(left[..4], DONE.to_le_bytes());
        assert_eq!(left[4..], [0xff; 4], "nothing past the response is written");
    }

    #[test]
    fn a_chain_whose_buffers_are_too_short_or_given_the_wrong_way_is_answered_with_nothing() {
        for (why, chain) in [
            (
                "a response of no bytes",
                [
                    Descriptor::new(0x100, 4, 0, 0),
                    Descriptor::new(0x200, 0, WRITES, 0),
                ],
            ),
            (
                "a response shorter than its word",
                [
                    Descriptor::new(0x100, 4, 0, 0),
                    Descriptor::new(0x200, 3, WRITES, 0),
                ],
            ),
            (
                "a request shorter than its word",
                [
                    Descriptor::new(0x100, 2, 0, 0),
                    Descriptor::new(0x200, 4, WRITES, 0),
                ],
            ),
            (
                "a request given to be written",
                [
                    Descriptor::new(0x100, 4, WRITES, 0),
                    Descriptor::new(0x200, 4, WRITES, 0),
                ],
            ),
            (
                "a response given to be read",
                [
                    Descriptor::new(0x100, 4, 0, 0),
                    Descriptor::new(0x200, 4, 0, 0),
                ],
            ),
        ] {
            assert_eq!(
                answered(&chain),
                (0, [0xff; 8]),
                "{why}: nothing is written"
            );
        }
    }

    const SIZE: u16 = 256;
    const TABLE: u64 = 0x1000;
    const AVAILABLE: u64 = 0x3000;
    const USED: u64 = 0x4000;
    const REQUEST: u64 = 0x10000;
    const CHAINS: u16 = SIZE / 2;

    /// A machine that keeps the device's ring full of requests while the
    /// device is reset: the reset ends within the vmm's bound of 100 ms.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn a_device_reset_while_its_ring_is_kept_full_ends_within_its_bound() {
        let vm = crate::vm::arch::machine_for_tests();
        let routes = Arc::new(
            crate::vm::interrupts::Routes::new(Arc::new(vm), Default::default()).expect("routes"),
        );
        let msix = Arc::new(crate::vm::interrupts::Msix::new(routes, 2, 0).expect("MSI-X"));
        let memory =
            GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x20000)]).expect("memory");
        for chain in 0..CHAINS {
            let (first, second) = (u64::from(chain) * 2, u64::from(chain) * 2 + 1);
            let request = REQUEST + u64::from(chain) * 8;
            let at = |index: u64| GuestAddress(TABLE + index * 16);
            memory.write_obj(request, at(first)).unwrap();
            memory.write_obj(4u32, at(first).unchecked_add(8)).unwrap();
            memory.write_obj(1u16, at(first).unchecked_add(12)).unwrap();
            memory
                .write_obj(u16::try_from(second).unwrap(), at(first).unchecked_add(14))
                .unwrap();
            memory.write_obj(request + 4, at(second)).unwrap();
            memory.write_obj(4u32, at(second).unchecked_add(8)).unwrap();
            memory
                .write_obj(2u16, at(second).unchecked_add(12))
                .unwrap();
            memory.write_obj(FLUSH, GuestAddress(request)).unwrap();
        }
        let mut queue = Queue::new(SIZE).unwrap();
        queue.set_desc_table_address(Some(TABLE as u32), Some(0));
        queue.set_avail_ring_address(Some(AVAILABLE as u32), Some(0));
        queue.set_used_ring_address(Some(USED as u32), Some(0));
        queue.set_ready(true);
        let kick = EventFd::new(0).unwrap();
        let kicking = kick.try_clone().unwrap();
        let mut pmem = Pmem::new(0, 0);
        pmem.activate(Activation {
            activated: Activated::ByDriver,
            memory: memory.clone(),
            features: VERSION_1,
            queues: vec![Some(Active {
                queue,
                kick,
                interrupt: Interrupt {
                    msix: msix.clone(),
                    vector: 0,
                },
            })],
        })
        .expect("activated");
        let feeding = Arc::new(AtomicBool::new(true));
        let feeder = std::thread::spawn({
            let (memory, feeding) = (memory.clone(), feeding.clone());
            move || {
                let mut given = 0u16;
                while feeding.load(Ordering::SeqCst) {
                    let used: u16 = memory.read_obj(GuestAddress(USED + 2)).unwrap();
                    while given.wrapping_sub(used) < CHAINS {
                        let head = (given % CHAINS) * 2;
                        memory
                            .write_obj(
                                head,
                                GuestAddress(AVAILABLE + 4 + u64::from(given % SIZE) * 2),
                            )
                            .unwrap();
                        given = given.wrapping_add(1);
                    }
                    memory
                        .write_obj(given, GuestAddress(AVAILABLE + 2))
                        .unwrap();
                    let _ = kicking.write(1);
                    std::thread::yield_now();
                }
            }
        });
        let since = Instant::now();
        while memory.read_obj::<u16>(GuestAddress(USED + 2)).unwrap() < SIZE * 4 {
            assert!(
                since.elapsed() < Duration::from_secs(5),
                "the device serves the ring"
            );
            std::thread::yield_now();
        }
        let (done, resetting) = (Arc::new(AtomicBool::new(false)), Instant::now());
        let reset = std::thread::spawn({
            let done = done.clone();
            move || {
                pmem.reset().end();
                done.store(true, Ordering::SeqCst);
            }
        });
        while !done.load(Ordering::SeqCst) && resetting.elapsed() < Duration::from_secs(2) {
            std::thread::sleep(Duration::from_millis(1));
        }
        let took = resetting.elapsed();
        feeding.store(false, Ordering::SeqCst);
        feeder.join().unwrap();
        reset.join().unwrap();
        assert!(
            took < Duration::from_millis(100),
            "the reset ended in {took:?}, past its bound of 100 ms"
        );
    }
}
