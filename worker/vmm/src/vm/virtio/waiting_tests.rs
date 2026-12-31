//! A device stopped with requests still waiting in its ring (a pause, or a
//! state taken) leaves them there, at the position it saves; the device set
//! going again from that position, on this vmm or on a fresh one, serves each
//! of them exactly once.

use std::sync::Arc;
use std::time::{Duration, Instant};

use virtio_queue::{Queue, QueueT};
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};
use vmm_sys_util::eventfd::EventFd;

use super::{Activated, Activation, Active, Backend, Interrupt, Position, VERSION_1};

const TABLE: u64 = 0x1000;
const AVAILABLE: u64 = 0x3000;
const USED: u64 = 0x4000;
const BUFFERS: u64 = 0x10_0000;
const ROUNDS: usize = 20;

/// How a device is set going again from a saved position.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Again {
    /// The same device, as a pause and a resume in place do.
    InPlace,
    /// A device made anew, as a restore on another vmm does.
    Fresh,
}

struct Ring<'a> {
    memory: &'a GuestMemoryMmap,
    size: u16,
    parts: u16,
    chains: u16,
}

impl Ring<'_> {
    /// Requests of `lens` parts each, the first readable and the others
    /// written by the device, the first's bytes written by `first`.
    fn lay<'a>(
        memory: &'a GuestMemoryMmap,
        size: u16,
        lens: &[u32],
        first: &dyn Fn(u64),
    ) -> Ring<'a> {
        let parts = u16::try_from(lens.len()).unwrap();
        let chains = (size / parts).min(64);
        for chain in 0..chains {
            for (part, len) in lens.iter().enumerate() {
                let index = u64::from(chain * parts) + part as u64;
                let at = BUFFERS + index * 0x1000;
                let last = part + 1 == lens.len();
                let flags: u16 = if last { 0 } else { 1 } | if part == 0 { 0 } else { 2 };
                let place = GuestAddress(TABLE + index * 16);
                memory.write_obj(at, place).unwrap();
                memory.write_obj(*len, GuestAddress(place.0 + 8)).unwrap();
                memory.write_obj(flags, GuestAddress(place.0 + 12)).unwrap();
                memory
                    .write_obj(
                        u16::try_from(index + 1).unwrap(),
                        GuestAddress(place.0 + 14),
                    )
                    .unwrap();
                if part == 0 {
                    first(at);
                }
            }
        }
        Ring {
            memory,
            size,
            parts,
            chains,
        }
    }

    fn queue(&self, at: Option<Position>) -> Queue {
        let mut queue = Queue::new(self.size).unwrap();
        queue.set_desc_table_address(Some(TABLE as u32), Some(0));
        queue.set_avail_ring_address(Some(AVAILABLE as u32), Some(0));
        queue.set_used_ring_address(Some(USED as u32), Some(0));
        if let Some(at) = at {
            queue.set_next_avail(at.next_avail);
            queue.set_next_used(at.next_used);
        }
        queue.set_ready(true);
        queue
    }

    /// Offers every request once more, from `given` on: the heads offered.
    fn offer(&self, given: u16) -> Vec<u16> {
        let heads: Vec<u16> = (0..self.chains).map(|chain| chain * self.parts).collect();
        for (index, head) in heads.iter().enumerate() {
            let slot = given.wrapping_add(u16::try_from(index).unwrap()) % self.size;
            self.memory
                .write_obj(*head, GuestAddress(AVAILABLE + 4 + u64::from(slot) * 2))
                .unwrap();
        }
        self.memory
            .write_obj(given.wrapping_add(self.chains), GuestAddress(AVAILABLE + 2))
            .unwrap();
        heads
    }

    fn used(&self) -> u16 {
        self.memory.read_obj(GuestAddress(USED + 2)).unwrap()
    }

    /// The heads the device used from `from` on, `count` of them.
    fn used_heads(&self, from: u16, count: u16) -> Vec<u16> {
        (0..count)
            .map(|index| {
                let slot = from.wrapping_add(index) % self.size;
                let head: u32 = self
                    .memory
                    .read_obj(GuestAddress(USED + 4 + u64::from(slot) * 8))
                    .unwrap();
                u16::try_from(head).unwrap()
            })
            .collect()
    }
}

/// Offers a ring's worth of requests and stops the device at once, `ROUNDS`
/// times, setting it going again each time from where it stopped as `again`
/// says: every request offered is used exactly once, and some rounds left
/// requests waiting when the device stopped.
fn exactly_once(
    make: &dyn Fn() -> Box<dyn Backend>,
    queues: usize,
    queue: usize,
    lens: &[u32],
    first: &dyn Fn(&GuestMemoryMmap, u64),
    again: Again,
) {
    let vm = crate::vm::arch::machine_for_tests();
    let routes = Arc::new(
        crate::vm::interrupts::Routes::new(Arc::new(vm), Default::default()).expect("routes"),
    );
    let msix = Arc::new(crate::vm::interrupts::Msix::new(routes, 4, 0).expect("MSI-X"));
    let memory = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x80_0000)]).unwrap();
    let mut device = make();
    let ring = Ring::lay(&memory, device.queue_size(), lens, &|at| first(&memory, at));
    let kicks: Vec<EventFd> = (0..queues).map(|_| EventFd::new(0).unwrap()).collect();
    let activation = |queue_at: Queue, activated| {
        let mut queue_at = Some(queue_at);
        Activation {
            activated,
            memory: memory.clone(),
            features: VERSION_1,
            queues: (0..queues)
                .map(|index| {
                    (index == queue).then(|| Active {
                        queue: queue_at.take().expect("one queue"),
                        kick: kicks[index].try_clone().unwrap(),
                        interrupt: Interrupt {
                            msix: msix.clone(),
                            vector: 0,
                        },
                    })
                })
                .collect(),
        }
    };
    device
        .activate(activation(ring.queue(None), Activated::ByDriver))
        .expect("activated");
    let (mut given, mut left_waiting) = (0u16, 0usize);
    for round in 0..ROUNDS {
        let heads = ring.offer(given);
        kicks[queue].write(1).unwrap();
        let positions = device.quiesce().expect("quiet");
        let at = positions[queue].expect("the queue's position");
        left_waiting += usize::from(given.wrapping_add(ring.chains).wrapping_sub(at.next_avail));
        let activated = match again {
            Again::InPlace => Activated::AfterPause,
            Again::Fresh => {
                device = make();
                Activated::FromState
            }
        };
        device
            .activate(activation(ring.queue(Some(at)), activated))
            .expect("set going again");
        kicks[queue].write(1).unwrap();
        let want = given.wrapping_add(ring.chains);
        let since = Instant::now();
        while ring.used() != want {
            assert!(
                since.elapsed() < Duration::from_secs(5),
                "round {round}: {} of {} requests used",
                ring.used().wrapping_sub(given),
                ring.chains
            );
            std::thread::sleep(Duration::from_micros(200));
        }
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(ring.used(), want, "round {round}: a request is used twice");
        let mut used = ring.used_heads(given, ring.chains);
        used.sort_unstable();
        assert_eq!(used, heads, "round {round}: each request is used once");
        given = want;
    }
    device.quiesce().expect("quiet");
    assert!(
        left_waiting > 0,
        "no round stopped the device with requests waiting: the case is not tried"
    );
}

fn pmem() -> Box<dyn Backend> {
    Box::new(super::pmem::Pmem::new(0, 0))
}

fn flush(memory: &GuestMemoryMmap, at: u64) {
    memory.write_obj(0u32, GuestAddress(at)).unwrap();
}

fn block() -> Box<dyn Backend> {
    let file = vmm_sys_util::tempfile::TempFile::new().unwrap().into_file();
    file.set_len(64 << 20).unwrap();
    Box::new(
        super::block::Block::new(&virtax_machine::BlockName::from("waiting"), file, 1, None)
            .unwrap(),
    )
}

fn read(memory: &GuestMemoryMmap, at: u64) {
    memory.write_obj(0u32, GuestAddress(at)).unwrap();
    memory.write_obj(0u64, GuestAddress(at + 8)).unwrap();
}

fn balloon() -> Box<dyn Backend> {
    let file = vmm_sys_util::tempfile::TempFile::new().unwrap().into_file();
    Box::new(super::balloon::Balloon::new(
        Arc::new(super::balloon::Given::default()),
        Arc::new(crate::vm::memory::Giver::Punch(Arc::new(file))),
    ))
}

fn vsock() -> Box<dyn Backend> {
    Box::new(super::vsock::Vsock::new().unwrap())
}

/// A reset of a connection the host never had, from the machine (cid 3) to
/// the host (cid 2), of a stream (1): taken, and answered nothing.
fn reset(memory: &GuestMemoryMmap, at: u64) {
    const RST: u16 = 3;
    let mut header = [0u8; 44];
    header[0..8].copy_from_slice(&3u64.to_le_bytes());
    header[8..16].copy_from_slice(&2u64.to_le_bytes());
    header[16..20].copy_from_slice(&1234u32.to_le_bytes());
    header[20..24].copy_from_slice(&5678u32.to_le_bytes());
    header[28..30].copy_from_slice(&1u16.to_le_bytes());
    header[30..32].copy_from_slice(&RST.to_le_bytes());
    memory.write_slice(&header, GuestAddress(at)).unwrap();
}

fn mem() -> Box<dyn Backend> {
    let file = Arc::new(vmm_sys_util::tempfile::TempFile::new().unwrap().into_file());
    file.set_len(256 << 20).unwrap();
    let (told, _) = tokio::sync::watch::channel(0);
    Box::new(super::mem::Mem::new(Arc::new(super::mem::Plugged::new(
        super::mem::Region {
            at: 1 << 32,
            size: 256 << 20,
            file: file.clone(),
            offset: 0,
            giver: Arc::new(crate::vm::memory::Giver::Punch(file)),
        },
        told,
    ))))
}

/// A request of a kind the device does not know: answered all the same.
fn unknown(memory: &GuestMemoryMmap, at: u64) {
    memory.write_obj(0xffffu16, GuestAddress(at)).unwrap();
}

macro_rules! both {
    ($in_place:ident, $fresh:ident, $make:expr, $queues:expr, $queue:expr, $lens:expr, $first:expr) => {
        #[test]
        #[ignore = "needs /dev/kvm"]
        fn $in_place() {
            exactly_once(&$make, $queues, $queue, $lens, &$first, Again::InPlace);
        }

        #[test]
        #[ignore = "needs /dev/kvm"]
        fn $fresh() {
            exactly_once(&$make, $queues, $queue, $lens, &$first, Again::Fresh);
        }
    };
}

both!(
    pmem_requests_waiting_at_a_pause_are_each_served_once_after_it,
    pmem_requests_waiting_in_a_state_are_each_served_once_by_a_fresh_device,
    pmem,
    1,
    0,
    &[4, 4],
    flush
);
both!(
    block_requests_waiting_at_a_pause_are_each_served_once_after_it,
    block_requests_waiting_in_a_state_are_each_served_once_by_a_fresh_device,
    block,
    1,
    0,
    &[16, 4096, 1],
    read
);
both!(
    balloon_requests_waiting_at_a_pause_are_each_served_once_after_it,
    balloon_requests_waiting_in_a_state_are_each_served_once_by_a_fresh_device,
    balloon,
    3,
    0,
    &[4],
    flush
);
both!(
    channel_requests_waiting_at_a_pause_are_each_served_once_after_it,
    channel_requests_waiting_in_a_state_are_each_served_once_by_a_fresh_device,
    vsock,
    3,
    1,
    &[44],
    reset
);
both!(
    memory_requests_waiting_at_a_pause_are_each_served_once_after_it,
    memory_requests_waiting_in_a_state_are_each_served_once_by_a_fresh_device,
    mem,
    1,
    0,
    &[24, 10],
    unknown
);
