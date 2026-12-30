use std::fs::File;
use std::os::fd::AsRawFd;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use virtio_queue::{Queue, QueueT};
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};

use super::ring::{self, Stop};
use super::{
    Activation, Active, Backend, Ending, Position, Positions, RING_EVENT_IDX, RING_INDIRECT_DESC,
    VERSION_1,
};
use crate::proto::saved;
use crate::vm::bus::lock;

pub const BLOCK: u64 = 128 << 20;
const QUEUE_SIZE: u16 = 128;
const UNPLUGGED_INACCESSIBLE: u64 = 1 << 1;
const CONFIG: usize = 56;
const REQUEST: usize = 24;
const RESPONSE: u32 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Request {
    Plug { at: u64, blocks: u64 },
    Unplug { at: u64, blocks: u64 },
    UnplugAll,
    State { at: u64, blocks: u64 },
}

impl Request {
    fn read(bytes: &[u8; REQUEST]) -> Option<Self> {
        let kind = u16::from_le_bytes([bytes[0], bytes[1]]);
        let at = u64::from_le_bytes(bytes[8..16].try_into().ok()?);
        let blocks = u64::from(u16::from_le_bytes([bytes[16], bytes[17]]));
        match kind {
            0 => Some(Self::Plug { at, blocks }),
            1 => Some(Self::Unplug { at, blocks }),
            2 => Some(Self::UnplugAll),
            3 => Some(Self::State { at, blocks }),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Plugged,
    Unplugged,
    Mixed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Response {
    Ack,
    Nack,
    Error,
    State(State),
}

impl Response {
    fn bytes(self) -> [u8; RESPONSE as usize] {
        let (kind, state) = match self {
            Self::Ack => (0u16, 0u16),
            Self::Nack => (1, 0),
            Self::Error => (3, 0),
            Self::State(State::Plugged) => (0, 0),
            Self::State(State::Unplugged) => (0, 1),
            Self::State(State::Mixed) => (0, 2),
        };
        let mut bytes = [0; RESPONSE as usize];
        bytes[0..2].copy_from_slice(&kind.to_le_bytes());
        bytes[8..10].copy_from_slice(&state.to_le_bytes());
        bytes
    }
}

pub struct Region {
    pub at: u64,
    pub size: u64,
    pub file: Arc<File>,
    pub offset: u64,
    pub giver: Arc<crate::vm::memory::Giver>,
}

struct Blocks {
    at: u64,
    plugged: Vec<bool>,
    requested: u64,
    giver: Arc<crate::vm::memory::Giver>,
    offset: u64,
}

impl Blocks {
    fn size(&self) -> u64 {
        self.plugged.len() as u64 * BLOCK
    }

    fn plugged_size(&self) -> u64 {
        self.plugged.iter().filter(|plugged| **plugged).count() as u64 * BLOCK
    }

    fn range(&self, at: u64, blocks: u64) -> Option<std::ops::Range<usize>> {
        let offset = at.checked_sub(self.at)?;
        if !offset.is_multiple_of(BLOCK) || blocks == 0 {
            return None;
        }
        let first = usize::try_from(offset / BLOCK).ok()?;
        let end = first.checked_add(usize::try_from(blocks).ok()?)?;
        (end <= self.plugged.len()).then_some(first..end)
    }

    fn give_back(&self, range: std::ops::Range<usize>) {
        let start = self.offset + range.start as u64 * BLOCK;
        let length = range.len() as u64 * BLOCK;
        self.giver.give_back(start, length);
    }

    fn answer(&mut self, request: Request) -> Response {
        match request {
            Request::Plug { at, blocks } => {
                let Some(range) = self.range(at, blocks) else {
                    return Response::Error;
                };
                if self.plugged[range.clone()].iter().any(|plugged| *plugged) {
                    return Response::Error;
                }
                if self.plugged_size() + blocks * BLOCK > self.requested {
                    return Response::Nack;
                }
                self.plugged[range].fill(true);
                Response::Ack
            }
            Request::Unplug { at, blocks } => {
                let Some(range) = self.range(at, blocks) else {
                    return Response::Error;
                };
                if self.plugged[range.clone()].iter().any(|plugged| !*plugged) {
                    return Response::Error;
                }
                self.give_back(range.clone());
                self.plugged[range].fill(false);
                Response::Ack
            }
            Request::UnplugAll => {
                self.give_back(0..self.plugged.len());
                self.plugged.fill(false);
                Response::Ack
            }
            Request::State { at, blocks } => {
                let Some(range) = self.range(at, blocks) else {
                    return Response::Error;
                };
                let blocks = &self.plugged[range];
                Response::State(if blocks.iter().all(|plugged| *plugged) {
                    State::Plugged
                } else if blocks.iter().all(|plugged| !*plugged) {
                    State::Unplugged
                } else {
                    State::Mixed
                })
            }
        }
    }

    fn config(&self) -> [u8; CONFIG] {
        let mut config = [0; CONFIG];
        let size = self.size();
        for (at, value) in [
            (0, BLOCK),
            (16, self.at),
            (24, size),
            (32, size),
            (40, self.plugged_size()),
            (48, self.requested),
        ] {
            config[at..at + 8].copy_from_slice(&value.to_le_bytes());
        }
        config
    }
}

pub struct Plugged {
    blocks: Mutex<Blocks>,
    changed: Condvar,
    told: tokio::sync::watch::Sender<u64>,
    /// Whether the state restored asked for less than it had plugged, and
    /// was raised to it: the guest, which read the lower ask before, is to
    /// be told its configuration changed.
    raised: std::sync::atomic::AtomicBool,
}

impl Plugged {
    pub fn new(region: Region, told: tokio::sync::watch::Sender<u64>) -> Self {
        let count = usize::try_from(region.size / BLOCK).unwrap_or(0);
        Self {
            blocks: Mutex::new(Blocks {
                at: region.at,
                plugged: vec![false; count],
                requested: 0,
                giver: region.giver,
                offset: region.offset,
            }),
            changed: Condvar::new(),
            told,
            raised: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub fn size(&self) -> u64 {
        lock(&self.blocks).size()
    }

    pub fn plugged(&self) -> u64 {
        lock(&self.blocks).plugged_size()
    }

    pub fn request(&self, size: u64) {
        lock(&self.blocks).requested = size;
    }

    /// Asks no longer for less than the machine has plugged: a shrink its
    /// guest did not follow within the wait is not pressed on the guest
    /// after the answer. Whether it was one.
    pub fn keep_what_is_plugged(&self) -> bool {
        let mut blocks = lock(&self.blocks);
        let plugged = blocks.plugged_size();
        let pressed = blocks.requested < plugged;
        if pressed {
            blocks.requested = plugged;
        }
        pressed
    }

    pub fn settle(&self, patience: Duration) -> u64 {
        let deadline = Instant::now() + patience;
        let mut blocks = lock(&self.blocks);
        while blocks.plugged_size() != blocks.requested {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            blocks = self
                .changed
                .wait_timeout(blocks, left)
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0;
        }
        blocks.plugged_size()
    }

    fn answer(&self, request: Request) -> Response {
        let (response, changed) = {
            let mut blocks = lock(&self.blocks);
            let before = blocks.plugged_size();
            let response = blocks.answer(request);
            (response, blocks.plugged_size() != before)
        };
        if changed {
            self.changed.notify_all();
            self.told.send_modify(|count| *count += 1);
        }
        response
    }

    pub fn save(&self) -> saved::Plugged {
        let blocks = lock(&self.blocks);
        let mut bits = vec![0u8; blocks.plugged.len().div_ceil(8)];
        for (index, plugged) in blocks.plugged.iter().enumerate() {
            if *plugged {
                bits[index / 8] |= 1 << (index % 8);
            }
        }
        saved::Plugged {
            requested: blocks.requested,
            blocks: bits,
        }
    }

    pub fn restore(&self, saved: &saved::Plugged) -> anyhow::Result<()> {
        let mut blocks = lock(&self.blocks);
        anyhow::ensure!(
            saved.blocks.len() == blocks.plugged.len().div_ceil(8),
            "the state's memory to grow into has {} bytes of blocks where the machine has {}",
            saved.blocks.len(),
            blocks.plugged.len().div_ceil(8)
        );
        for (index, plugged) in blocks.plugged.iter_mut().enumerate() {
            *plugged = saved.blocks[index / 8] & (1 << (index % 8)) != 0;
        }
        // Never less than the state has plugged: a shrink its guest had not
        // followed when it was saved is not pressed on it again.
        let asked = saved.requested.min(blocks.size());
        blocks.requested = asked.max(blocks.plugged_size());
        self.raised.store(
            asked < blocks.requested,
            std::sync::atomic::Ordering::Release,
        );
        Ok(())
    }

    /// Whether the state restored was raised to what it has plugged, once.
    pub fn take_raised(&self) -> bool {
        self.raised.swap(false, std::sync::atomic::Ordering::AcqRel)
    }
}

struct Worker {
    stop: Stop,
    thread: JoinHandle<Queue>,
}

pub struct Mem {
    plugged: Arc<Plugged>,
    worker: Option<Worker>,
}

impl Mem {
    pub fn new(plugged: Arc<Plugged>) -> Self {
        Self {
            plugged,
            worker: None,
        }
    }
}

impl Backend for Mem {
    fn id(&self) -> u16 {
        24
    }

    fn class(&self) -> u32 {
        0x05_80_00
    }

    fn features(&self) -> u64 {
        VERSION_1 | RING_EVENT_IDX | RING_INDIRECT_DESC | UNPLUGGED_INACCESSIBLE
    }

    fn queues(&self) -> u16 {
        1
    }

    fn queue_size(&self) -> u16 {
        QUEUE_SIZE
    }

    fn read_config(&self, offset: u64, data: &mut [u8]) {
        let config = lock(&self.plugged.blocks).config();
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
            plugged: self.plugged.clone(),
            stop: stop.clone(),
            active,
        };
        let thread = std::thread::Builder::new()
            .name("virtax-mem".into())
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
            .map_err(|_| anyhow::anyhow!("the memory device's queue thread panicked"))?;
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

    fn save_more(&self, device: &mut saved::Device) {
        device.plugged = Some(self.plugged.save());
    }

    fn restore_more(&mut self, device: &saved::Device) -> anyhow::Result<()> {
        match &device.plugged {
            Some(plugged) => self.plugged.restore(plugged),
            None => anyhow::bail!("the state of the memory device has no blocks"),
        }
    }
}

impl Drop for Mem {
    fn drop(&mut self) {
        self.reset().end();
    }
}

struct Serving {
    memory: GuestMemoryMmap,
    plugged: Arc<Plugged>,
    stop: Stop,
    active: Active,
}

impl Serving {
    fn run(mut self) -> Queue {
        if let Err(error) = self.serve() {
            tracing::warn!(%error, "the memory device's queue failed");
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
                    tracing::warn!(%error, "the memory device's queue failed");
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
                let written = answer(memory, &self.plugged, &descriptors);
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

fn answer(
    memory: &GuestMemoryMmap,
    plugged: &Plugged,
    descriptors: &[virtio_queue::desc::split::Descriptor],
) -> u32 {
    let (Some(request), Some(response)) = (descriptors.first(), descriptors.last()) else {
        return 0;
    };
    // A request the driver gave to be read and at least a request long, its
    // response given to be written and at least a response long: any other
    // chain is answered with nothing, no memory of the guest read for it.
    if descriptors.len() < 2
        || request.is_write_only()
        || usize::try_from(request.len()).is_ok_and(|len| len < REQUEST)
        || !response.is_write_only()
        || response.len() < RESPONSE
    {
        return 0;
    }
    let mut bytes = [0u8; REQUEST];
    let answered = match memory.read_slice(&mut bytes, request.addr()) {
        Ok(()) => Request::read(&bytes).map_or(Response::Error, |request| plugged.answer(request)),
        Err(_) => Response::Error,
    };
    match memory.write_slice(&answered.bytes(), GuestAddress(response.addr().0)) {
        Ok(()) => RESPONSE,
        Err(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blocks(count: usize, requested: u64) -> Blocks {
        Blocks {
            at: 4 << 30,
            plugged: vec![false; count],
            requested,
            giver: Arc::new(crate::vm::memory::Giver::Punch(Arc::new(
                crate::vm::memory::plain(count as u64 * BLOCK).unwrap(),
            ))),
            offset: 0,
        }
    }

    #[test]
    fn blocks_are_plugged_up_to_the_requested_size_and_no_further() {
        let mut blocks = blocks(4, 2 * BLOCK);
        let at = 4 << 30;
        assert_eq!(
            blocks.answer(Request::Plug { at, blocks: 2 }),
            Response::Ack
        );
        assert_eq!(blocks.plugged_size(), 2 * BLOCK);
        assert_eq!(
            blocks.answer(Request::Plug {
                at: at + 2 * BLOCK,
                blocks: 1
            }),
            Response::Nack
        );
        assert_eq!(
            blocks.answer(Request::Plug { at, blocks: 1 }),
            Response::Error
        );
        assert_eq!(
            blocks.answer(Request::State { at, blocks: 3 }),
            Response::State(State::Mixed)
        );
    }

    #[test]
    fn unplugging_frees_blocks_and_refuses_what_is_not_plugged() {
        let mut blocks = blocks(4, 4 * BLOCK);
        let at = 4 << 30;
        assert_eq!(
            blocks.answer(Request::Plug { at, blocks: 4 }),
            Response::Ack
        );
        assert_eq!(
            blocks.answer(Request::Unplug {
                at: at + BLOCK,
                blocks: 2
            }),
            Response::Ack
        );
        assert_eq!(blocks.plugged_size(), 2 * BLOCK);
        assert_eq!(
            blocks.answer(Request::Unplug {
                at: at + BLOCK,
                blocks: 1
            }),
            Response::Error
        );
        assert_eq!(
            blocks.answer(Request::State {
                at: at + BLOCK,
                blocks: 2
            }),
            Response::State(State::Unplugged)
        );
        assert_eq!(blocks.answer(Request::UnplugAll), Response::Ack);
        assert_eq!(blocks.plugged_size(), 0);
    }

    #[test]
    fn a_request_outside_the_region_or_off_a_block_is_an_error() {
        let mut blocks = blocks(2, 2 * BLOCK);
        let at = 4 << 30;
        for request in [
            Request::Plug {
                at: at - BLOCK,
                blocks: 1,
            },
            Request::Plug {
                at: at + 1,
                blocks: 1,
            },
            Request::Plug { at, blocks: 3 },
            Request::Plug { at, blocks: 0 },
        ] {
            assert_eq!(blocks.answer(request), Response::Error, "{request:?}");
        }
    }

    #[test]
    fn the_configuration_says_where_the_region_is_and_how_much_is_plugged() {
        let mut blocks = blocks(3, 3 * BLOCK);
        blocks.answer(Request::Plug {
            at: 4 << 30,
            blocks: 1,
        });
        let config = blocks.config();
        let field = |at: usize| u64::from_le_bytes(config[at..at + 8].try_into().unwrap());
        assert_eq!(field(0), BLOCK);
        assert_eq!(field(16), 4 << 30);
        assert_eq!(field(24), 3 * BLOCK);
        assert_eq!(field(40), BLOCK);
        assert_eq!(field(48), 3 * BLOCK);
    }

    fn plugged(count: usize) -> Plugged {
        let file = Arc::new(crate::vm::memory::plain(count as u64 * BLOCK).unwrap());
        let (told, _) = tokio::sync::watch::channel(0);
        Plugged::new(
            Region {
                at: 4 << 30,
                size: count as u64 * BLOCK,
                file: file.clone(),
                offset: 0,
                giver: Arc::new(crate::vm::memory::Giver::Punch(file)),
            },
            told,
        )
    }

    fn requested(plugged: &Plugged) -> u64 {
        lock(&plugged.blocks).requested
    }

    #[test]
    fn a_shrink_the_guest_follows_only_in_part_asks_for_what_is_plugged_after_the_wait() {
        let at = 4 << 30;
        let plugged = plugged(4);
        plugged.request(4 * BLOCK);
        assert_eq!(
            plugged.answer(Request::Plug { at, blocks: 4 }),
            Response::Ack
        );
        plugged.request(BLOCK);
        assert_eq!(
            plugged.answer(Request::Unplug { at, blocks: 1 }),
            Response::Ack,
            "the guest gives up one block of the three asked"
        );
        assert_eq!(plugged.settle(Duration::ZERO), 3 * BLOCK);
        assert!(plugged.keep_what_is_plugged(), "a shrink not followed");
        assert_eq!(
            requested(&plugged),
            3 * BLOCK,
            "the guest is not pressed for the rest"
        );
        assert_eq!(
            plugged.answer(Request::Plug { at, blocks: 1 }),
            Response::Nack,
            "and is given no more than it has"
        );
    }

    #[test]
    fn a_shrink_the_guest_follows_whole_is_left_as_asked() {
        let at = 4 << 30;
        let plugged = plugged(4);
        plugged.request(4 * BLOCK);
        plugged.answer(Request::Plug { at, blocks: 4 });
        plugged.request(2 * BLOCK);
        plugged.answer(Request::Unplug { at, blocks: 2 });
        assert_eq!(plugged.settle(Duration::ZERO), 2 * BLOCK);
        assert!(!plugged.keep_what_is_plugged());
        assert_eq!(requested(&plugged), 2 * BLOCK);
    }

    #[test]
    fn a_state_is_never_carried_on_asking_for_less_than_it_has_plugged() {
        let at = 4 << 30;
        let saved_while = |requested_then: u64, plugged_then: u64| {
            let before = plugged(4);
            before.request(plugged_then);
            before.answer(Request::Plug {
                at,
                blocks: plugged_then / BLOCK,
            });
            before.request(requested_then);
            let mut saved = before.save();
            saved.requested = requested_then;
            let after = plugged(4);
            after.restore(&saved).unwrap();
            (after.plugged(), requested(&after), after.take_raised())
        };
        assert_eq!(
            saved_while(0, 3 * BLOCK),
            (3 * BLOCK, 3 * BLOCK, true),
            "saved while a shrink its guest had not followed was asked, as a build before saved it"
        );
        assert_eq!(
            saved_while(4 * BLOCK, 2 * BLOCK),
            (2 * BLOCK, 4 * BLOCK, false),
            "saved while growing: it goes on growing"
        );
    }

    const WRITES: u16 = virtio_bindings::virtio_ring::VRING_DESC_F_WRITE as u16;

    /// A chain asking one block plugged at the region's start: the request at
    /// 0x100, its response at 0x200 filled with 0xff first. What the device
    /// said it wrote, what it left at the response, and what is plugged.
    fn asked(
        chain: &[virtio_queue::desc::split::Descriptor],
    ) -> (u32, [u8; RESPONSE as usize + 2], u64) {
        let memory = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x1000)]).unwrap();
        let mut request = [0u8; REQUEST];
        request[8..16].copy_from_slice(&(4u64 << 30).to_le_bytes());
        request[16..18].copy_from_slice(&1u16.to_le_bytes());
        memory.write_slice(&request, GuestAddress(0x100)).unwrap();
        memory
            .write_slice(&[0xff; RESPONSE as usize + 2], GuestAddress(0x200))
            .unwrap();
        let plugged = plugged(4);
        plugged.request(4 * BLOCK);
        let written = answer(&memory, &plugged, chain);
        let mut left = [0u8; RESPONSE as usize + 2];
        memory.read_slice(&mut left, GuestAddress(0x200)).unwrap();
        (written, left, plugged.plugged())
    }

    #[test]
    fn a_plug_asked_in_a_readable_request_is_answered_in_a_writable_response() {
        use virtio_queue::desc::split::Descriptor;
        let (written, left, plugged) = asked(&[
            Descriptor::new(0x100, REQUEST as u32, 0, 0),
            Descriptor::new(0x200, RESPONSE, WRITES, 0),
        ]);
        assert_eq!(written, RESPONSE);
        assert_eq!(left[..2], [0, 0], "acknowledged");
        assert_eq!(
            left[RESPONSE as usize..],
            [0xff; 2],
            "nothing past the response is written"
        );
        assert_eq!(plugged, BLOCK);
    }

    #[test]
    fn a_chain_whose_request_is_too_short_or_given_to_be_written_is_answered_with_nothing() {
        use virtio_queue::desc::split::Descriptor;
        for (why, chain) in [
            (
                "a request of no bytes",
                [
                    Descriptor::new(0x100, 0, 0, 0),
                    Descriptor::new(0x200, RESPONSE, WRITES, 0),
                ],
            ),
            (
                "a request shorter than a request",
                [
                    Descriptor::new(0x100, REQUEST as u32 - 6, 0, 0),
                    Descriptor::new(0x200, RESPONSE, WRITES, 0),
                ],
            ),
            (
                "a request given to be written",
                [
                    Descriptor::new(0x100, REQUEST as u32, WRITES, 0),
                    Descriptor::new(0x200, RESPONSE, WRITES, 0),
                ],
            ),
        ] {
            assert_eq!(
                asked(&chain),
                (0, [0xff; RESPONSE as usize + 2], 0),
                "{why}: nothing is plugged and nothing written"
            );
        }
    }
}
