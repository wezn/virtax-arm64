use std::net::Ipv4Addr;
use std::os::fd::AsRawFd;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use vhost::net::VhostNet;
use vhost::vhost_kern::net::Net as Vhost;
use vhost::{VhostBackend, VhostUserMemoryRegionInfo, VringConfigData};
use virtio_queue::{Queue, QueueT};
use vm_memory::{
    Address, Bytes, GuestAddress, GuestMemoryBackend, GuestMemoryMmap, GuestMemoryRegion,
};

use super::ring::{self, Stop};
use super::tap::{self, Queues};
use super::{
    Activated, Activation, Active, Backend, Ending, Position, Positions, RING_EVENT_IDX,
    RING_INDIRECT_DESC, VERSION_1,
};
use crate::proto::saved;

const QUEUE_SIZE: u16 = 256;
const CSUM: u64 = 1 << 0;
const GUEST_CSUM: u64 = 1 << 1;
const MTU: u64 = 1 << 3;
const MAC: u64 = 1 << 5;
const GUEST_TSO4: u64 = 1 << 7;
const GUEST_TSO6: u64 = 1 << 8;
const GUEST_ECN: u64 = 1 << 9;
const HOST_TSO4: u64 = 1 << 11;
const HOST_TSO6: u64 = 1 << 12;
const HOST_ECN: u64 = 1 << 13;
const MRG_RXBUF: u64 = 1 << 15;
const CTRL_VQ: u64 = 1 << 17;
const MQ: u64 = 1 << 22;
const VRINGS: u64 = VERSION_1 | RING_EVENT_IDX | RING_INDIRECT_DESC | MRG_RXBUF;
/// A control command's answers, and the one command carried out: the queue
/// pairs the driver uses (the virtio specification, 5.1.6.5).
const OK: u8 = 0;
const ERR: u8 = 1;
const CTRL_MQ: u8 = 4;
const MQ_VQ_PAIRS_SET: u8 = 0;
/// The most of a command a device reads: its class, its command and the
/// pairs of VQ_PAIRS_SET.
const COMMAND: usize = 4;
/// The least time between two changes of the queues a net's tap gives packets
/// to. Each change detaches or attaches a queue under the host's rtnl, and
/// each detach waits out an expedited RCU grace period, which interrupts every
/// CPU of the host: a driver that changes its pairs over and over is answered
/// no faster than this, so that only its machine waits.
const APART: std::time::Duration = std::time::Duration::from_millis(10);

pub type Mac = [u8; 6];

/// The host's device every pair of a net is served through.
pub const VHOST_NET: &str = "/dev/vhost-net";

/// Why the device of [`VHOST_NET`] cannot serve a net: it cannot be opened,
/// or it refuses to be set up once it is.
fn unmade(error: vhost::Error) -> Unmade {
    match error {
        vhost::Error::VhostOpen(error) => Unmade::Vhost {
            path: VHOST_NET.to_owned(),
            error,
        },
        error => Unmade::Owned {
            path: VHOST_NET.to_owned(),
            error: error.into(),
        },
    }
}

/// Why a net cannot be made for a machine.
#[derive(Debug, thiserror::Error)]
pub enum Unmade {
    #[error("cannot open {path}: {error}")]
    Vhost { path: String, error: std::io::Error },
    #[error("cannot set up {path}: {error:#}")]
    Owned { path: String, error: anyhow::Error },
    #[error("cannot open the tap: {0}")]
    Tap(std::io::Error),
}

pub fn mac(address: Ipv4Addr) -> Mac {
    let [a, b, c, d] = address.octets();
    [0x02, 0x00, a, b, c, d]
}

struct Control {
    index: usize,
    stop: Stop,
    thread: JoinHandle<Queue>,
}

/// The tap's queues a net gives packets: the first so many, as many as the
/// pairs its driver uses. A tap hashes the flows it is sent over the queues
/// attached to it, and a queue the driver no longer reads would hold its
/// flows' packets until the tap drops them.
struct Used {
    taps: Arc<Queues>,
    attached: Vec<bool>,
    /// When the tap's queues last changed.
    changed: Option<std::time::Instant>,
    /// The queues attached or detached since the net was made.
    changes: u64,
}

impl Used {
    fn new(taps: Arc<Queues>) -> Self {
        let attached = vec![true; taps.0.len()];
        Self {
            taps,
            attached,
            changed: None,
            changes: 0,
        }
    }

    /// Giving packets to the first `pairs` queues only changes the tap.
    fn changes(&self, pairs: usize) -> bool {
        self.attached
            .iter()
            .enumerate()
            .any(|(index, attached)| *attached != (index < pairs))
    }

    fn pairs(&self) -> usize {
        self.attached
            .iter()
            .take_while(|attached| **attached)
            .count()
    }

    /// Gives packets to the first `pairs` queues only; if the tap refuses,
    /// to those it gave them before.
    fn only(&mut self, pairs: usize) -> std::io::Result<()> {
        let before = self.pairs();
        self.set(pairs).inspect_err(|_| {
            let _ = self.set(before);
        })
    }

    fn set(&mut self, pairs: usize) -> std::io::Result<()> {
        for (index, attached) in self.attached.iter_mut().enumerate() {
            let wanted = index < pairs;
            if *attached != wanted {
                self.changed = Some(std::time::Instant::now());
                self.changes += 1;
                self.taps.attach(index, wanted)?;
                *attached = wanted;
            }
        }
        Ok(())
    }
}

fn lock(used: &Mutex<Used>) -> std::sync::MutexGuard<'_, Used> {
    used.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct Pair {
    first: usize,
    vhost: Device,
}

type Device = Vhost<Arc<GuestMemoryMmap>>;

pub struct Net {
    mac: Mac,
    largest: u16,
    tap: String,
    taps: Arc<Queues>,
    used: Arc<Mutex<Used>>,
    /// The pairs a state says the driver uses, for the start from it.
    from_state: Option<usize>,
    pairs: Vec<Pair>,
    idle: Vec<Device>,
    control: Option<Control>,
}

impl Net {
    /// A net of `pairs` queue pairs on `tap`, each served through a device
    /// of [`VHOST_NET`] opened and owned now, as the machine is built: a host
    /// that cannot give them fails the machine's start, and never leaves a
    /// machine running with a net that carries nothing.
    pub fn new(
        mac: Mac,
        largest: u16,
        tap: &str,
        pairs: usize,
        memory: &GuestMemoryMmap,
    ) -> Result<Self, Unmade> {
        let pairs = pairs.max(1);
        let idle = (0..pairs)
            .map(|_| {
                let device = Vhost::new(Arc::new(memory.clone())).map_err(unmade)?;
                device.set_owner().map_err(unmade)?;
                Ok(device)
            })
            .collect::<Result<Vec<_>, Unmade>>()?;
        let taps = Arc::new(Queues::open(tap, pairs).map_err(Unmade::Tap)?);
        Ok(Self {
            mac,
            largest,
            tap: tap.to_owned(),
            used: Arc::new(Mutex::new(Used::new(Arc::clone(&taps)))),
            taps,
            from_state: None,
            pairs: Vec::new(),
            idle,
            control: None,
        })
    }

    fn pairs(&self) -> u16 {
        u16::try_from(self.taps.0.len()).unwrap_or(1)
    }

    fn start_pair(
        &mut self,
        memory: &Arc<GuestMemoryMmap>,
        features: u64,
        pair: usize,
        rings: [Active; 2],
    ) -> anyhow::Result<Device> {
        let vhost = match self.idle.pop() {
            Some(vhost) => vhost,
            None => {
                let vhost = Vhost::new(memory.clone())?;
                vhost.set_owner()?;
                vhost
            }
        };
        vhost.set_features(features & VRINGS)?;
        let regions: Vec<_> = memory
            .iter()
            .map(|region| VhostUserMemoryRegionInfo {
                guest_phys_addr: region.start_addr().0,
                memory_size: region.len(),
                userspace_addr: region.as_ptr().addr() as u64,
                mmap_offset: 0,
                mmap_handle: -1,
            })
            .collect();
        vhost.set_mem_table(&regions)?;
        for (index, active) in rings.iter().enumerate() {
            let queue = &active.queue;
            vhost.set_vring_num(index, queue.size())?;
            vhost.set_vring_addr(
                index,
                &VringConfigData {
                    queue_max_size: queue.max_size(),
                    queue_size: queue.size(),
                    flags: 0,
                    desc_table_addr: queue.desc_table(),
                    used_ring_addr: queue.used_ring(),
                    avail_ring_addr: queue.avail_ring(),
                    log_addr: None,
                },
            )?;
            vhost.set_vring_base(index, queue.next_avail())?;
            if let Some(event) = active.interrupt.event() {
                vhost.set_vring_call(index, event)?;
            }
            vhost.set_vring_kick(index, &active.kick)?;
            vhost.set_backend(index, Some(&self.taps.0[pair]))?;
            active.kick.write(1)?;
        }
        Ok(vhost)
    }
}

impl Backend for Net {
    fn id(&self) -> u16 {
        1
    }

    fn class(&self) -> u32 {
        0x02_00_00
    }

    fn features(&self) -> u64 {
        let multi = if self.pairs() > 1 { MQ } else { 0 };
        VRINGS
            | CSUM
            | GUEST_CSUM
            | MAC
            | MTU
            | GUEST_TSO4
            | GUEST_TSO6
            | GUEST_ECN
            | HOST_TSO4
            | HOST_TSO6
            | HOST_ECN
            | CTRL_VQ
            | multi
    }

    fn queues(&self) -> u16 {
        self.pairs() * 2 + 1
    }

    fn queue_size(&self) -> u16 {
        QUEUE_SIZE
    }

    fn read_config(&self, offset: u64, data: &mut [u8]) {
        let mut config = [0u8; 12];
        config[0..6].copy_from_slice(&self.mac);
        config[8..10].copy_from_slice(&self.pairs().to_le_bytes());
        config[10..12].copy_from_slice(&self.largest.to_le_bytes());
        for (index, byte) in data.iter_mut().enumerate() {
            *byte = usize::try_from(offset)
                .ok()
                .and_then(|offset| config.get(offset + index))
                .copied()
                .unwrap_or(0);
        }
    }

    fn adopt(&mut self, saved: &[u8]) -> bool {
        match saved.get(..6).and_then(|bytes| Mac::try_from(bytes).ok()) {
            Some(was) if was != self.mac => {
                self.mac = was;
                true
            }
            _ => false,
        }
    }

    fn activate(&mut self, activation: Activation) -> anyhow::Result<()> {
        self.reset().end();
        let features = activation.features;
        let mut offload = 0;
        for (feature, flag) in [
            (GUEST_CSUM, tap::OFFLOAD_CSUM),
            (GUEST_TSO4, tap::OFFLOAD_TSO4),
            (GUEST_TSO6, tap::OFFLOAD_TSO6),
            (GUEST_ECN, tap::OFFLOAD_TSO_ECN),
        ] {
            if features & feature != 0 {
                offload |= flag;
            }
        }
        if offload & tap::OFFLOAD_CSUM == 0 {
            offload = 0;
        }
        self.taps.offload(offload)?;
        let memory = Arc::new(activation.memory);
        let pairs = usize::from(self.pairs());
        let multi = features & MQ != 0;
        // A driver that takes no multiqueue carries packets on its first pair
        // alone. One that takes it is given every pair until it says how many
        // it uses: Linux says all of them as it starts, and then nothing on
        // the tap changes (attaching or detaching a queue takes about 125 µs).
        let used = match activation.activated {
            _ if !multi => 1,
            Activated::ByDriver => pairs,
            Activated::AfterPause => lock(&self.used).pairs(),
            Activated::FromState => self.from_state.take().unwrap_or(pairs),
        };
        lock(&self.used).only(used.clamp(1, pairs))?;
        let mut queues = activation.queues;
        // The control queue is served first, and whatever becomes of the
        // pairs: a guest waits on its answer, spinning, and is never left
        // waiting for one that does not come.
        if let Some(Some(control)) = queues.get_mut(pairs * 2).map(Option::take) {
            let stop = Stop::new()?;
            let watching = stop.clone();
            let serving = Arc::clone(&memory);
            let commands = Commands {
                used: Arc::clone(&self.used),
                multi,
            };
            let thread = std::thread::Builder::new()
                .name("virtax-net-control".into())
                .spawn(move || serve_control(&serving, control, &watching, &commands))?;
            self.control = Some(Control {
                index: pairs * 2,
                stop,
                thread,
            });
        }
        let mut queues = queues.into_iter();
        for pair in 0..pairs {
            let (Some(Some(receive)), Some(Some(transmit))) = (queues.next(), queues.next()) else {
                continue;
            };
            let vhost = self.start_pair(&memory, features, pair, [receive, transmit])?;
            self.pairs.push(Pair {
                first: pair * 2,
                vhost,
            });
        }
        Ok(())
    }

    fn save_more(&self, device: &mut saved::Device) {
        device.pairs_used = u32::try_from(lock(&self.used).pairs()).unwrap_or(0);
    }

    fn restore_more(&mut self, device: &saved::Device) -> anyhow::Result<()> {
        self.from_state = usize::try_from(device.pairs_used)
            .ok()
            .filter(|pairs| *pairs != 0);
        Ok(())
    }

    /// Stops every ring of every pair and the control queue, whatever one of
    /// them fails: each pair is kept for the next start, the control thread
    /// joined, and the first failure answered once all are stopped.
    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        let mut positions = vec![None; usize::from(self.queues())];
        let pairs = std::mem::take(&mut self.pairs);
        let stopped = stop_rings(&pairs, &mut positions, |pair, index| {
            pair.vhost.set_backend(index, None)?;
            Ok(u16::try_from(pair.vhost.get_vring_base(index)?)?)
        });
        self.idle.extend(pairs.into_iter().map(|pair| pair.vhost));
        let mut failed = stopped.err();
        if let Some(control) = self.control.take() {
            control.stop.set();
            match control.thread.join() {
                Ok(queue) => {
                    if let Some(position) = positions.get_mut(control.index) {
                        *position = Some(Position::of(&queue));
                    }
                }
                Err(_) => {
                    failed.get_or_insert_with(|| {
                        anyhow::anyhow!("the net's control thread panicked")
                    });
                }
            }
        }
        match failed {
            Some(error) => Err(error),
            None => Ok(positions),
        }
    }

    fn reset(&mut self) -> Ending {
        for pair in std::mem::take(&mut self.pairs) {
            for index in 0..2 {
                let _ = pair.vhost.set_backend(index, None);
            }
            self.idle.push(pair.vhost);
        }
        let mut ending = Ending::default();
        if let Some(control) = self.control.take() {
            control.stop.set();
            ending.join(control.thread);
        }
        ending
    }
}

/// Stops both rings of each pair with `stop` (which answers where the ring
/// stands), each ring whatever another failed, and puts each in `positions`
/// by its queue: the first failure is answered once every ring was tried.
fn stop_rings<P: Placed>(
    pairs: &[P],
    positions: &mut [Option<Position>],
    mut stop: impl FnMut(&P, usize) -> anyhow::Result<u16>,
) -> anyhow::Result<()> {
    let mut failed = None;
    for pair in pairs {
        for index in 0..2 {
            match stop(pair, index) {
                Ok(next) => {
                    if let Some(position) = positions.get_mut(pair.first() + index) {
                        *position = Some(Position::settled(next));
                    }
                }
                Err(error) => {
                    failed.get_or_insert(error);
                }
            }
        }
    }
    match failed {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// A pair of a net's queues, by its first queue.
trait Placed {
    fn first(&self) -> usize;
}

impl Placed for Pair {
    fn first(&self) -> usize {
        self.first
    }
}

impl Drop for Net {
    fn drop(&mut self) {
        self.reset().end();
        let unread = self.taps.unread();
        let changes = lock(&self.used).changes;
        let dropped =
            std::fs::read_to_string(format!("/sys/class/net/{}/statistics/tx_dropped", self.tap))
                .ok()
                .and_then(|text| text.trim().parse::<u64>().ok());
        tracing::info!(tap = %self.tap, unread, ?dropped, changes, "the frames left unread on the tap as the vmm lets it go, those it dropped, and the tap's queues attached or detached");
    }
}

/// What a net's control queue carries out for its driver.
struct Commands {
    used: Arc<Mutex<Used>>,
    /// The driver took multiqueue (VIRTIO_NET_F_MQ).
    multi: bool,
}

impl Commands {
    /// The answer to the command `said` (its class, its command and what
    /// follows): VQ_PAIRS_SET is carried out before it is answered OK, so
    /// that the tap gives no packet to a pair the driver no longer reads;
    /// every other command is of a feature the net does not offer, and is
    /// answered ERR. A change comes no sooner than [`APART`] after the last,
    /// so a driver that changes its pairs over and over waits for its
    /// answers; one that asks for the pairs it has is answered at once.
    fn answer(&self, said: &[u8]) -> u8 {
        let [CTRL_MQ, MQ_VQ_PAIRS_SET, low, high, ..] = *said else {
            return ERR;
        };
        if !self.multi {
            return ERR;
        }
        let pairs = usize::from(u16::from_le_bytes([low, high]));
        let wait = {
            let used = lock(&self.used);
            if pairs == 0 || pairs > used.attached.len() {
                return ERR;
            }
            if !used.changes(pairs) {
                return OK;
            }
            used.changed
                .map(|changed| APART.saturating_sub(changed.elapsed()))
        };
        if let Some(wait) = wait.filter(|wait| !wait.is_zero()) {
            std::thread::sleep(wait);
        }
        let done = lock(&self.used).only(pairs);
        match done {
            Ok(()) => OK,
            Err(error) => {
                tracing::warn!(%error, pairs, "the tap cannot give packets to the queue pairs the guest asks");
                ERR
            }
        }
    }
}

/// The start of a request's parts the device reads, up to [`COMMAND`] bytes,
/// and where its answer goes: the last byte of its last part the device
/// writes, wherever the driver laid the rest.
fn command(
    memory: &GuestMemoryMmap,
    descriptors: &[virtio_queue::desc::split::Descriptor],
) -> Option<(Vec<u8>, GuestAddress)> {
    let ack = descriptors
        .last()
        .filter(|last| last.is_write_only() && last.len() > 0)?;
    // Its last byte, only where the whole of the part lies in the guest's
    // memory: a part whose end wraps past the top of the address space, or
    // runs off the memory, is no part to answer in.
    let at = ack
        .addr()
        .checked_add(u64::from(ack.len() - 1))
        .filter(|_| {
            memory.check_range(ack.addr(), usize::try_from(ack.len()).unwrap_or(usize::MAX))
        })?;
    let mut said = Vec::with_capacity(COMMAND);
    for part in descriptors.iter().take_while(|part| !part.is_write_only()) {
        let wanted = (COMMAND - said.len()).min(usize::try_from(part.len()).unwrap_or(COMMAND));
        let mut bytes = vec![0; wanted];
        if memory.read_slice(&mut bytes, part.addr()).is_err() {
            break;
        }
        said.extend_from_slice(&bytes);
        if said.len() == COMMAND {
            break;
        }
    }
    Some((said, at))
}

fn serve_control(
    memory: &GuestMemoryMmap,
    mut active: Active,
    stop: &Stop,
    commands: &Commands,
) -> Queue {
    let _ = active.kick.write(1);
    loop {
        let mut polled = [
            libc::pollfd {
                fd: active.kick.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: stop.fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: polled is a valid array of two pollfd that outlives the call.
        if unsafe { libc::poll(polled.as_mut_ptr(), 2, -1) } < 0 {
            continue;
        }
        if polled[1].revents != 0 {
            return active.queue;
        }
        let _ = active.kick.read();
        let queue = &mut active.queue;
        let mut answered = false;
        if !ring::reachable(queue, memory) {
            continue;
        }
        let mut pass = ring::Pass::new(stop);
        'ring: loop {
            while let Some(chain) = pass.next(queue, memory) {
                let head = chain.head_index();
                let Some(descriptors) = ring::parts(chain, queue.size()) else {
                    ring::wrong(
                        queue,
                        "a request links more parts than the queue has places",
                    );
                    break 'ring;
                };
                let written = match command(memory, &descriptors) {
                    Some((said, at)) => {
                        u32::from(memory.write_obj(commands.answer(&said), at).is_ok())
                    }
                    None => 0,
                };
                if queue.add_used(memory, head, written).is_err() {
                    return active.queue;
                }
                answered = true;
            }
            // With RING_EVENT_IDX the driver kicks only for what the device
            // asks: asked for the next command once the ring is empty, and
            // the ring looked at again for one laid before it was asked.
            if stop.is_set() || !queue.enable_notification(memory).unwrap_or(false) {
                break;
            }
        }
        if answered && queue.needs_notification(memory).unwrap_or(true) {
            active.interrupt.trigger();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fake(usize);

    impl Placed for Fake {
        fn first(&self) -> usize {
            self.0
        }
    }

    /// A stop of a net's rings that fails on one goes on with every other,
    /// each put where it stands, and answers the first failure: no ring is
    /// left started, nor a pair dropped unstopped, for one that failed.
    #[test]
    fn a_ring_stop_that_fails_stops_every_other_and_answers_the_first_failure() {
        let pairs = [Fake(0), Fake(2)];
        let mut positions = vec![None; 4];
        let mut tried = Vec::new();
        let stopped = stop_rings(&pairs, &mut positions, |pair, index| {
            tried.push((pair.0, index));
            match (pair.0, index) {
                (0, 0) => Err(anyhow::anyhow!("the first ring cannot be stopped")),
                _ => Ok(u16::try_from(pair.0 + index).unwrap() + 10),
            }
        });
        assert_eq!(
            tried,
            [(0, 0), (0, 1), (2, 0), (2, 1)],
            "every ring is stopped, whatever one failed"
        );
        assert_eq!(
            stopped.expect_err("the failure is answered").to_string(),
            "the first ring cannot be stopped"
        );
        assert_eq!(
            positions,
            vec![
                None,
                Some(Position::settled(11)),
                Some(Position::settled(12)),
                Some(Position::settled(13)),
            ]
        );
    }

    /// A host with no vhost-net device gives no net: the words name the
    /// device and why it cannot be opened, not the vhost crate's own.
    #[test]
    fn a_vhost_net_that_cannot_be_opened_is_said_by_its_path_and_why() {
        let unmade = unmade(vhost::Error::VhostOpen(std::io::Error::from_raw_os_error(
            libc::ENOENT,
        )));
        assert!(matches!(unmade, Unmade::Vhost { .. }), "{unmade:?}");
        assert_eq!(
            unmade.to_string(),
            "cannot open /dev/vhost-net: No such file or directory (os error 2)"
        );
    }

    use vm_memory::GuestAddress;

    const TABLE: u64 = 0x1000;
    const AVAILABLE: u64 = 0x2000;
    const USED: u64 = 0x3000;
    const PARTS: u64 = 0x8000;
    const SIZE: u16 = 16;
    const WRITE: u16 = 2;
    const NEXT: u16 = 1;

    fn ip(arguments: &[&str]) {
        let status = std::process::Command::new("ip")
            .args(arguments)
            .status()
            .expect("ip runs");
        assert!(status.success(), "ip {arguments:?}");
    }

    /// The tap's queues it gives packets to: those attached to it.
    fn attached(tap: &str) -> usize {
        std::fs::read_dir(format!("/sys/class/net/{tap}/queues"))
            .expect("the tap's queues")
            .flatten()
            .filter(|entry| entry.file_name().to_string_lossy().starts_with("rx-"))
            .count()
    }

    /// A multiqueue tap made as the worker makes one, gone when dropped.
    struct Tap(String);

    impl Tap {
        fn new(tag: &str) -> Self {
            let name = format!("vx{tag}{}", std::process::id() % 100_000);
            ip(&[
                "tuntap",
                "add",
                "dev",
                &name,
                "mode",
                "tap",
                "multi_queue",
                "vnet_hdr",
            ]);
            ip(&["link", "set", "dev", &name, "up"]);
            Self(name)
        }
    }

    impl Drop for Tap {
        fn drop(&mut self) {
            let _ = std::process::Command::new("ip")
                .args(["link", "del", "dev", &self.0])
                .status();
        }
    }

    /// A control queue in `memory`, as a driver lays one.
    fn control_queue(memory: &GuestMemoryMmap) -> Queue {
        memory.write_obj(0u16, GuestAddress(AVAILABLE + 2)).unwrap();
        memory.write_obj(0u16, GuestAddress(USED + 2)).unwrap();
        let mut queue = Queue::new(SIZE).unwrap();
        queue.set_desc_table_address(Some(TABLE as u32), Some(0));
        queue.set_avail_ring_address(Some(AVAILABLE as u32), Some(0));
        queue.set_used_ring_address(Some(USED as u32), Some(0));
        queue.set_ready(true);
        queue
    }

    /// The activation of `pairs` pairs' net with its control queue alone.
    fn with_control(
        memory: &GuestMemoryMmap,
        pairs: usize,
        activated: Activated,
        kick: &vmm_sys_util::eventfd::EventFd,
        msix: &Arc<crate::vm::interrupts::Msix>,
    ) -> Activation {
        Activation {
            activated,
            memory: memory.clone(),
            features: VERSION_1 | CTRL_VQ | MQ,
            queues: (0..=pairs * 2)
                .map(|index| {
                    (index == pairs * 2).then(|| Active {
                        queue: control_queue(memory),
                        kick: kick.try_clone().unwrap(),
                        interrupt: super::super::Interrupt {
                            msix: msix.clone(),
                            vector: 0,
                        },
                    })
                })
                .collect(),
        }
    }

    /// Sends the driver's `n`th command, `said`, as Linux lays one (its
    /// header, its data and its answer in parts of their own), and gives
    /// back the answer.
    fn send(
        memory: &GuestMemoryMmap,
        kick: &vmm_sys_util::eventfd::EventFd,
        n: u16,
        said: &[u8],
    ) -> u8 {
        lay(memory, n, said);
        kick.write(1).unwrap();
        answered(memory, n)
    }

    /// Lays the driver's `n`th command, `said`, in the ring, unkicked.
    fn lay(memory: &GuestMemoryMmap, n: u16, said: &[u8]) {
        let first = u64::from(n) * 3;
        let at = PARTS + u64::from(n) * 0x100;
        let parts = [
            (at, &said[..2], NEXT),
            (at + 0x10, &said[2..], NEXT),
            (at + 0x20, &[0xEE][..], WRITE),
        ];
        for (offset, (place, bytes, flags)) in parts.iter().enumerate() {
            let index = first + offset as u64;
            let descriptor = GuestAddress(TABLE + index * 16);
            memory.write_obj(*place, descriptor).unwrap();
            memory
                .write_obj(bytes.len() as u32, GuestAddress(descriptor.0 + 8))
                .unwrap();
            memory
                .write_obj(*flags, GuestAddress(descriptor.0 + 12))
                .unwrap();
            memory
                .write_obj((index + 1) as u16, GuestAddress(descriptor.0 + 14))
                .unwrap();
            memory.write_slice(bytes, GuestAddress(*place)).unwrap();
        }
        memory
            .write_obj(
                first as u16,
                GuestAddress(AVAILABLE + 4 + u64::from(n % SIZE) * 2),
            )
            .unwrap();
        memory
            .write_obj(n + 1, GuestAddress(AVAILABLE + 2))
            .unwrap();
    }

    /// The answer to the driver's `n`th command, once it is used.
    fn answered(memory: &GuestMemoryMmap, n: u16) -> u8 {
        let at = PARTS + u64::from(n) * 0x100;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while memory.read_obj::<u16>(GuestAddress(USED + 2)).unwrap() != n + 1 {
            assert!(
                std::time::Instant::now() < deadline,
                "command {n} is answered"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        memory.read_obj(GuestAddress(at + 0x20)).unwrap()
    }

    /// A control queue with RING_EVENT_IDX, its driver kicking only when the
    /// device's avail_event asks for it, as Linux's does
    /// (virtqueue_kick_prepare): every command is answered, not only the
    /// first, which the device's start answers without a kick.
    #[test]
    #[ignore = "makes a tap and opens KVM: needs root"]
    fn a_control_queue_with_event_idx_asks_for_a_kick_for_every_command() {
        let tap = Tap::new("e");
        let vm = crate::vm::arch::machine_for_tests();
        let routes = Arc::new(
            crate::vm::interrupts::Routes::new(Arc::new(vm), Default::default()).expect("routes"),
        );
        let msix = Arc::new(crate::vm::interrupts::Msix::new(routes, 4, 0).expect("MSI-X"));
        let memory = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x20000)]).unwrap();
        let kick = vmm_sys_util::eventfd::EventFd::new(0).unwrap();
        let mut queue = control_queue(&memory);
        queue.set_event_idx(true);
        let active = Active {
            queue,
            kick: kick.try_clone().unwrap(),
            interrupt: super::super::Interrupt {
                msix: msix.clone(),
                vector: 0,
            },
        };
        let commands = Commands {
            used: Arc::new(Mutex::new(Used::new(Arc::new(
                Queues::open(&tap.0, 2).expect("the tap's queues"),
            )))),
            multi: true,
        };
        let stop = ring::Stop::new().unwrap();
        let serving = memory.clone();
        let watching = stop.clone();
        let served =
            std::thread::spawn(move || serve_control(&serving, active, &watching, &commands));
        let avail_event = GuestAddress(USED + 4 + u64::from(SIZE) * 8);
        for n in 0..4u16 {
            lay(&memory, n, &[4, 0, 2, 0]);
            let asked: u16 = memory.read_obj(avail_event).unwrap();
            // vring_need_event(event, new, old)
            if (n + 1).wrapping_sub(asked).wrapping_sub(1) < 1 {
                kick.write(1).unwrap();
            }
            assert_eq!(answered(&memory, n), OK, "command {n} is answered");
        }
        stop.set();
        served.join().expect("the control queue's thread ends");
    }

    /// The tap gives packets to the queue pairs the driver says it uses
    /// (VIRTIO_NET_CTRL_MQ_VQ_PAIRS_SET), and to every pair until it says:
    /// a pair the driver no longer reads is given none. A count the net does
    /// not have, and every command of a feature it does not offer, is
    /// answered ERR (1) and changes nothing.
    #[test]
    #[ignore = "makes a tap, opens vhost-net and KVM: needs root"]
    fn the_tap_gives_packets_only_to_the_queue_pairs_the_driver_says_it_uses() {
        if !crate::lacking::vhost_net() {
            return;
        }
        let tap = Tap::new("q");
        let vm = crate::vm::arch::machine_for_tests();
        let routes = Arc::new(
            crate::vm::interrupts::Routes::new(Arc::new(vm), Default::default()).expect("routes"),
        );
        let msix = Arc::new(crate::vm::interrupts::Msix::new(routes, 4, 0).expect("MSI-X"));
        let memory = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x20000)]).unwrap();
        let kick = vmm_sys_util::eventfd::EventFd::new(0).unwrap();
        let mut net =
            Net::new(mac(Ipv4Addr::new(10, 0, 0, 2)), 1500, &tap.0, 4, &memory).expect("the net");
        assert_eq!(
            attached(&tap.0),
            4,
            "a tap's queues are attached as they are opened"
        );
        net.activate(with_control(&memory, 4, Activated::ByDriver, &kick, &msix))
            .expect("activated");
        assert_eq!(
            attached(&tap.0),
            4,
            "until its driver says, a net carries packets on every pair"
        );
        assert_eq!(
            lock(&net.used).changes,
            0,
            "a net started by its driver changes nothing on the tap"
        );
        for (n, (said, answer, pairs)) in [
            (&[4u8, 0, 4, 0][..], 0u8, 4usize),
            (&[4, 0, 2, 0], 0, 2),
            (&[4, 0, 5, 0], 1, 2),
            (&[4, 0, 0, 0], 1, 2),
            (&[0, 0, 1, 0], 1, 2),
        ]
        .into_iter()
        .enumerate()
        {
            let n = u16::try_from(n).unwrap();
            assert_eq!(
                send(&memory, &kick, n, said),
                answer,
                "the answer to {said:?}"
            );
            assert_eq!(
                attached(&tap.0),
                pairs,
                "the tap's queues given packets after {said:?}"
            );
            if n == 0 {
                assert_eq!(
                    lock(&net.used).changes,
                    0,
                    "a driver that says, as it starts, all the pairs it has changes nothing"
                );
            }
        }
        let began = std::time::Instant::now();
        for _ in 0..100 {
            lock(&net.used).only(1).expect("one pair");
            lock(&net.used).only(4).expect("four pairs");
        }
        println!(
            "virtax-try: a tap's queue attached or detached in {:?}",
            began.elapsed() / 600
        );
        lock(&net.used).only(2).expect("two pairs");
        net.quiesce().expect("quiet");
        net.activate(with_control(&memory, 4, Activated::ByDriver, &kick, &msix))
            .expect("activated again");
        assert_eq!(
            attached(&tap.0),
            4,
            "a driver started again is given every pair again"
        );
        net.quiesce().expect("quiet");
    }

    /// A driver that changes its pairs over and over, as fast as it is
    /// answered, gets through no more than one change in [`APART`]: what its
    /// changes cost the host is bounded, and it is the one that waits. One
    /// that asks for the pairs it has changes nothing and waits for nothing.
    #[test]
    #[ignore = "makes a tap: needs root"]
    fn a_driver_that_changes_its_pairs_over_and_over_is_answered_no_faster_than_the_host_can_bear()
    {
        let tap = Tap::new("l");
        let commands = Commands {
            used: Arc::new(Mutex::new(Used::new(Arc::new(
                Queues::open(&tap.0, 4).expect("the tap's queues"),
            )))),
            multi: true,
        };
        let began = std::time::Instant::now();
        for _ in 0..10_000 {
            assert_eq!(commands.answer(&[4, 0, 4, 0]), OK);
        }
        assert_eq!(
            lock(&commands.used).changes,
            0,
            "asking for the pairs it has changes nothing"
        );
        assert!(
            began.elapsed() < std::time::Duration::from_secs(1),
            "and waits for nothing: {:?}",
            began.elapsed()
        );
        let second = std::time::Duration::from_secs(1);
        let began = std::time::Instant::now();
        let mut rounds = 0u32;
        while began.elapsed() < second {
            assert_eq!(commands.answer(&[4, 0, 1, 0]), OK);
            assert_eq!(commands.answer(&[4, 0, 4, 0]), OK);
            rounds += 1;
        }
        let elapsed = began.elapsed();
        let changes = lock(&commands.used).changes;
        println!(
            "virtax-try: a driver looping 1 and 4 pairs got {rounds} rounds and {changes} attaches or detaches in {elapsed:?}"
        );
        let most =
            u64::from(u32::try_from(elapsed.as_millis() / APART.as_millis()).unwrap() + 1) * 3;
        assert!(
            changes <= most,
            "{changes} changes of the tap's queues in {elapsed:?}, past {most}"
        );
        assert_eq!(attached(&tap.0), 4, "the last answer is carried out");
    }

    /// The pairs a driver uses go with the machine's state: a net started
    /// from it carries packets on as many, where its driver says nothing again.
    #[test]
    #[ignore = "makes a tap, opens vhost-net and KVM: needs root"]
    fn a_net_started_from_a_state_gives_packets_to_as_many_pairs_as_its_driver_used() {
        if !crate::lacking::vhost_net() {
            return;
        }
        let tap = Tap::new("s");
        let vm = crate::vm::arch::machine_for_tests();
        let routes = Arc::new(
            crate::vm::interrupts::Routes::new(Arc::new(vm), Default::default()).expect("routes"),
        );
        let msix = Arc::new(crate::vm::interrupts::Msix::new(routes, 4, 0).expect("MSI-X"));
        let memory = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x20000)]).unwrap();
        let kick = vmm_sys_util::eventfd::EventFd::new(0).unwrap();
        let mut state = saved::Device::default();
        {
            let mut net = Net::new(mac(Ipv4Addr::new(10, 0, 0, 2)), 1500, &tap.0, 4, &memory)
                .expect("the net");
            net.activate(with_control(&memory, 4, Activated::ByDriver, &kick, &msix))
                .expect("activated");
            assert_eq!(send(&memory, &kick, 0, &[4, 0, 3, 0]), OK);
            net.quiesce().expect("quiet");
            net.save_more(&mut state);
        }
        assert_eq!(
            state.pairs_used, 3,
            "the state says the pairs the driver used"
        );
        let mut net =
            Net::new(mac(Ipv4Addr::new(10, 0, 0, 2)), 1500, &tap.0, 4, &memory).expect("the net");
        net.restore_more(&state).expect("restored");
        net.activate(with_control(&memory, 4, Activated::FromState, &kick, &msix))
            .expect("activated");
        assert_eq!(
            attached(&tap.0),
            3,
            "a net started from the state gives packets to the pairs its driver used"
        );
        net.quiesce().expect("quiet");
        net.activate(with_control(
            &memory,
            4,
            Activated::AfterPause,
            &kick,
            &msix,
        ))
        .expect("activated again");
        assert_eq!(attached(&tap.0), 3, "and goes on so after a pause");
        assert_eq!(
            lock(&net.used).changes,
            1,
            "a wake changes the tap only to the pairs of the state, and a pause not at all"
        );
        net.quiesce().expect("quiet");
        net.restore_more(&saved::Device::default())
            .expect("restored");
        net.activate(with_control(&memory, 4, Activated::FromState, &kick, &msix))
            .expect("activated");
        assert_eq!(
            attached(&tap.0),
            4,
            "a state of a build before gives packets to every pair, as that build did"
        );
        net.quiesce().expect("quiet");
    }

    /// The command a net reads and where it answers, wherever the driver
    /// laid them; a command of a feature the net does not offer is ERR.
    #[test]
    fn a_command_is_read_from_the_parts_the_device_reads_and_answered_in_its_last_byte() {
        let memory = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x20000)]).unwrap();
        let part = |at: u64, len: u32, write: bool| {
            let flags = if write { WRITE } else { 0 };
            virtio_queue::desc::split::Descriptor::new(at, len, flags, 0)
        };
        memory
            .write_slice(&[4, 0, 2, 0, 9, 9], GuestAddress(0x8000))
            .unwrap();
        let (said, at) =
            command(&memory, &[part(0x8000, 6, false), part(0x9000, 8, true)]).expect("a command");
        assert_eq!(
            (said.as_slice(), at),
            (&[4u8, 0, 2, 0][..], GuestAddress(0x9007))
        );
        memory.write_slice(&[4, 0], GuestAddress(0xa000)).unwrap();
        memory.write_slice(&[3, 0], GuestAddress(0xb000)).unwrap();
        let (said, at) = command(
            &memory,
            &[
                part(0xa000, 2, false),
                part(0xb000, 2, false),
                part(0xc000, 1, true),
            ],
        )
        .expect("a command");
        assert_eq!(
            (said.as_slice(), at),
            (&[4u8, 0, 3, 0][..], GuestAddress(0xc000))
        );
        assert!(
            command(&memory, &[part(0xa000, 2, false)]).is_none(),
            "no part to answer in"
        );
        let commands = Commands {
            used: Arc::new(Mutex::new(Used::new(Arc::new(Queues(Vec::new()))))),
            multi: true,
        };
        for said in [
            &[0u8, 0, 1][..],
            &[1, 1, 0, 0, 0, 0, 0, 0],
            &[2, 0],
            &[4, 1, 0, 0],
            &[4],
            &[],
        ] {
            assert_eq!(commands.answer(said), ERR, "{said:?}");
        }
        let single = Commands {
            used: Arc::clone(&commands.used),
            multi: false,
        };
        assert_eq!(
            single.answer(&[4, 0, 1, 0]),
            ERR,
            "no multiqueue taken, no pairs set"
        );
    }

    #[test]
    fn a_command_is_answered_only_in_a_part_wholly_in_the_guest_s_memory() {
        let memory = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x20000)]).unwrap();
        let part = |at: u64, len: u32, write: bool| {
            let flags = if write { WRITE } else { 0 };
            virtio_queue::desc::split::Descriptor::new(at, len, flags, 0)
        };
        memory
            .write_slice(&[4, 0, 2, 0], GuestAddress(0x8000))
            .unwrap();
        // Its last byte past the top of the address space, as a sum that
        // wraps would put it at 0x10.
        assert!(
            command(
                &memory,
                &[part(0x8000, 4, false), part(u64::MAX - 0xe, 0x20, true)]
            )
            .is_none(),
            "a part whose end wraps is no part to answer in"
        );
        assert!(
            command(
                &memory,
                &[part(0x8000, 4, false), part(0x1_fff0, 0x20, true)]
            )
            .is_none(),
            "nor one that runs off the guest's memory"
        );
    }

    #[test]
    fn the_hardware_address_is_made_from_the_address() {
        assert_eq!(
            mac(Ipv4Addr::new(10, 1, 2, 3)),
            [0x02, 0x00, 0x0a, 0x01, 0x02, 0x03]
        );
    }
}
