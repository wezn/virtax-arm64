use std::net::Shutdown;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::Context;
use vhost::vhost_user::message::{VhostUserConfigFlags, VhostUserInflight};
use vhost::vhost_user::{
    Error as Broken, Frontend, FrontendReqHandler, HandlerResult, VhostUserFrontend,
    VhostUserFrontendReqHandler, VhostUserProtocolFeatures, VhostUserVirtioFeatures,
};
use vhost::{VhostBackend, VringConfigData};
use virtax_machine::VolumeName;
use virtio_queue::{Queue, QueueT};
use vm_memory::{Bytes, GuestAddress, GuestMemoryBackend, GuestMemoryMmap};

use super::{
    Activation, Backend, Changes, Position, Positions, RING_EVENT_IDX, RING_INDIRECT_DESC,
    VERSION_1,
};
use crate::storage::Lease;
use crate::vm::memory;

const QUEUE_SIZE: u16 = 256;
const CONFIG_SIZE: usize = 60;
const NUM_QUEUES: usize = 34;
const PATIENCE: Duration = Duration::from_secs(5);
const RETRY: Duration = Duration::from_millis(50);
const PROTOCOL_FEATURES: u64 = VhostUserVirtioFeatures::PROTOCOL_FEATURES.bits();

const SECTOR: u64 = 512;

const BLOCK_FEATURES: u64 = (1 << 1)
    | (1 << 2)
    | (1 << 4)
    | (1 << 5)
    | (1 << 6)
    | (1 << 9)
    | (1 << 10)
    | (1 << 11)
    | (1 << 12)
    | (1 << 13)
    | (1 << 14);

fn connect(socket: &Path) -> anyhow::Result<UnixStream> {
    let started = Instant::now();
    loop {
        match UnixStream::connect(socket) {
            Ok(stream) => return Ok(stream),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                ) && started.elapsed() < PATIENCE =>
            {
                std::thread::sleep(RETRY);
            }
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("cannot connect to {}", socket.display()));
            }
        }
    }
}

fn host_address(memory: &GuestMemoryMmap, address: u64) -> anyhow::Result<u64> {
    let pointer = memory
        .get_host_address(GuestAddress(address))
        .with_context(|| format!("a queue at {address:#x} lies outside the machine's memory"))?;
    Ok(pointer.addr() as u64)
}

fn ring(memory: &GuestMemoryMmap, queue: &Queue) -> anyhow::Result<VringConfigData> {
    anyhow::ensure!(
        super::parts_each_in_one_region(queue, memory),
        "a queue's ring runs from one region of the machine's memory into the next"
    );
    Ok(VringConfigData {
        queue_max_size: queue.max_size(),
        queue_size: queue.size(),
        flags: 0,
        desc_table_addr: host_address(memory, queue.desc_table())?,
        used_ring_addr: host_address(memory, queue.used_ring())?,
        avail_ring_addr: host_address(memory, queue.avail_ring())?,
        log_addr: None,
    })
}

struct Shown {
    bytes: Mutex<[u8; CONFIG_SIZE]>,
    queues: u16,
}

impl Shown {
    fn new(payload: &[u8], queues: u16) -> Self {
        let shown = Self {
            bytes: Mutex::new([0; CONFIG_SIZE]),
            queues,
        };
        shown.take(payload);
        shown
    }

    fn bytes(&self) -> std::sync::MutexGuard<'_, [u8; CONFIG_SIZE]> {
        self.bytes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn take(&self, payload: &[u8]) -> u64 {
        let mut config = [0; CONFIG_SIZE];
        let length = payload.len().min(CONFIG_SIZE);
        config[..length].copy_from_slice(&payload[..length]);
        config[NUM_QUEUES..NUM_QUEUES + 2].copy_from_slice(&self.queues.to_le_bytes());
        let mut bytes = self.bytes();
        let before = capacity(&bytes);
        *bytes = config;
        before
    }

    fn capacity(&self) -> u64 {
        capacity(&self.bytes())
    }

    fn read(&self, offset: u64, data: &mut [u8]) {
        let bytes = self.bytes();
        for (index, byte) in data.iter_mut().enumerate() {
            *byte = usize::try_from(offset)
                .ok()
                .and_then(|offset| bytes.get(offset + index))
                .copied()
                .unwrap_or(0);
        }
    }
}

fn capacity(config: &[u8; CONFIG_SIZE]) -> u64 {
    config
        .first_chunk::<8>()
        .map_or(0, |sectors| u64::from_le_bytes(*sectors))
}

fn config(frontend: &mut Frontend) -> anyhow::Result<Vec<u8>> {
    let (_, payload) = frontend.get_config(
        0,
        CONFIG_SIZE as u32,
        VhostUserConfigFlags::empty(),
        &[0; CONFIG_SIZE],
    )?;
    Ok(payload)
}

#[derive(Default)]
struct Told(AtomicBool);

impl VhostUserFrontendReqHandler for Told {
    fn handle_config_change(&self) -> HandlerResult<u64> {
        self.0.store(true, Ordering::Release);
        Ok(0)
    }
}

type Requests = FrontendReqHandler<Told>;

enum Channel {
    Refused,
    Given(Requests),
    Heard(UnixStream),
}

struct Listening {
    volume: VolumeName,
    frontend: Frontend,
    shown: Arc<Shown>,
    told: Arc<Told>,
    requests: Requests,
    changes: Changes,
    closing: Arc<AtomicBool>,
}

impl Listening {
    fn run(mut self) {
        loop {
            match self.requests.handle_request() {
                Ok(_) => {}
                Err(Broken::InvalidMessage | Broken::ReqHandlerError(_)) => {
                    tracing::debug!(volume = %self.volume, "the storage server sent a request the vmm does not take");
                }
                Err(error) => {
                    if self.closing.load(Ordering::Acquire) {
                        tracing::debug!(volume = %self.volume, %error, "the storage server's channel is closed");
                    } else {
                        tracing::warn!(volume = %self.volume, %error, "the storage server closed the block's link while the machine ran");
                        self.changes.broken();
                    }
                    return;
                }
            }
            if self.told.0.swap(false, Ordering::AcqRel) {
                self.changed();
            }
        }
    }

    fn changed(&mut self) {
        match config(&mut self.frontend) {
            Ok(payload) => {
                let before = self.shown.take(&payload);
                let after = self.shown.capacity();
                tracing::info!(volume = %self.volume, from = before * SECTOR, to = after * SECTOR, "the block's configuration changed");
                self.changes.raise();
            }
            Err(error) => {
                tracing::warn!(volume = %self.volume, error = format!("{error:#}"), "cannot read the block's new configuration");
            }
        }
    }
}

struct Link {
    volume: VolumeName,
    frontend: Frontend,
    features: u64,
    queues: u16,
    shown: Arc<Shown>,
    told: Arc<Told>,
    channel: Channel,
    closing: Arc<AtomicBool>,
    /// The link's own socket, watched for the storage server hanging up.
    watched: UnixStream,
    watching: bool,
    /// Whether the storage server keeps what it has in flight in a region
    /// the vmm holds for it (vhost-user's INFLIGHT_SHMFD).
    inflight: bool,
}

/// The region a storage server keeps a block's requests in flight in,
/// given by the server and held by the vmm, never read or written by it,
/// so that it outlives the server: each later session of the device is
/// given it again, and does again exactly what it marks.
struct Region {
    description: VhostUserInflight,
    file: std::fs::File,
}

impl Link {
    fn open(stream: UnixStream, volume: VolumeName, cpus: u16) -> anyhow::Result<Self> {
        let watched = stream.try_clone()?;
        let mut frontend = Frontend::from_stream(stream, 1);
        frontend.set_owner()?;
        let offered = frontend.get_features()?;
        anyhow::ensure!(
            offered & PROTOCOL_FEATURES != 0,
            "the storage server's backend for {volume} offers no protocol features"
        );
        let protocol = frontend.get_protocol_features()?;
        anyhow::ensure!(
            protocol.contains(VhostUserProtocolFeatures::CONFIG),
            "the storage server's backend for {volume} does not give its configuration"
        );
        let wanted = protocol
            & (VhostUserProtocolFeatures::MQ
                | VhostUserProtocolFeatures::CONFIG
                | VhostUserProtocolFeatures::REPLY_ACK
                | VhostUserProtocolFeatures::BACKEND_REQ
                | VhostUserProtocolFeatures::INFLIGHT_SHMFD);
        frontend.set_protocol_features(wanted)?;
        let inflight = wanted.contains(VhostUserProtocolFeatures::INFLIGHT_SHMFD);
        let most = if wanted.contains(VhostUserProtocolFeatures::MQ) {
            frontend.get_queue_num()?
        } else {
            1
        };
        let queues = u16::try_from(most.min(u64::from(cpus)).max(1))?;
        let told = Arc::new(Told::default());
        let channel = if wanted.contains(VhostUserProtocolFeatures::BACKEND_REQ) {
            let mut requests = FrontendReqHandler::new(told.clone())?;
            requests.set_reply_ack_flag(true);
            frontend.set_backend_request_fd(&requests.get_tx_raw_fd())?;
            Channel::Given(requests)
        } else {
            tracing::debug!(%volume, "the storage server cannot tell when the block changes");
            Channel::Refused
        };
        let shown = Arc::new(Shown::new(&config(&mut frontend)?, queues));
        let features = offered & (VERSION_1 | RING_EVENT_IDX | RING_INDIRECT_DESC | BLOCK_FEATURES);
        tracing::debug!(%volume, queues, features = format_args!("{features:#x}"), "the storage server serves a block");
        Ok(Self {
            volume,
            frontend,
            features,
            queues,
            shown,
            told,
            channel,
            closing: Arc::new(AtomicBool::new(false)),
            watched,
            watching: false,
            inflight,
        })
    }

    fn watch(&mut self, changes: Changes) -> anyhow::Result<()> {
        if !self.watching {
            self.watching = true;
            let (watched, closing, volume, broken) = (
                self.watched.try_clone()?,
                self.closing.clone(),
                self.volume.clone(),
                changes.clone(),
            );
            std::thread::Builder::new()
                .name(format!("link-{volume}"))
                .spawn(move || hung_up(&watched, &closing, &volume, &broken))?;
        }
        let requests = match std::mem::replace(&mut self.channel, Channel::Refused) {
            Channel::Given(requests) => requests,
            kept @ (Channel::Refused | Channel::Heard(_)) => {
                self.channel = kept;
                return Ok(());
            }
        };
        // SAFETY: the descriptor is the requests' own socket, open while `requests` lives here.
        let stop = unsafe { BorrowedFd::borrow_raw(requests.as_raw_fd()) }.try_clone_to_owned()?;
        let listening = Listening {
            volume: self.volume.clone(),
            frontend: self.frontend.clone(),
            shown: self.shown.clone(),
            told: self.told.clone(),
            requests,
            changes,
            closing: self.closing.clone(),
        };
        std::thread::Builder::new()
            .name(format!("changes-{}", self.volume))
            .spawn(move || listening.run())?;
        self.channel = Channel::Heard(UnixStream::from(stop));
        Ok(())
    }
}

/// Waits until the storage server hangs up `watched`, and tells the machine
/// unless the link is being closed on purpose.
fn hung_up(watched: &UnixStream, closing: &AtomicBool, volume: &VolumeName, changes: &Changes) {
    let mut polled = [libc::pollfd {
        fd: watched.as_raw_fd(),
        events: libc::POLLRDHUP,
        revents: 0,
    }];
    loop {
        // SAFETY: `polled` is a valid array of one pollfd whose descriptor stays open while `watched` lives.
        let ready = unsafe { libc::poll(polled.as_mut_ptr(), 1, -1) };
        if ready < 0 {
            if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return;
        }
        if polled[0].revents & (libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR) != 0 {
            break;
        }
    }
    if !closing.load(Ordering::Acquire) {
        tracing::warn!(volume = %volume, "the storage server hung up the block's link");
        changes.broken();
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.closing.store(true, Ordering::Release);
        let _ = self.watched.shutdown(Shutdown::Both);
        if let Channel::Heard(stop) = &self.channel {
            let _ = stop.shutdown(Shutdown::Both);
        }
    }
}

/// What a block is joined to the storage server as, and as how many queues
/// it was made: kept for as long as the block lives, so that it can be
/// joined again whenever its link goes down.
#[derive(Clone)]
pub struct Join {
    storage: crate::storage::Storage,
    volume: VolumeName,
    block: virtax_machine::BlockName,
    cpus: u16,
    queues: u16,
}

/// A block served with a different count of queues than the machine was
/// built with: its state cannot be set into this machine.
#[derive(Debug, thiserror::Error)]
#[error(
    "the storage server serves {volume} with {served} queues, and the machine was built with {built}"
)]
pub struct OtherQueues {
    pub volume: VolumeName,
    pub served: u16,
    pub built: u16,
}

impl Join {
    /// Asks the storage server for the volume and opens a new link to it,
    /// served with the queues the block was made with.
    fn open(&self) -> anyhow::Result<(Link, Lease)> {
        let lease = self.storage.attach(&self.volume, &self.block)?;
        let stream = connect(lease.socket())?;
        let link = Link::open(stream, self.volume.clone(), self.cpus)?;
        if link.queues != self.queues {
            return Err(OtherQueues {
                volume: self.volume.clone(),
                served: link.queues,
                built: self.queues,
            }
            .into());
        }
        Ok((link, lease))
    }
}

/// A link opened off the PCI root's lock for a block whose link broke,
/// waiting for the block to start on it.
type Ready = Arc<Mutex<Option<(Link, Lease)>>>;

/// How long a stopped ring's requests still in flight are waited for.
const IN_FLIGHT: Duration = if cfg!(test) {
    Duration::from_secs(1)
} else {
    Duration::from_secs(30)
};

/// A storage server that answered a ring's stop and did not answer, in
/// [`IN_FLIGHT`], the requests it had taken: the link to it is dropped, and
/// no state of the machine is taken until the block is joined again on a
/// new session (a state taken so would lose those writes, or have the old
/// session answer them late after the disk passed on).
#[derive(Debug, Clone, thiserror::Error)]
#[error(
    "the storage server answered the stop of ring {ring} of {volume} with {count} requests still in flight, and did not answer them in {IN_FLIGHT:?}: the block is joined again before the machine's state can be taken"
)]
pub struct InFlight {
    ring: usize,
    volume: VolumeName,
    count: u16,
}

#[cfg(test)]
impl InFlight {
    pub fn for_tests() -> Self {
        Self {
            ring: 0,
            volume: VolumeName::from("root"),
            count: 1,
        }
    }
}

/// Whether the far end of `stream` has hung up.
fn gone(stream: &UnixStream) -> bool {
    let mut polled = [libc::pollfd {
        fd: std::os::fd::AsRawFd::as_raw_fd(stream),
        events: libc::POLLRDHUP,
        revents: 0,
    }];
    // SAFETY: one pollfd of a socket this block owns, polled without waiting.
    let ready = unsafe { libc::poll(polled.as_mut_ptr(), 1, 0) };
    ready > 0 && polled[0].revents & (libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR) != 0
}

/// A ring started on the block's link: where its used ring is, so that the
/// index the storage server answers a stop with can be held to it.
struct Started {
    index: usize,
    used: GuestAddress,
    memory: GuestMemoryMmap,
}

pub struct VhostUserBlock {
    link: Option<Link>,
    /// Kept from the device's first start in this vmm until it resets.
    region: Option<Region>,
    /// Set when a stop was given up on: refused again until a new session.
    in_flight: Option<InFlight>,
    /// A stop given up on after a reset, off the PCI root's lock: taken up
    /// at the block's next start or quiet.
    given_up: Arc<Mutex<Option<InFlight>>>,
    started: Vec<Started>,
    lease: Option<Lease>,
    join: Join,
    volume: VolumeName,
    changes: Option<Changes>,
    ready: Ready,
}

impl VhostUserBlock {
    pub fn new(lease: Lease, block: virtax_machine::BlockName, cpus: u16) -> anyhow::Result<Self> {
        let stream = connect(lease.socket())?;
        let link = Link::open(stream, lease.volume().clone(), cpus)?;
        Ok(Self {
            join: Join {
                storage: lease.storage().clone(),
                volume: lease.volume().clone(),
                block,
                cpus,
                queues: link.queues,
            },
            link: Some(link),
            region: None,
            in_flight: None,
            given_up: Arc::default(),
            started: Vec::new(),
            volume: lease.volume().clone(),
            lease: Some(lease),
            changes: None,
            ready: Ready::default(),
        })
    }

    /// A block made as the machine will see it, with `queues` queues, and
    /// joined to the storage server only by [`Backend::join`].
    pub fn pending(
        storage: crate::storage::Storage,
        volume: VolumeName,
        block: virtax_machine::BlockName,
        cpus: u16,
        queues: u16,
    ) -> Self {
        Self {
            link: None,
            region: None,
            in_flight: None,
            given_up: Arc::default(),
            started: Vec::new(),
            lease: None,
            volume: volume.clone(),
            join: Join {
                storage,
                volume,
                block,
                cpus,
                queues,
            },
            changes: None,
            ready: Ready::default(),
        }
    }

    /// Joins the block to the storage server, again if it was joined before:
    /// the storage server is asked for the volume, a new link is opened, and
    /// the block keeps the count of queues it was made with.
    /// A link opened off the lock since the last broke is taken as it is.
    /// A lease of a storage server of the build before is numbered 0, and a
    /// detach of the earlier one would let it go: it is not taken.
    fn connect(&mut self) -> anyhow::Result<()> {
        self.started.clear();
        let ready = self
            .ready
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .filter(|(_, lease)| lease.attachment() != 0);
        self.link = None;
        drop(self.lease.take());
        let started = Instant::now();
        let (mut link, lease) = match ready {
            Some(ready) => ready,
            None => self.join.open()?,
        };
        if let Some(changes) = &self.changes
            && let Err(error) = link.watch(changes.clone())
        {
            tracing::warn!(volume = %self.volume, error = format!("{error:#}"), "cannot listen for the block's changes");
        }
        tracing::info!(volume = %self.join.volume, took_us = started.elapsed().as_micros(), "a block is joined to the storage server");
        self.link = Some(link);
        self.lease = Some(lease);
        self.in_flight = None;
        Ok(())
    }

    /// Starts the queues of `activation` on the block's link.
    fn start(&mut self, activation: &Activation) -> anyhow::Result<()> {
        self.stop()?;
        let volume = self.volume.clone();
        let link = self
            .link
            .as_mut()
            .with_context(|| format!("the block {volume} is not joined to the storage server"))?;
        let memory = &activation.memory;
        if link.inflight {
            if self.region.is_none() {
                let size = activation
                    .queues
                    .iter()
                    .flatten()
                    .map(|active| active.queue.size())
                    .max()
                    .unwrap_or(0);
                match link.frontend.get_inflight_fd(&VhostUserInflight::new(
                    0,
                    0,
                    link.queues,
                    size,
                )) {
                    Ok((description, file)) => self.region = Some(Region { description, file }),
                    Err(error) => {
                        tracing::error!(%volume, %error, "the storage server gives no region for the block's requests in flight; the block goes on without one, and a session that ends without a save takes up its rings from the used index alone");
                    }
                }
            }
            if let Some(region) = &self.region
                && let Err(error) = link
                    .frontend
                    .set_inflight_fd(&region.description, region.file.as_raw_fd())
            {
                tracing::error!(%volume, %error, "the storage server refuses the block's region of requests in flight; this session goes on without it, and a session that ends without a save takes up its rings from the used index alone");
            }
        }
        link.frontend
            .set_features(activation.features | PROTOCOL_FEATURES)?;
        link.frontend.set_mem_table(&memory::shared(memory))?;
        for (index, active) in activation.queues.iter().enumerate() {
            let Some(active) = active else {
                continue;
            };
            let queue = &active.queue;
            link.frontend.set_vring_num(index, queue.size())?;
            link.frontend.set_vring_addr(index, &ring(memory, queue)?)?;
            link.frontend.set_vring_base(index, queue.next_avail())?;
            if let Some(event) = active.interrupt.event() {
                link.frontend.set_vring_call(index, event)?;
            }
            link.frontend.set_vring_kick(index, &active.kick)?;
            link.frontend.set_vring_enable(index, true)?;
            self.started.push(Started {
                index,
                used: GuestAddress(queue.used_ring()),
                memory: memory.clone(),
            });
            active.kick.write(1)?;
        }
        Ok(())
    }

    /// Stops every started ring and says where each stands. A storage
    /// server must answer every request it took before it answers the stop
    /// (vhost-user's GET_VRING_BASE). One that answers first and finishes
    /// after is waited for, its session still open, until the used index in
    /// the machine's memory reaches what it answered. A session that breaks
    /// meanwhile ends the wait at once: nothing is left to answer late, and
    /// the block goes on from the used index as after any broken link. One
    /// that does not finish in [`IN_FLIGHT`] has its link dropped, so that
    /// nothing it took can be answered into the machine, and the stop fails
    /// with [`InFlight`].
    fn stop(&mut self) -> anyhow::Result<Positions> {
        let Some(stopping) = self.stop_rings()? else {
            return Ok(Vec::new());
        };
        match stopping.wait() {
            Ok(positions) => Ok(positions),
            Err(Waited::InFlight(in_flight)) => {
                self.give_up(in_flight.clone());
                Err(in_flight.into())
            }
            Err(Waited::Failed(error)) => Err(error),
        }
    }

    /// Asks the storage server to stop every started ring: what is left is
    /// to wait for the requests it still had ([`Stopping::wait`]), which
    /// needs nothing of the block.
    fn stop_rings(&mut self) -> anyhow::Result<Option<Stopping>> {
        self.asking()?.map(Asking::ask).transpose()
    }

    /// What asking the storage server to stop every started ring needs,
    /// taken out of the block with nothing asked yet: the asking can then
    /// be done where no lock is held.
    fn asking(&mut self) -> anyhow::Result<Option<Asking>> {
        let Some(link) = self.link.as_ref() else {
            return Ok(None);
        };
        Ok(Some(Asking {
            frontend: link.frontend.clone(),
            volume: self.volume.clone(),
            queues: link.queues,
            watched: link.watched.try_clone()?,
            started: std::mem::take(&mut self.started),
        }))
    }

    /// The link of a stop given up on is dropped, so that nothing it took
    /// can be answered into the machine, and the block refuses a stop again
    /// until a new session.
    fn give_up(&mut self, in_flight: InFlight) {
        tracing::error!(volume = %self.volume, error = %in_flight, "the block's link is dropped");
        self.link = None;
        drop(self.lease.take());
        self.in_flight = Some(in_flight);
    }

    /// Takes up a stop given up on after a reset, off the PCI root's lock.
    fn taken_up(&mut self) {
        let given_up = self
            .given_up
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(in_flight) = given_up {
            self.give_up(in_flight);
        }
    }
}

/// A block's started rings, to be asked to stop.
struct Asking {
    frontend: Frontend,
    volume: VolumeName,
    queues: u16,
    watched: UnixStream,
    started: Vec<Started>,
}

impl Asking {
    /// Asks the storage server to stop each ring (vhost-user's
    /// GET_VRING_BASE), which ours answers once every request it took is
    /// answered: what is left is to wait for those a server answered after.
    fn ask(self) -> anyhow::Result<Stopping> {
        let mut stopped = Vec::new();
        for started in self.started {
            let next = u16::try_from(self.frontend.get_vring_base(started.index)?)?;
            stopped.push((started, next));
        }
        Ok(Stopping {
            volume: self.volume,
            queues: self.queues,
            watched: self.watched,
            stopped,
            asked: Instant::now(),
        })
    }
}

/// Why a wait for a stopped block's requests ended without them.
enum Waited {
    InFlight(InFlight),
    Failed(anyhow::Error),
}

/// A block's rings, asked to stop: the requests the storage server took are
/// waited for.
struct Stopping {
    volume: VolumeName,
    queues: u16,
    watched: UnixStream,
    stopped: Vec<(Started, u16)>,
    asked: Instant,
}

impl Stopping {
    fn wait(self) -> Result<Positions, Waited> {
        let Self {
            volume,
            queues,
            watched,
            stopped,
            asked,
        } = self;
        let mut positions = vec![None; usize::from(queues)];
        let mut behind = 0_u16;
        for (started, next) in stopped {
            let mut first = true;
            loop {
                let used: u16 = started
                    .memory
                    .read_obj(GuestAddress(started.used.0 + 2))
                    .context("cannot read a ring's used index")
                    .map_err(Waited::Failed)?;
                if used == next {
                    break;
                }
                if first {
                    behind = behind.saturating_add(next.wrapping_sub(used));
                    first = false;
                }
                if gone(&watched) {
                    return Err(Waited::Failed(anyhow::anyhow!(
                        "the storage server of {volume} hung up with {} requests of ring {} still in flight",
                        next.wrapping_sub(used),
                        started.index
                    )));
                }
                if asked.elapsed() >= IN_FLIGHT {
                    return Err(Waited::InFlight(InFlight {
                        ring: started.index,
                        volume: volume.clone(),
                        count: next.wrapping_sub(used),
                    }));
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            if let Some(position) = positions.get_mut(started.index) {
                *position = Some(Position::settled(next));
            }
        }
        if behind > 0 {
            tracing::warn!(volume = %volume, behind, waited_us = asked.elapsed().as_micros(), "the storage server answered a stop before the requests it took: they were waited for");
        }
        Ok(positions)
    }
}

impl Backend for VhostUserBlock {
    fn id(&self) -> u16 {
        2
    }

    fn adopt(&mut self, saved: &[u8]) -> bool {
        let (Some(sectors), Some(link)) = (saved.first_chunk::<8>(), self.link.as_ref()) else {
            return false;
        };
        let was = u64::from_le_bytes(*sectors);
        let now = link.shown.capacity();
        if was != now {
            tracing::info!(volume = %link.volume, was, now, "the block's size changed while its machine was saved");
        }
        was != now
    }

    fn class(&self) -> u32 {
        0x01_80_00
    }

    fn features(&self) -> u64 {
        self.link.as_ref().map_or(0, |link| link.features)
    }

    fn queues(&self) -> u16 {
        self.link
            .as_ref()
            .map_or(self.join.queues, |link| link.queues)
    }

    fn queue_size(&self) -> u16 {
        QUEUE_SIZE
    }

    fn read_config(&self, offset: u64, data: &mut [u8]) {
        match &self.link {
            Some(link) => link.shown.read(offset, data),
            None => data.fill(0),
        }
    }

    fn activate(&mut self, activation: Activation) -> anyhow::Result<()> {
        self.taken_up();
        let Err(first) = self.start(&activation) else {
            return Ok(());
        };
        tracing::warn!(volume = %self.volume, error = format!("{first:#}"), "the block's link is down; the block is joined to the storage server again");
        self.connect()
            .and_then(|()| self.start(&activation))
            .with_context(|| {
                format!(
                    "the block {} on {} cannot be joined again ({first:#})",
                    self.join.block, self.volume
                )
            })
    }

    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        self.taken_up();
        if let Some(in_flight) = &self.in_flight {
            return Err(in_flight.clone().into());
        }
        self.stop()
    }

    fn mend_later(&self) {
        // Off the PCI root's lock, which the driver's start holds and the
        // mend takes.
        if let Some(changes) = self.changes.clone() {
            let spawned = std::thread::Builder::new()
                .name("virtax-mend".to_owned())
                .spawn(move || changes.broken());
            if let Err(error) = spawned {
                tracing::warn!(%error, "cannot start joining a block's storage server again");
            }
        }
    }

    fn watch(&mut self, changes: Changes) {
        self.changes = Some(changes.clone());
        let Some(link) = self.link.as_mut() else {
            return;
        };
        if let Err(error) = link.watch(changes) {
            tracing::warn!(volume = %self.volume, error = format!("{error:#}"), "cannot listen for the block's changes");
        }
    }

    /// Stops the queues; the machine reset the device, so what the storage
    /// server kept in flight for it is let go: its next start asks for a
    /// new region. The storage server is asked to stop, and what it still
    /// had is waited for, once the PCI root's lock is let go.
    fn reset(&mut self) -> super::Ending {
        self.taken_up();
        let mut ending = super::Ending::default();
        match self.asking() {
            Ok(Some(asking)) => {
                let given_up = self.given_up.clone();
                ending.then(move || {
                    match asking
                        .ask()
                        .map_err(Waited::Failed)
                        .and_then(Stopping::wait)
                    {
                        Ok(_) => {}
                        Err(Waited::InFlight(in_flight)) => {
                            *given_up.lock().unwrap_or_else(PoisonError::into_inner) =
                                Some(in_flight);
                        }
                        Err(Waited::Failed(error)) => {
                            tracing::warn!(
                                error = format!("{error:#}"),
                                "cannot stop a block's queues"
                            );
                        }
                    }
                });
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(volume = %self.volume, error = format!("{error:#}"), "cannot stop a block's queues");
            }
        }
        self.region = None;
        ending
    }

    fn join(&mut self) -> anyhow::Result<()> {
        match self.link {
            Some(_) => Ok(()),
            None => self.connect(),
        }
    }

    /// Opens a new link to the storage server, waiting for it as long as it
    /// takes to come back, unless one is ready already.
    fn rejoiner(&self) -> Option<super::Rejoin> {
        let (join, ready) = (self.join.clone(), Arc::downgrade(&self.ready));
        Some(Arc::new(move |keep: &super::Keep<'_>| {
            let ready = ready.upgrade().ok_or(super::Unjoined::Gone)?;
            if ready
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some()
            {
                return Ok(());
            }
            let mut opened = Some(join.open().map_err(super::Unjoined::Failed)?);
            if keep(&mut || {
                *ready.lock().unwrap_or_else(PoisonError::into_inner) = opened.take();
            }) {
                return Ok(());
            }
            tracing::info!(volume = %join.volume, "the block was joined again as its machine came to be held: what was opened is let go, and the block is joined at the resume");
            drop(opened);
            Err(super::Unjoined::Held)
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::sync::atomic::AtomicU64;
    use std::sync::mpsc;

    use vmm_sys_util::eventfd::EventFd;
    use vmm_sys_util::sock_ctrl_msg::ScmSocket;

    use crate::vm::virtio::{Activated, Active, Interrupt};

    use super::*;

    const GET_FEATURES: u32 = 1;
    const GET_PROTOCOL_FEATURES: u32 = 15;
    const SET_BACKEND_REQ_FD: u32 = 21;
    const GET_CONFIG: u32 = 24;
    const GET_VRING_BASE: u32 = 11;
    const CONFIG_CHANGE: u32 = 2;
    const VERSION: u32 = 0x1;
    const REPLY: u32 = 0x4;
    const NEED_REPLY: u32 = 0x8;
    const PATIENT: Duration = Duration::from_secs(10);

    fn header(request: u32, flags: u32, size: usize) -> Vec<u8> {
        [request, flags, u32::try_from(size).unwrap()]
            .iter()
            .flat_map(|word| word.to_le_bytes())
            .collect()
    }

    fn word(bytes: &[u8], at: usize) -> u32 {
        u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())
    }

    fn reply(stream: &mut UnixStream, request: u32, body: &[u8]) {
        let mut message = header(request, VERSION | REPLY, body.len());
        message.extend_from_slice(body);
        stream.write_all(&message).unwrap();
    }

    fn serve(stream: UnixStream, sectors: Arc<AtomicU64>, channel: mpsc::Sender<UnixStream>) {
        serve_stopping(stream, sectors, channel, |_| (0, false));
    }

    /// A storage server's backend that answers each stop of a ring with what
    /// `stop` gives for it, hanging up right after when it also says so.
    fn serve_stopping(
        mut stream: UnixStream,
        sectors: Arc<AtomicU64>,
        channel: mpsc::Sender<UnixStream>,
        stop: impl Fn(u32) -> (u32, bool),
    ) {
        let offered = PROTOCOL_FEATURES | VERSION_1;
        let protocol = (VhostUserProtocolFeatures::CONFIG
            | VhostUserProtocolFeatures::REPLY_ACK
            | VhostUserProtocolFeatures::BACKEND_REQ)
            .bits();
        loop {
            let mut head = [0u8; 12];
            let Ok((12, file)) = stream.recv_with_fd(&mut head) else {
                return;
            };
            let (request, flags) = (word(&head, 0), word(&head, 4));
            let mut body = vec![0u8; usize::try_from(word(&head, 8)).unwrap()];
            stream.read_exact(&mut body).unwrap();
            match request {
                GET_FEATURES => reply(&mut stream, request, &offered.to_le_bytes()),
                GET_PROTOCOL_FEATURES => reply(&mut stream, request, &protocol.to_le_bytes()),
                GET_CONFIG => {
                    let mut config = body[..12].to_vec();
                    let mut space = [0u8; CONFIG_SIZE];
                    space[..8].copy_from_slice(&sectors.load(Ordering::Acquire).to_le_bytes());
                    config.extend_from_slice(&space[..usize::try_from(word(&body, 4)).unwrap()]);
                    reply(&mut stream, request, &config);
                }
                GET_VRING_BASE => {
                    let index = word(&body, 0);
                    let (base, hang_up) = stop(index);
                    let mut state = index.to_le_bytes().to_vec();
                    state.extend_from_slice(&base.to_le_bytes());
                    reply(&mut stream, request, &state);
                    if hang_up {
                        return;
                    }
                }
                SET_BACKEND_REQ_FD => {
                    let file = file.expect("the frontend gives its end of the channel");
                    channel
                        .send(UnixStream::from(std::os::fd::OwnedFd::from(file)))
                        .unwrap();
                }
                _ => {}
            }
            if flags & NEED_REPLY != 0 && request != GET_CONFIG {
                reply(&mut stream, request, &0u64.to_le_bytes());
            }
        }
    }

    #[test]
    fn a_block_the_storage_server_says_has_changed_reads_its_new_size_and_raises_the_change() {
        let sectors = Arc::new(AtomicU64::new(2048));
        let (ours, theirs) = UnixStream::pair().unwrap();
        let (giving, given) = mpsc::channel();
        let serving = std::thread::spawn({
            let sectors = sectors.clone();
            move || serve(theirs, sectors, giving)
        });
        let mut link = Link::open(ours, VolumeName::from("growing"), 4).unwrap();
        assert_eq!(link.shown.capacity(), 2048);
        let (raising, raised) = mpsc::channel();
        link.watch(Changes::new(move || raising.send(()).unwrap()))
            .unwrap();
        let mut channel = given.recv_timeout(PATIENT).unwrap();

        sectors.store(8192, Ordering::Release);
        channel
            .write_all(&header(CONFIG_CHANGE, VERSION | NEED_REPLY, 0))
            .unwrap();

        let mut answer = [0u8; 20];
        channel.read_exact(&mut answer).unwrap();
        assert_eq!(word(&answer, 0), CONFIG_CHANGE);
        assert_ne!(word(&answer, 4) & REPLY, 0);
        assert_eq!(&answer[12..], &0u64.to_le_bytes());
        raised.recv_timeout(PATIENT).unwrap();
        let mut read = [0u8; 8];
        link.shown.read(0, &mut read);
        assert_eq!(u64::from_le_bytes(read), 8192);
        let mut queues = [0u8; 2];
        link.shown.read(NUM_QUEUES as u64, &mut queues);
        assert_eq!(u16::from_le_bytes(queues), 1);

        drop(link);
        serving.join().unwrap();
    }

    #[test]
    fn a_block_shows_the_storage_server_s_configuration_with_its_own_count_of_queues() {
        let mut payload = [0u8; CONFIG_SIZE];
        payload[..8].copy_from_slice(&4096u64.to_le_bytes());
        payload[NUM_QUEUES..NUM_QUEUES + 2].copy_from_slice(&8u16.to_le_bytes());
        let shown = Shown::new(&payload, 2);
        assert_eq!(shown.capacity(), 4096);
        payload[..8].copy_from_slice(&6144u64.to_le_bytes());
        assert_eq!(shown.take(&payload), 4096);
        let mut read = [0u8; 10];
        shown.read(NUM_QUEUES as u64 - 8, &mut read);
        assert_eq!(&read[8..], &2u16.to_le_bytes());
        assert_eq!(shown.capacity(), 6144);
    }

    const USED: u64 = 0x3000;

    /// A block on a stub storage server whose ring 0 runs on `memory`, its
    /// used ring at USED, the server answering a stop with `base` and calling
    /// `answered` as it does.
    fn stopping(
        memory: &GuestMemoryMmap,
        base: u16,
        answered: impl Fn() + Send + 'static,
    ) -> (VhostUserBlock, std::thread::JoinHandle<()>) {
        stopping_then(memory, base, false, answered)
    }

    fn stopping_then(
        memory: &GuestMemoryMmap,
        base: u16,
        hang_up: bool,
        answered: impl Fn() + Send + 'static,
    ) -> (VhostUserBlock, std::thread::JoinHandle<()>) {
        let (ours, theirs) = UnixStream::pair().unwrap();
        let (giving, _given) = mpsc::channel();
        let serving = std::thread::spawn(move || {
            serve_stopping(theirs, Arc::new(AtomicU64::new(2048)), giving, |_| {
                answered();
                (u32::from(base), hang_up)
            });
        });
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut block = VhostUserBlock::pending(
            crate::storage::Storage::new(
                std::path::Path::new("/nowhere/blocks.sock"),
                runtime.handle().clone(),
            ),
            VolumeName::from("stopped"),
            virtax_machine::BlockName::from("root"),
            1,
            1,
        );
        block.link = Some(Link::open(ours, VolumeName::from("stopped"), 1).unwrap());
        block.started = vec![Started {
            index: 0,
            used: GuestAddress(USED),
            memory: memory.clone(),
        }];
        (block, serving)
    }

    fn memory_answered(answered: u16) -> GuestMemoryMmap {
        let memory = GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 0x10000)]).unwrap();
        memory.write_obj(answered, GuestAddress(USED + 2)).unwrap();
        memory
    }

    #[test]
    fn a_ring_whose_requests_are_all_answered_when_it_stops_is_saved_where_it_stopped() {
        let memory = memory_answered(5);
        let (mut block, serving) = stopping(&memory, 5, || {});
        let asked = Instant::now();
        let positions = block.stop().expect("the ring stops");
        assert_eq!(positions, vec![Some(Position::settled(5))]);
        assert!(
            asked.elapsed() < Duration::from_millis(500),
            "nothing is waited for"
        );
        drop(block);
        serving.join().unwrap();
    }

    /// A storage server that answers the stop first and the request it took
    /// after (as qemu-storage-daemon does) is waited for, so that the state
    /// saved never claims answered a request whose answer then goes nowhere.
    #[test]
    fn a_storage_server_that_answers_a_stop_before_the_request_it_took_is_waited_for() {
        let memory = memory_answered(4);
        let late = memory.clone();
        let (mut block, serving) = stopping(&memory, 5, move || {
            let late = late.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(200));
                late.write_obj(5u16, GuestAddress(USED + 2)).unwrap();
            });
        });
        let asked = Instant::now();
        let positions = block
            .stop()
            .expect("the ring stops once the request is answered");
        assert!(
            asked.elapsed() >= Duration::from_millis(200),
            "the late answer is waited for"
        );
        assert_eq!(positions, vec![Some(Position::settled(5))]);
        drop(block);
        serving.join().unwrap();
    }

    /// One that never answers what it took has its link dropped, so that it
    /// cannot answer into the machine late, and every save is refused until
    /// the block is joined again on a new session.
    #[test]
    fn a_storage_server_that_never_answers_a_request_it_took_has_its_link_dropped_and_the_save_refused()
     {
        let memory = memory_answered(3);
        let (mut block, serving) = stopping(&memory, 5, || {});
        let refused = block.quiesce().expect_err("no state that loses a write");
        let in_flight = refused
            .downcast_ref::<InFlight>()
            .expect("a refusal of its own kind");
        assert_eq!(in_flight.count, 2);
        assert_eq!(
            refused.to_string(),
            format!(
                "the storage server answered the stop of ring 0 of stopped with 2 requests still in flight, and did not answer them in {IN_FLIGHT:?}: the block is joined again before the machine's state can be taken"
            )
        );
        assert!(block.link.is_none(), "the link is dropped");
        serving
            .join()
            .expect("the storage server's session ends: it holds nothing it can answer");
        assert!(
            block
                .quiesce()
                .expect_err("refused again")
                .downcast_ref::<InFlight>()
                .is_some(),
            "and again, until a new session"
        );
    }

    /// A block the machine resets while the storage server still has a
    /// request it took asks for the stop and returns at once: the request
    /// is waited for in what the reset leaves to end, once the PCI root's
    /// lock is let go.
    #[test]
    fn a_reset_with_a_request_in_flight_waits_for_it_only_once_it_ends() {
        let memory = memory_answered(4);
        let late = memory.clone();
        let (mut block, serving) = stopping(&memory, 5, move || {
            let late = late.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(200));
                late.write_obj(5u16, GuestAddress(USED + 2)).unwrap();
            });
        });
        let asked = Instant::now();
        let ending = block.reset();
        assert!(
            asked.elapsed() < Duration::from_millis(100),
            "the reset waits for nothing in flight itself: {:?}",
            asked.elapsed()
        );
        ending.end();
        assert!(
            asked.elapsed() >= Duration::from_millis(200),
            "what the reset left to end waits for the late answer"
        );
        drop(block);
        serving.join().unwrap();
    }

    /// A storage server that answers the stop only once every request it
    /// took is answered (as ours does: it settles first), here after 300 ms:
    /// the block's reset asks nothing itself, and what it leaves to end,
    /// done once the PCI root's lock is let go, asks and waits.
    #[test]
    fn a_reset_asks_the_storage_server_to_stop_only_once_it_ends() {
        let memory = memory_answered(5);
        let (mut block, serving) = stopping(&memory, 5, || {
            std::thread::sleep(Duration::from_millis(300));
        });
        let asked = Instant::now();
        let ending = block.reset();
        assert!(
            asked.elapsed() < Duration::from_millis(100),
            "the reset asks nothing of the storage server itself: {:?}",
            asked.elapsed()
        );
        ending.end();
        assert!(
            asked.elapsed() >= Duration::from_millis(300),
            "what the reset left to end asks for the stop and waits for its answer"
        );
        assert!(block.link.is_some(), "the link stays");
        drop(block);
        serving.join().unwrap();
    }

    /// One that never answers what it took after a reset has the wait given
    /// up on off the lock, and the block takes it up as a stop given up on:
    /// its link dropped, its saves refused until a new session.
    #[test]
    fn a_reset_whose_request_is_never_answered_drops_the_link_once_it_is_taken_up() {
        let memory = memory_answered(3);
        let (mut block, serving) = stopping(&memory, 5, || {});
        let asked = Instant::now();
        let ending = block.reset();
        assert!(asked.elapsed() < Duration::from_millis(100));
        ending.end();
        let refused = block.quiesce().expect_err("no state that loses a write");
        assert!(refused.downcast_ref::<InFlight>().is_some());
        assert!(block.link.is_none(), "the link is dropped");
        serving.join().unwrap();
    }

    /// One that hangs up while its requests are waited for ends the wait at
    /// once: the block is a broken link's, going on from the used index.
    #[test]
    fn a_storage_server_that_hangs_up_while_its_requests_are_waited_for_ends_the_wait_at_once() {
        let memory = memory_answered(3);
        let (mut block, serving) = stopping_then(&memory, 5, true, || {});
        let asked = Instant::now();
        let broken = block.stop().expect_err("its session broke");
        assert!(
            asked.elapsed() < Duration::from_millis(500),
            "not waited out"
        );
        assert!(
            broken.downcast_ref::<InFlight>().is_none(),
            "a broken link's, not a refusal"
        );
        assert!(block.in_flight.is_none());
        serving.join().unwrap();
    }

    const SET_FEATURES: u32 = 2;
    const SET_MEM_TABLE: u32 = 5;
    const SET_VRING_NUM: u32 = 8;
    const GET_INFLIGHT_FD: u32 = 31;
    const SET_INFLIGHT_FD: u32 = 32;

    /// What a stub storage server was asked in one session, in order: each
    /// request, and for SET_INFLIGHT_FD the inode of the region it was given.
    type Asked = Arc<Mutex<Vec<(u32, Option<u64>)>>>;

    /// A storage server's backend that keeps its requests in flight in a
    /// region it gives (a new file for each GET_INFLIGHT_FD), and refuses
    /// every SET_INFLIGHT_FD when `refusing`.
    fn serve_inflight_refusing(stream: UnixStream, asked: Asked, refusing: bool) {
        serve_inflight_settling(stream, asked, refusing, Duration::ZERO);
    }

    /// As [`serve_inflight_refusing`], answering a ring's stop only once
    /// `settle` has passed, as ours answers it once every request it took
    /// is answered.
    fn serve_inflight_settling(
        mut stream: UnixStream,
        asked: Asked,
        refusing: bool,
        settle: Duration,
    ) {
        let offered = PROTOCOL_FEATURES | VERSION_1;
        let protocol = (VhostUserProtocolFeatures::CONFIG
            | VhostUserProtocolFeatures::REPLY_ACK
            | VhostUserProtocolFeatures::INFLIGHT_SHMFD)
            .bits();
        loop {
            let mut head = [0u8; 12];
            let Ok((12, file)) = stream.recv_with_fd(&mut head) else {
                return;
            };
            let (request, flags) = (word(&head, 0), word(&head, 4));
            let mut body = vec![0u8; usize::try_from(word(&head, 8)).unwrap()];
            stream.read_exact(&mut body).unwrap();
            let inode = file
                .as_ref()
                .map(|file| std::os::unix::fs::MetadataExt::ino(&file.metadata().unwrap()));
            asked.lock().unwrap().push((request, inode));
            match request {
                GET_FEATURES => reply(&mut stream, request, &offered.to_le_bytes()),
                GET_PROTOCOL_FEATURES => reply(&mut stream, request, &protocol.to_le_bytes()),
                GET_CONFIG => {
                    let mut config = body[..12].to_vec();
                    let mut space = [0u8; CONFIG_SIZE];
                    space[..8].copy_from_slice(&2048u64.to_le_bytes());
                    config.extend_from_slice(&space[..usize::try_from(word(&body, 4)).unwrap()]);
                    reply(&mut stream, request, &config);
                }
                GET_VRING_BASE => {
                    std::thread::sleep(settle);
                    let mut state = body[..4].to_vec();
                    state.extend_from_slice(&0u32.to_le_bytes());
                    reply(&mut stream, request, &state);
                }
                GET_INFLIGHT_FD => {
                    let region = vmm_sys_util::tempfile::TempFile::new().unwrap();
                    region.as_file().set_len(4096).unwrap();
                    let mut answer = header(request, VERSION | REPLY, body.len());
                    answer.extend_from_slice(&4096u64.to_le_bytes());
                    answer.extend_from_slice(&0u64.to_le_bytes());
                    answer.extend_from_slice(&body[16..]);
                    stream
                        .send_with_fd(&answer[..], region.as_file().as_raw_fd())
                        .unwrap();
                }
                _ => {}
            }
            if flags & NEED_REPLY != 0
                && ![GET_CONFIG, GET_VRING_BASE, GET_INFLIGHT_FD].contains(&request)
            {
                let refused = u64::from(refusing && request == SET_INFLIGHT_FD);
                reply(&mut stream, request, &refused.to_le_bytes());
            }
        }
    }

    /// The block joined to a new stub session, as after its storage server
    /// was started again: what that session is asked is in the answer.
    fn joined(block: &mut VhostUserBlock) -> (Asked, std::thread::JoinHandle<()>) {
        joined_refusing(block, false)
    }

    fn joined_refusing(
        block: &mut VhostUserBlock,
        refusing: bool,
    ) -> (Asked, std::thread::JoinHandle<()>) {
        let (ours, theirs) = UnixStream::pair().unwrap();
        let asked = Asked::default();
        let serving = std::thread::spawn({
            let asked = asked.clone();
            move || serve_inflight_refusing(theirs, asked, refusing)
        });
        block.started.clear();
        block.link = Some(Link::open(ours, VolumeName::from("kept"), 1).unwrap());
        (asked, serving)
    }

    /// What a session was asked, read once the block has let it go and the
    /// server has taken everything sent.
    fn closed(
        block: &mut VhostUserBlock,
        asked: &Asked,
        serving: std::thread::JoinHandle<()>,
    ) -> Vec<(u32, Option<u64>)> {
        block.link = None;
        serving.join().unwrap();
        asked.lock().unwrap().clone()
    }

    /// Where in what a session was asked `request` first comes.
    fn at(asked: &[(u32, Option<u64>)], request: u32) -> Option<usize> {
        asked.iter().position(|(asked, _)| *asked == request)
    }

    /// The region given to each session's SET_INFLIGHT_FD.
    fn set_region(asked: &[(u32, Option<u64>)]) -> u64 {
        asked
            .iter()
            .find(|(asked, _)| *asked == SET_INFLIGHT_FD)
            .and_then(|(_, inode)| *inode)
            .expect("the region is set, with its fd")
    }

    /// A block's storage server that keeps its requests in flight in a
    /// region is asked for it once, at the device's first start, and given
    /// that same region on every later session before any ring is set; the
    /// device reset by the machine has a new one.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn a_block_s_requests_in_flight_are_kept_across_its_storage_server_s_sessions_until_it_resets()
    {
        let vm = crate::vm::arch::machine_for_tests();
        let routes = Arc::new(
            crate::vm::interrupts::Routes::new(Arc::new(vm), Default::default()).expect("routes"),
        );
        let msix = Arc::new(crate::vm::interrupts::Msix::new(routes, 2, 0).expect("MSI-X"));
        let backing = vmm_sys_util::tempfile::TempFile::new().unwrap().into_file();
        backing.set_len(0x10000).unwrap();
        let memory = GuestMemoryMmap::from_ranges_with_files([(
            GuestAddress(0),
            0x10000,
            Some(vm_memory::FileOffset::new(backing, 0)),
        )])
        .unwrap();
        let activation = || {
            let mut queue = Queue::new(256).unwrap();
            queue.set_size(16);
            queue.set_desc_table_address(Some(0x1000), Some(0));
            queue.set_avail_ring_address(Some(0x2000), Some(0));
            queue.set_used_ring_address(Some(0x3000), Some(0));
            queue.set_ready(true);
            Activation {
                activated: Activated::AfterPause,
                memory: memory.clone(),
                features: VERSION_1,
                queues: vec![Some(Active {
                    queue,
                    kick: EventFd::new(0).unwrap(),
                    interrupt: Interrupt {
                        msix: msix.clone(),
                        vector: 0,
                    },
                })],
            }
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut block = VhostUserBlock::pending(
            crate::storage::Storage::new(
                std::path::Path::new("/nowhere/blocks.sock"),
                runtime.handle().clone(),
            ),
            VolumeName::from("kept"),
            virtax_machine::BlockName::from("root"),
            1,
            1,
        );

        let (first, serving) = joined(&mut block);
        block.start(&activation()).expect("the first start");
        let first = closed(&mut block, &first, serving);
        let (get, set) = (at(&first, GET_INFLIGHT_FD), at(&first, SET_INFLIGHT_FD));
        assert!(get.is_some(), "the region is asked for: {first:?}");
        assert!(
            get < set && set < at(&first, SET_FEATURES),
            "got, set, then the device: {first:?}"
        );
        let region = set_region(&first);
        // Keep the inode allocated through the comparison below. A filesystem
        // may reuse it as soon as reset drops the block's last descriptor.
        let _original = block.region.as_ref().unwrap().file.try_clone().unwrap();

        let (again, serving) = joined(&mut block);
        block
            .start(&activation())
            .expect("a start on the server started again");
        block.reset().end();
        let again = closed(&mut block, &again, serving);
        assert_eq!(
            at(&again, GET_INFLIGHT_FD),
            None,
            "the kept region, not a new one: {again:?}"
        );
        let set = at(&again, SET_INFLIGHT_FD);
        assert!(
            set.is_some()
                && set < at(&again, SET_FEATURES)
                && set < at(&again, SET_MEM_TABLE)
                && set < at(&again, SET_VRING_NUM),
            "the region before anything of the device: {again:?}"
        );
        assert_eq!(set_region(&again), region, "the very same region");

        let (reset, serving) = joined(&mut block);
        block
            .start(&activation())
            .expect("a start after the machine reset the device");
        let reset = closed(&mut block, &reset, serving);
        assert!(
            at(&reset, GET_INFLIGHT_FD).is_some(),
            "a new region: {reset:?}"
        );
        assert_ne!(set_region(&reset), region, "not the one before the reset");

        let (refusing, serving) = joined_refusing(&mut block, true);
        block
            .start(&activation())
            .expect("a server that refuses the region still has the block's rings");
        let refusing = closed(&mut block, &refusing, serving);
        assert!(
            at(&refusing, SET_INFLIGHT_FD) < at(&refusing, SET_VRING_NUM),
            "the rings are set after the refused region: {refusing:?}"
        );
    }

    const SET_VRING_KICK: u32 = 12;

    /// Waits until a session was asked `request` `times` times, as a
    /// request answered nothing may be read after its write returned.
    fn asked_times(asked: &Asked, request: u32, times: usize) -> bool {
        let since = Instant::now();
        while count(asked, request) < times {
            if since.elapsed() > Duration::from_secs(5) {
                return false;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        true
    }

    /// How many times a session was asked `request`.
    fn count(asked: &Asked, request: u32) -> usize {
        asked
            .lock()
            .unwrap()
            .iter()
            .filter(|(asked, _)| *asked == request)
            .count()
    }

    /// A driver that sets DRIVER_OK again without a reset (0x0B, then 0x0F)
    /// starts nothing: the device says it needs a reset, and its storage
    /// server, which answers a ring's stop only once it settled (300 ms
    /// here), is asked to stop it once the PCI root's lock is let go, the
    /// root free meanwhile. The device then goes quiet for a pause, and a
    /// reset and a start serve its ring again.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn a_driver_s_start_without_a_reset_starts_nothing_and_the_device_needs_one() {
        use crate::vm::bus::Device as _;
        use crate::vm::pci::Function as _;
        let vm = crate::vm::arch::machine_for_tests();
        let routes = Arc::new(
            crate::vm::interrupts::Routes::new(Arc::new(vm), Default::default()).expect("routes"),
        );
        let backing = vmm_sys_util::tempfile::TempFile::new().unwrap().into_file();
        backing.set_len(0x10000).unwrap();
        let memory = GuestMemoryMmap::from_ranges_with_files([(
            GuestAddress(0),
            0x10000,
            Some(vm_memory::FileOffset::new(backing, 0)),
        )])
        .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut block = VhostUserBlock::pending(
            crate::storage::Storage::new(
                std::path::Path::new("/nowhere/blocks.sock"),
                runtime.handle().clone(),
            ),
            VolumeName::from("kept"),
            virtax_machine::BlockName::from("root"),
            1,
            1,
        );
        let (ours, theirs) = UnixStream::pair().unwrap();
        let asked = Asked::default();
        let serving = std::thread::spawn({
            let asked = asked.clone();
            move || serve_inflight_settling(theirs, asked, false, Duration::from_millis(300))
        });
        block.link = Some(Link::open(ours, VolumeName::from("kept"), 1).unwrap());
        let base = 0xe000_0000;
        let mut device = super::super::Transport::new(
            super::super::Label {
                kind: crate::proto::saved::Kind::Block,
                name: String::from("root"),
            },
            Box::new(block),
            routes,
            Arc::new(super::super::Windows(vec![(base, 0x1000_0000)])),
            memory,
            base,
            0,
        )
        .expect("a transport");
        device.config_write(
            crate::vm::pci::COMMAND,
            &crate::vm::pci::COMMAND_MEMORY.to_le_bytes(),
        );
        let root = Arc::new(Mutex::new(crate::vm::pci::Root::new()));
        assert!(crate::vm::bus::lock(&root).place(1, Box::new(device)));
        let mut window = crate::vm::pci::Window {
            root: root.clone(),
            base: 0,
        };
        let status = |window: &mut crate::vm::pci::Window| {
            let mut status = [0u8];
            window.read(base + 0x14, &mut status);
            status[0]
        };
        let start = |window: &mut crate::vm::pci::Window| {
            window.write(base + 0x14, &[1 | 2]);
            window.write(base + 0x14, &[1 | 2 | 8]);
            window.write(base + 0x16, &0u16.to_le_bytes());
            window.write(base + 0x18, &16u16.to_le_bytes());
            window.write(base + 0x20, &0x1000u32.to_le_bytes());
            window.write(base + 0x24, &0u32.to_le_bytes());
            window.write(base + 0x28, &0x2000u32.to_le_bytes());
            window.write(base + 0x2c, &0u32.to_le_bytes());
            window.write(base + 0x30, &0x3000u32.to_le_bytes());
            window.write(base + 0x34, &0u32.to_le_bytes());
            window.write(base + 0x1c, &1u16.to_le_bytes());
            window.write(base + 0x14, &[1 | 2 | 8 | 4]);
        };
        start(&mut window);
        assert!(
            asked_times(&asked, SET_VRING_KICK, 1),
            "the driver's start starts the ring"
        );

        let writing = std::thread::spawn({
            let root = root.clone();
            move || {
                let mut window = crate::vm::pci::Window { root, base: 0 };
                window.write(base + 0x14, &[1 | 2 | 8]);
                window.write(base + 0x14, &[1 | 2 | 8 | 4]);
            }
        });
        let since = Instant::now();
        while count(&asked, GET_VRING_BASE) == 0 {
            assert!(
                since.elapsed() < Duration::from_secs(5),
                "the ring is asked to stop"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        let free = (0..1000).any(|_| {
            let free = root.try_lock().is_ok();
            if !free {
                std::thread::sleep(Duration::from_millis(1));
            }
            free
        });
        let written_meanwhile = writing.is_finished();
        writing.join().unwrap();
        assert!(free, "the root is free while the storage server settles");
        assert!(
            !written_meanwhile,
            "the write returns once the ring has stopped"
        );
        assert_ne!(
            status(&mut window) & 0x40,
            0,
            "the device says it needs a reset"
        );
        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(count(&asked, SET_VRING_KICK), 1, "nothing is started");
        assert_eq!(count(&asked, GET_VRING_BASE), 1, "the ring is stopped once");
        crate::vm::bus::lock(&root)
            .quiesce()
            .expect("the device goes quiet for a pause");
        crate::vm::bus::lock(&root).thaw();

        window.write(base + 0x14, &[0]);
        start(&mut window);
        assert_eq!(status(&mut window) & 0x40, 0, "reset, it needs nothing");
        assert!(
            asked_times(&asked, SET_VRING_KICK, 2),
            "a reset and a start serve the ring again: {:?}",
            asked.lock().unwrap()
        );
        drop(window);
        drop(root);
        serving.join().unwrap();
    }
}
