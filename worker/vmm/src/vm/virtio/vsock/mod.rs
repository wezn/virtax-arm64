mod connections;
mod gamecast;
mod gpu;
mod packet;

use std::io;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::thread::JoinHandle;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use virtio_queue::desc::split::Descriptor;
use virtio_queue::{Queue, QueueOwnedT, QueueT};
use vm_memory::{Address, Bytes, GuestMemory, GuestMemoryMmap};
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use super::ring::{self, Stop};
use super::{Activated, Activation, Active, Backend, Ending, Position, Positions, VERSION_1};
use crate::vm::bus::lock;
use connections::{Connections, Key, MOST_PAYLOAD};
use packet::{GUEST_CID, HEADER, Header};

const QUEUE_SIZE: u16 = 256;
const QUEUES: usize = 3;
const TRANSPORT_RESET: u32 = 0;
const CONNECTING: Duration = Duration::from_secs(5);
/// How long a connection waits for the machine to listen while it has never
/// listened yet, as when it is still booting.
const COMING_UP: Duration = Duration::from_secs(10);
/// How often a connection is tried again while the machine comes up and
/// gives no sign, as a machine whose init does not say that it listens.
const GUARD: Duration = Duration::from_millis(50);

struct Shared {
    connections: Mutex<Connections>,
    wake: EventFd,
    listened: std::sync::atomic::AtomicBool,
}

impl Shared {
    fn signal(&self) {
        if let Err(error) = self.wake.write(1) {
            tracing::warn!(%error, "cannot wake the vsock device");
        }
    }
}

struct Worker {
    stop: Stop,
    thread: JoinHandle<Vec<Option<Queue>>>,
}

pub struct Vsock {
    shared: Arc<Shared>,
    worker: Option<Worker>,
    gpu: Option<tokio::sync::mpsc::Sender<Stream>>,
    _gamecast: Option<gamecast::Bridge>,
}

impl Vsock {
    pub fn new() -> io::Result<Self> {
        let gpu = std::env::var_os("VIRTAX_GPU_SOCKET")
            .map(|path| gpu::bridge(path.into()))
            .transpose()?;
        let mut connections = Connections::default();
        if gpu.is_some() {
            connections.enable_gpu();
        }
        let shared = Arc::new(Shared {
            connections: Mutex::new(connections),
            wake: EventFd::new(EFD_NONBLOCK)?,
            listened: std::sync::atomic::AtomicBool::new(false),
        });
        Ok(Self {
            gpu,
            _gamecast: gamecast::Bridge::configured(Connector {
                shared: shared.clone(),
            })?,
            shared,
            worker: None,
        })
    }

    pub fn connector(&self) -> Connector {
        Connector {
            shared: self.shared.clone(),
        }
    }

    fn halt(&mut self) -> anyhow::Result<Vec<Option<Queue>>> {
        let Some(worker) = self.worker.take() else {
            return Ok(Vec::new());
        };
        worker.stop.set();
        worker
            .thread
            .join()
            .map_err(|_| anyhow::anyhow!("the vsock device's thread panicked"))
    }
}

impl Backend for Vsock {
    fn id(&self) -> u16 {
        19
    }

    fn class(&self) -> u32 {
        0x07_80_00
    }

    fn features(&self) -> u64 {
        VERSION_1
    }

    fn queues(&self) -> u16 {
        QUEUES as u16
    }

    fn queue_size(&self) -> u16 {
        QUEUE_SIZE
    }

    fn read_config(&self, offset: u64, data: &mut [u8]) {
        let config = GUEST_CID.to_le_bytes();
        for (index, byte) in data.iter_mut().enumerate() {
            *byte = usize::try_from(offset)
                .ok()
                .and_then(|offset| config.get(offset + index))
                .copied()
                .unwrap_or(0);
        }
    }

    fn activate(&mut self, activation: Activation) -> anyhow::Result<()> {
        self.halt()?;
        {
            let mut connections = lock(&self.shared.connections);
            if activation.activated != Activated::AfterPause {
                connections.reset();
            }
            connections.ready();
        }
        let stop = Stop::new()?;
        let mut queues = activation.queues.into_iter();
        let mut take = || queues.next().flatten();
        let device = Device {
            gpu: self.gpu.clone(),
            memory: activation.memory,
            rx: take(),
            tx: take(),
            event: take(),
            shared: self.shared.clone(),
            stop: stop.clone(),
            announce: match activation.activated {
                Activated::FromState => Announce::TransportReset,
                Activated::ByDriver | Activated::AfterPause => Announce::Nothing,
            },
            taking: Taking::Open,
            owed: Owed::default(),
        };
        let thread = std::thread::Builder::new()
            .name("virtax-vsock".into())
            .spawn(move || device.run())?;
        self.worker = Some(Worker { stop, thread });
        Ok(())
    }

    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        let queues = self.halt()?;
        let mut positions: Positions = queues
            .iter()
            .map(|queue| queue.as_ref().map(Position::of))
            .collect();
        positions.resize(QUEUES, None);
        Ok(positions)
    }

    fn save_more(&self, device: &mut crate::proto::saved::Device) {
        device.next_port = lock(&self.shared.connections).next_port();
    }

    fn restore_more(&mut self, device: &crate::proto::saved::Device) -> anyhow::Result<()> {
        lock(&self.shared.connections).continue_from(device.next_port);
        Ok(())
    }

    fn reset(&mut self) -> Ending {
        let mut ending = Ending::default();
        if let Some(worker) = self.worker.take() {
            worker.stop.set();
            ending.join(worker.thread);
        }
        lock(&self.shared.connections).reset();
        ending
    }
}

impl Drop for Vsock {
    fn drop(&mut self) {
        Backend::reset(self).end();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Announce {
    Nothing,
    TransportReset,
    Awaiting {
        since: std::time::Instant,
        refilled: std::num::Wrapping<u16>,
    },
}

const HANDLED_PATIENCE: std::time::Duration = std::time::Duration::from_secs(1);

struct Device {
    gpu: Option<tokio::sync::mpsc::Sender<Stream>>,
    memory: GuestMemoryMmap,
    rx: Option<Active>,
    tx: Option<Active>,
    event: Option<Active>,
    shared: Arc<Shared>,
    stop: Stop,
    announce: Announce,
    taking: Taking,
    owed: Owed,
}

/// The buffers a queue's passes used that the machine has not been told of
/// yet: told by the first pass that ends without spending its budget, or as
/// the device stops, so that none is used untold.
#[derive(Default)]
struct Owed {
    tx: bool,
    rx: bool,
}

/// Tells the machine of what `active`'s passes used, once a pass ends with
/// nothing left to take now: `used` by this pass, `spent` if it ended on its
/// budget.
fn tell(memory: &GuestMemoryMmap, active: &mut Active, owed: &mut bool, used: bool, spent: bool) {
    if tells(owed, used, spent) {
        interrupt(memory, active);
    }
}

/// Whether a pass that `used` buffers, and ended on its budget if `spent`,
/// tells the machine now of what is `owed` (which it then no longer is).
fn tells(owed: &mut bool, used: bool, spent: bool) -> bool {
    *owed |= used;
    let now = *owed && !spent;
    if now {
        *owed = false;
    }
    now
}

fn pollfd(fd: &impl AsRawFd) -> libc::pollfd {
    libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    }
}

fn interrupt(memory: &GuestMemoryMmap, active: &mut Active) {
    if active.queue.needs_notification(memory).unwrap_or(true) {
        active.interrupt.trigger();
    }
}

impl Device {
    fn run(mut self) -> Vec<Option<Queue>> {
        loop {
            match self.serve() {
                Ok(true) if !self.stop.is_set() => continue,
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(%error, "the vsock device failed");
                    break;
                }
            }
            let mut polled = vec![
                libc::pollfd {
                    fd: self.stop.fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
                pollfd(&self.shared.wake),
            ];
            polled.extend(
                [&self.rx, &self.tx, &self.event]
                    .into_iter()
                    .flatten()
                    .map(|active| pollfd(&active.kick)),
            );
            let count = libc::nfds_t::try_from(polled.len()).unwrap_or(2);
            let announcing = match self.announce {
                Announce::Nothing => None,
                Announce::TransportReset | Announce::Awaiting { .. } => Some(50),
            };
            let lapsing = lock(&self.shared.connections)
                .reset_lapsed()
                .map(|left| i32::try_from(left.as_millis() + 1).unwrap_or(i32::MAX));
            let wait = match (announcing, lapsing) {
                (Some(announcing), Some(lapsing)) => announcing.min(lapsing),
                (wait, None) | (None, wait) => wait.unwrap_or(-1),
            };
            // SAFETY: polled is a valid array of count pollfd that outlives the call.
            let ready = unsafe { libc::poll(polled.as_mut_ptr(), count, wait) };
            if ready < 0 {
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
            if polled[0].revents != 0 {
                break;
            }
            let _ = self.shared.wake.read();
            for active in [&self.rx, &self.tx, &self.event].into_iter().flatten() {
                let _ = active.kick.read();
            }
        }
        self.tell_owed();
        [self.rx, self.tx, self.event]
            .into_iter()
            .map(|active| active.map(|active| active.queue))
            .collect()
    }

    /// Stopped with buffers used and not yet told of: told now, so that a
    /// device set going again owes nothing it does not know of.
    fn tell_owed(&mut self) {
        let memory = &self.memory;
        for (active, owed) in [
            (&mut self.tx, &mut self.owed.tx),
            (&mut self.rx, &mut self.owed.rx),
        ] {
            if let Some(active) = active {
                tell(memory, active, owed, false, false);
            }
        }
    }

    /// Serves the device's queues for one pass: whether a pass spent its
    /// budget, with requests maybe left for the next.
    fn serve(&mut self) -> Result<bool, virtio_queue::Error> {
        let memory = &self.memory;
        let mut spent = false;
        if let Some(tx) = &mut self.tx {
            let (used, more, taking) = transmitted(
                memory,
                &mut tx.queue,
                &self.shared.connections,
                self.taking,
                &self.stop,
            )?;
            self.taking = taking;
            spent |= more;
            // A pass that spent its budget goes around again at once: what it
            // used is told by the first pass that does not.
            tell(memory, tx, &mut self.owed.tx, used, more);
        }
        if let Some(gpu) = &self.gpu {
            // Drop the lock before constructing/dropping a Stream. Its Drop
            // implementation takes the same mutex when a channel is full.
            let incoming = lock(&self.shared.connections).gpu_requests();
            for key in incoming {
                let _ = gpu.try_send(Stream {
                    shared: self.shared.clone(),
                    key,
                });
            }
        }
        if self.announce == Announce::TransportReset
            && let Some(event) = &mut self.event
        {
            let before = event
                .queue
                .avail_idx(memory, std::sync::atomic::Ordering::Acquire)?;
            if announced(memory, &mut event.queue)? {
                self.announce = Announce::Awaiting {
                    since: std::time::Instant::now(),
                    refilled: before,
                };
                event.interrupt.trigger();
            }
        }
        if let Announce::Awaiting { since, refilled } = self.announce {
            let now = match &self.event {
                Some(event) => event
                    .queue
                    .avail_idx(memory, std::sync::atomic::Ordering::Acquire)?,
                None => refilled + std::num::Wrapping(1),
            };
            if now != refilled {
                tracing::debug!(took = ?since.elapsed(), "the machine has dropped its connections from before");
                self.announce = Announce::Nothing;
            } else if since.elapsed() < HANDLED_PATIENCE {
                if let Some(event) = &self.event {
                    event.interrupt.trigger();
                }
            } else {
                tracing::warn!(
                    "the machine did not say it dropped its connections from before; going on"
                );
                self.announce = Announce::Nothing;
            }
        }
        if self.announce == Announce::Nothing
            && let Some(rx) = &mut self.rx
        {
            let stopped = self.taking == Taking::Stopped;
            let (used, more, taking) =
                received(memory, &mut rx.queue, &self.shared.connections, &self.stop)?;
            self.taking = taking;
            spent |= more;
            tell(memory, rx, &mut self.owed.rx, used, more);
            if stopped
                && taking == Taking::Open
                && let Some(tx) = &mut self.tx
            {
                let (used, more, taking) = transmitted(
                    memory,
                    &mut tx.queue,
                    &self.shared.connections,
                    taking,
                    &self.stop,
                )?;
                self.taking = taking;
                spent |= more;
                tell(memory, tx, &mut self.owed.tx, used, more);
            }
        }
        Ok(spent)
    }
}

fn gather<'a, M: GuestMemory>(
    memory: &M,
    descriptors: &[Descriptor],
    into: &'a mut [u8],
) -> &'a [u8] {
    let mut got = 0;
    for descriptor in descriptors
        .iter()
        .filter(|descriptor| !descriptor.is_write_only())
    {
        let length = usize::try_from(descriptor.len())
            .unwrap_or(usize::MAX)
            .min(into.len() - got);
        if memory
            .read_slice(&mut into[got..got + length], descriptor.addr())
            .is_err()
        {
            break;
        }
        got += length;
        if got == into.len() {
            break;
        }
    }
    &into[..got]
}

fn scatter<M: GuestMemory>(memory: &M, descriptors: &[Descriptor], parts: &[&[u8]]) -> usize {
    let mut parts = parts.iter().copied().filter(|part| !part.is_empty());
    let mut rest = parts.next().unwrap_or_default();
    let mut written = 0;
    for descriptor in descriptors
        .iter()
        .filter(|descriptor| descriptor.is_write_only())
    {
        let mut at = descriptor.addr();
        let mut room = usize::try_from(descriptor.len()).unwrap_or(usize::MAX);
        while room > 0 && !rest.is_empty() {
            let length = room.min(rest.len());
            if memory.write_slice(&rest[..length], at).is_err() {
                return written;
            }
            written += length;
            room -= length;
            rest = &rest[length..];
            let Some(next) = u64::try_from(length)
                .ok()
                .and_then(|length| at.checked_add(length))
            else {
                return written;
            };
            at = next;
            if rest.is_empty() {
                rest = parts.next().unwrap_or_default();
            }
        }
        if rest.is_empty() {
            break;
        }
    }
    written
}

fn room(descriptors: &[Descriptor]) -> usize {
    descriptors
        .iter()
        .filter(|descriptor| descriptor.is_write_only())
        .map(|descriptor| usize::try_from(descriptor.len()).unwrap_or(0))
        .sum()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Taking {
    Open,
    Stopped,
}

/// Takes what the machine sent for one pass, from `taking` as the pass
/// before left it: whether buffers were used, whether the pass spent its
/// budget, and whether the connections take more.
fn transmitted<M: GuestMemory>(
    memory: &M,
    queue: &mut Queue,
    connections: &Mutex<Connections>,
    taking: Taking,
    stop: &Stop,
) -> Result<(bool, bool, Taking), virtio_queue::Error> {
    let mut used = false;
    let mut buffer = Vec::new();
    if !ring::reachable(queue, memory) {
        return Ok((false, false, taking));
    }
    let owed = usize::from(QUEUE_SIZE);
    let mut more = taking == Taking::Open;
    let mut pass = ring::Pass::budgeted(stop, queue);
    while more && let Some(chain) = pass.next(queue, memory) {
        let head = chain.head_index();
        let Some(descriptors) = ring::parts(chain, queue.size()) else {
            ring::wrong(
                queue,
                "a request links more parts than the queue has places",
            );
            return Ok((used, false, taking_of(more)));
        };
        if buffer.is_empty() {
            buffer = vec![0; HEADER + MOST_PAYLOAD];
        }
        let bytes = gather(memory, &descriptors, &mut buffer);
        match Header::parse(bytes) {
            Some(header) => {
                // All that came after the header: the connections judge it
                // against the length the header says.
                let mut connections = lock(connections);
                connections.receive(&header, &bytes[HEADER..]);
                more = connections.takes_more(owed);
            }
            None => tracing::debug!("a vsock packet too short for its header"),
        }
        queue.add_used(memory, head, 0)?;
        used = true;
    }
    Ok((used, pass.spent(), taking_of(more)))
}

fn taking_of(more: bool) -> Taking {
    match more {
        true => Taking::Open,
        false => Taking::Stopped,
    }
}

/// Gives the machine what waits for it, for one pass: whether buffers were
/// used, whether the pass spent its budget, and whether the connections take
/// more.
fn received<M: GuestMemory>(
    memory: &M,
    queue: &mut Queue,
    connections: &Mutex<Connections>,
    stop: &Stop,
) -> Result<(bool, bool, Taking), virtio_queue::Error> {
    let mut used = false;
    let mut connections = lock(connections);
    let taking = |connections: &Connections| match connections.takes_more(usize::from(QUEUE_SIZE)) {
        true => Taking::Open,
        false => Taking::Stopped,
    };
    if !ring::reachable(queue, memory) {
        return Ok((false, false, taking(&connections)));
    }
    let mut pass = ring::Pass::budgeted(stop, queue);
    while let Some(chain) = pass.next(queue, memory) {
        let head = chain.head_index();
        let Some(descriptors) = ring::parts(chain, queue.size()) else {
            ring::wrong(
                queue,
                "a request links more parts than the queue has places",
            );
            return Ok((used, false, taking(&connections)));
        };
        let Some(payload_room) = room(&descriptors).checked_sub(HEADER) else {
            tracing::debug!("a vsock receive buffer too small for a header");
            queue.add_used(memory, head, 0)?;
            used = true;
            continue;
        };
        let Some((header, payload)) = connections.next(payload_room) else {
            queue.go_to_previous_position();
            break;
        };
        let written = scatter(memory, &descriptors, &[&header.bytes(), &payload]);
        queue.add_used(memory, head, u32::try_from(written).unwrap_or(u32::MAX))?;
        used = true;
    }
    Ok((used, pass.spent(), taking(&connections)))
}

fn announced<M: GuestMemory>(memory: &M, queue: &mut Queue) -> Result<bool, virtio_queue::Error> {
    if !ring::reachable(queue, memory) {
        return Ok(false);
    }
    let Some(chain) = queue.pop_descriptor_chain(memory) else {
        return Ok(false);
    };
    let head = chain.head_index();
    let Some(descriptors) = ring::parts(chain, queue.size()) else {
        ring::wrong(
            queue,
            "a request links more parts than the queue has places",
        );
        return Ok(false);
    };
    let written = scatter(memory, &descriptors, &[&TRANSPORT_RESET.to_le_bytes()]);
    queue.add_used(memory, head, u32::try_from(written).unwrap_or(0))?;
    Ok(true)
}

#[derive(Clone)]
pub struct Connector {
    shared: Arc<Shared>,
}

impl Connector {
    /// Connects to `port` in the machine. While the machine has never
    /// listened, as when it is still coming up, a refused connection is tried
    /// again the moment the machine gives a sign, at the latest after
    /// [`GUARD`], for [`COMING_UP`]; once it has listened, a refusal is
    /// final at once.
    pub async fn connect_when_listening(&self, port: u32) -> io::Result<Stream> {
        self.connect_within(port, GUARD).await
    }

    async fn connect_within(&self, port: u32, guard: Duration) -> io::Result<Stream> {
        use std::sync::atomic::Ordering;
        let started = tokio::time::Instant::now();
        let mut signs = lock(&self.shared.connections).signs();
        loop {
            signs.mark_unchanged();
            match self.connect(port).await {
                Ok(stream) => {
                    self.shared.listened.store(true, Ordering::Relaxed);
                    return Ok(stream);
                }
                Err(error)
                    if !self.shared.listened.load(Ordering::Relaxed)
                        && started.elapsed() < COMING_UP
                        && matches!(
                            error.kind(),
                            io::ErrorKind::NotConnected | io::ErrorKind::ConnectionRefused
                        ) =>
                {
                    tokio::select! {
                        _ = signs.changed() => {}
                        () = tokio::time::sleep(guard) => {}
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub async fn connect(&self, port: u32) -> io::Result<Stream> {
        let key = lock(&self.shared.connections).connect(port)?;
        self.shared.signal();
        let stream = Stream {
            shared: self.shared.clone(),
            key,
        };
        let connected = std::future::poll_fn(|context| {
            lock(&self.shared.connections).poll_connected(key, context)
        });
        tokio::time::timeout(CONNECTING, connected)
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "the machine did not answer the connection",
                )
            })??;
        Ok(stream)
    }
}

pub struct Stream {
    shared: Arc<Shared>,
    key: Key,
}

impl Stream {
    fn with<T>(&self, work: impl FnOnce(&mut Connections, Key) -> Poll<T>) -> Poll<T> {
        let polled = work(&mut lock(&self.shared.connections), self.key);
        if polled.is_ready() {
            self.shared.signal();
        }
        polled
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.with(|connections, key| connections.poll_read(key, context, buffer))
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.with(|connections, key| connections.poll_write(key, context, data))
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.with(|connections, key| connections.poll_flush(key, context))
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        let polled = self.with(|connections, key| connections.poll_shutdown(key, context));
        if polled.is_pending() {
            self.shared.signal();
        }
        polled
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        lock(&self.shared.connections).release(self.key);
        self.shared.signal();
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

    use prost::Message;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, WriteHalf};
    use tokio::sync::mpsc;
    use tokio_stream::StreamExt;
    use tokio_stream::wrappers::ReceiverStream;
    use tonic::metadata::MetadataValue;
    use virtax_init_proto::init::root_server::{Root, RootServer};
    use virtax_init_proto::init::{ReplaceAnswer, ReplaceRequest, WhichAnswer, WhichRequest};

    use super::packet::{HOST_CID, Op, SHUTDOWN_SEND, STREAM};
    use super::*;
    use crate::call::{self, PORT};
    use crate::proto::{CallRequest, Characters};

    const LIBRARY: &str = "0123abcd";

    trait MessageBytes {
        fn bytes(&self) -> Vec<u8>;
    }

    impl<T: Message> MessageBytes for T {
        fn bytes(&self) -> Vec<u8> {
            self.encode_to_vec()
        }
    }

    struct Answering;

    #[tonic::async_trait]
    impl Root for Answering {
        async fn which(
            &self,
            _request: tonic::Request<WhichRequest>,
        ) -> Result<tonic::Response<WhichAnswer>, tonic::Status> {
            Ok(tonic::Response::new(WhichAnswer {
                library: LIBRARY.into(),
            }))
        }

        async fn replace(
            &self,
            request: tonic::Request<ReplaceRequest>,
        ) -> Result<tonic::Response<ReplaceAnswer>, tonic::Status> {
            let mut status = tonic::Status::with_details(
                tonic::Code::NotFound,
                format!("no library {}", request.into_inner().library),
                bytes::Bytes::from_static(b"details as they were"),
            );
            status
                .metadata_mut()
                .insert("x-virtax-why", MetadataValue::from_static("testing"));
            Err(status)
        }
    }

    fn from_guest(key: Key, op: Op, flags: u32, len: usize, forwarded: u32) -> Header {
        Header {
            src_cid: GUEST_CID,
            dst_cid: HOST_CID,
            src_port: key.guest,
            dst_port: key.host,
            len: u32::try_from(len).expect("a small packet"),
            kind: STREAM,
            op: op as u16,
            flags,
            buf_alloc: 1 << 20,
            fwd_cnt: forwarded,
        }
    }

    struct Accepted {
        writing: WriteHalf<DuplexStream>,
        forwarded: Arc<AtomicU32>,
    }

    async fn machine(shared: Arc<Shared>, serving: mpsc::Sender<Result<DuplexStream, io::Error>>) {
        machine_listening(shared, serving, Arc::new(AtomicBool::new(true))).await;
    }

    async fn machine_listening(
        shared: Arc<Shared>,
        serving: mpsc::Sender<Result<DuplexStream, io::Error>>,
        listening: Arc<AtomicBool>,
    ) {
        let mut accepted: HashMap<Key, Accepted> = HashMap::new();
        loop {
            let packets: Vec<_> = {
                let mut connections = lock(&shared.connections);
                std::iter::from_fn(|| connections.next(4096)).collect()
            };
            for (header, payload) in packets {
                let key = Key {
                    host: header.src_port,
                    guest: header.dst_port,
                };
                let answer = |op: Op, forwarded: u32| {
                    lock(&shared.connections).receive(&from_guest(key, op, 0, 0, forwarded), &[]);
                };
                match Op::try_from(header.op).expect("a known op") {
                    Op::Request if key.guest == PORT && listening.load(Ordering::Relaxed) => {
                        let (theirs, ours) = tokio::io::duplex(1 << 20);
                        let (mut reading, writing) = tokio::io::split(ours);
                        let forwarded = Arc::new(AtomicU32::new(0));
                        accepted.insert(
                            key,
                            Accepted {
                                writing,
                                forwarded: forwarded.clone(),
                            },
                        );
                        answer(Op::Response, 0);
                        serving.send(Ok(theirs)).await.expect("the server runs");
                        let shared = shared.clone();
                        tokio::spawn(async move {
                            let mut bytes = vec![0; 4096];
                            while let Ok(length) = reading.read(&mut bytes).await
                                && length > 0
                            {
                                let header = from_guest(
                                    key,
                                    Op::Rw,
                                    0,
                                    length,
                                    forwarded.load(Ordering::Relaxed),
                                );
                                lock(&shared.connections).receive(&header, &bytes[..length]);
                            }
                            let header = from_guest(key, Op::Shutdown, SHUTDOWN_SEND, 0, 0);
                            lock(&shared.connections).receive(&header, &[]);
                        });
                    }
                    Op::Request => answer(Op::Rst, 0),
                    Op::Rw => {
                        let Some(accepted) = accepted.get_mut(&key) else {
                            continue;
                        };
                        accepted
                            .writing
                            .write_all(&payload)
                            .await
                            .expect("the server reads");
                        let length = u32::try_from(payload.len()).expect("a small packet");
                        accepted.forwarded.fetch_add(length, Ordering::Relaxed);
                    }
                    Op::CreditRequest => {
                        let forwarded = accepted
                            .get(&key)
                            .map_or(0, |accepted| accepted.forwarded.load(Ordering::Relaxed));
                        answer(Op::CreditUpdate, forwarded);
                    }
                    Op::Shutdown => {
                        if let Some(mut accepted) = accepted.remove(&key) {
                            let _ = accepted.writing.shutdown().await;
                        }
                        answer(Op::Rst, 0);
                    }
                    Op::Rst => {
                        accepted.remove(&key);
                    }
                    Op::Response | Op::CreditUpdate => {}
                }
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn started() -> Vsock {
        let vsock = Vsock::new().expect("an eventfd");
        lock(&vsock.shared.connections).ready();
        let (serving, incoming) = mpsc::channel(4);
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(RootServer::new(Answering))
                .serve_with_incoming(ReceiverStream::new(incoming)),
        );
        tokio::spawn(machine(vsock.shared.clone(), serving));
        vsock
    }

    fn coming_up() -> (Vsock, Arc<AtomicBool>) {
        let vsock = Vsock::new().expect("an eventfd");
        let listening = Arc::new(AtomicBool::new(false));
        let (serving, incoming) = mpsc::channel(4);
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(RootServer::new(Answering))
                .serve_with_incoming(ReceiverStream::new(incoming)),
        );
        tokio::spawn(machine_listening(
            vsock.shared.clone(),
            serving,
            listening.clone(),
        ));
        (vsock, listening)
    }

    fn knock(vsock: &Vsock) {
        let key = Key {
            host: PORT,
            guest: 50_000,
        };
        lock(&vsock.shared.connections).receive(&from_guest(key, Op::Request, 0, 0, 0), &[]);
    }

    const LONG: Duration = Duration::from_secs(30);

    #[tokio::test]
    async fn a_connection_asked_while_the_machine_comes_up_is_made_the_moment_init_knocks() {
        let (vsock, listening) = coming_up();
        let connector = vsock.connector();
        let connecting = tokio::spawn(async move { connector.connect_within(PORT, LONG).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        lock(&vsock.shared.connections).ready();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!connecting.is_finished(), "nothing listens yet");
        listening.store(true, Ordering::Relaxed);
        let knocked = std::time::Instant::now();
        knock(&vsock);
        tokio::time::timeout(Duration::from_secs(2), connecting)
            .await
            .expect("the knock, not the guard, makes the connection")
            .expect("the task ends")
            .expect("the connection is made");
        assert!(knocked.elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn a_machine_that_never_knocks_is_connected_to_within_the_guard() {
        let (vsock, listening) = coming_up();
        lock(&vsock.shared.connections).ready();
        let connector = vsock.connector();
        let connecting = tokio::spawn(async move {
            connector
                .connect_within(PORT, Duration::from_millis(50))
                .await
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!connecting.is_finished(), "nothing listens yet");
        listening.store(true, Ordering::Relaxed);
        tokio::time::timeout(Duration::from_secs(2), connecting)
            .await
            .expect("the guard tries again")
            .expect("the task ends")
            .expect("the connection is made");
    }

    #[tokio::test]
    async fn once_the_machine_has_listened_a_refusal_is_final_at_once() {
        let (vsock, listening) = coming_up();
        lock(&vsock.shared.connections).ready();
        listening.store(true, Ordering::Relaxed);
        let connector = vsock.connector();
        drop(
            connector
                .connect_within(PORT, LONG)
                .await
                .expect("the machine listens"),
        );
        listening.store(false, Ordering::Relaxed);
        let refused =
            tokio::time::timeout(Duration::from_secs(2), connector.connect_within(PORT, LONG))
                .await
                .expect("a machine that listened is not waited for");
        assert_eq!(
            refused.err().map(|error| error.kind()),
            Some(io::ErrorKind::ConnectionRefused)
        );
    }

    fn calling(
        method: &str,
        said: &dyn MessageBytes,
    ) -> impl tokio_stream::Stream<Item = Result<CallRequest, tonic::Status>> + use<> {
        tokio_stream::iter([Ok(CallRequest {
            method: method.into(),
            said: Some(Characters {
                bytes: said.bytes(),
            }),
        })])
    }

    #[tokio::test]
    async fn a_call_reaches_the_machine_and_its_answer_comes_back() {
        let vsock = started();
        let channel = call::channel(vsock.connector(), call::running()).channel();
        for _ in 0..3 {
            let answers: Vec<_> = call::call(
                channel.clone(),
                calling("/virtax.init.Root/Which", &WhichRequest {}),
            )
            .await
            .expect("the machine answers")
            .into_inner()
            .collect()
            .await;
            let [Ok(answer)] = answers.as_slice() else {
                panic!("one answer, not {answers:?}");
            };
            assert_eq!(
                WhichAnswer::decode(answer.bytes.as_slice()).expect("an answer to which"),
                WhichAnswer {
                    library: LIBRARY.into()
                }
            );
        }
    }

    #[tokio::test]
    async fn the_machines_failure_comes_back_untouched() {
        let vsock = started();
        let channel = call::channel(vsock.connector(), call::running()).channel();
        let failed = match call::call(
            channel,
            calling(
                "/virtax.init.Root/Replace",
                &ReplaceRequest {
                    library: "next".into(),
                },
            ),
        )
        .await
        {
            Err(status) => status,
            Ok(answer) => {
                let answers: Vec<_> = answer.into_inner().collect().await;
                let [Err(status)] = answers.as_slice() else {
                    panic!("a failure, not {answers:?}");
                };
                status.clone()
            }
        };
        assert_eq!(failed.code(), tonic::Code::NotFound);
        assert_eq!(failed.message(), "no library next");
        assert_eq!(failed.details(), b"details as they were");
        assert_eq!(
            failed
                .metadata()
                .get("x-virtax-why")
                .map(|value| value.to_str().ok()),
            Some(Some("testing"))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_to_a_machine_without_a_driver_is_unavailable() {
        let vsock = Vsock::new().expect("an eventfd");
        let channel = call::channel(vsock.connector(), call::running()).channel();
        let failed = call::call(
            channel,
            calling("/virtax.init.Root/Which", &WhichRequest {}),
        )
        .await
        .err()
        .map(|status| status.code());
        assert_eq!(failed, Some(tonic::Code::Unavailable));
    }

    #[tokio::test]
    async fn a_port_nothing_listens_on_is_refused() {
        let vsock = started();
        let refused = vsock
            .connector()
            .connect(PORT + 1)
            .await
            .err()
            .map(|error| error.kind());
        assert_eq!(refused, Some(io::ErrorKind::ConnectionRefused));
    }

    /// The guest is told of every buffer the device used, however the
    /// device's passes fall: here a pass that fills every buffer the ring
    /// holds, while the guest gives it more, ends on its budget, and the next
    /// finds nothing more to give.
    mod told {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::{Duration, Instant};

        use virtio_queue::{Queue, QueueT};
        use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};
        use vmm_sys_util::eventfd::EventFd;

        use super::super::packet::{GUEST_CID, HOST_CID, Header, Op, STREAM};
        use super::super::{Activated, Activation, Active, Backend, VERSION_1, Vsock, lock};
        use crate::vm::virtio::Interrupt;

        const SIZE: u16 = 16;
        const TABLE: u64 = 0x1000;
        const AVAILABLE: u64 = 0x2000;
        const USED: u64 = 0x3000;
        const BUFFERS: u64 = 0x10000;
        const ANSWERS: u16 = 16;

        /// Whether vector 0 of `msix` was raised: with the table not enabled,
        /// a raised vector is held pending.
        fn raised(msix: &crate::vm::interrupts::Msix) -> bool {
            let mut bits = [0u8; 8];
            msix.read_pending(0, &mut bits);
            bits[0] & 1 != 0
        }

        /// One round: the host owes the guest `ANSWERS` answers, the guest
        /// keeps its receive ring full; once every answer is in a buffer and
        /// the device is idle (or, when `stopped`, stopped at once, then set
        /// going again from where it stopped as it says), whether the guest
        /// was told.
        fn told_once_all_received(stopped: Option<Activated>) -> bool {
            let vm = crate::vm::arch::machine_for_tests();
            let routes = Arc::new(
                crate::vm::interrupts::Routes::new(Arc::new(vm), Default::default())
                    .expect("routes"),
            );
            let msix = Arc::new(crate::vm::interrupts::Msix::new(routes, 3, 0).expect("MSI-X"));
            let memory =
                GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x80_0000)]).unwrap();
            for index in 0..u64::from(SIZE) {
                let place = GuestAddress(TABLE + index * 16);
                memory.write_obj(BUFFERS + index * 0x1000, place).unwrap();
                memory.write_obj(256u32, GuestAddress(place.0 + 8)).unwrap();
                memory.write_obj(2u16, GuestAddress(place.0 + 12)).unwrap();
            }
            let mut queue = Queue::new(SIZE).unwrap();
            queue.set_desc_table_address(Some(TABLE as u32), Some(0));
            queue.set_avail_ring_address(Some(AVAILABLE as u32), Some(0));
            queue.set_used_ring_address(Some(USED as u32), Some(0));
            queue.set_ready(true);
            let kick = EventFd::new(vmm_sys_util::eventfd::EFD_NONBLOCK).unwrap();
            let kicking = kick.try_clone().unwrap();
            let mut vsock = Vsock::new().unwrap();
            vsock
                .activate(Activation {
                    activated: Activated::ByDriver,
                    memory: memory.clone(),
                    features: VERSION_1,
                    queues: vec![
                        Some(Active {
                            queue,
                            kick,
                            interrupt: Interrupt {
                                msix: msix.clone(),
                                vector: 0,
                            },
                        }),
                        None,
                        None,
                    ],
                })
                .expect("activated");
            let refilling = Arc::new(AtomicBool::new(true));
            let refiller = std::thread::spawn({
                let (memory, refilling) = (memory.clone(), refilling.clone());
                move || {
                    let mut given = 0u16;
                    while refilling.load(Ordering::SeqCst) {
                        let used: u16 = memory.read_obj(GuestAddress(USED + 2)).unwrap();
                        let refilled = given.wrapping_sub(used) < SIZE;
                        while given.wrapping_sub(used) < SIZE {
                            memory
                                .write_obj(
                                    given % SIZE,
                                    GuestAddress(AVAILABLE + 4 + u64::from(given % SIZE) * 2),
                                )
                                .unwrap();
                            given = given.wrapping_add(1);
                            memory
                                .write_obj(given, GuestAddress(AVAILABLE + 2))
                                .unwrap();
                        }
                        if refilled {
                            let _ = kicking.write(1);
                        }
                        std::hint::spin_loop();
                    }
                }
            });
            {
                let mut connections = lock(&vsock.shared.connections);
                for port in 0..u32::from(ANSWERS) {
                    connections.receive(
                        &Header {
                            src_cid: GUEST_CID,
                            dst_cid: HOST_CID,
                            src_port: 5000 + port,
                            dst_port: 99,
                            kind: STREAM,
                            op: Op::Request as u16,
                            buf_alloc: 1 << 16,
                            ..Header::default()
                        },
                        &[],
                    );
                }
            }
            vsock.shared.signal();
            let since = Instant::now();
            while memory.read_obj::<u16>(GuestAddress(USED + 2)).unwrap() < ANSWERS {
                assert!(
                    since.elapsed() < Duration::from_secs(5),
                    "every answer is given: {} used, {} offered, owed {}",
                    memory.read_obj::<u16>(GuestAddress(USED + 2)).unwrap(),
                    memory.read_obj::<u16>(GuestAddress(AVAILABLE + 2)).unwrap(),
                    !lock(&vsock.shared.connections).takes_more(1)
                );
                std::thread::sleep(Duration::from_micros(100));
            }
            if let Some(again) = stopped {
                let positions = vsock.quiesce().expect("quiet");
                let told = raised(&msix);
                let at = positions[0].expect("the receive queue's position");
                let mut queue = Queue::new(SIZE).unwrap();
                queue.set_desc_table_address(Some(TABLE as u32), Some(0));
                queue.set_avail_ring_address(Some(AVAILABLE as u32), Some(0));
                queue.set_used_ring_address(Some(USED as u32), Some(0));
                queue.set_next_avail(at.next_avail);
                queue.set_next_used(at.next_used);
                queue.set_ready(true);
                if again == Activated::FromState {
                    vsock = Vsock::new().unwrap();
                }
                vsock
                    .activate(Activation {
                        activated: again,
                        memory: memory.clone(),
                        features: VERSION_1,
                        queues: vec![
                            Some(Active {
                                queue,
                                kick: EventFd::new(vmm_sys_util::eventfd::EFD_NONBLOCK).unwrap(),
                                interrupt: Interrupt {
                                    msix: msix.clone(),
                                    vector: 0,
                                },
                            }),
                            None,
                            None,
                        ],
                    })
                    .expect("set going again");
                std::thread::sleep(Duration::from_millis(20));
                refilling.store(false, Ordering::SeqCst);
                refiller.join().unwrap();
                drop(vsock);
                return told;
            }
            std::thread::sleep(Duration::from_millis(50));
            let told = raised(&msix);
            refilling.store(false, Ordering::SeqCst);
            refiller.join().unwrap();
            drop(vsock);
            told
        }

        #[test]
        #[ignore = "needs /dev/kvm"]
        fn a_guest_is_told_of_every_buffer_given_though_the_pass_that_gave_it_spent_its_budget() {
            let untold = (0..30).filter(|_| !told_once_all_received(None)).count();
            assert_eq!(
                untold, 0,
                "{untold} of 30 rounds gave buffers the guest was not told of"
            );
        }

        /// The device is stopped the moment the last answer is in a buffer,
        /// maybe right after the pass that gave it spent its budget: the
        /// guest is told as the device stops, and the device set going again
        /// (a resume in place, or a restore into a fresh one) owes nothing.
        #[test]
        #[ignore = "needs /dev/kvm"]
        fn a_guest_is_told_of_every_buffer_given_before_a_stop_after_a_pause_and_a_restore() {
            for again in [Activated::AfterPause, Activated::FromState] {
                let untold = (0..30)
                    .filter(|_| !told_once_all_received(Some(again)))
                    .count();
                assert_eq!(
                    untold, 0,
                    "{untold} of 30 stops left buffers the guest was not told of"
                );
            }
        }

        /// A device that stops right after a pass that spent its budget,
        /// with buffers used and not yet told of, tells the guest as it stops.
        #[test]
        #[ignore = "needs /dev/kvm"]
        fn a_device_stopped_with_buffers_untold_tells_them_as_it_stops() {
            let vm = crate::vm::arch::machine_for_tests();
            let routes = Arc::new(
                crate::vm::interrupts::Routes::new(Arc::new(vm), Default::default())
                    .expect("routes"),
            );
            let msix = Arc::new(crate::vm::interrupts::Msix::new(routes, 3, 0).expect("MSI-X"));
            let memory =
                GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x80_0000)]).unwrap();
            let mut queue = Queue::new(SIZE).unwrap();
            queue.set_desc_table_address(Some(TABLE as u32), Some(0));
            queue.set_avail_ring_address(Some(AVAILABLE as u32), Some(0));
            queue.set_used_ring_address(Some(USED as u32), Some(0));
            queue.set_ready(true);
            let vsock = Vsock::new().unwrap();
            let mut device = super::super::Device {
                gpu: None,
                memory: memory.clone(),
                rx: Some(Active {
                    queue,
                    kick: EventFd::new(vmm_sys_util::eventfd::EFD_NONBLOCK).unwrap(),
                    interrupt: Interrupt {
                        msix: msix.clone(),
                        vector: 0,
                    },
                }),
                tx: None,
                event: None,
                shared: vsock.shared.clone(),
                stop: super::super::Stop::new().unwrap(),
                announce: super::super::Announce::Nothing,
                taking: super::super::Taking::Open,
                owed: super::super::Owed {
                    tx: false,
                    rx: true,
                },
            };
            assert!(!raised(&msix));
            device.tell_owed();
            assert!(raised(&msix), "the guest is told as the device stops");
        }

        /// What a pass tells: what it and the passes before it used, once it
        /// ends without spending its budget, and never anything else.
        #[test]
        fn a_pass_tells_what_it_and_the_spent_passes_before_it_used() {
            use super::super::tells;
            let mut owed = false;
            // Receive: a pass fills every buffer and spends its budget, the
            // next finds nothing more to give.
            assert!(!tells(&mut owed, true, true));
            assert!(tells(&mut owed, false, false), "told by the pass after");
            // Transmit: a pass that spent its budget, then one the answers
            // owed keep from taking anything.
            assert!(!tells(&mut owed, true, true));
            assert!(tells(&mut owed, false, false));
            // Nothing used: nothing told, however the passes end.
            assert!(!tells(&mut owed, false, false));
            assert!(!tells(&mut owed, false, true));
            assert!(tells(&mut owed, true, false));
        }
    }

    mod queues {
        use virtio_queue::QueueT;
        use virtio_queue::desc::RawDescriptor;
        use virtio_queue::desc::split::Descriptor as Split;
        use virtio_queue::mock::MockSplitQueue;
        use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};

        use super::super::packet::{GUEST_CID, HEADER, HOST_CID, Header, Op, STREAM};
        use super::super::{Connections, Mutex, Taking, announced, received, transmitted};

        const NEXT: u16 = 1;
        const WRITE: u16 = 2;
        const BUFFER: u64 = 0x10_0000;

        fn memory() -> GuestMemoryMmap {
            GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 0x20_0000)]).expect("memory")
        }

        fn used(queue: &MockSplitQueue<'_, GuestMemoryMmap>) -> Vec<u32> {
            let count = queue.used().idx().load();
            (0..count)
                .map(|index| {
                    queue
                        .used()
                        .ring()
                        .ref_at(usize::from(index))
                        .expect("a used element")
                        .load()
                        .len()
                })
                .collect()
        }

        #[test]
        fn the_machine_s_packets_are_taken_until_the_answers_owed_fill_its_queue_and_stay_untaken_across_passes()
         {
            let memory = memory();
            let connections = Mutex::new(Connections::default());
            let stop = super::super::Stop::new().expect("a stop");
            connections.lock().expect("unpoisoned").ready();
            let tx = MockSplitQueue::create(&memory, GuestAddress(0), 1024);
            let chains: Vec<RawDescriptor> = (0..600u16)
                .map(|port| {
                    let at = BUFFER + u64::from(port) * 64;
                    let request = Header {
                        src_cid: GUEST_CID,
                        dst_cid: HOST_CID,
                        src_port: 5000 + u32::from(port),
                        dst_port: 99,
                        kind: STREAM,
                        op: Op::Request as u16,
                        buf_alloc: 1 << 16,
                        ..Header::default()
                    };
                    memory
                        .write_slice(&request.bytes(), GuestAddress(at))
                        .expect("room");
                    RawDescriptor::from(Split::new(at, HEADER as u32, 0, 0))
                })
                .collect();
            tx.add_desc_chains(&chains, 0).expect("the chains");
            let mut tx_queue = tx.create_queue().expect("a queue");
            let owed = usize::from(super::super::QUEUE_SIZE);

            let (used, _, taking) =
                transmitted(&memory, &mut tx_queue, &connections, Taking::Open, &stop)
                    .expect("served");
            assert!(used);
            assert_eq!(taking, Taking::Stopped);
            assert_eq!(usize::from(tx_queue.next_avail()), owed);

            let (used, _, taking) =
                transmitted(&memory, &mut tx_queue, &connections, taking, &stop).expect("served");
            assert!(
                !used,
                "nothing more is taken while the answers owed fill the queue"
            );
            assert_eq!(taking, Taking::Stopped);
            assert_eq!(usize::from(tx_queue.next_avail()), owed);

            let (_, _, taking) =
                transmitted(&memory, &mut tx_queue, &connections, Taking::Open, &stop)
                    .expect("served");
            assert_eq!(taking, Taking::Stopped);
            assert_eq!(usize::from(tx_queue.next_avail()), owed + 1);
        }

        #[test]
        fn a_request_from_the_machine_is_answered_with_a_reset_in_its_receive_buffers() {
            let memory = memory();
            let connections = Mutex::new(Connections::default());
            let stop = super::super::Stop::new().expect("a stop");
            connections.lock().expect("unpoisoned").ready();

            let tx = MockSplitQueue::create(&memory, GuestAddress(0), 16);
            let request = Header {
                src_cid: GUEST_CID,
                dst_cid: HOST_CID,
                src_port: 4321,
                dst_port: 99,
                kind: STREAM,
                op: Op::Request as u16,
                buf_alloc: 1 << 16,
                ..Header::default()
            };
            memory
                .write_slice(&request.bytes(), GuestAddress(BUFFER))
                .expect("room");
            tx.add_desc_chains(
                &[RawDescriptor::from(Split::new(BUFFER, HEADER as u32, 0, 0))],
                0,
            )
            .expect("a chain");
            let mut tx_queue = tx.create_queue().expect("a queue");
            assert!(
                transmitted(&memory, &mut tx_queue, &connections, Taking::Open, &stop)
                    .expect("served")
                    .0
            );
            assert_eq!(used(&tx), vec![0]);

            let rx = MockSplitQueue::create(&memory, GuestAddress(0x1_0000), 16);
            let mut rx_queue = rx.create_queue().expect("a queue");
            assert!(
                !received(&memory, &mut rx_queue, &connections, &stop)
                    .expect("served")
                    .0
            );
            rx.add_desc_chains(
                &[
                    RawDescriptor::from(Split::new(BUFFER + 0x1000, 20, WRITE | NEXT, 1)),
                    RawDescriptor::from(Split::new(BUFFER + 0x2000, 4096, WRITE, 0)),
                ],
                0,
            )
            .expect("a chain");
            let mut rx_queue = rx.create_queue().expect("a queue");
            assert!(
                received(&memory, &mut rx_queue, &connections, &stop)
                    .expect("served")
                    .0
            );
            assert_eq!(used(&rx), vec![HEADER as u32]);
            let mut bytes = [0u8; HEADER];
            memory
                .read_slice(&mut bytes[..20], GuestAddress(BUFFER + 0x1000))
                .expect("room");
            memory
                .read_slice(&mut bytes[20..], GuestAddress(BUFFER + 0x2000))
                .expect("room");
            let reset = Header::parse(&bytes).expect("a header");
            assert_eq!(reset.op, Op::Rst as u16);
            assert_eq!((reset.src_cid, reset.dst_cid), (HOST_CID, GUEST_CID));
            assert_eq!((reset.src_port, reset.dst_port), (99, 4321));
            assert!(
                !received(&memory, &mut rx_queue, &connections, &stop)
                    .expect("served")
                    .0
            );
            assert_eq!(rx_queue.next_avail(), 1);
        }

        #[test]
        fn the_event_queue_carries_a_transport_reset() {
            let memory = memory();
            let event = MockSplitQueue::create(&memory, GuestAddress(0), 16);
            let mut queue = event.create_queue().expect("a queue");
            assert!(!announced(&memory, &mut queue).expect("served"));
            memory
                .write_obj(0xffff_ffffu32, GuestAddress(BUFFER))
                .expect("room");
            event
                .add_desc_chains(&[RawDescriptor::from(Split::new(BUFFER, 4, WRITE, 0))], 0)
                .expect("a chain");
            let mut queue = event.create_queue().expect("a queue");
            assert!(announced(&memory, &mut queue).expect("served"));
            assert_eq!(used(&event), vec![4]);
            assert_eq!(
                memory.read_obj::<u32>(GuestAddress(BUFFER)).expect("room"),
                0
            );
        }
    }
}
