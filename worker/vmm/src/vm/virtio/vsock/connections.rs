use std::collections::{HashMap, VecDeque};
use std::io;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use tokio::io::ReadBuf;

use super::packet::{GUEST_CID, HOST_CID, Header, Op, SHUTDOWN_RECEIVE, SHUTDOWN_SEND, STREAM};

pub const BUFFER: u32 = 256 * 1024;
const ROOM: usize = 256 * 1024;
const _: () = assert!(ROOM == BUFFER as usize);
pub const MOST_PAYLOAD: usize = 64 * 1024;
const OUTGOING: usize = 256 * 1024;
const FIRST_PORT: u32 = 1024;
/// How long a connection the host has let go of waits for the machine to
/// take what is left to send and to end it, before it is reset.
const LINGER: Duration = Duration::from_secs(30);
/// The most connections the host has let go of that wait so at once: one
/// more resets the one let go of first.
const LINGERING_AT_MOST: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Key {
    pub host: u32,
    pub guest: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Requested,
    Established,
    Refused,
    Reset,
    Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Half {
    Open,
    Shut,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Writing {
    Open,
    Closing,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Handle {
    Held,
    Dropped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Driver {
    Absent,
    Ready,
}

struct Connection {
    state: State,
    handle: Handle,
    incoming: VecDeque<u8>,
    consumed: u32,
    reported: u32,
    outgoing: VecDeque<u8>,
    sent: u32,
    peer_buffer: u32,
    peer_forwarded: u32,
    credit_asked: bool,
    guest_sends: Half,
    guest_receives: Half,
    writing: Writing,
    reader: Option<Waker>,
    writer: Option<Waker>,
    /// When the host let go of it, while it waits for the machine.
    dropped_at: Option<Instant>,
}

impl Connection {
    fn new() -> Self {
        Self {
            state: State::Requested,
            handle: Handle::Held,
            incoming: VecDeque::new(),
            consumed: 0,
            reported: 0,
            outgoing: VecDeque::new(),
            sent: 0,
            peer_buffer: 0,
            peer_forwarded: 0,
            credit_asked: false,
            guest_sends: Half::Open,
            guest_receives: Half::Open,
            writing: Writing::Open,
            reader: None,
            writer: None,
            dropped_at: None,
        }
    }

    fn credit(&self) -> usize {
        let used = self.sent.wrapping_sub(self.peer_forwarded);
        usize::try_from(self.peer_buffer.saturating_sub(used)).unwrap_or(usize::MAX)
    }

    fn sending(&self) -> bool {
        self.state == State::Established
            && self.guest_receives == Half::Open
            && !self.outgoing.is_empty()
    }

    fn header(&mut self, key: Key, op: Op, flags: u32, len: usize) -> Header {
        self.reported = self.consumed;
        Header {
            fwd_cnt: self.consumed,
            ..outgoing(key, op, flags, len, BUFFER)
        }
    }

    fn update_wanted(&self) -> bool {
        let unreported = self.consumed.wrapping_sub(self.reported);
        let seen_free = usize::try_from(BUFFER.saturating_sub(unreported))
            .unwrap_or(0)
            .saturating_sub(self.incoming.len());
        unreported > 0 && seen_free < MOST_PAYLOAD
    }

    fn wake_reader(&mut self) {
        if let Some(waker) = self.reader.take() {
            waker.wake();
        }
    }

    fn wake_writer(&mut self) {
        if let Some(waker) = self.writer.take() {
            waker.wake();
        }
    }

    /// Ends the connection as reset: what the host had not read is let go,
    /// counted as taken, and both sides are woken to see it.
    fn cut(&mut self) {
        let unread = u32::try_from(self.incoming.len()).unwrap_or(u32::MAX);
        self.consumed = self.consumed.wrapping_add(unread);
        self.incoming = VecDeque::new();
        self.outgoing.clear();
        self.state = State::Reset;
        self.wake();
    }

    fn wake(&mut self) {
        self.wake_reader();
        self.wake_writer();
    }
}

fn outgoing(key: Key, op: Op, flags: u32, len: usize, buffer: u32) -> Header {
    Header {
        src_cid: HOST_CID,
        dst_cid: GUEST_CID,
        src_port: key.host,
        dst_port: key.guest,
        len: u32::try_from(len).unwrap_or(u32::MAX),
        kind: STREAM,
        op: op as u16,
        flags,
        buf_alloc: buffer,
        fwd_cnt: 0,
    }
}

pub struct Connections {
    gpu: Option<Vec<Key>>,
    driver: Driver,
    next_port: u32,
    open: HashMap<Key, Connection>,
    due: VecDeque<(Key, Op, u32)>,
    signs: tokio::sync::watch::Sender<u64>,
}

impl Default for Connections {
    fn default() -> Self {
        Self {
            gpu: None,
            driver: Driver::Absent,
            next_port: FIRST_PORT,
            open: HashMap::new(),
            due: VecDeque::new(),
            signs: tokio::sync::watch::channel(0).0,
        }
    }
}

fn not_connected() -> io::Error {
    io::Error::new(io::ErrorKind::NotConnected, "the connection is gone")
}

impl Connections {
    pub(super) fn enable_gpu(&mut self) {
        self.gpu = Some(Vec::new());
    }

    pub(super) fn gpu_requests(&mut self) -> Vec<Key> {
        self.gpu.as_mut().map(std::mem::take).unwrap_or_default()
    }

    pub fn next_port(&self) -> u32 {
        self.next_port
    }

    pub fn continue_from(&mut self, port: u32) {
        if port >= FIRST_PORT {
            self.next_port = port;
        }
    }

    pub fn ready(&mut self) {
        self.driver = Driver::Ready;
        self.sign();
    }

    /// Counts the signs that something in the machine may listen now: its
    /// driver became ready, or it opened a connection to the host, as init
    /// does once it listens. Only the opt-in GPU endpoint accepts requests.
    pub fn signs(&self) -> tokio::sync::watch::Receiver<u64> {
        self.signs.subscribe()
    }

    fn sign(&self) {
        self.signs
            .send_modify(|signs| *signs = signs.wrapping_add(1));
    }

    pub fn reset(&mut self) {
        self.driver = Driver::Absent;
        self.due.clear();
        for key in self.gpu_requests() {
            self.open.remove(&key);
        }
        self.open.retain(|_, connection| {
            connection.outgoing.clear();
            if matches!(connection.state, State::Requested | State::Established) {
                connection.state = State::Reset;
            }
            connection.wake();
            connection.handle == Handle::Held
        });
    }

    fn owe(&mut self, key: Key, op: Op, flags: u32) {
        if !self.due.contains(&(key, op, flags)) {
            self.due.push_back((key, op, flags));
        }
    }

    /// Whether the machine's transmit queue may be taken from: not while the
    /// answers owed to it are as many as `queue`, its receive queue's size.
    pub fn takes_more(&self, queue: usize) -> bool {
        self.due.len() < queue
    }

    pub fn receive(&mut self, header: &Header, payload: &[u8]) {
        if header.src_cid != GUEST_CID || header.dst_cid != HOST_CID {
            tracing::debug!(
                ?header,
                "a vsock packet not between the machine and the host"
            );
            return;
        }
        let key = Key {
            host: header.dst_port,
            guest: header.src_port,
        };
        let op = match Op::try_from(header.op) {
            Ok(op) if header.kind == STREAM => op,
            Ok(Op::Rst) => return,
            _ => {
                self.owe(key, Op::Rst, 0);
                return;
            }
        };
        let Some(connection) = self.open.get_mut(&key) else {
            if op == Op::Request {
                self.sign();
                if key.host == super::gpu::PORT
                    && self.driver == Driver::Ready
                    && header.len == 0
                    && let Some(incoming) = &mut self.gpu
                    && self
                        .open
                        .keys()
                        .filter(|k| k.host == super::gpu::PORT)
                        .count()
                        < super::gpu::MAX
                {
                    let mut accepted = Connection::new();
                    accepted.state = State::Established;
                    accepted.peer_buffer = header.buf_alloc;
                    accepted.peer_forwarded = header.fwd_cnt;
                    self.open.insert(key, accepted);
                    incoming.push(key);
                    self.owe(key, Op::Response, 0);
                    return;
                }
            }
            if op != Op::Rst {
                self.owe(key, Op::Rst, 0);
            }
            return;
        };
        connection.peer_buffer = header.buf_alloc;
        connection.peer_forwarded = header.fwd_cnt;
        if connection.credit() > 0 {
            connection.credit_asked = false;
        }
        match (connection.state, op) {
            (State::Requested, Op::Response) => {
                connection.state = State::Established;
                connection.wake_writer();
            }
            (State::Requested, Op::Rst) => {
                connection.state = State::Refused;
                connection.wake_writer();
            }
            (State::Requested, _) => {
                connection.state = State::Reset;
                connection.wake_writer();
                self.owe(key, Op::Rst, 0);
            }
            // A frame whose length is not what came with it is never taken
            // in part: its connection ends, as the machine would count bytes
            // the host never had.
            (State::Established, Op::Rw)
                if usize::try_from(header.len).ok() != Some(payload.len()) =>
            {
                tracing::debug!(
                    ?key,
                    said = header.len,
                    came = payload.len(),
                    "the machine sent a frame whose length is not what came with it: the connection is reset"
                );
                connection.cut();
                self.owe(key, Op::Rst, 0);
            }
            (State::Established, Op::Rw) => match connection.handle {
                Handle::Held if connection.incoming.len() + payload.len() > ROOM => {
                    tracing::debug!(
                        ?key,
                        unread = connection.incoming.len(),
                        sent = payload.len(),
                        "the machine sent past the room the vmm said it has: the connection is reset"
                    );
                    connection.cut();
                    self.owe(key, Op::Rst, 0);
                }
                Handle::Held => {
                    connection.incoming.extend(payload);
                    connection.wake_reader();
                }
                Handle::Dropped => {
                    connection.consumed = connection
                        .consumed
                        .wrapping_add(u32::try_from(payload.len()).unwrap_or(u32::MAX));
                }
            },
            (State::Established, Op::CreditUpdate) => connection.wake_writer(),
            (State::Established, Op::CreditRequest) => self.owe(key, Op::CreditUpdate, 0),
            (State::Established, Op::Shutdown) => {
                if header.flags & SHUTDOWN_RECEIVE != 0 {
                    connection.guest_receives = Half::Shut;
                    connection.outgoing.clear();
                    connection.wake_writer();
                }
                if header.flags & SHUTDOWN_SEND != 0 {
                    connection.guest_sends = Half::Shut;
                    connection.wake_reader();
                }
                if connection.guest_sends == Half::Shut
                    && connection.guest_receives == Half::Shut
                    && connection.handle == Handle::Dropped
                {
                    self.open.remove(&key);
                    self.owe(key, Op::Rst, 0);
                }
            }
            (State::Established, Op::Rst) => {
                connection.state = match connection.guest_sends {
                    Half::Shut => State::Ended,
                    Half::Open => State::Reset,
                };
                connection.outgoing.clear();
                connection.wake();
                if connection.handle == Handle::Dropped {
                    self.open.remove(&key);
                }
            }
            (State::Established, Op::Request | Op::Response)
            | (State::Refused | State::Reset | State::Ended, _) => {}
        }
    }

    /// Resets the connections the host let go of that waited [`LINGER`] for
    /// the machine: how long until the next of those left lapses, if any.
    pub fn reset_lapsed(&mut self) -> Option<Duration> {
        let now = Instant::now();
        let lapsed: Vec<Key> = self
            .open
            .iter()
            .filter(|(_, connection)| {
                connection
                    .dropped_at
                    .is_some_and(|dropped| now.saturating_duration_since(dropped) >= LINGER)
            })
            .map(|(key, _)| *key)
            .collect();
        for key in lapsed {
            self.reset_dropped(key);
        }
        self.open
            .values()
            .filter_map(|connection| connection.dropped_at)
            .min()
            .map(|dropped| LINGER.saturating_sub(now.saturating_duration_since(dropped)))
    }

    fn settle(&mut self) {
        self.reset_lapsed();
        let mut owed = Vec::new();
        for (key, connection) in &mut self.open {
            if connection.state != State::Established {
                continue;
            }
            if connection.writing == Writing::Closing && connection.outgoing.is_empty() {
                connection.writing = Writing::Closed;
                let flags = match connection.handle {
                    Handle::Held => SHUTDOWN_SEND,
                    Handle::Dropped => SHUTDOWN_SEND | SHUTDOWN_RECEIVE,
                };
                owed.push((*key, Op::Shutdown, flags));
            }
            if connection.sending() && connection.credit() == 0 && !connection.credit_asked {
                connection.credit_asked = true;
                owed.push((*key, Op::CreditRequest, 0));
            }
        }
        for (key, op, flags) in owed {
            self.owe(key, op, flags);
        }
    }

    pub fn next(&mut self, room: usize) -> Option<(Header, Vec<u8>)> {
        self.settle();
        if let Some((key, op, flags)) = self.due.pop_front() {
            let header = match self.open.get_mut(&key) {
                Some(connection) => {
                    if op == Op::Shutdown {
                        connection.wake_writer();
                    }
                    connection.header(key, op, flags, 0)
                }
                None => outgoing(key, op, flags, 0, 0),
            };
            return Some((header, Vec::new()));
        }
        let room = room.min(MOST_PAYLOAD);
        if room == 0 {
            return None;
        }
        let (key, connection) = self
            .open
            .iter_mut()
            .find(|(_, connection)| connection.sending() && connection.credit() > 0)?;
        let length = room.min(connection.credit()).min(connection.outgoing.len());
        let mut payload = Vec::with_capacity(length);
        let (front, back) = connection.outgoing.as_slices();
        let first = front.len().min(length);
        payload.extend_from_slice(&front[..first]);
        payload.extend_from_slice(&back[..length - first]);
        connection.outgoing.drain(..length);
        connection.sent = connection
            .sent
            .wrapping_add(u32::try_from(length).unwrap_or(u32::MAX));
        connection.wake_writer();
        Some((connection.header(*key, Op::Rw, 0, length), payload))
    }

    pub fn connect(&mut self, port: u32) -> io::Result<Key> {
        if self.driver == Driver::Absent {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "the machine's vsock driver is not running",
            ));
        }
        let key = loop {
            let key = Key {
                host: self.next_port,
                guest: port,
            };
            self.next_port = self.next_port.checked_add(1).unwrap_or(FIRST_PORT);
            if !self.open.contains_key(&key) {
                break key;
            }
        };
        self.open.insert(key, Connection::new());
        self.owe(key, Op::Request, 0);
        Ok(key)
    }

    pub fn poll_connected(&mut self, key: Key, context: &Context<'_>) -> Poll<io::Result<()>> {
        let Some(connection) = self.open.get_mut(&key) else {
            return Poll::Ready(Err(not_connected()));
        };
        match connection.state {
            State::Requested => {
                connection.writer = Some(context.waker().clone());
                Poll::Pending
            }
            State::Established => Poll::Ready(Ok(())),
            State::Refused => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionRefused,
                "nothing in the machine listens on the port",
            ))),
            State::Reset | State::Ended => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "the machine reset the connection",
            ))),
        }
    }

    pub fn poll_read(
        &mut self,
        key: Key,
        context: &Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let Some(connection) = self.open.get_mut(&key) else {
            return Poll::Ready(Err(not_connected()));
        };
        if !connection.incoming.is_empty() {
            let length = buffer.remaining().min(connection.incoming.len());
            let (front, back) = connection.incoming.as_slices();
            let first = front.len().min(length);
            buffer.put_slice(&front[..first]);
            buffer.put_slice(&back[..length - first]);
            connection.incoming.drain(..length);
            connection.consumed = connection
                .consumed
                .wrapping_add(u32::try_from(length).unwrap_or(u32::MAX));
            if connection.state == State::Established && connection.update_wanted() {
                self.owe(key, Op::CreditUpdate, 0);
            }
            return Poll::Ready(Ok(()));
        }
        match (connection.state, connection.guest_sends) {
            (State::Requested, _) | (State::Established, Half::Open) => {
                connection.reader = Some(context.waker().clone());
                Poll::Pending
            }
            (State::Established, Half::Shut) | (State::Ended, _) => Poll::Ready(Ok(())),
            (State::Refused | State::Reset, _) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "the machine reset the connection",
            ))),
        }
    }

    pub fn poll_write(
        &mut self,
        key: Key,
        context: &Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let Some(connection) = self.open.get_mut(&key) else {
            return Poll::Ready(Err(not_connected()));
        };
        match (
            connection.state,
            connection.guest_receives,
            connection.writing,
        ) {
            (State::Requested, _, _) => {
                connection.writer = Some(context.waker().clone());
                Poll::Pending
            }
            (State::Established, Half::Open, Writing::Open) => {
                let room = OUTGOING.saturating_sub(connection.outgoing.len());
                if room == 0 {
                    connection.writer = Some(context.waker().clone());
                    return Poll::Pending;
                }
                let length = room.min(data.len());
                connection.outgoing.extend(&data[..length]);
                Poll::Ready(Ok(length))
            }
            _ => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "the connection no longer takes bytes",
            ))),
        }
    }

    pub fn poll_flush(&mut self, key: Key, context: &Context<'_>) -> Poll<io::Result<()>> {
        let Some(connection) = self.open.get_mut(&key) else {
            return Poll::Ready(Err(not_connected()));
        };
        if connection.sending() {
            connection.writer = Some(context.waker().clone());
            return Poll::Pending;
        }
        Poll::Ready(Ok(()))
    }

    pub fn poll_shutdown(&mut self, key: Key, context: &Context<'_>) -> Poll<io::Result<()>> {
        let Some(connection) = self.open.get_mut(&key) else {
            return Poll::Ready(Err(not_connected()));
        };
        if connection.state != State::Established {
            return Poll::Ready(Ok(()));
        }
        if connection.writing == Writing::Open {
            connection.writing = Writing::Closing;
        }
        match connection.writing {
            Writing::Closed => Poll::Ready(Ok(())),
            Writing::Open | Writing::Closing => {
                connection.writer = Some(context.waker().clone());
                Poll::Pending
            }
        }
    }

    pub fn release(&mut self, key: Key) {
        let Some(connection) = self.open.get_mut(&key) else {
            return;
        };
        connection.handle = Handle::Dropped;
        connection.reader = None;
        connection.writer = None;
        let consumed = u32::try_from(connection.incoming.len()).unwrap_or(u32::MAX);
        connection.consumed = connection.consumed.wrapping_add(consumed);
        connection.incoming.clear();
        match connection.state {
            State::Requested => {
                self.open.remove(&key);
                self.owe(key, Op::Rst, 0);
            }
            State::Established
                if connection.guest_sends == Half::Shut
                    && connection.guest_receives == Half::Shut =>
            {
                self.open.remove(&key);
                self.owe(key, Op::Rst, 0);
            }
            State::Established => {
                connection.dropped_at = Some(Instant::now());
                match connection.writing {
                    Writing::Open => connection.writing = Writing::Closing,
                    Writing::Closing => {}
                    Writing::Closed => {
                        self.owe(key, Op::Shutdown, SHUTDOWN_SEND | SHUTDOWN_RECEIVE);
                    }
                }
                self.linger_at_most();
            }
            State::Refused | State::Reset | State::Ended => {
                self.open.remove(&key);
            }
        }
    }

    /// Resets the connections the host let go of first while more than
    /// [`LINGERING_AT_MOST`] wait for the machine.
    fn linger_at_most(&mut self) {
        loop {
            let mut lingering: Vec<(Instant, Key)> = self
                .open
                .iter()
                .filter_map(|(key, connection)| Some((connection.dropped_at?, *key)))
                .collect();
            if lingering.len() <= LINGERING_AT_MOST {
                return;
            }
            lingering.sort_by_key(|(dropped, _)| *dropped);
            self.reset_dropped(lingering[0].1);
        }
    }

    /// Ends a connection the host let go of that the machine did not end:
    /// what was left to send is dropped with it, and the machine is told it
    /// is reset.
    fn reset_dropped(&mut self, key: Key) {
        if self.open.remove(&key).is_some() {
            self.owe(key, Op::Rst, 0);
        }
    }

    #[cfg(test)]
    fn count(&self) -> usize {
        self.open.len()
    }

    /// Has every connection the host let go of let go of `by` earlier.
    #[cfg(test)]
    fn let_go_earlier(&mut self, by: Duration) {
        for connection in self.open.values_mut() {
            connection.dropped_at = connection.dropped_at.map(|dropped| dropped - by);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Waker;

    const PORT: u32 = 7410;

    fn guest(key: Key, op: Op, flags: u32, len: usize) -> Header {
        Header {
            src_cid: GUEST_CID,
            dst_cid: HOST_CID,
            src_port: key.guest,
            dst_port: key.host,
            len: u32::try_from(len).expect("a small packet"),
            kind: STREAM,
            op: op as u16,
            flags,
            buf_alloc: 1 << 16,
            fwd_cnt: 0,
        }
    }

    #[test]
    fn a_gpu_is_opt_in_and_cannot_be_used_as_a_general_host_proxy() {
        let mut c = Connections::default();
        c.ready();
        let key = Key {
            host: super::super::gpu::PORT,
            guest: 3000,
        };
        let request = guest(key, Op::Request, 0, 0);
        c.receive(&request, &[]);
        assert_eq!(sent(&mut c)[0].0, Op::Rst);
        c.enable_gpu();
        c.receive(
            &Header {
                dst_port: key.host + 1,
                ..request
            },
            &[],
        );
        assert_eq!(sent(&mut c)[0].0, Op::Rst);
        c.receive(&request, &[]);
        assert_eq!(sent(&mut c)[0].0, Op::Response);
        assert_eq!(c.gpu_requests(), vec![key]);
        c.receive(&request, &[]);
        assert!(c.gpu_requests().is_empty());
    }

    #[test]
    fn guest_gpu_connections_are_bounded_and_reset_releases_pending_streams() {
        let mut c = Connections::default();
        c.ready();
        c.enable_gpu();
        for n in 0..=super::super::gpu::MAX {
            let key = Key {
                host: super::super::gpu::PORT,
                guest: 5000 + n as u32,
            };
            c.receive(&guest(key, Op::Request, 0, 0), &[]);
            let op = if n < super::super::gpu::MAX {
                Op::Response
            } else {
                Op::Rst
            };
            assert_eq!(sent(&mut c)[0].0, op);
        }
        c.reset();
        assert_eq!(c.count(), 0);
        assert!(c.gpu_requests().is_empty());
    }

    fn context() -> Context<'static> {
        Context::from_waker(Waker::noop())
    }

    fn sent(connections: &mut Connections) -> Vec<(Op, u32, Vec<u8>)> {
        std::iter::from_fn(|| connections.next(4096))
            .map(|(header, payload)| {
                (
                    Op::try_from(header.op).expect("a known op"),
                    header.flags,
                    payload,
                )
            })
            .collect()
    }

    fn established(connections: &mut Connections) -> Key {
        connections.ready();
        let key = connections.connect(PORT).expect("the driver is ready");
        assert_eq!(sent(connections), vec![(Op::Request, 0, vec![])]);
        connections.receive(&guest(key, Op::Response, 0, 0), &[]);
        assert!(connections.poll_connected(key, &context()).is_ready());
        key
    }

    /// A connection the machine said it takes nothing on, with bytes the
    /// host wrote waiting for it.
    fn waiting_on_the_machine(connections: &mut Connections) -> Key {
        connections.ready();
        let key = connections.connect(PORT).expect("the driver is ready");
        let _ = sent(connections);
        let mut said = guest(key, Op::Response, 0, 0);
        said.buf_alloc = 0;
        connections.receive(&said, &[]);
        assert!(connections.poll_connected(key, &context()).is_ready());
        let Poll::Ready(Ok(_)) = connections.poll_write(key, &context(), &[7u8; 4096]) else {
            panic!("the host's bytes are taken to be sent");
        };
        key
    }

    #[test]
    fn a_connection_let_go_of_waits_for_the_machine_a_while_and_is_then_reset() {
        let mut connections = Connections::default();
        let key = waiting_on_the_machine(&mut connections);
        let _ = sent(&mut connections);
        connections.release(key);
        assert!(
            !sent(&mut connections)
                .iter()
                .any(|(op, _, _)| *op == Op::Rst),
            "not reset at once: the machine may still take what is left"
        );
        assert_eq!(connections.count(), 1);
        connections.let_go_earlier(LINGER);
        assert_eq!(
            sent(&mut connections)
                .iter()
                .filter(|(op, _, _)| *op == Op::Rst)
                .count(),
            1,
            "reset once its while has passed"
        );
        assert_eq!(connections.count(), 0, "and nothing of it is kept");
    }

    #[test]
    fn the_device_is_told_when_the_next_connection_let_go_of_lapses_and_it_is_reset_then() {
        let mut connections = Connections::default();
        assert_eq!(connections.reset_lapsed(), None, "nothing lingers");
        let key = waiting_on_the_machine(&mut connections);
        let _ = sent(&mut connections);
        assert_eq!(connections.reset_lapsed(), None, "nothing let go of");
        connections.release(key);
        let left = connections.reset_lapsed().expect("it lingers");
        assert!(
            left <= LINGER && left > LINGER - Duration::from_secs(1),
            "{left:?}"
        );
        connections.let_go_earlier(Duration::from_secs(20));
        let left = connections.reset_lapsed().expect("it lingers");
        assert!(left <= Duration::from_secs(10), "{left:?}");
        connections.let_go_earlier(Duration::from_secs(10));
        assert_eq!(connections.reset_lapsed(), None, "reset as it lapses");
        assert_eq!(connections.count(), 0, "with nothing asked of the machine");
    }

    #[test]
    fn at_most_so_many_connections_let_go_of_wait_and_the_first_is_reset_first() {
        let mut connections = Connections::default();
        let mut keys = Vec::new();
        for _ in 0..=LINGERING_AT_MOST {
            let key = waiting_on_the_machine(&mut connections);
            let _ = sent(&mut connections);
            connections.release(key);
            keys.push(key);
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(connections.count(), LINGERING_AT_MOST);
        let reset: Vec<(u32, u32)> = std::iter::from_fn(|| connections.next(4096))
            .filter(|(header, _)| header.op == Op::Rst as u16)
            .map(|(header, _)| (header.src_port, header.dst_port))
            .collect();
        assert_eq!(
            reset,
            vec![(keys[0].host, keys[0].guest)],
            "the one let go of first, and no other"
        );
    }

    #[test]
    fn a_connection_the_machine_ends_in_time_is_not_reset() {
        let mut connections = Connections::default();
        let key = established(&mut connections);
        connections.release(key);
        let _ = sent(&mut connections);
        connections.receive(
            &guest(key, Op::Shutdown, SHUTDOWN_SEND | SHUTDOWN_RECEIVE, 0),
            &[],
        );
        let _ = sent(&mut connections);
        assert_eq!(connections.count(), 0, "ended by the machine");
        connections.let_go_earlier(LINGER);
        assert!(sent(&mut connections).is_empty());
    }

    #[test]
    fn nothing_connects_before_the_driver_is_ready() {
        let mut connections = Connections::default();
        assert_eq!(
            connections.connect(PORT).expect_err("no driver").kind(),
            io::ErrorKind::NotConnected
        );
    }

    #[test]
    fn a_refused_connection_says_so() {
        let mut connections = Connections::default();
        connections.ready();
        let key = connections.connect(PORT).expect("the driver is ready");
        assert_eq!(sent(&mut connections), vec![(Op::Request, 0, vec![])]);
        assert!(connections.poll_connected(key, &context()).is_pending());
        connections.receive(&guest(key, Op::Rst, 0, 0), &[]);
        let Poll::Ready(Err(error)) = connections.poll_connected(key, &context()) else {
            panic!("the connection was refused");
        };
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        connections.release(key);
        assert_eq!(connections.count(), 0);
        assert!(sent(&mut connections).is_empty());
    }

    #[test]
    fn the_machine_cannot_open_a_connection_to_the_host() {
        let mut connections = Connections::default();
        connections.ready();
        let key = Key {
            host: 5000,
            guest: 1234,
        };
        connections.receive(&guest(key, Op::Request, 0, 0), &[]);
        let replies: Vec<_> = std::iter::from_fn(|| connections.next(4096)).collect();
        assert_eq!(replies.len(), 1);
        let (header, _) = replies[0];
        assert_eq!(header.op, Op::Rst as u16);
        assert_eq!((header.src_port, header.dst_port), (5000, 1234));
        assert_eq!((header.src_cid, header.dst_cid), (HOST_CID, GUEST_CID));
        connections.receive(&guest(key, Op::Rst, 0, 0), &[]);
        assert!(sent(&mut connections).is_empty());
    }

    #[test]
    fn bytes_go_both_ways_within_credit() {
        let mut connections = Connections::default();
        let key = established(&mut connections);
        let Poll::Ready(Ok(written)) = connections.poll_write(key, &context(), b"hello machine")
        else {
            panic!("the write is taken");
        };
        assert_eq!(written, 13);
        assert!(connections.poll_flush(key, &context()).is_pending());
        let mut credited = guest(key, Op::CreditUpdate, 0, 0);
        credited.buf_alloc = 5;
        connections.receive(&credited, &[]);
        assert_eq!(
            sent(&mut connections),
            vec![
                (Op::Rw, 0, b"hello".to_vec()),
                (Op::CreditRequest, 0, vec![])
            ]
        );
        credited.fwd_cnt = 5;
        connections.receive(&credited, &[]);
        assert_eq!(
            sent(&mut connections),
            vec![
                (Op::Rw, 0, b" mach".to_vec()),
                (Op::CreditRequest, 0, vec![])
            ]
        );
        credited.buf_alloc = 1 << 16;
        connections.receive(&credited, &[]);
        assert_eq!(sent(&mut connections), vec![(Op::Rw, 0, b"ine".to_vec())]);
        assert!(connections.poll_flush(key, &context()).is_ready());

        connections.receive(&guest(key, Op::Rw, 0, 6), b"hello!");
        let mut bytes = [0; 16];
        let mut buffer = ReadBuf::new(&mut bytes);
        assert!(
            connections
                .poll_read(key, &context(), &mut buffer)
                .is_ready()
        );
        assert_eq!(buffer.filled(), b"hello!");
        assert!(sent(&mut connections).is_empty());
    }

    #[test]
    fn the_host_tells_the_machine_of_room_once_it_has_read() {
        let mut connections = Connections::default();
        let key = established(&mut connections);
        let chunk = vec![7u8; MOST_PAYLOAD];
        for _ in 0..4 {
            connections.receive(&guest(key, Op::Rw, 0, chunk.len()), &chunk);
        }
        assert!(sent(&mut connections).is_empty());
        let mut bytes = vec![0; 2 * MOST_PAYLOAD];
        let mut buffer = ReadBuf::new(&mut bytes);
        assert!(
            connections
                .poll_read(key, &context(), &mut buffer)
                .is_ready()
        );
        let (header, _) = connections.next(4096).expect("a credit update");
        assert_eq!(header.op, Op::CreditUpdate as u16);
        assert_eq!(
            header.fwd_cnt,
            u32::try_from(2 * MOST_PAYLOAD).expect("small")
        );
        assert_eq!(header.buf_alloc, BUFFER);
        connections.receive(&guest(key, Op::CreditRequest, 0, 0), &[]);
        assert_eq!(sent(&mut connections), vec![(Op::CreditUpdate, 0, vec![])]);
    }

    #[test]
    fn closing_is_said_after_the_last_bytes() {
        let mut connections = Connections::default();
        let key = established(&mut connections);
        assert!(connections.poll_write(key, &context(), b"last").is_ready());
        assert!(connections.poll_shutdown(key, &context()).is_pending());
        assert_eq!(
            sent(&mut connections),
            vec![
                (Op::Rw, 0, b"last".to_vec()),
                (Op::Shutdown, SHUTDOWN_SEND, vec![])
            ]
        );
        assert!(connections.poll_shutdown(key, &context()).is_ready());
        connections.receive(&guest(key, Op::Rw, 0, 3), b"bye");
        connections.receive(
            &guest(key, Op::Shutdown, SHUTDOWN_SEND | SHUTDOWN_RECEIVE, 0),
            &[],
        );
        let mut bytes = [0; 8];
        let mut buffer = ReadBuf::new(&mut bytes);
        assert!(
            connections
                .poll_read(key, &context(), &mut buffer)
                .is_ready()
        );
        assert_eq!(buffer.filled(), b"bye");
        let mut buffer = ReadBuf::new(&mut bytes);
        assert!(matches!(
            connections.poll_read(key, &context(), &mut buffer),
            Poll::Ready(Ok(()))
        ));
        assert!(buffer.filled().is_empty());
        connections.release(key);
        assert_eq!(sent(&mut connections), vec![(Op::Rst, 0, vec![])]);
        assert_eq!(connections.count(), 0);
    }

    #[test]
    fn a_dropped_connection_shuts_down_and_waits_for_the_machine() {
        let mut connections = Connections::default();
        let key = established(&mut connections);
        connections.release(key);
        assert_eq!(
            sent(&mut connections),
            vec![(Op::Shutdown, SHUTDOWN_SEND | SHUTDOWN_RECEIVE, vec![])]
        );
        assert_eq!(connections.count(), 1);
        connections.receive(&guest(key, Op::Rst, 0, 0), &[]);
        assert_eq!(connections.count(), 0);
        assert!(sent(&mut connections).is_empty());
    }

    #[test]
    fn a_reset_device_resets_every_connection() {
        let mut connections = Connections::default();
        let key = established(&mut connections);
        assert!(connections.poll_write(key, &context(), b"lost").is_ready());
        connections.reset();
        assert!(sent(&mut connections).is_empty());
        let mut bytes = [0; 8];
        let mut buffer = ReadBuf::new(&mut bytes);
        let Poll::Ready(Err(error)) = connections.poll_read(key, &context(), &mut buffer) else {
            panic!("the connection is reset");
        };
        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
        connections.release(key);
        assert_eq!(connections.count(), 0);
        assert!(connections.connect(PORT).is_err());
    }

    #[test]
    fn a_ready_driver_and_a_connection_from_the_machine_are_signs_that_it_may_listen() {
        let mut connections = Connections::default();
        let mut signs = connections.signs();
        signs.mark_unchanged();
        connections.ready();
        assert!(signs.has_changed().expect("the sender lives"));
        signs.mark_unchanged();
        let knock = Key {
            host: PORT,
            guest: 50_000,
        };
        connections.receive(&guest(knock, Op::Request, 0, 0), &[]);
        assert!(signs.has_changed().expect("the sender lives"));
        assert_eq!(sent(&mut connections), vec![(Op::Rst, 0, vec![])]);
    }
    fn unread(connections: &Connections, key: Key) -> usize {
        connections
            .open
            .get(&key)
            .map_or(0, |connection| connection.incoming.len())
    }

    #[test]
    fn a_machine_that_sends_past_the_room_said_loses_the_connection_at_the_room() {
        let mut connections = Connections::default();
        let key = established(&mut connections);
        let chunk = vec![7u8; MOST_PAYLOAD];
        let mut taken = 0;
        for _ in 0..16 * ROOM / MOST_PAYLOAD {
            connections.receive(&guest(key, Op::Rw, 0, chunk.len()), &chunk);
            assert!(unread(&connections, key) <= ROOM);
            taken = taken.max(unread(&connections, key));
        }
        assert_eq!(
            taken, ROOM,
            "the machine's data is taken up to the room said"
        );
        assert_eq!(unread(&connections, key), 0, "its buffered data is let go");
        let mut space = [0u8; 16];
        let mut buffer = ReadBuf::new(&mut space);
        let Poll::Ready(Err(error)) = connections.poll_read(key, &context(), &mut buffer) else {
            panic!("the host's side sees the connection ended");
        };
        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
        assert_eq!(sent(&mut connections), vec![(Op::Rst, 0, vec![])]);
    }

    /// A frame whose length is not what came with it, more or less, ends its
    /// connection: none of it is taken, and the host's side is told it reset.
    #[test]
    fn a_frame_whose_length_is_not_what_came_with_it_resets_its_connection() {
        for (said, came) in [(10, 4), (2, 4)] {
            let mut connections = Connections::default();
            let key = established(&mut connections);
            connections.receive(&guest(key, Op::Rw, 0, said), &vec![7u8; came]);
            assert_eq!(unread(&connections, key), 0, "none of it is taken");
            let mut space = [0u8; 16];
            let mut buffer = ReadBuf::new(&mut space);
            let Poll::Ready(Err(error)) = connections.poll_read(key, &context(), &mut buffer)
            else {
                panic!("the host's side sees the connection ended: {said} said, {came} came");
            };
            assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
            assert_eq!(sent(&mut connections), vec![(Op::Rst, 0, vec![])]);
        }
    }

    /// The guest's sender as Linux's: it sends at most the room the host
    /// last said, buf_alloc less what it sent that fwd_cnt has not counted.
    struct Keeping {
        sent: u32,
        room: u32,
        forwarded: u32,
    }

    impl Keeping {
        fn credit(&self) -> usize {
            let used = self.sent.wrapping_sub(self.forwarded);
            usize::try_from(self.room.saturating_sub(used)).unwrap_or(usize::MAX)
        }

        fn heard(&mut self, header: &Header) {
            self.room = header.buf_alloc;
            self.forwarded = header.fwd_cnt;
        }
    }

    #[test]
    fn a_machine_keeping_to_the_room_said_loses_nothing_to_a_slow_reader() {
        let mut connections = Connections::default();
        connections.ready();
        let key = connections.connect(PORT).expect("the driver is ready");
        let (request, _) = connections.next(4096).expect("a request");
        let mut machine = Keeping {
            sent: 0,
            room: 0,
            forwarded: 0,
        };
        machine.heard(&request);
        connections.receive(&guest(key, Op::Response, 0, 0), &[]);
        let total = 32 * ROOM;
        let stream: Vec<u8> = (0..total).map(|at| (at % 251) as u8).collect();
        let mut read = Vec::with_capacity(total);
        let mut space = vec![0u8; 3000];
        while read.len() < total {
            let at = usize::try_from(machine.sent).expect("a small count");
            let length = machine.credit().min(MOST_PAYLOAD).min(total - at);
            if length > 0 {
                connections.receive(&guest(key, Op::Rw, 0, length), &stream[at..at + length]);
                machine.sent = machine
                    .sent
                    .wrapping_add(u32::try_from(length).expect("small"));
            }
            let mut buffer = ReadBuf::new(&mut space);
            let Poll::Ready(Ok(())) = connections.poll_read(key, &context(), &mut buffer) else {
                panic!("the connection stays up and has bytes");
            };
            read.extend_from_slice(buffer.filled());
            while let Some((header, _)) = connections.next(4096) {
                assert_ne!(header.op, Op::Rst as u16, "the connection is never reset");
                machine.heard(&header);
            }
        }
        assert!(read == stream, "every byte arrives in order");
    }

    #[test]
    fn the_room_said_falls_as_the_buffer_fills_and_comes_back_as_it_is_read() {
        let mut connections = Connections::default();
        let key = established(&mut connections);
        let chunk = vec![1u8; MOST_PAYLOAD];
        for _ in 0..ROOM / MOST_PAYLOAD {
            connections.receive(&guest(key, Op::Rw, 0, chunk.len()), &chunk);
        }
        let mut space = vec![0u8; MOST_PAYLOAD];
        let mut buffer = ReadBuf::new(&mut space);
        assert!(
            connections
                .poll_read(key, &context(), &mut buffer)
                .is_ready()
        );
        let (update, _) = connections
            .next(4096)
            .expect("a credit update once a chunk is read");
        assert_eq!(update.op, Op::CreditUpdate as u16);
        assert_eq!(update.buf_alloc, BUFFER);
        assert_eq!(
            usize::try_from(update.fwd_cnt).expect("small"),
            MOST_PAYLOAD
        );
    }

    #[test]
    fn the_answers_owed_stop_the_taking_at_the_queue_and_the_same_one_is_owed_once() {
        const QUEUE: usize = 256;
        let mut connections = Connections::default();
        connections.ready();
        let wrong = |port: u32| Key {
            host: 9000,
            guest: port,
        };
        connections.receive(&guest(wrong(1), Op::Rw, 0, 0), &[]);
        connections.receive(&guest(wrong(1), Op::Rw, 0, 0), &[]);
        assert_eq!(
            sent(&mut connections).len(),
            1,
            "the same answer is owed once"
        );
        let started = std::time::Instant::now();
        let mut taken = 0u32;
        let mut answered = 0;
        while taken < 80_000 {
            while taken < 80_000 && connections.takes_more(QUEUE) {
                connections.receive(&guest(wrong(taken + 2), Op::Rw, 0, 0), &[]);
                taken += 1;
            }
            assert!(connections.due.len() <= QUEUE);
            answered += sent(&mut connections).len();
        }
        assert_eq!(answered, 80_000, "nothing is dropped");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "the time grows with the packets, not with their square: {:?}",
            started.elapsed()
        );
    }
}
