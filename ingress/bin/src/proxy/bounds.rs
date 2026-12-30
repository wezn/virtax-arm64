//! How much of an ingress node a connection to ports 80 and 443 may take,
//! and for how long: every connection shows what it is for within a while
//! or is closed, one on which no request is being answered is closed after
//! a while without one, and the node holds only so many at once, and only
//! so many from one address. The figures are the owner's to set; each is
//! one line here.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

/// How long a connection has to show what it is for: on 443 its ClientHello
/// and its whole TLS handshake, on 80 a request's whole head.
pub const SHOW_WITHIN: Duration = Duration::from_secs(10);

/// How long a connection on which no request is being answered stays open
/// without one.
pub const BETWEEN_REQUESTS: Duration = Duration::from_secs(60);

/// What one connection is reckoned to take of the node's memory.
const PER_CONNECTION: u64 = 32 * 1024;

/// The share of the host's memory the node's connections may take, one in.
const SHARE: u64 = 4;

/// The fewest connections a node holds at once, however small its host.
const AT_LEAST: usize = 1024;

/// The most connections a node holds at once from one address (one /64 of
/// IPv6).
const FROM_ONE: usize = 4096;

/// The most a node holds at once on a host of `memory` bytes: a quarter of
/// it at [`PER_CONNECTION`], never under [`AT_LEAST`].
pub fn most_at_once(memory: u64) -> usize {
    usize::try_from(memory / SHARE / PER_CONNECTION)
        .unwrap_or(usize::MAX)
        .max(AT_LEAST)
}

/// The host's memory, as the kernel says it: none when it cannot be read.
fn host_memory() -> Option<u64> {
    let said = std::fs::read_to_string("/proc/meminfo").ok()?;
    let kib: u64 = said
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))?
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()
        .ok()?;
    kib.checked_mul(1024)
}

/// Whom a count is kept for: an IPv4 address, or the /64 of an IPv6 one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Source {
    V4(std::net::Ipv4Addr),
    V6(u64),
}

impl Source {
    fn of(caller: IpAddr) -> Self {
        match caller.to_canonical() {
            IpAddr::V4(address) => Self::V4(address),
            IpAddr::V6(address) => Self::V6(prefix(address)),
        }
    }
}

fn prefix(address: Ipv6Addr) -> u64 {
    u64::try_from(address.to_bits() >> 64).unwrap_or_default()
}

#[derive(Default)]
struct Counts {
    all: usize,
    from: HashMap<Source, usize>,
}

/// The connections a node holds on ports 80 and 443, all its addresses
/// together.
#[derive(Clone)]
pub struct Bounds {
    counts: Arc<Mutex<Counts>>,
    most: usize,
    from_one: usize,
}

/// One connection the node holds, counted until its last clone is dropped:
/// a stream the connection is upgraded to holds one for as long as it is
/// open.
#[derive(Clone)]
pub struct Admitted {
    _place: Arc<Place>,
}

struct Place {
    counts: Arc<Mutex<Counts>>,
    from: Source,
}

impl Bounds {
    pub fn new(most: usize, from_one: usize) -> Self {
        Self {
            counts: Arc::default(),
            most,
            from_one,
        }
    }

    /// The node's bounds as this host's memory has them, reckoned once.
    pub fn of_this_host() -> Self {
        let most = host_memory().map_or(AT_LEAST, most_at_once);
        tracing::info!(
            most,
            from_one = FROM_ONE,
            "the connections this node holds at once on ports 80 and 443"
        );
        Self::new(most, FROM_ONE)
    }

    /// The connection of `caller` counted, or none when the node holds as
    /// many as it may, or as many from that address: it is closed at once.
    pub fn admit(&self, caller: IpAddr) -> Option<Admitted> {
        let from = Source::of(caller);
        let mut counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        let theirs = counts.from.get(&from).copied().unwrap_or_default();
        if counts.all >= self.most || theirs >= self.from_one {
            return None;
        }
        counts.all += 1;
        counts.from.insert(from, theirs + 1);
        drop(counts);
        Some(Admitted {
            _place: Arc::new(Place {
                counts: Arc::clone(&self.counts),
                from,
            }),
        })
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        counts.all = counts.all.saturating_sub(1);
        if let Some(theirs) = counts.from.get_mut(&self.from) {
            *theirs = theirs.saturating_sub(1);
            if *theirs == 0 {
                counts.from.remove(&self.from);
            }
        }
    }
}

/// The requests under way on one connection, and when the last of them
/// ended: kept with no lock and no wake, so a request costs two atomic
/// steps; the idle watch looks at them only when its own timer fires.
#[derive(Clone)]
pub struct UnderWay(Arc<Under>);

struct Under {
    count: std::sync::atomic::AtomicUsize,
    /// Whether a write to the caller waits: the kernel takes no more of it
    /// until the caller reads. The connection is not idle meanwhile.
    waiting: std::sync::atomic::AtomicBool,
    /// When the write that waits began to, in milliseconds from `since`: a
    /// caller that takes nothing for the idle time from then is let go.
    waited_from: std::sync::atomic::AtomicU64,
    /// When the count last reached none, in milliseconds from `since`.
    quiet_at: std::sync::atomic::AtomicU64,
    since: tokio::time::Instant,
}

/// One request under way, until its response's last byte is sent or its
/// sending is given up.
pub struct Answering(Arc<Under>);

impl Under {
    fn now(&self) -> u64 {
        u64::try_from(self.since.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

impl UnderWay {
    pub fn new() -> Self {
        Self(Arc::new(Under {
            count: std::sync::atomic::AtomicUsize::new(0),
            waiting: std::sync::atomic::AtomicBool::new(false),
            waited_from: std::sync::atomic::AtomicU64::new(0),
            quiet_at: std::sync::atomic::AtomicU64::new(0),
            since: tokio::time::Instant::now(),
        }))
    }

    pub fn begin(&self) -> Answering {
        self.0
            .count
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Answering(Arc::clone(&self.0))
    }

    /// `stream`, the caller's, with its writes watched: while one waits,
    /// the connection is under way, and its idle time is counted from when
    /// the last of them was taken.
    pub fn writing<S>(&self, stream: S) -> Writing<S> {
        Writing {
            stream,
            under: Arc::clone(&self.0),
        }
    }

    /// Ends once `between` has gone by with no request under way and
    /// nothing waiting to be written to the caller, or with a write to the
    /// caller waiting all along, whatever is under way.
    pub async fn idle(&self, between: Duration) {
        let mut until = self.0.since + between;
        loop {
            tokio::time::sleep_until(until).await;
            let now = tokio::time::Instant::now();
            if let Some(stalled) = self.0.stalled_at(between) {
                if now >= stalled {
                    return;
                }
                until = stalled;
                continue;
            }
            if self.0.count.load(std::sync::atomic::Ordering::Acquire) != 0 {
                until = now + between;
                continue;
            }
            let quiet = self.0.since
                + Duration::from_millis(self.0.quiet_at.load(std::sync::atomic::Ordering::Acquire));
            if now >= quiet + between {
                return;
            }
            until = quiet + between;
        }
    }
}

impl UnderWay {
    /// Ends once a write to the caller has waited `between`, and never for
    /// quiet: the bound of a connection upgraded to another protocol, which
    /// is kept for as long as both its ends keep it.
    pub async fn stalled(&self, between: Duration) {
        let mut until = self.0.since + between;
        loop {
            tokio::time::sleep_until(until).await;
            let now = tokio::time::Instant::now();
            match self.0.stalled_at(between) {
                Some(stalled) if now >= stalled => return,
                Some(stalled) => until = stalled,
                None => until = now + between,
            }
        }
    }
}

impl Under {
    /// When a write to the caller that waits will have waited `between`, if
    /// one waits.
    fn stalled_at(&self, between: Duration) -> Option<tokio::time::Instant> {
        use std::sync::atomic::Ordering;
        self.waiting.load(Ordering::Acquire).then(|| {
            self.since + Duration::from_millis(self.waited_from.load(Ordering::Acquire)) + between
        })
    }
}

/// The caller's stream of one connection, whose writes count as under way
/// while they wait ([`UnderWay::writing`]).
pub struct Writing<S> {
    stream: S,
    under: Arc<Under>,
}

impl Under {
    /// Says what a write or a flush to the caller came to: one that waits
    /// holds the connection under way, for the idle time from when it began
    /// to; one taken after a wait ends it, and the connection's quiet is
    /// counted from then. Only the connection's own task writes, so a wait's
    /// start is stored before it is said to wait.
    fn wrote<T>(&self, polled: std::task::Poll<T>) -> std::task::Poll<T> {
        use std::sync::atomic::Ordering;
        match polled.is_pending() {
            true => {
                if !self.waiting.load(Ordering::Acquire) {
                    self.waited_from.store(self.now(), Ordering::Release);
                    self.waiting.store(true, Ordering::Release);
                }
            }
            false => {
                if self.waiting.swap(false, Ordering::AcqRel) {
                    self.quiet_at.fetch_max(self.now(), Ordering::AcqRel);
                }
            }
        }
        polled
    }
}

impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for Writing<S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for Writing<S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let polled = std::pin::Pin::new(&mut self.stream).poll_write(cx, buf);
        self.under.wrote(polled)
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let polled = std::pin::Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        self.under.wrote(polled)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let polled = std::pin::Pin::new(&mut self.stream).poll_flush(cx);
        self.under.wrote(polled)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

impl Drop for Answering {
    fn drop(&mut self) {
        let now = self.0.now();
        if self
            .0
            .count
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel)
            == 1
        {
            self.0
                .quiet_at
                .fetch_max(now, std::sync::atomic::Ordering::AcqRel);
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "bounds/tls_tests.rs"]
mod tls_tests;
