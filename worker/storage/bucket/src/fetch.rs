use std::collections::VecDeque;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::try_join_all;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, sleep, timeout_at};

use crate::{Client, Condition, ETag, Error, Key, Piece, Range, Tried};

/// Bytes `at ..` of `key`, as many as `into` holds.
#[derive(Debug)]
pub struct Want<'a> {
    pub key: &'a Key,
    pub at: u64,
    pub into: &'a mut [u8],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InFlight {
    Fixed(NonZeroUsize),
    /// One more after as many answers as are in flight; half as many after a
    /// SlowDown.
    Adaptive {
        first: NonZeroUsize,
        most: NonZeroUsize,
    },
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Hedge {
    Off,
    /// A second request for a read of at most `most_size` bytes once the first
    /// has taken `times` the `quantile` of the last ones like it, and never
    /// before `least`: on a store whose own tail is short, as S3 Express One
    /// Zone's, a hedge is for a stall, not for the tail. The request that
    /// loses is read to its end, its connection kept, when the read is at most
    /// `drain_up_to` bytes: cheaper than a new connection's handshake.
    After {
        quantile: f64,
        times: f64,
        least: Duration,
        most_size: u64,
        drain_up_to: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct FetchSettings {
    /// A longer want is split into reads of this size, in parallel.
    pub part: NonZeroU64,
    pub in_flight: InFlight,
    pub hedge: Hedge,
    /// Wants of one key this close are read together, up to `part` in all.
    pub join_gap: u64,
    pub first_back_off: Duration,
    pub most_back_off: Duration,
    /// The most bytes of reads on their way at once: the store's own knee,
    /// past which more in flight reads no faster and waits longer. Reads
    /// under `SMALL_READ` are not counted against it; the count of requests
    /// in flight grows, as it adapts, only as far as this lets it.
    pub bytes_in_flight: u64,
    /// How long after a write or a delete is cut (its deadline passed, its
    /// connection lost) it may still land: the store applies a request it
    /// took within this, or never. Nothing is handed on before.
    pub lands_within: Duration,
}

/// A read under this many bytes is not held to `bytes_in_flight`: a header,
/// a guest's small read.
pub const SMALL_READ: u64 = 64 << 10;

impl FetchSettings {
    /// As measured on 19 December 2026 (notes/s3-pool.md): S3 Express One
    /// Zone reads fastest with 64 pieces of 4 MiB in flight, 256 MiB, and
    /// slower past it; a general purpose bucket still reads faster at 256,
    /// 1 GiB.
    #[must_use]
    pub fn for_service(service: crate::Service) -> Self {
        Self {
            bytes_in_flight: match service {
                crate::Service::S3Express => 256 << 20,
                _ => 1 << 30,
            },
            ..Self::default()
        }
    }
}

impl Default for FetchSettings {
    fn default() -> Self {
        Self {
            part: NonZeroU64::new(8 << 20).unwrap_or(NonZeroU64::MIN),
            in_flight: InFlight::Adaptive {
                first: NonZeroUsize::new(16).unwrap_or(NonZeroUsize::MIN),
                most: NonZeroUsize::new(256).unwrap_or(NonZeroUsize::MIN),
            },
            hedge: Hedge::After {
                quantile: 0.99,
                times: 2.0,
                least: Duration::from_millis(25),
                most_size: 1 << 20,
                drain_up_to: 256 << 10,
            },
            join_gap: 64 << 10,
            first_back_off: Duration::from_millis(20),
            most_back_off: Duration::from_secs(1),
            bytes_in_flight: 256 << 20,
            lands_within: Duration::from_secs(30),
        }
    }
}

/// Why a fetch or a store did not finish.
#[derive(Debug, thiserror::Error)]
pub enum Failed {
    #[error("the store refused: {0}")]
    Refused(#[source] Error),
    #[error("not done by the deadline after {tries} tries; the last failure: {last:?}")]
    Deadline { tries: u32, last: Option<Error> },
    /// A conditional write's condition failed after an earlier try of it may
    /// have been written: the object there may be this one.
    #[error("the condition failed after a try that may have been written")]
    Unsure,
}

/// The tries asked again, by why the one before failed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Retried {
    /// The connection closed or reset under the request, or could not be
    /// made, or a body came short.
    pub connection: u64,
    pub timeout: u64,
    /// SlowDown (503).
    pub slowed: u64,
    /// ConditionalRequestConflict (409): another conditional write raced it.
    pub conflict: u64,
    /// Any other 5xx.
    pub server: u64,
    /// A session or a key not had yet.
    pub other: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub requests: u64,
    pub retried: Retried,
    pub retries: u64,
    pub slowed: u64,
    pub hedges: u64,
    pub hedges_won: u64,
    pub in_flight_limit: u64,
    /// The most bytes of reads held to `bytes_in_flight` that were on their
    /// way at once.
    pub bytes_in_flight_most: u64,
}

/// Reads and writes with deadlines in place of errors: what can be asked again
/// is asked again, backing off, until it is done or the deadline comes.
#[derive(Clone)]
pub struct Fetcher {
    inner: Arc<Inner>,
}

struct Inner {
    client: Client,
    settings: FetchSettings,
    limit: Arc<Limit>,
    /// `bytes_in_flight`, in KiB.
    bytes: Arc<Semaphore>,
    learned: Arc<Mutex<Learned>>,
    random: Mutex<u64>,
    counts: Counters,
    /// For each key a write or a delete of it was cut: until when that try
    /// may still land.
    cut: Mutex<std::collections::HashMap<Key, std::time::Instant>>,
}

#[derive(Default)]
struct Counters {
    requests: AtomicU64,
    retries: AtomicU64,
    slowed: AtomicU64,
    retried_connection: AtomicU64,
    retried_timeout: AtomicU64,
    retried_slowed: AtomicU64,
    retried_conflict: AtomicU64,
    retried_server: AtomicU64,
    retried_other: AtomicU64,
    hedges: AtomicU64,
    hedges_won: AtomicU64,
    bytes_now: AtomicU64,
    bytes_most: AtomicU64,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn bump(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}

struct Read<'a, 'b> {
    key: &'a Key,
    pieces: Vec<Piece<'b>>,
    /// Only of this writing, where one is given.
    tag: Option<&'a ETag>,
}

impl Read<'_, '_> {
    fn end(&self) -> u64 {
        self.pieces
            .last()
            .map_or(0, |last| last.at + len(last.into))
    }

    fn span(&self) -> u64 {
        match (self.pieces.first(), self.pieces.last()) {
            (Some(first), Some(last)) => last.at + len(last.into) - first.at,
            _ => 0,
        }
    }
}

fn len(bytes: &[u8]) -> u64 {
    u64::try_from(bytes.len()).unwrap_or(u64::MAX)
}

impl Fetcher {
    #[must_use]
    pub fn new(client: Client, settings: FetchSettings) -> Self {
        Self {
            inner: Arc::new(Inner {
                limit: Arc::new(Limit::new(
                    settings.in_flight,
                    settings.first_back_off,
                    settings.most_back_off,
                )),
                bytes: Arc::new(Semaphore::new(
                    usize::try_from(settings.bytes_in_flight.div_ceil(1024)).unwrap_or(usize::MAX),
                )),
                client,
                settings,
                learned: Arc::new(Mutex::new(Learned::default())),
                random: Mutex::new(0x5eed),
                counts: Counters::default(),
                cut: Mutex::new(std::collections::HashMap::new()),
            }),
        }
    }

    /// Every want filled by `by`: long ones split into parts read in parallel,
    /// near ones of a key joined into one read, each straight into its buffer.
    ///
    /// # Errors
    ///
    /// [`Failed::Refused`] at once when the store refuses in a way asking
    /// again cannot change; [`Failed::Deadline`] when `by` comes first.
    pub async fn fetch(&self, wants: &mut [Want<'_>], by: Instant) -> Result<(), Failed> {
        let reads = plan(wants, &self.inner.settings);
        try_join_all(reads.into_iter().map(|mut read| async move {
            let end = read.end();
            match self.inner.read(&mut read, by).await? {
                reached if reached >= end => Ok(()),
                size => Err(Failed::Refused(Error::Beyond { size })),
            }
        }))
        .await
        .map(|_| ())
    }

    /// Bytes `from ..` of `key` into `into` in one GET, so that they are all of
    /// one writing of the object, never split; how many there were, fewer than
    /// `into` holds where the object ends first.
    ///
    /// # Errors
    ///
    /// As [`Fetcher::fetch`]; an absent object is `Refused(Error::NotFound)`.
    pub async fn fetch_whole(
        &self,
        key: &Key,
        from: u64,
        into: &mut [u8],
        by: Instant,
    ) -> Result<usize, Failed> {
        self.fetch_whole_if(key, from, into, None, by).await
    }

    /// As [`Fetcher::fetch_whole`], only of the writing `tag` names where one
    /// is given.
    ///
    /// # Errors
    ///
    /// As [`Fetcher::fetch_whole`]; `Refused(Error::PreconditionFailed)` when
    /// the object is another writing.
    pub async fn fetch_whole_if(
        &self,
        key: &Key,
        from: u64,
        into: &mut [u8],
        tag: Option<&ETag>,
        by: Instant,
    ) -> Result<usize, Failed> {
        if into.is_empty() {
            return Ok(0);
        }
        let mut read = Read {
            key,
            pieces: vec![Piece { at: from, into }],
            tag,
        };
        let reached = self.inner.read(&mut read, by).await?;
        Ok(usize::try_from(reached.saturating_sub(from))
            .unwrap_or(usize::MAX)
            .min(read.pieces[0].into.len()))
    }

    /// `body` at `key` by `by`.
    ///
    /// # Errors
    ///
    /// As [`Fetcher::fetch`]; [`Failed::Unsure`] when a conditional write's
    /// condition failed after an earlier try may have gone through.
    pub async fn store(
        &self,
        key: &Key,
        body: Bytes,
        condition: &Condition,
        tried: Tried,
        by: Instant,
    ) -> Result<ETag, Failed> {
        let inner = &self.inner;
        let mut tries = 0;
        let mut last = None;
        let mut maybe_written = tried == Tried::Again;
        loop {
            let attempt = timeout_at(by, async {
                let _permit = inner.limit.acquire().await;
                bump(&inner.counts.requests);
                inner.client.put(key, body.clone(), condition).await
            })
            .await;
            match attempt {
                Err(_) => {
                    // Cut while on its way: it may still land.
                    inner.cut_try(key);
                    return Err(Failed::Deadline { tries, last });
                }
                Ok(Ok(tag)) => {
                    inner.limit.answered();
                    return Ok(tag);
                }
                Ok(Err(Error::PreconditionFailed)) if maybe_written => {
                    return Err(Failed::Unsure);
                }
                Ok(Err(error)) if !error.retryable() => return Err(Failed::Refused(error)),
                Ok(Err(error)) => {
                    if !matches!(error, Error::SlowDown { .. }) {
                        inner.cut_try(key);
                    }
                    maybe_written |= !matches!(error, Error::SlowDown { .. });
                    tries += 1;
                    if let Waited::PastDeadline = inner.wait(&error, tries, by).await {
                        return Err(Failed::Deadline {
                            tries,
                            last: Some(error),
                        });
                    }
                    last = Some(error);
                }
            }
        }
    }

    /// `body` at the end of `key`, which is `offset` bytes long, by `by`
    /// (S3 Express One Zone's write offset). A try cut after the store may
    /// have taken it is settled by reading back: ours if what the object
    /// holds from `offset` is `body`, or its first bytes, the rest then
    /// appended from where the object ends.
    ///
    /// # Errors
    ///
    /// As [`Fetcher::fetch`]; `Refused(Error::WrongOffset)` when the object
    /// is not `offset` long and not ours.
    pub async fn append(
        &self,
        key: &Key,
        offset: u64,
        body: Bytes,
        tag: Option<&ETag>,
        tried: Tried,
        by: Instant,
    ) -> Result<ETag, Failed> {
        let inner = &self.inner;
        let mut tries = 0;
        let mut last = None;
        let mut maybe_written = tried == Tried::Again;
        loop {
            let attempt = timeout_at(by, async {
                let _permit = inner.limit.acquire().await;
                bump(&inner.counts.requests);
                match tag {
                    Some(tag) => inner.client.append_if(key, offset, body.clone(), tag).await,
                    None => inner.client.append(key, offset, body.clone()).await,
                }
            })
            .await;
            match attempt {
                Err(_) => {
                    // Cut while on its way: it may still land.
                    inner.cut_try(key);
                    return Err(Failed::Deadline { tries, last });
                }
                Ok(Ok(tag)) => {
                    inner.limit.answered();
                    return Ok(tag);
                }
                Ok(Err(Error::WrongOffset | Error::PreconditionFailed)) if maybe_written => {
                    return self.appended(key, offset, &body, by).await;
                }
                Ok(Err(error)) if !error.retryable() => return Err(Failed::Refused(error)),
                Ok(Err(error)) => {
                    if !matches!(error, Error::SlowDown { .. }) {
                        inner.cut_try(key);
                    }
                    maybe_written |= !matches!(error, Error::SlowDown { .. });
                    tries += 1;
                    if let Waited::PastDeadline = inner.wait(&error, tries, by).await {
                        return Err(Failed::Deadline {
                            tries,
                            last: Some(error),
                        });
                    }
                    last = Some(error);
                }
            }
        }
    }

    async fn appended(
        &self,
        key: &Key,
        offset: u64,
        body: &Bytes,
        by: Instant,
    ) -> Result<ETag, Failed> {
        let client = &self.inner.client;
        let late = || Failed::Deadline {
            tries: 0,
            last: None,
        };
        // A passing failure of the HEAD is asked again to the deadline, as
        // the append's own are: never taken as a refusal.
        let mut tries = 0;
        let head = loop {
            match timeout_at(by, client.head(key)).await.map_err(|_| late())? {
                Ok(head) => break head,
                Err(error) if error.retryable() => {
                    tries += 1;
                    if let Waited::PastDeadline = self.inner.wait(&error, tries, by).await {
                        return Err(Failed::Deadline {
                            tries,
                            last: Some(error),
                        });
                    }
                }
                Err(error) => return Err(Failed::Refused(error)),
            }
        };
        let end = offset + len(body);
        let Some(head) = head.filter(|head| head.size > offset && head.size <= end) else {
            return Err(Failed::Refused(Error::WrongOffset));
        };
        // What the object holds from `offset` must be the first of these
        // bytes: all of them (the try was taken), or some (an earlier try of
        // fewer was), the rest then appended from where it ends.
        let landed = usize::try_from(head.size - offset).unwrap_or(usize::MAX);
        let Some(tag) = head.etag else {
            return Err(Failed::Refused(Error::WrongOffset));
        };
        // Read back from the writing the HEAD named: bytes and tag of one
        // writing, or none.
        let mut there = vec![0; landed];
        let count = match self
            .fetch_whole_if(key, offset, &mut there, Some(&tag), by)
            .await
        {
            Err(Failed::Refused(Error::PreconditionFailed)) => {
                return Err(Failed::Refused(Error::WrongOffset));
            }
            read => read?,
        };
        if count != landed || there != body[..landed] {
            return Err(Failed::Refused(Error::WrongOffset));
        }
        if landed == body.len() {
            return Ok(tag);
        }
        // The rest, on the writing it follows, as any append is asked: a
        // passing failure asked again, and a try cut marked as one that may
        // still land.
        let rest = body.slice(landed..);
        Box::pin(self.append(key, head.size, rest, Some(&tag), Tried::First, by)).await
    }

    /// `key` gone by `by`; an absent key counts as deleted.
    ///
    /// # Errors
    ///
    /// As [`Fetcher::fetch`].
    pub async fn delete(&self, key: &Key, tag: Option<&ETag>, by: Instant) -> Result<(), Failed> {
        let inner = &self.inner;
        let mut tries = 0;
        let mut last = None;
        loop {
            let attempt = timeout_at(by, async {
                let _permit = inner.limit.acquire().await;
                bump(&inner.counts.requests);
                match tag {
                    Some(tag) => inner.client.delete_if(key, tag).await,
                    None => inner.client.delete(key).await,
                }
            })
            .await;
            match attempt {
                Err(_) => {
                    // Cut while on its way: it may still land.
                    inner.cut_try(key);
                    return Err(Failed::Deadline { tries, last });
                }
                Ok(Ok(())) => {
                    inner.limit.answered();
                    return Ok(());
                }
                Ok(Err(error)) if !error.retryable() => return Err(Failed::Refused(error)),
                Ok(Err(error)) => {
                    if !matches!(error, Error::SlowDown { .. }) {
                        inner.cut_try(key);
                    }
                    tries += 1;
                    if let Waited::PastDeadline = inner.wait(&error, tries, by).await {
                        return Err(Failed::Deadline {
                            tries,
                            last: Some(error),
                        });
                    }
                    last = Some(error);
                }
            }
        }
    }

    /// Until when a write or a delete of `key` asked of the store and cut may
    /// still land; none when every one asked has landed or never will.
    #[must_use]
    pub fn settled_by(&self, key: &Key) -> Option<std::time::Instant> {
        let mut cut = locked(&self.inner.cut);
        let now = std::time::Instant::now();
        cut.retain(|_, until| *until > now);
        cut.get(key).copied()
    }

    #[must_use]
    pub fn client(&self) -> &Client {
        &self.inner.client
    }

    #[must_use]
    pub fn counts(&self) -> Counts {
        let counts = &self.inner.counts;
        Counts {
            requests: counts.requests.load(Ordering::Relaxed),
            retries: counts.retries.load(Ordering::Relaxed),
            retried: Retried {
                connection: counts.retried_connection.load(Ordering::Relaxed),
                timeout: counts.retried_timeout.load(Ordering::Relaxed),
                slowed: counts.retried_slowed.load(Ordering::Relaxed),
                conflict: counts.retried_conflict.load(Ordering::Relaxed),
                server: counts.retried_server.load(Ordering::Relaxed),
                other: counts.retried_other.load(Ordering::Relaxed),
            },
            slowed: counts.slowed.load(Ordering::Relaxed),
            hedges: counts.hedges.load(Ordering::Relaxed),
            hedges_won: counts.hedges_won.load(Ordering::Relaxed),
            in_flight_limit: u64::try_from(self.inner.limit.limit()).unwrap_or(u64::MAX),
            bytes_in_flight_most: counts.bytes_most.load(Ordering::Relaxed),
        }
    }
}

fn plan<'a, 'b>(wants: &'b mut [Want<'a>], settings: &FetchSettings) -> Vec<Read<'a, 'b>> {
    let part = usize::try_from(settings.part.get()).unwrap_or(usize::MAX);
    let mut parts: Vec<(&'a Key, Piece<'b>)> = Vec::new();
    for want in wants.iter_mut() {
        let mut at = want.at;
        for into in want.into.chunks_mut(part) {
            let step = len(into);
            parts.push((want.key, Piece { at, into }));
            at += step;
        }
    }
    parts.sort_by(|(one, a), (other, b)| one.cmp(other).then(a.at.cmp(&b.at)));
    let mut reads: Vec<Read<'a, 'b>> = Vec::new();
    for (key, piece) in parts {
        let end = piece.at + len(piece.into);
        let joins = reads.last().is_some_and(|read| {
            let first = read.pieces.first().map_or(0, |first| first.at);
            let last = read
                .pieces
                .last()
                .map_or(0, |last| last.at + len(last.into));
            read.key == key
                && piece.at >= last
                && piece.at - last <= settings.join_gap
                && end - first <= settings.part.get()
        });
        match (joins, reads.last_mut()) {
            (true, Some(read)) => read.pieces.push(piece),
            _ => reads.push(Read {
                key,
                pieces: vec![piece],
                tag: None,
            }),
        }
    }
    reads
}

/// Bytes of a read held against `bytes_in_flight` until it ends.
struct BytesHeld<'a> {
    _permit: OwnedSemaphorePermit,
    bytes: u64,
    counts: &'a Counters,
}

impl Drop for BytesHeld<'_> {
    fn drop(&mut self) {
        self.counts
            .bytes_now
            .fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

impl Inner {
    /// Waits for room for a read of `span` bytes under `bytes_in_flight`; a
    /// small read takes none. A read larger than the bound takes all of it.
    async fn bytes_for(&self, span: u64) -> Option<BytesHeld<'_>> {
        if span < SMALL_READ {
            return None;
        }
        let total = self.settings.bytes_in_flight.div_ceil(1024).max(1);
        let units = span.div_ceil(1024).min(total);
        let permit = Arc::clone(&self.bytes)
            .acquire_many_owned(u32::try_from(units).unwrap_or(u32::MAX))
            .await
            .ok()?;
        let bytes = units * 1024;
        let now = self.counts.bytes_now.fetch_add(bytes, Ordering::AcqRel) + bytes;
        self.counts.bytes_most.fetch_max(now, Ordering::AcqRel);
        Some(BytesHeld {
            _permit: permit,
            bytes,
            counts: &self.counts,
        })
    }

    /// A try of a write or a delete of `key` was cut: it may land until
    /// `lands_within` from now.
    fn cut_try(&self, key: &Key) {
        let until = std::time::Instant::now() + self.settings.lands_within;
        let mut cut = locked(&self.cut);
        let at = cut.entry(key.clone()).or_insert(until);
        *at = (*at).max(until);
    }

    async fn read(&self, read: &mut Read<'_, '_>, by: Instant) -> Result<u64, Failed> {
        let mut tries = 0;
        let mut last = None;
        loop {
            let attempt = timeout_at(by, async {
                let _bytes = self.bytes_for(read.span()).await;
                let permit = self.limit.acquire().await;
                self.attempt(read, permit).await
            })
            .await;
            match attempt {
                Err(_) => return Err(Failed::Deadline { tries, last }),
                Ok(Ok(reached)) => {
                    self.limit.answered();
                    return Ok(reached);
                }
                Ok(Err(error)) if !error.retryable() => return Err(Failed::Refused(error)),
                Ok(Err(error)) => {
                    tries += 1;
                    if let Waited::PastDeadline = self.wait(&error, tries, by).await {
                        return Err(Failed::Deadline {
                            tries,
                            last: Some(error),
                        });
                    }
                    last = Some(error);
                }
            }
        }
    }

    async fn wait(&self, error: &Error, tries: u32, by: Instant) -> Waited {
        bump(&self.counts.retries);
        bump(match error {
            Error::Connect(_) | Error::Transport(_) | Error::ShortBody { .. } => {
                &self.counts.retried_connection
            }
            Error::Timeout(_) => &self.counts.retried_timeout,
            Error::SlowDown { .. } => &self.counts.retried_slowed,
            Error::Conflict => &self.counts.retried_conflict,
            Error::Status { .. } => &self.counts.retried_server,
            _ => &self.counts.retried_other,
        });
        let asked = match error {
            Error::SlowDown { retry_after } => {
                bump(&self.counts.slowed);
                self.limit.slowed();
                *retry_after
            }
            // A request that timed out is the sign of a link or a store
            // saturated: fewer are asked at once, as after a SlowDown.
            Error::Timeout(_) => {
                bump(&self.counts.slowed);
                self.limit.slowed();
                None
            }
            _ => None,
        };
        let ceiling = self
            .settings
            .first_back_off
            .saturating_mul(1 << tries.saturating_sub(1).min(16))
            .min(self.settings.most_back_off);
        let wait = ceiling
            .mul_f64(self.unit())
            .max(asked.unwrap_or(Duration::ZERO));
        match Instant::now() + wait < by {
            true => {
                sleep(wait).await;
                Waited::Enough
            }
            false => Waited::PastDeadline,
        }
    }

    #[expect(clippy::cast_precision_loss, reason = "53 bits are exact")]
    fn unit(&self) -> f64 {
        let mut state = locked(&self.random);
        *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) >> 11) as f64 / (1_u64 << 53) as f64
    }

    /// How long the first request is waited for before a second, and whether
    /// the loser of the two is read to its end.
    fn hedge_after(&self, span: u64) -> Option<(Duration, bool)> {
        match self.settings.hedge {
            Hedge::Off => None,
            Hedge::After {
                quantile,
                times,
                least,
                most_size,
                drain_up_to,
            } => (span <= most_size)
                .then(|| locked(&self.learned).quantile(span, quantile))
                .flatten()
                .map(|learned| {
                    (
                        learned.mul_f64(times.max(1.0)).max(least),
                        span <= drain_up_to,
                    )
                }),
        }
    }

    async fn attempt(&self, read: &mut Read<'_, '_>, permit: Permit) -> Result<u64, Error> {
        let span = read.span();
        let started = Instant::now();
        bump(&self.counts.requests);
        let Some((after, drain)) = self.hedge_after(span) else {
            let done = self
                .client
                .get_pieces_if(read.key, &mut read.pieces, read.tag)
                .await;
            if done.is_ok() {
                locked(&self.learned).add(span, started.elapsed());
            }
            return done;
        };
        if drain {
            return self.attempt_drained(read, span, after, permit).await;
        }
        let _permit = permit;
        let range = Range::new(
            read.pieces.first().map_or(0, |first| first.at),
            NonZeroU64::new(span).unwrap_or(NonZeroU64::MIN),
        );
        let mut scratch = vec![0; usize::try_from(span).unwrap_or(0)];
        let won = {
            let first = self
                .client
                .get_pieces_if(read.key, &mut read.pieces, read.tag);
            tokio::pin!(first);
            tokio::select! {
                done = &mut first => {
                    if done.is_ok() {
                        locked(&self.learned).add(span, started.elapsed());
                    }
                    return done;
                }
                () = sleep(after) => {}
            }
            bump(&self.counts.hedges);
            bump(&self.counts.requests);
            let mut hedge = [Piece {
                at: range.start(),
                into: &mut scratch,
            }];
            let second = self.client.get_pieces_if(read.key, &mut hedge, read.tag);
            tokio::pin!(second);
            let mut first_failed = None;
            let mut second_failed = None;
            loop {
                tokio::select! {
                    done = &mut first, if first_failed.is_none() => match done {
                        Ok(reached) => break Ok(Won::First(reached)),
                        Err(error) if second_failed.is_some() => break Err(error),
                        Err(error) => first_failed = Some(error),
                    },
                    done = &mut second, if second_failed.is_none() => match done {
                        Ok(reached) => break Ok(Won::Second(reached)),
                        Err(error) => match first_failed.take() {
                            Some(first) => break Err(first),
                            None => second_failed = Some(error),
                        },
                    },
                }
            }
        };
        match won? {
            // Only the first request's own time is learned: a race the hedge
            // won says only that the first took longer.
            Won::First(reached) => {
                locked(&self.learned).add(span, started.elapsed());
                Ok(reached)
            }
            Won::Second(reached) => {
                bump(&self.counts.hedges_won);
                let base = range.start();
                let held = usize::try_from(reached.saturating_sub(base))
                    .unwrap_or(usize::MAX)
                    .min(scratch.len());
                for piece in &mut read.pieces {
                    let from = usize::try_from(piece.at - base).unwrap_or(usize::MAX);
                    let to = (from + piece.into.len()).min(held);
                    if from < to {
                        piece.into[..to - from].copy_from_slice(&scratch[from..to]);
                    }
                }
                Ok(reached)
            }
        }
    }
}

impl Inner {
    /// A small read raced as two requests that own their buffers: the one
    /// that loses goes on to its end on its own, and its connection is given
    /// back to be used again, where dropping it would cost a new connection.
    async fn attempt_drained(
        &self,
        read: &mut Read<'_, '_>,
        span: u64,
        after: Duration,
        permit: Permit,
    ) -> Result<u64, Error> {
        let base = read.pieces.first().map_or(0, |first| first.at);
        let size = usize::try_from(span).unwrap_or(0);
        // Each racer holds its in-flight permit until it ends, so a loser left
        // to finish still counts against the limit; the first learns its own
        // time, whether it wins or not.
        let tag = read.tag.cloned();
        let racer =
            |client: Client, key: Key, permit: Permit, learn: Option<Arc<Mutex<Learned>>>| {
                let tag = tag.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let started = Instant::now();
                    let mut into = vec![0; size];
                    let reached = client
                        .get_pieces_if(
                            &key,
                            &mut [Piece {
                                at: base,
                                into: &mut into,
                            }],
                            tag.as_ref(),
                        )
                        .await;
                    if let (Ok(_), Some(learned)) = (&reached, learn) {
                        locked(&learned).add(span, started.elapsed());
                    }
                    (reached, into)
                })
            };
        let joined = |handle: Result<(Result<u64, Error>, Vec<u8>), tokio::task::JoinError>| {
            handle.unwrap_or_else(|_| {
                (
                    Err(Error::Connect(std::io::Error::other(
                        "the read's task ended",
                    ))),
                    Vec::new(),
                )
            })
        };
        let mut first = racer(
            self.client.clone(),
            read.key.clone(),
            permit,
            Some(Arc::clone(&self.learned)),
        );
        let won = tokio::select! {
            done = &mut first => Some(joined(done)),
            () = sleep(after) => None,
        };
        let (reached, into, second_won) = match won {
            Some((Ok(reached), into)) => (Ok(reached), into, false),
            Some((Err(error), _)) => return Err(error),
            None => match self.limit.try_acquire() {
                // No room under the limit for a second request: the first is
                // waited for alone.
                None => {
                    let (reached, into) = joined(first.await);
                    (reached, into, false)
                }
                Some(room) => {
                    bump(&self.counts.hedges);
                    bump(&self.counts.requests);
                    let mut second = racer(self.client.clone(), read.key.clone(), room, None);
                    // Neither is aborted: the one that loses finishes on its own.
                    let (done, other, second_first) = tokio::select! {
                        done = &mut first => (joined(done), second, false),
                        done = &mut second => (joined(done), first, true),
                    };
                    match done {
                        (Ok(reached), into) => (Ok(reached), into, second_first),
                        (Err(_), _) => {
                            let (reached, into) = joined(other.await);
                            (reached, into, !second_first)
                        }
                    }
                }
            },
        };
        let reached = reached?;
        if second_won {
            bump(&self.counts.hedges_won);
        }
        let held = usize::try_from(reached.saturating_sub(base))
            .unwrap_or(usize::MAX)
            .min(into.len());
        for piece in &mut read.pieces {
            let from = usize::try_from(piece.at - base).unwrap_or(usize::MAX);
            let to = (from + piece.into.len()).min(held);
            if from < to {
                piece.into[..to - from].copy_from_slice(&into[from..to]);
            }
        }
        Ok(reached)
    }
}

enum Won {
    First(u64),
    Second(u64),
}

enum Waited {
    Enough,
    PastDeadline,
}

/// How long recent reads took, by the power of two of their size.
#[derive(Default)]
struct Learned {
    classes: Vec<VecDeque<Duration>>,
}

const KEPT: usize = 256;
const LEAST_LEARNED: usize = 32;

impl Learned {
    fn class(span: u64) -> usize {
        usize::try_from(u64::BITS - span.saturating_sub(1).leading_zeros()).unwrap_or(0)
    }

    fn add(&mut self, span: u64, took: Duration) {
        let class = Self::class(span);
        if self.classes.len() <= class {
            self.classes.resize_with(class + 1, VecDeque::new);
        }
        let kept = &mut self.classes[class];
        if kept.len() == KEPT {
            kept.pop_front();
        }
        kept.push_back(took);
    }

    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss,
        reason = "an index below KEPT"
    )]
    fn quantile(&self, span: u64, quantile: f64) -> Option<Duration> {
        let kept = self.classes.get(Self::class(span))?;
        if kept.len() < LEAST_LEARNED {
            return None;
        }
        let mut sorted: Vec<Duration> = kept.iter().copied().collect();
        sorted.sort_unstable();
        let at = ((sorted.len() - 1) as f64 * quantile.clamp(0.0, 1.0)) as usize;
        sorted.get(at).copied()
    }
}

/// A semaphore whose size can shrink: a permit given back while the limit is
/// over its new size is kept back instead. After a SlowDown no request starts
/// until a pause has passed, the longer the more SlowDowns come in a row.
struct Limit {
    semaphore: Arc<Semaphore>,
    mode: InFlight,
    first_pause: Duration,
    most_pause: Duration,
    state: Mutex<LimitState>,
}

struct LimitState {
    limit: usize,
    owed: usize,
    answered: usize,
    cut: Option<Instant>,
    pause: Duration,
    quiet_until: Option<Instant>,
}

/// After one cut, a burst of SlowDowns from requests already in flight does not
/// cut again for this long.
const CUT_AGAIN: Duration = Duration::from_millis(100);

struct Permit {
    permit: Option<OwnedSemaphorePermit>,
    limit: Arc<Limit>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut state = locked(&self.limit.state);
        if let Some(permit) = self.permit.take() {
            match state.owed {
                0 => drop(permit),
                _ => {
                    state.owed -= 1;
                    permit.forget();
                }
            }
        }
    }
}

impl Limit {
    fn new(mode: InFlight, first_pause: Duration, most_pause: Duration) -> Self {
        let first = match mode {
            InFlight::Fixed(fixed) => fixed.get(),
            InFlight::Adaptive { first, .. } => first.get(),
        };
        Self {
            semaphore: Arc::new(Semaphore::new(first)),
            mode,
            first_pause,
            most_pause,
            state: Mutex::new(LimitState {
                limit: first,
                owed: 0,
                answered: 0,
                cut: None,
                pause: Duration::ZERO,
                quiet_until: None,
            }),
        }
    }

    fn limit(&self) -> usize {
        locked(&self.state).limit
    }

    async fn acquire(self: &Arc<Self>) -> Permit {
        loop {
            self.quiet().await;
            let permit = Permit {
                permit: Arc::clone(&self.semaphore).acquire_owned().await.ok(),
                limit: Arc::clone(self),
            };
            if self.quiet_until().is_none() {
                return permit;
            }
        }
    }

    /// A permit if one is free now and no pause holds, without waiting.
    fn try_acquire(self: &Arc<Self>) -> Option<Permit> {
        if self.quiet_until().is_some() {
            return None;
        }
        Some(Permit {
            permit: Some(Arc::clone(&self.semaphore).try_acquire_owned().ok()?),
            limit: Arc::clone(self),
        })
    }

    fn quiet_until(&self) -> Option<Instant> {
        locked(&self.state)
            .quiet_until
            .filter(|until| *until > Instant::now())
    }

    async fn quiet(&self) {
        while let Some(until) = self.quiet_until() {
            tokio::time::sleep_until(until).await;
        }
    }

    fn answered(&self) {
        let mut state = locked(&self.state);
        state.pause = Duration::ZERO;
        let InFlight::Adaptive { most, .. } = self.mode else {
            return;
        };
        state.answered += 1;
        if state.answered >= state.limit && state.limit < most.get() {
            state.answered = 0;
            state.limit += 1;
            match state.owed {
                0 => self.semaphore.add_permits(1),
                _ => state.owed -= 1,
            }
        }
    }

    fn slowed(&self) {
        let now = Instant::now();
        let mut state = locked(&self.state);
        if state.quiet_until.is_none_or(|until| until <= now) {
            state.pause = match state.pause.is_zero() {
                true => self.first_pause,
                false => state.pause.saturating_mul(2).min(self.most_pause),
            };
            state.quiet_until = Some(now + state.pause);
        }
        if state.cut.is_some_and(|cut| now - cut < CUT_AGAIN) {
            return;
        }
        state.cut = Some(now);
        if let InFlight::Fixed(_) = self.mode {
            return;
        }
        let kept = (state.limit / 2).max(1);
        state.owed += state.limit - kept;
        state.limit = kept;
        state.answered = 0;
        while state.owed > 0 {
            let Ok(idle) = self.semaphore.try_acquire() else {
                break;
            };
            idle.forget();
            state.owed -= 1;
        }
    }
}

#[cfg(test)]
#[path = "fetch_tests.rs"]
mod tests;
