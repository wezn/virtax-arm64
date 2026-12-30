//! [`Objects`] over a zonal bucket of Google Cloud Storage, by the store's own
//! gRPC protocol (google.storage.v2), on a runtime of its own: every call
//! from a caller's thread is asked there and answered through its callback.
//!
//! A writing's tag is `G.size.crc32c`, `.f` added once it is finalized: the
//! object's generation, its length and its whole crc32c, as a read stream
//! gives them. Reads, HEADs and listings go by read streams and unary calls;
//! an object's metadata by a unary read is stale while it is written, so it
//! is never asked.
//!
//! A first writing and appends go by write streams ([`streams`]); a whole
//! write over a writing, and a delete of one not finalized, by settling it
//! first ([`whole`]).

use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use tokio::runtime::{Handle, Runtime};
use tonic::{Code, Status};

use crate::google::storage::v2::{
    self as storage, BidiReadObjectRequest, BidiReadObjectSpec, ReadRange,
};
use crate::objects::{
    Condition, DeleteAnswer, ETag, Failure, HeadAnswer, ListAnswer, Objects, Read, ReadAnswer,
    Shape, Tried, WriteAnswer,
};
use crate::transport::Wire;

/// The least time apart two checkpoints of a layer: a zonal bucket takes ten
/// creates of a name in ten seconds (as the trials of 20 December 2026
/// measured), and a checkpoint's two slots take
/// turns, five of each. (Moves onto a key are held by a measure of their
/// own: ten at once, then two a second, under the store's two and a half.)
pub const REWRITES_APART: Duration = Duration::from_secs(1);

/// The tag of a writing: its generation, length and whole crc32c, and
/// whether it is finalized.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tag {
    pub generation: i64,
    pub size: u64,
    pub crc32c: u32,
    pub finalized: bool,
}

impl Tag {
    #[must_use]
    pub fn etag(self) -> ETag {
        let finalized = match self.finalized {
            true => ".f",
            false => "",
        };
        ETag::new(format!(
            "{}.{}.{:08x}{finalized}",
            self.generation, self.size, self.crc32c
        ))
    }

    /// The tag an ETag names; none when it is not one of this client's.
    #[must_use]
    pub fn of(etag: &ETag) -> Option<Self> {
        let mut parts = etag.as_str().split('.');
        let generation = parts.next()?.parse().ok()?;
        let size = parts.next()?.parse().ok()?;
        let crc = parts.next()?;
        if crc.len() != 8 {
            return None;
        }
        let crc32c = u32::from_str_radix(crc, 16).ok()?;
        let finalized = match parts.next() {
            None => false,
            Some("f") => true,
            Some(_) => return None,
        };
        match parts.next() {
            None => Some(Self {
                generation,
                size,
                crc32c,
                finalized,
            }),
            Some(_) => None,
        }
    }

    /// The tag of an object as the store describes it; none where it gives
    /// no crc32c.
    fn described(object: &storage::Object) -> Option<Self> {
        Some(Self {
            generation: object.generation,
            size: u64::try_from(object.size).ok()?,
            crc32c: object.checksums.as_ref()?.crc32c?,
            finalized: object.finalize_time.is_some(),
        })
    }
}

/// The bearer token every call carries, from whatever gives it.
pub trait Bearer: Send + Sync + 'static {
    /// The token to send now; none to send none. Why there is none where
    /// there should be one (it ended, and no new one came): the call fails
    /// at once, saying so, rather than sending a dead token.
    ///
    /// # Errors
    ///
    /// When the token there should be is not.
    fn token(&self) -> Result<Option<String>, String>;

    /// The store refused `token` as unauthenticated: a fresh one should be
    /// asked for. Never blocks: a call waits for the renewal by
    /// [`Bearer::renewals`], on its own runtime.
    fn refused(&self, token: &str) {
        let _ = token;
    }

    /// What changes each time a new token comes, where tokens are renewed:
    /// a call refused waits on it a short while before asking again.
    fn renewals(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        None
    }
}

/// How long a call whose token was refused waits for a new one.
const RENEWAL_WAIT: Duration = Duration::from_secs(2);

/// No token: a store that asks for none.
pub struct NoToken;

impl Bearer for NoToken {
    fn token(&self) -> Result<Option<String>, String> {
        Ok(None)
    }
}

/// One token, always.
pub struct FixedToken(pub String);

impl Bearer for FixedToken {
    fn token(&self) -> Result<Option<String>, String> {
        Ok(Some(self.0.clone()))
    }
}

/// How long each try may take, and how long to wait between tries.
#[derive(Clone, Copy, Debug)]
pub struct Settings {
    pub try_for: Duration,
    pub first_back_off: Duration,
    pub most_back_off: Duration,
    /// A write stream with no write this long is closed: the store drops
    /// one idle much longer.
    pub stream_idle: Duration,
    /// How long after a write was cut what it sent may still land.
    pub lands_within: Duration,
    /// The most tries on their way at once, the client's all together.
    pub in_flight: usize,
    /// How long a read stream may take to give its first answer.
    pub first_byte: Duration,
    /// How long a read stream may go between two answers.
    pub stall: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            try_for: Duration::from_secs(10),
            first_back_off: Duration::from_millis(50),
            most_back_off: Duration::from_secs(1),
            stream_idle: Duration::from_secs(30),
            lands_within: Duration::from_secs(5),
            in_flight: 256,
            first_byte: Duration::from_secs(5),
            stall: Duration::from_secs(2),
        }
    }
}

/// Where the bucket is and how it is reached.
pub struct Config {
    /// The bucket's name, alone.
    pub bucket: String,
    /// The endpoint's name, as TLS checks it.
    pub host: String,
    pub port: u16,
    /// An address to reach it at, the name not looked up; none to look it up.
    pub address: Option<SocketAddr>,
    pub wire: Wire,
    pub bearer: Arc<dyn Bearer>,
    pub settings: Settings,
}

/// Why a call did not do what it asked: the store's word on it, or a failure
/// trying asked again could not mend.
enum Ended {
    Said(Status),
    Failed(Failure),
}

/// The most of a status's message said in a failure's words: the store's
/// Internal carries some 3 KB of opaque base64, different each time, which
/// would fill every warning and count of a writing lost to a move.
const SAID_AT_MOST: usize = 200;

fn said(status: &Status) -> String {
    // A transport's own error says its reason and a GOAWAY's debug data
    // only in its source; that data is the server's to choose, so the
    // whole is held to the cap, not the message alone.
    let whole = match sources(status) {
        Some(sources) => format!("{:?}: {} ({sources})", status.code(), status.message()),
        None => format!("{:?}: {}", status.code(), status.message()),
    };
    match whole.char_indices().nth(SAID_AT_MOST) {
        None => whole,
        Some((cut, _)) => format!("{}…", &whole[..cut]),
    }
}

/// The errors under a status, said one after the other; none for a status
/// the store answered.
fn sources(status: &Status) -> Option<String> {
    let mut said = Vec::new();
    let mut source = std::error::Error::source(status);
    while let Some(error) = source {
        said.push(error.to_string());
        source = error.source();
    }
    (!said.is_empty()).then(|| said.join(": "))
}

/// Whether `status` came from the connection, not from the store: an HTTP/2
/// error (a GOAWAY or a stream reset, which tonic turns into a code by its
/// reason, ENHANCE_YOUR_CALM into RESOURCE_EXHAUSTED). It takes what was in
/// flight on the connection, which may have landed: never the store's
/// refusal, always a cut.
fn from_transport(status: &Status) -> bool {
    let mut source = std::error::Error::source(status);
    while let Some(error) = source {
        if error.is::<h2::Error>() || error.is::<hyper::Error>() {
            return true;
        }
        source = error.source();
    }
    false
}

impl Ended {
    /// As a failure, the store's word taken as a refusal of the key.
    fn failure(self) -> Failure {
        match self {
            Self::Said(status) => Failure::Denied(said(&status)),
            Self::Failed(failure) => failure,
        }
    }
}

/// What the client sent and received, and the tries it asked again, by why.
#[derive(Default)]
struct Counted {
    requests: AtomicU64,
    sent: AtomicU64,
    received: AtomicU64,
    opened: Arc<AtomicU64>,
    connection: AtomicU64,
    timeout: AtomicU64,
    slowed: AtomicU64,
    server: AtomicU64,
    other: AtomicU64,
}

impl Counted {
    fn add(counter: &AtomicU64, by: u64) {
        counter.fetch_add(by, Ordering::Relaxed);
    }

    /// A try asked again after it ended so.
    fn again(&self, status: Option<&Status>) {
        let counter = match status.map(Status::code) {
            None | Some(Code::DeadlineExceeded) => &self.timeout,
            Some(Code::ResourceExhausted) => &self.slowed,
            Some(Code::Internal | Code::DataLoss) => &self.server,
            Some(Code::Unavailable | Code::Aborted | Code::Unknown | Code::Cancelled) => {
                &self.connection
            }
            Some(_) => &self.other,
        };
        Self::add(counter, 1);
    }
}

struct Inner {
    /// Connections for reads, HEADs and unary calls.
    reads: lanes::Lanes,
    /// Connections for write streams.
    write_lanes: lanes::Lanes,
    counted: Counted,
    /// `projects/_/buckets/NAME`.
    bucket: String,
    bearer: Arc<dyn Bearer>,
    settings: Settings,
    writes: streams::Writes,
    /// Places for the tries on their way.
    in_flight: tokio::sync::Semaphore,
    /// Until when every try waits, where the store asked to slow down.
    slowed: std::sync::Mutex<Option<Instant>>,
    /// Until when a key's mutations wait, where the store said the key is
    /// over its limit.
    slowed_keys: std::sync::Mutex<std::collections::HashMap<String, (Instant, Duration)>>,
}

impl Inner {
    /// Deletes the scratch object a whole write over `key` left unmoved,
    /// within `by`, whatever it holds: no one reads it.
    async fn forget_scratch(&self, key: &str, by: Instant) {
        let _ = self
            .forget_scratch_key(&whole::scratch(key), None, by)
            .await;
    }

    /// Deletes the scratch object `path`, whatever it holds, or only its
    /// writing `generation` where one is given: no one reads it. Gone
    /// already, or another writing there now, counts as done.
    async fn forget_scratch_key(
        &self,
        path: &str,
        generation: Option<i64>,
        by: Instant,
    ) -> Result<(), Failure> {
        let deleted = async {
            let mut tries = Tries::new(self, by);
            loop {
                let token = tries.token()?;
                let asked = async {
                    let request = self.sendable(
                        storage::DeleteObjectRequest {
                            bucket: self.bucket.clone(),
                            object: path.to_owned(),
                            if_generation_match: generation,
                            ..storage::DeleteObjectRequest::default()
                        },
                        token.as_deref(),
                    )?;
                    self.reads.take().0.delete_object(request).await
                };
                if let Some(answer) = tries.ask(asked).await {
                    return answer;
                }
            }
        }
        .await;
        match deleted {
            Ok(_) => Ok(()),
            Err(Ended::Said(status))
                if matches!(status.code(), Code::NotFound | Code::FailedPrecondition) =>
            {
                Ok(())
            }
            Err(ended) => Err(ended.failure()),
        }
    }
}

/// The zonal bucket's client.
pub struct Zonal {
    inner: Arc<Inner>,
    handle: Handle,
    runtime: Option<Runtime>,
}

impl Drop for Zonal {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// Whether a try that ended so is worth asking again, and what it says if
/// none is taken by the deadline.
fn again(status: &Status) -> Option<Failure> {
    match status.code() {
        Code::ResourceExhausted => Some(Failure::Throttled),
        Code::DeadlineExceeded => Some(Failure::Late),
        Code::Unavailable
        | Code::Aborted
        | Code::Internal
        | Code::Unknown
        | Code::Cancelled
        | Code::DataLoss => Some(Failure::Gone(said(status))),
        _ => None,
    }
}

/// The tries of one call, within its deadline: each try within `try_for`,
/// a refused token renewed once, a store that says something trying again
/// cannot change answered at once.
struct Tries<'a> {
    inner: &'a Inner,
    by: Instant,
    /// The key a mutation's tries are of: a slow-down the store asks of
    /// them is that key's alone, as the store's limit on mutations is.
    key: Option<String>,
    /// A try of this call was sent: the store may have taken it.
    sent: bool,
    /// A sent try was not answered (cut by its time, or ended by anything
    /// but the store's RESOURCE_EXHAUSTED): what it asked may have landed.
    cut: bool,
    back_off: Duration,
    last: Failure,
    renewed: bool,
    token: Option<String>,
}

impl<'a> Tries<'a> {
    fn new(inner: &'a Inner, by: Instant) -> Self {
        Self {
            inner,
            by,
            key: None,
            sent: false,
            cut: false,
            back_off: inner.settings.first_back_off,
            last: Failure::Late,
            renewed: false,
            token: None,
        }
    }

    /// The tries of a mutation of `key` (a create, an open, a move, a
    /// delete).
    fn of_key(inner: &'a Inner, by: Instant, key: &str) -> Self {
        Self {
            key: Some(key.to_owned()),
            ..Self::new(inner, by)
        }
    }

    /// Until when this call's tries wait: the client's slow-down, and its
    /// key's where it is a mutation. A call held on its key adds a random
    /// part of up to half the key's delay of its own, so that the calls held
    /// on one key do not all wake at its one instant.
    fn slowed(&self) -> Option<Instant> {
        let shared = *self
            .inner
            .slowed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let keyed = self.key.as_ref().and_then(|key| {
            self.inner
                .slowed_keys
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(key)
                .copied()
        });
        let keyed = keyed
            .filter(|(until, _)| *until > Instant::now())
            .map(|(until, delay)| until + jitter(delay / 2));
        shared.max(keyed).filter(|slowed| *slowed > Instant::now())
    }

    /// How the call ends now: as its last try did, except that a call
    /// held back by the store's slow-downs ends Late, not Throttled, where
    /// one of its sent tries went unanswered: the pool then takes what it
    /// asked as one that may have landed.
    fn ending(&self) -> Failure {
        match (&self.last, self.cut) {
            (Failure::Throttled, true) => Failure::Late,
            (last, _) => last.clone(),
        }
    }

    /// The token for the next try; the last failure once the deadline has
    /// passed.
    fn token(&mut self) -> Result<Option<String>, Ended> {
        if Instant::now() >= self.by {
            return Err(Ended::Failed(self.ending()));
        }
        // No token: nothing sent by this call is Unsent; a call that sent a
        // try (which the store may have taken) ends as that try did.
        let sent = self.sent;
        let last = self.ending();
        self.token = self.inner.bearer.token().map_err(|why| match sent {
            false => Ended::Failed(Failure::Unsent(why)),
            true => Ended::Failed(last),
        })?;
        Ok(self.token.clone())
    }

    /// One try: its answer, or none to try again, after waiting where the
    /// store asked to.
    async fn ask<T, E: Into<TryError>>(
        &mut self,
        asked: impl Future<Output = Result<T, E>>,
    ) -> Option<Result<T, Ended>> {
        // A slow-down the store asked of any try holds every try.
        if let Some(slowed) = self.slowed() {
            if slowed >= self.by {
                self.last = Failure::Throttled;
                return Some(Err(Ended::Failed(self.ending())));
            }
            tokio::time::sleep_until(tokio::time::Instant::from_std(slowed)).await;
        }
        let until = self.by.min(Instant::now() + self.inner.settings.try_for);
        let until = tokio::time::Instant::from_std(until);
        let Ok(Ok(_place)) = tokio::time::timeout_at(until, self.inner.in_flight.acquire()).await
        else {
            self.last = Failure::Late;
            return None;
        };
        Counted::add(&self.inner.counted.requests, 1);
        self.sent = true;
        let error: TryError = match tokio::time::timeout_at(until, asked).await {
            Ok(Ok(answered)) => return Some(Ok(answered)),
            Ok(Err(error)) => error.into(),
            Err(_) => {
                // A try out of time after the store asked to slow down
                // still says why it was held back.
                if self.last != Failure::Throttled {
                    self.last = Failure::Late;
                }
                self.cut = true;
                self.inner.counted.again(None);
                return None;
            }
        };
        let (status, after_data) = match error {
            TryError::Store(status) => (status, false),
            TryError::AfterData(status) => (status, true),
            // A move this client did not take, its key's moves spent: no
            // gate set and no slow-down counted, as the store refused
            // nothing. The next try waits to the move's own time where that
            // is before the deadline; otherwise the call ends at once.
            TryError::MovesSpent(at) => {
                self.last = Failure::Throttled;
                if at >= self.by {
                    return Some(Err(Ended::Failed(self.ending())));
                }
                tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await;
                return None;
            }
            // The connection's own error, whatever code it was given: a cut
            // of what was in flight, asked again on a new connection; no key
            // held back, as the store refused nothing.
            TryError::Transport(status) => {
                self.cut = true;
                Counted::add(&self.inner.counted.connection, 1);
                self.last = Failure::Gone(said(&status));
                let wake = Instant::now() + self.back_off;
                if wake >= self.by {
                    return Some(Err(Ended::Failed(self.ending())));
                }
                tokio::time::sleep_until(tokio::time::Instant::from_std(wake)).await;
                self.back_off = (self.back_off * 2).min(self.inner.settings.most_back_off);
                return None;
            }
            TryError::ScratchGone(status) => {
                self.cut = true;
                Counted::add(&self.inner.counted.other, 1);
                self.last = Failure::Gone(said(&status));
                let wake = Instant::now() + self.back_off;
                if wake >= self.by {
                    return Some(Err(Ended::Failed(self.ending())));
                }
                tokio::time::sleep_until(tokio::time::Instant::from_std(wake)).await;
                self.back_off = (self.back_off * 2).min(self.inner.settings.most_back_off);
                return None;
            }
        };
        if status.code() == Code::Unauthenticated && !self.renewed {
            self.renewed = true;
            self.inner.counted.again(Some(&status));
            // Seen before the refusal is said, so that a renewal after it
            // is not missed; waited for here, on this runtime, a while.
            let mut renewals = self.inner.bearer.renewals();
            if let Some(token) = &self.token {
                self.inner.bearer.refused(token);
            }
            // A renewal that landed already, another call's: nothing to wait.
            let renewed = self.inner.bearer.token().ok().flatten() != self.token;
            if let Some(renewals) = renewals.as_mut().filter(|_| !renewed) {
                let until = self.by.min(Instant::now() + RENEWAL_WAIT);
                let _ = tokio::time::timeout_at(
                    tokio::time::Instant::from_std(until),
                    renewals.changed(),
                )
                .await;
            }
            return None;
        }
        let Some(failure) = again(&status) else {
            return Some(Err(Ended::Said(status)));
        };
        self.inner.counted.again(Some(&status));
        // A slow-down asked of a call's first message refused it whole; one
        // asked after bytes were sent may follow some that landed.
        self.cut |= status.code() != Code::ResourceExhausted || after_data;
        self.last = failure;
        // The delay the store asks for, where it says one.
        let delay = retry_delay(&status).unwrap_or(self.back_off);
        let wake = Instant::now() + delay;
        // A mutation's refusal is about its key (the store's limit on one
        // object's mutations): that key slows. Anything else, every call.
        if status.code() == Code::ResourceExhausted {
            match &self.key {
                Some(key) => {
                    let mut keyed = self
                        .inner
                        .slowed_keys
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let now = Instant::now();
                    keyed.retain(|_, (until, _)| *until > now);
                    let (until, held) = keyed.entry(key.clone()).or_insert((wake, delay));
                    *until = (*until).max(wake);
                    *held = (*held).max(delay);
                }
                None => {
                    let mut slowed = self
                        .inner
                        .slowed
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    *slowed = Some(slowed.map_or(wake, |slowed| slowed.max(wake)));
                }
            }
        }
        if wake >= self.by {
            return Some(Err(Ended::Failed(self.ending())));
        }
        // A call held on its key waits at the key's gate, its own part
        // added, at its next try; not here as well.
        if self.key.is_none() || status.code() != Code::ResourceExhausted {
            tokio::time::sleep_until(tokio::time::Instant::from_std(wake)).await;
        }
        self.back_off = (self.back_off * 2).min(self.inner.settings.most_back_off);
        None
    }
}

/// Why one try ended without its answer: told apart by kind, not by marks a
/// status could lose on its way.
pub(super) enum TryError {
    /// The store's own answer.
    Store(Status),
    /// The connection's own error (a GOAWAY, a stream reset): a cut of what
    /// was on it, whatever code it was given.
    Transport(Status),
    /// The store's answer to a stream after it had sent its bytes: a
    /// slow-down asked then may follow some that landed, a cut.
    AfterData(Status),
    /// A move this client did not take, its key's moves spent: the next
    /// could go at this instant. The store refused nothing.
    MovesSpent(Instant),
    /// A move whose scratch was not there (another process's sweep took
    /// it): the key's writing is untouched, and the next try makes the
    /// scratch again. A cut, not a refusal.
    ScratchGone(Status),
}

impl From<Status> for TryError {
    fn from(status: Status) -> Self {
        match from_transport(&status) {
            true => Self::Transport(status),
            false => Self::Store(status),
        }
    }
}

impl TryError {
    /// As answered after a stream's bytes were sent.
    pub(super) fn after_data(self) -> Self {
        match self {
            Self::Store(status) => Self::AfterData(status),
            other => other,
        }
    }
}

/// A random share of `most`.
fn jitter(most: Duration) -> Duration {
    use std::hash::BuildHasher;
    let drawn = std::collections::hash_map::RandomState::new().hash_one(Instant::now());
    most.mul_f64((drawn % 1024) as f64 / 1024.0)
}

/// The delay a status's RetryInfo asks for, if it carries one.
fn retry_delay(status: &Status) -> Option<Duration> {
    use prost::Message;
    let detailed = crate::google::rpc::Status::decode(status.details()).ok()?;
    let info = detailed
        .details
        .iter()
        .find(|detail| detail.type_url.ends_with("google.rpc.RetryInfo"))?;
    let delay = crate::google::rpc::RetryInfo::decode(info.value.as_slice())
        .ok()?
        .retry_delay?;
    Some(
        Duration::from_secs(u64::try_from(delay.seconds).ok()?)
            + Duration::from_nanos(u64::try_from(delay.nanos).ok()?),
    )
}

/// A connection to `config`'s endpoint as this client makes it (HTTP/2,
/// kept alive, over its TLS), for a tool that asks the store directly: made
/// at its first call, on the runtime of the caller.
///
/// # Errors
///
/// When the endpoint cannot be named.
pub fn channel(config: &Config) -> Result<tonic::transport::Channel, std::io::Error> {
    Ok(lanes::Connect::new(config)?.channel())
}

/// The routing parameter this client sends with every call of `bucket`
/// (its name alone): `bucket=projects%2F_%2Fbuckets%2FNAME`.
#[must_use]
pub fn routing(bucket: &str) -> String {
    format!(
        "bucket={}",
        encoded(&format!("projects/_/buckets/{bucket}"))
    )
}

/// `value` percent-encoded as a routing parameter's value, as Google's own
/// clients send it: all but letters, digits and `-._~`.
fn encoded(value: &str) -> String {
    value
        .bytes()
        .map(|byte| match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(byte).to_string()
            }
            other => format!("%{other:02X}"),
        })
        .collect()
}

impl Inner {
    /// `message` with the token and the bucket's routing parameter.
    fn sendable<T>(&self, message: T, token: Option<&str>) -> Result<tonic::Request<T>, Status> {
        self.routed(message, token, None)
    }

    /// As [`Inner::sendable`], with the routing token a redirect gave.
    fn routed<T>(
        &self,
        message: T,
        token: Option<&str>,
        route: Option<&str>,
    ) -> Result<tonic::Request<T>, Status> {
        let mut request = tonic::Request::new(message);
        let metadata = request.metadata_mut();
        let params = match route {
            None => format!("bucket={}", encoded(&self.bucket)),
            Some(route) => format!(
                "bucket={}&routing_token={}",
                encoded(&self.bucket),
                encoded(route)
            ),
        };
        metadata.insert(
            "x-goog-request-params",
            params
                .parse()
                .map_err(|_| Status::invalid_argument(format!("no header of {params}")))?,
        );
        if let Some(token) = token {
            metadata.insert(
                "authorization",
                format!("Bearer {token}")
                    .parse()
                    .map_err(|_| Status::unauthenticated("a token that is no header"))?,
            );
        }
        Ok(request)
    }

    /// One read stream: `key`'s description, of generation `generation`
    /// where one is given, and `[from, from + into.len())` of it into
    /// `into` when a length is asked; how many bytes came, from `from` on.
    /// A read stream redirected (from outside the bucket's zone, every new
    /// one is) is asked again at once with the redirect's routing token and
    /// read handle, the token kept for the key's later reads. A redirect
    /// with no token is a refusal: never asked again as it was.
    async fn read_stream(
        &self,
        key: &str,
        generation: i64,
        from: u64,
        into: &mut [u8],
        token: Option<String>,
    ) -> Result<(storage::Object, usize), Status> {
        let route = self.writes.read_route(key);
        let first = self
            .read_on(key, generation, from, into, token.clone(), route, None)
            .await;
        let Err(status) = first else {
            return first;
        };
        let Some(redirect) = streams::read_redirect_of(&status) else {
            return Err(status);
        };
        let Some(route) = redirect.routing_token else {
            return Err(Status::permission_denied(format!(
                "{key}: a read redirected with no routing token"
            )));
        };
        self.writes.read_routed(key, route.clone());
        self.read_on(
            key,
            generation,
            from,
            into,
            token,
            Some(route),
            redirect.read_handle,
        )
        .await
    }

    /// One read stream, on `route` and `handle` where a redirect gave them.
    #[expect(
        clippy::too_many_arguments,
        reason = "a read is its key, generation, place and buffer, its token and its route"
    )]
    async fn read_on(
        &self,
        key: &str,
        generation: i64,
        from: u64,
        into: &mut [u8],
        token: Option<String>,
        route: Option<String>,
        handle: Option<storage::BidiReadHandle>,
    ) -> Result<(storage::Object, usize), Status> {
        let spec = BidiReadObjectSpec {
            bucket: self.bucket.clone(),
            object: key.to_owned(),
            generation,
            routing_token: route.clone(),
            read_handle: handle,
            ..BidiReadObjectSpec::default()
        };
        let ranges = match into.len() {
            0 => Vec::new(),
            len => vec![ReadRange {
                read_offset: i64::try_from(from)
                    .map_err(|_| Status::out_of_range("a read past what an offset holds"))?,
                read_length: i64::try_from(len)
                    .map_err(|_| Status::out_of_range("a read longer than a length holds"))?,
                read_id: 1,
            }],
        };
        let ranges_asked_none = ranges.is_empty();
        let first = BidiReadObjectRequest {
            read_object_spec: Some(spec),
            read_ranges: ranges,
        };
        let request = self.routed(
            futures_util::stream::iter([first]),
            token.as_deref(),
            route.as_deref(),
        )?;
        let (mut client, busy) = self.reads.take();
        // The first answer within first_byte, each after within stall.
        let mut wait = self.settings.first_byte;
        let mut answers = tokio::time::timeout(wait, client.bidi_read_object(request))
            .await
            .map_err(|_| Status::deadline_exceeded("no first answer in time"))??
            .into_inner();
        let mut described = None;
        let mut got = 0usize;
        // A read of no range ends with the description.
        let mut ended = ranges_asked_none;
        while !(ended && described.is_some()) {
            let answer = tokio::time::timeout(wait, answers.message())
                .await
                .map_err(|_| Status::deadline_exceeded("the read stream stalled"))??;
            wait = self.settings.stall;
            let Some(answer) = answer else {
                return Err(Status::unavailable(
                    "the read stream ended before its range",
                ));
            };
            if let Some(object) = answer.metadata {
                described = Some(object);
            }
            for range in answer.object_data_ranges {
                let data = range.checksummed_data.unwrap_or_default();
                if data
                    .crc32c
                    .is_some_and(|crc| crc != crc32c::crc32c(&data.content))
                {
                    return Err(Status::data_loss("a range's bytes and its crc32c differ"));
                }
                // Each range goes on from where the one before ended, the
                // first from where the read asked: bytes said to begin
                // anywhere else, or a range left out between two, would
                // land at another place than theirs. A range with no bytes
                // places none, wherever it says it is.
                let next = from.saturating_add(got as u64);
                if let Some(read) = range.read_range
                    && !data.content.is_empty()
                    && u64::try_from(read.read_offset).ok() != Some(next)
                {
                    return Err(Status::data_loss(format!(
                        "a range at {} where the read was at {next}",
                        read.read_offset
                    )));
                }
                let end = got.saturating_add(data.content.len());
                let Some(place) = into.get_mut(got..end) else {
                    return Err(Status::data_loss("a range's bytes past what was asked"));
                };
                place.copy_from_slice(&data.content);
                Counted::add(&self.counted.received, data.content.len() as u64);
                got = end;
                ended |= range.range_end;
            }
        }
        // Read to the stream's end, which the store gives once it has
        // answered (this side asked once and closed its half), so that the
        // stream ends as the store ends it and not by a reset of ours: a
        // server answers many resets on one connection by ending it. Off the
        // call's way, its place on the connection held till then: the answer
        // goes at once. One the store does not end within a stall is let go.
        let stall = self.settings.stall;
        tokio::spawn(async move {
            let _busy = busy;
            let _ = tokio::time::timeout(stall, async {
                while let Ok(Some(_)) = answers.message().await {}
            })
            .await;
        });
        let described = described.ok_or_else(|| Status::unavailable("no description"))?;
        // Every byte asked that the object holds by its description came: a
        // read that ends short of them would give what did not come as
        // what is there.
        let held = u64::try_from(described.size)
            .unwrap_or(0)
            .saturating_sub(from);
        let whole = usize::try_from(held).map_or(into.len(), |held| held.min(into.len()));
        if got < whole {
            return Err(Status::data_loss(format!(
                "a read of {whole} bytes the object holds ended at {got}"
            )));
        }
        Ok((described, got))
    }
}

impl Zonal {
    /// Reaches `config`'s bucket on `threads` threads of its own. Nothing is
    /// asked of it until a call is.
    ///
    /// # Errors
    ///
    /// When the runtime cannot be made or the endpoint cannot be named.
    pub fn start(config: Config, threads: NonZeroUsize) -> Result<Self, std::io::Error> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads.get())
            .thread_name("zonal")
            .enable_all()
            .build()?;
        let connect = Arc::new(lanes::Connect::new(&config)?);
        let counted = Counted::default();
        let inner = Arc::new(Inner {
            reads: lanes::Lanes::new(Arc::clone(&connect), Arc::clone(&counted.opened)),
            write_lanes: lanes::Lanes::new(connect, Arc::clone(&counted.opened)),
            counted,
            bucket: format!("projects/_/buckets/{}", config.bucket),
            bearer: config.bearer,
            in_flight: tokio::sync::Semaphore::new(config.settings.in_flight.max(1)),
            settings: config.settings,
            writes: streams::Writes::default(),
            slowed: std::sync::Mutex::new(None),
            slowed_keys: std::sync::Mutex::new(std::collections::HashMap::new()),
        });
        // Idle write streams are closed, until the client is gone.
        let swept = Arc::downgrade(&inner);
        let idle = inner.settings.stream_idle;
        runtime.spawn(async move {
            loop {
                tokio::time::sleep(idle / 2).await;
                let Some(inner) = swept.upgrade() else {
                    return;
                };
                inner.writes.sweep(idle);
            }
        });
        Ok(Self {
            inner,
            handle: runtime.handle().clone(),
            runtime: Some(runtime),
        })
    }

    fn spawn<F, Fut>(&self, work: F)
    where
        F: FnOnce(Arc<Inner>) -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.handle.spawn(work(Arc::clone(&self.inner)));
    }

    /// Runs `work` on the client's runtime and waits for it on this thread:
    /// for what a pool asks once, at its open.
    fn waited<T, F, Fut>(&self, work: F) -> T
    where
        T: Send + 'static,
        F: FnOnce(Arc<Inner>) -> Fut,
        Fut: Future<Output = T> + Send + 'static,
    {
        let (sent, came) = std::sync::mpsc::channel();
        let asked = work(Arc::clone(&self.inner));
        self.handle.spawn(async move {
            let _ = sent.send(asked.await);
        });
        came.recv()
            .unwrap_or_else(|_| unreachable!("the client's runtime answers what it is asked"))
    }

    /// The bucket's location type, as the store says it ("zone" for a zonal
    /// bucket), by `by`.
    ///
    /// # Errors
    ///
    /// When the store does not say it by then, or refuses the asking.
    pub fn location_type(&self, by: Instant) -> Result<String, Failure> {
        self.waited(move |inner| async move {
            let asked = async {
                let mut tries = Tries::new(&inner, by);
                loop {
                    let token = tries.token()?;
                    let request = storage::GetBucketRequest {
                        name: inner.bucket.clone(),
                        ..storage::GetBucketRequest::default()
                    };
                    let asked = async {
                        let request = inner.sendable(request, token.as_deref())?;
                        inner.reads.take().0.get_bucket(request).await
                    };
                    if let Some(answer) = tries.ask(asked).await {
                        return answer;
                    }
                }
            }
            .await;
            asked
                .map(|bucket| bucket.into_inner().location_type)
                .map_err(Ended::failure)
        })
    }

    /// Deletes every scratch object a whole write left under `prefix` (each
    /// key ending ".scratch"), listed by the store itself, not updated for
    /// `left` or more, by `by`: how many. A younger one may be another
    /// process's, between its create and its move, and is left; each is
    /// deleted only as the writing listed, never one made since.
    ///
    /// # Errors
    ///
    /// When the listing or a delete is refused or not answered by then.
    pub fn sweep_scratches(
        &self,
        prefix: &str,
        left: Duration,
        by: Instant,
    ) -> Result<usize, Failure> {
        let glob = format!("{}/**{}", prefix.trim_end_matches('/'), whole::SCRATCH);
        let listed = format!("{}/", prefix.trim_end_matches('/'));
        self.waited(move |inner| async move {
            let mut keys = Vec::new();
            let mut page = String::new();
            loop {
                let asked = async {
                    let mut tries = Tries::new(&inner, by);
                    loop {
                        let token = tries.token()?;
                        let request = storage::ListObjectsRequest {
                            parent: inner.bucket.clone(),
                            prefix: listed.clone(),
                            match_glob: glob.clone(),
                            page_size: 1000,
                            page_token: page.clone(),
                            ..storage::ListObjectsRequest::default()
                        };
                        let asked = async {
                            let request = inner.sendable(request, token.as_deref())?;
                            inner.reads.take().0.list_objects(request).await
                        };
                        if let Some(answer) = tries.ask(asked).await {
                            return answer;
                        }
                    }
                }
                .await
                .map_err(Ended::failure)?
                .into_inner();
                let now = SystemTime::now();
                keys.extend(
                    asked
                        .objects
                        .into_iter()
                        .filter(|object| {
                            object
                                .update_time
                                .or(object.create_time)
                                .and_then(|at| SystemTime::try_from(at).ok())
                                .is_some_and(|at| {
                                    now.duration_since(at).is_ok_and(|age| age >= left)
                                })
                        })
                        .map(|object| (object.name, object.generation)),
                );
                if asked.next_page_token.is_empty() {
                    break;
                }
                page = asked.next_page_token;
            }
            for (key, generation) in &keys {
                inner.forget_scratch_key(key, Some(*generation), by).await?;
            }
            Ok(keys.len())
        })
    }
}

impl Objects for Zonal {
    /// An object not found, or one created and given no bytes yet, is
    /// absent; a read past its end reads nothing.
    fn read(&self, key: &str, from: u64, mut into: Vec<u8>, by: Instant, done: ReadAnswer) {
        let key = key.to_owned();
        self.spawn(move |inner| async move {
            let read = async {
                let mut tries = Tries::new(&inner, by);
                loop {
                    let token = tries.token()?;
                    if let Some(answer) = tries
                        .ask(async { inner.read_stream(&key, 0, from, &mut into, token).await })
                        .await
                    {
                        return answer;
                    }
                }
            }
            .await;
            done(match read {
                Ok((object, _)) if object.size == 0 && object.finalize_time.is_none() => {
                    Ok((into, Read::Absent))
                }
                Ok((_, got)) => Ok((into, Read::Bytes(got))),
                Err(Ended::Said(status)) if status.code() == Code::NotFound => {
                    Ok((into, Read::Absent))
                }
                Err(Ended::Said(status)) if status.code() == Code::OutOfRange => {
                    Ok((into, Read::Bytes(0)))
                }
                Err(ended) => Err(ended.failure()),
            });
        });
    }

    /// Refused when the object is another writing: another generation, or
    /// this one at another length.
    fn read_if(
        &self,
        key: &str,
        from: u64,
        mut into: Vec<u8>,
        tag: ETag,
        by: Instant,
        done: ReadAnswer,
    ) {
        let Some(tag) = Tag::of(&tag) else {
            return done(Err(Failure::Refused));
        };
        let key = key.to_owned();
        self.spawn(move |inner| async move {
            // Past the tag's end nothing is asked but its description.
            let within = usize::try_from(tag.size.saturating_sub(from))
                .unwrap_or(usize::MAX)
                .min(into.len());
            let read = async {
                let mut tries = Tries::new(&inner, by);
                loop {
                    let token = tries.token()?;
                    if let Some(answer) = tries
                        .ask(async {
                            inner
                                .read_stream(&key, tag.generation, from, &mut into[..within], token)
                                .await
                        })
                        .await
                    {
                        return answer;
                    }
                }
            }
            .await;
            done(match read {
                // The same bytes finalized since are the same writing to a
                // read.
                Ok((object, got))
                    if Tag::described(&object).is_some_and(|there| {
                        (there.generation, there.size, there.crc32c)
                            == (tag.generation, tag.size, tag.crc32c)
                    }) =>
                {
                    Ok((into, Read::Bytes(got)))
                }
                Ok(_) => Err(Failure::Refused),
                Err(Ended::Said(status)) if status.code() == Code::NotFound => {
                    Err(Failure::Refused)
                }
                Err(Ended::Said(status)) if status.code() == Code::OutOfRange => {
                    Err(Failure::Refused)
                }
                Err(ended) => Err(ended.failure()),
            });
        });
    }

    /// A first writing (IfAbsent) by a create; a whole write on a tag is
    /// not served yet.
    fn write(
        &self,
        key: &str,
        data: bytes::Bytes,
        condition: Condition,
        tried: Tried,
        shape: Shape,
        by: Instant,
        done: WriteAnswer,
    ) {
        match condition {
            Condition::IfAbsent => self.write_first(key, data, shape, tried, by, done),
            Condition::IfMatch(tag) => match Tag::of(&tag) {
                Some(tag) => self.whole_over(key, tag, Some(data), shape, tried, by, done),
                None => done(Err(Failure::Refused)),
            },
            // Asked by the probe alone, never by a pool: a create over
            // whatever is there.
            Condition::Always => self.write_over_anything(key, data, shape, by, done),
        }
    }

    /// On this client's own stream of the tag's writing, or one opened on it
    /// once a read stream gave exactly the tag.
    fn append(
        &self,
        key: &str,
        offset: u64,
        data: bytes::Bytes,
        condition: Condition,
        tried: Tried,
        by: Instant,
        done: WriteAnswer,
    ) {
        let tag = match condition {
            Condition::IfMatch(tag) => Tag::of(&tag),
            Condition::IfAbsent | Condition::Always => {
                return done(Err(Failure::Denied(String::from(
                    "an append goes on a writing's tag",
                ))));
            }
        };
        match tag {
            Some(tag) if tag.size == offset && !tag.finalized => {
                self.append_at(key, tag, data, tried, by, done);
            }
            _ => done(Err(Failure::Refused)),
        }
    }

    fn traffic(&self) -> Option<crate::client::Traffic> {
        let counted = &self.inner.counted;
        Some(crate::client::Traffic {
            requests: counted.requests.load(Ordering::Relaxed),
            sent: counted.sent.load(Ordering::Relaxed),
            received: counted.received.load(Ordering::Relaxed),
            opened: counted.opened.load(Ordering::Relaxed),
        })
    }

    fn retried(&self) -> Option<crate::fetch::Retried> {
        let counted = &self.inner.counted;
        Some(crate::fetch::Retried {
            connection: counted.connection.load(Ordering::Relaxed),
            timeout: counted.timeout.load(Ordering::Relaxed),
            slowed: counted.slowed.load(Ordering::Relaxed),
            conflict: 0,
            server: counted.server.load(Ordering::Relaxed),
            other: counted.other.load(Ordering::Relaxed),
        })
    }

    fn settled_by(&self, key: &str) -> Option<Instant> {
        self.inner
            .writes
            .settled_by(key, self.inner.settings.lands_within)
    }

    /// On a finalized tag, a delete of that generation alone; on none, of
    /// whatever is there. An absent key counts as deleted.
    fn delete(&self, key: &str, tag: Option<ETag>, by: Instant, done: DeleteAnswer) {
        let generation = match tag.as_ref().map(Tag::of) {
            None => None,
            Some(Some(tag)) if tag.finalized => Some(tag.generation),
            Some(Some(tag)) => {
                return self.whole_over(
                    key,
                    tag,
                    None,
                    Shape::Grows,
                    Tried::First,
                    by,
                    Box::new(move |deleted| done(deleted.map(drop))),
                );
            }
            Some(None) => return done(Err(Failure::Refused)),
        };
        let key = key.to_owned();
        self.spawn(move |inner| async move {
            let deleted = async {
                let mut tries = Tries::of_key(&inner, by, &key);
                loop {
                    let token = tries.token()?;
                    if let Some(answer) = tries
                        .ask(async {
                            let request = inner.sendable(
                                storage::DeleteObjectRequest {
                                    bucket: inner.bucket.clone(),
                                    object: key.clone(),
                                    if_generation_match: generation,
                                    ..storage::DeleteObjectRequest::default()
                                },
                                token.as_deref(),
                            )?;
                            inner.reads.take().0.delete_object(request).await
                        })
                        .await
                    {
                        return answer;
                    }
                }
            }
            .await;
            if deleted.is_ok() && inner.writes.take_scratch(&key) {
                inner.forget_scratch(&key, by).await;
            }
            done(match deleted {
                Ok(_) => Ok(()),
                Err(Ended::Said(status)) if status.code() == Code::NotFound => Ok(()),
                Err(Ended::Said(status)) if status.code() == Code::FailedPrecondition => {
                    Err(Failure::Refused)
                }
                Err(ended) => Err(ended.failure()),
            });
        });
    }

    fn appends(&self) -> bool {
        true
    }

    fn whole_over_grows_needs_held(&self) -> bool {
        true
    }

    fn appends_to(&self, etag: &ETag) -> bool {
        Tag::of(etag).is_none_or(|tag| !tag.finalized)
    }

    fn rewrites_apart(&self) -> Option<Duration> {
        Some(REWRITES_APART)
    }

    /// By a read stream, as its writer left it: a unary read of an object
    /// being written gives it stale.
    fn head(&self, key: &str, by: Instant, done: HeadAnswer) {
        let key = key.to_owned();
        self.spawn(move |inner| async move {
            let described = async {
                let mut tries = Tries::new(&inner, by);
                loop {
                    let token = tries.token()?;
                    if let Some(answer) = tries
                        .ask(async { inner.read_stream(&key, 0, 0, &mut [], token).await })
                        .await
                    {
                        return answer;
                    }
                }
            }
            .await;
            done(match described {
                Ok((object, _)) => match Tag::described(&object) {
                    Some(tag) => Ok(Some((tag.size, Some(tag.etag())))),
                    None => Err(Failure::Gone(format!(
                        "{key}: the store described it with no crc32c"
                    ))),
                },
                Err(Ended::Said(status)) if status.code() == Code::NotFound => Ok(None),
                Err(ended) => Err(ended.failure()),
            });
        });
    }

    fn list(&self, prefix: &str, by: Instant, done: ListAnswer) {
        let prefix = prefix.to_owned();
        self.spawn(move |inner| async move {
            let listed = async {
                let mut keys = Vec::new();
                let mut page = String::new();
                loop {
                    let mut tries = Tries::new(&inner, by);
                    let asked = loop {
                        let token = tries.token()?;
                        if let Some(answer) = tries
                            .ask(async {
                                let request = inner.sendable(
                                    storage::ListObjectsRequest {
                                        parent: inner.bucket.clone(),
                                        prefix: prefix.clone(),
                                        page_size: 1000,
                                        page_token: page.clone(),
                                        ..storage::ListObjectsRequest::default()
                                    },
                                    token.as_deref(),
                                )?;
                                inner.reads.take().0.list_objects(request).await
                            })
                            .await
                        {
                            break answer?.into_inner();
                        }
                    };
                    keys.extend(asked.objects.into_iter().map(|object| object.name));
                    // Every page, up to the last: a list cut short at `by` is
                    // answered late, never as all there is.
                    if asked.next_page_token.is_empty() {
                        return Ok(keys);
                    }
                    page = asked.next_page_token;
                }
            }
            .await;
            done(listed.map_err(Ended::failure));
        });
    }
}

#[path = "zonal_lanes.rs"]
mod lanes;
#[path = "zonal_streams.rs"]
mod streams;
#[path = "zonal_whole.rs"]
mod whole;

#[cfg(test)]
#[path = "zonal_tests.rs"]
mod tests;
