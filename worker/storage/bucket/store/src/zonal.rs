//! A zonal bucket of Google Cloud Storage held in memory, served over the
//! store's own gRPC protocol: what a client of such a bucket is tested
//! against. It answers as a real zonal bucket was seen to answer on 20
//! December 2026, word for word where the client reads the words:
//!
//! - an object is made by a write stream's create, on a generation condition
//!   or none, and is there with no bytes from the create on;
//! - a stream opened again on an object's generation takes it from whoever
//!   had it: the stream before is refused at its next message, and what it
//!   sent and did not flush is dropped;
//! - the first write of a stream opened on a generation is at exactly the
//!   object's size, and each write after at the end of the one before;
//! - bytes a writer sent and did not flush are its alone while under a MiB:
//!   each full MiB is in the object, shown to readers, though the writer's
//!   own lookup counts only what it flushed;
//! - a finish ends the object at whatever size it has, checking only the
//!   whole object's crc32c, and a finished object takes no stream;
//! - a create or a delete on a generation is taken whatever was appended to
//!   it, and the stream on it is answered INTERNAL at its next message;
//! - creates and deletes of one name, opens of one object (its generation)
//!   and moves onto one key are each held to a count in the window that
//!   begins with the first of them; what is refused is not counted;
//! - an object moved onto a key replaces it at once, under a new generation;
//! - a unary read of an object's metadata gives an open object's size as 0.
//!
//! Switches make it redirect a first open, cut streams, drop idle ones,
//! refuse a share of requests, and ask for a token.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::Stream;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::metadata::MetadataMap;
use tonic::{Code, Request, Response, Status, Streaming};
use virtax_bucket::google::rpc::{ErrorInfo, Status as Detailed};
use virtax_bucket::google::storage::v2 as storage;

#[allow(
    clippy::all,
    clippy::pedantic,
    clippy::nursery,
    missing_docs,
    unreachable_pub,
    rustdoc::all
)]
mod generated {
    tonic::include_proto!("google.storage.v2");
}

use generated::storage_server::Storage;
pub use generated::storage_server::StorageServer;

/// The bucket's name, as its requests give it.
pub const BUCKET: &str = "projects/_/buckets/bucket";
/// The routing token a redirect hands out.
pub const ROUTE: &str = "stand-in-route";
const DOMAIN: &str = "storage.googleapis.com";
const ERROR_INFO: &str = "type.googleapis.com/google.rpc.ErrorInfo";
const REDIRECTED: &str = "type.googleapis.com/google.storage.v2.BidiWriteObjectRedirectedError";
const READ_REDIRECTED: &str = "type.googleapis.com/google.storage.v2.BidiReadObjectRedirectedError";

/// What the stand-in does beyond what it was seen to do.
#[derive(Clone, Debug)]
pub struct Switches {
    /// Creates of a name, deletes of a name and opens of an object, each, a
    /// window, and the window: ten in ten seconds, as measured. None: no
    /// limit.
    pub mutations: Option<(u32, Duration)>,
    /// Moves onto one key: so many at once, then so many a second (ten,
    /// then two and a half, as measured on 21 December 2026), each refused
    /// past that RESOURCE_EXHAUSTED with no RetryInfo. Held only where
    /// `mutations` is.
    pub moves: (u32, f64),
    /// The next read streams, so many, are answered INTERNAL, as a read by
    /// name was at about one move in four.
    pub internal_reads: u32,
    /// A move is done at once and answered this much later.
    pub move_answer_after: Option<Duration>,
    /// Every write stream is answered RESOURCE_EXHAUSTED at this message,
    /// its earlier ones taken: as no trial has seen the store do, but might.
    pub exhausted_at: Option<u64>,
    /// A write stream's first message, and a read stream's, is redirected
    /// unless it carries [`ROUTE`], as one from outside the bucket's zone is.
    pub redirect: bool,
    /// Every write stream is cut after this many messages.
    pub cut: Option<Cut>,
    /// A write stream with no message for this long is gone.
    pub idle: Option<Duration>,
    /// Thousandths of first messages answered RESOURCE_EXHAUSTED.
    pub exhausted: u16,
    /// Thousandths of first messages answered UNAVAILABLE.
    pub unavailable: u16,
    /// The bearer token every request must carry.
    pub token: Option<String>,
    /// What the bucket says its location's type is: "zone" for a zonal
    /// bucket, "region" for a regional one.
    pub location_type: String,
    /// The streams one connection carries at once, the rest waiting without
    /// a word, as about 100 were seen to [T6]; taken when it is served.
    pub streams: Option<u32>,
    /// A read stream describes its object with no checksums, as no trial
    /// has seen it do.
    pub bare_descriptions: bool,
    /// The next move's answer is cut: the move done first, or not.
    pub move_cut: Option<bool>,
    /// Every flush is answered with the size the store holds, a state
    /// lookup asked or not, and a finish with that size before its object:
    /// as a store may answer, which no trial has pinned yet.
    pub answers_flushes: bool,
    /// The delay a refusal to slow down asks for, in its RetryInfo.
    pub retry_delay: Option<Duration>,
    /// The next read streams, so many, give their first answer this late.
    pub slow_reads: Option<(u32, Duration)>,
    /// A read stream ends (its trailers) this long after the client is done
    /// with it, not at once: a client that drops it before resets it, and
    /// one that waits on it waits that long.
    pub read_ends_after: Option<Duration>,
    /// Every answer is held back this long, its effect landed at once as
    /// without it: unary answers, and each answer of a write or read stream
    /// (in order, each from when it was made). Read as each answer is made,
    /// so it may be set while a test runs.
    pub latency: Option<Duration>,
    /// The next read streams, so many, answer their first ranges or their
    /// description as [`Misread`] says: as no trial has seen the store do.
    pub misreads: Option<(u32, Misread)>,
    /// Each read stream's ranges come as two, then an empty last that says
    /// the offset its read asked and ends it: as the store may answer, its
    /// bytes all there and in their places.
    pub split_reads: bool,
}

impl Default for Switches {
    fn default() -> Self {
        Self {
            mutations: Some((10, Duration::from_secs(10))),
            redirect: false,
            cut: None,
            idle: None,
            exhausted: 0,
            unavailable: 0,
            token: None,
            location_type: String::from("zone"),
            moves: (10, 2.5),
            internal_reads: 0,
            exhausted_at: None,
            move_answer_after: None,
            streams: None,
            bare_descriptions: false,
            move_cut: None,
            answers_flushes: false,
            retry_delay: None,
            slow_reads: None,
            read_ends_after: None,
            latency: None,
            misreads: None,
            split_reads: false,
        }
    }
}

/// How a read stream's first answer is wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Misread {
    /// Each range's bytes begin this much before the offset asked, and say
    /// so (a negative offset where it would begin before the object).
    Before(u64),
    /// Each range's bytes begin this much after the offset asked, and say
    /// so: the bytes before them left out.
    After(u64),
    /// Each range's bytes come as two ranges, a middle third left out.
    Hole,
    /// The description says the object holds this many bytes more than it
    /// does, its bytes as they are.
    Overstated(u64),
    /// Each range ends this many bytes short of what was asked and the
    /// object holds, and says it has ended.
    Short(u64),
}

/// `ranges` each as two, then an empty last at the offset asked that ends it.
fn split(ranges: Vec<storage::ObjectRangeData>) -> Vec<storage::ObjectRangeData> {
    ranges
        .into_iter()
        .flat_map(|range| {
            let asked = range.read_range.unwrap_or_default();
            let content = range.checksummed_data.unwrap_or_default().content;
            let half = content.len() / 2;
            let piece = |offset: usize, content: &[u8], range_end: bool| storage::ObjectRangeData {
                read_range: Some(storage::ReadRange {
                    read_offset: asked.read_offset + offset as i64,
                    read_length: content.len() as i64,
                    read_id: asked.read_id,
                }),
                checksummed_data: Some(storage::ChecksummedData {
                    crc32c: Some(crc32c::crc32c(content)),
                    content: content.to_vec(),
                }),
                range_end,
            };
            [
                piece(0, &content[..half], false),
                piece(half, &content[half..], false),
                piece(0, &[], range.range_end),
            ]
        })
        .collect()
}

/// `ranges` answered as `misread` says, the stand-in's `data` behind them.
fn misanswered(
    misread: Misread,
    data: &[u8],
    ranges: Vec<storage::ObjectRangeData>,
) -> Vec<storage::ObjectRangeData> {
    let range_of =
        |offset: i64, content: Vec<u8>, range_end: bool, read_id: i64| storage::ObjectRangeData {
            read_range: Some(storage::ReadRange {
                read_offset: offset,
                read_length: content.len() as i64,
                read_id,
            }),
            checksummed_data: Some(storage::ChecksummedData {
                crc32c: Some(crc32c::crc32c(&content)),
                content,
            }),
            range_end,
        };
    ranges
        .into_iter()
        .flat_map(|range| {
            let asked = range.read_range.unwrap_or_default();
            let content = range.checksummed_data.unwrap_or_default().content;
            match misread {
                Misread::Before(by) => {
                    let offset = asked.read_offset - by as i64;
                    let start = offset.max(0) as usize;
                    let end = (start + content.len()).min(data.len());
                    vec![range_of(
                        offset,
                        data[start..end].to_vec(),
                        range.range_end,
                        asked.read_id,
                    )]
                }
                Misread::After(by) => {
                    let start = (asked.read_offset as usize + by as usize).min(data.len());
                    let end = (asked.read_offset as usize + content.len())
                        .min(data.len())
                        .max(start);
                    vec![range_of(
                        start as i64,
                        data[start..end].to_vec(),
                        range.range_end,
                        asked.read_id,
                    )]
                }
                Misread::Hole => {
                    let (third, len) = (content.len() / 3, content.len());
                    vec![
                        range_of(
                            asked.read_offset,
                            content[..third].to_vec(),
                            false,
                            asked.read_id,
                        ),
                        range_of(
                            asked.read_offset + (2 * third) as i64,
                            content[2 * third..len].to_vec(),
                            range.range_end,
                            asked.read_id,
                        ),
                    ]
                }
                Misread::Short(by) => {
                    let len = content.len().saturating_sub(by as usize);
                    vec![range_of(
                        asked.read_offset,
                        content[..len].to_vec(),
                        range.range_end,
                        asked.read_id,
                    )]
                }
                Misread::Overstated(_) => vec![range_of(
                    asked.read_offset,
                    content,
                    range.range_end,
                    asked.read_id,
                )],
            }
        })
        .collect()
}

/// A write stream cut after `after` messages: the last one's flush lands
/// first, or does not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cut {
    pub after: u64,
    pub flush_lands: bool,
}

/// An object as the store holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Kept {
    pub generation: i64,
    pub data: Vec<u8>,
    pub finalized: bool,
}

/// Something the store did to an object, in order.
#[derive(Clone, Debug)]
pub struct Landing {
    pub at: Instant,
    pub key: String,
    pub what: &'static str,
    pub generation: i64,
    pub size: u64,
}

#[derive(Clone, Debug)]
struct Object {
    /// Its bytes as readers see them: what was flushed, and each full MiB
    /// sent after.
    kept: Kept,
    /// What its writer's lookup counts: the bytes flushed.
    flushed: usize,
    /// The stream that may write to it.
    owner: Option<u64>,
    /// Its size as a unary read of its metadata gives it while it is not
    /// finalized: as of its writer's last close, or none.
    closed: Option<usize>,
    /// When it was last made, flushed or moved: its listing's update time.
    updated: SystemTime,
}

/// What the store counts against a window.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Counted {
    Create(String),
    Delete(String),
    Open(String, i64),
    Move(String),
}

const MIB: usize = 1 << 20;

#[derive(Default)]
struct State {
    objects: BTreeMap<String, Object>,
    generation: i64,
    streams: u64,
    /// Read streams asked of each key, found or not.
    read_streams: HashMap<String, u64>,
    /// For each thing counted, when its window began and how many in it.
    mutations: HashMap<Counted, (Duration, u32)>,
    /// For each key moved onto, the moves it has left and when that was.
    moved: HashMap<String, (f64, Duration)>,
    /// Streams answered INTERNAL at their next message.
    orphaned: std::collections::HashSet<u64>,
    asked: u64,
    landings: Vec<Landing>,
    /// What a client did that it must never do.
    violations: Vec<String>,
    switches: Switches,
    skew: Duration,
    epoch: Option<Instant>,
}

/// The store, shared by its server and the test that looks into it.
#[derive(Clone, Default)]
pub struct Zonal {
    state: Arc<Mutex<State>>,
}

fn locked(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A refusal as the store words it, with its reason where it gives one.
fn refused(code: Code, message: String, reason: Option<&str>) -> Status {
    let details = Detailed {
        code: code as i32,
        message: message.clone(),
        details: reason
            .map(|reason| prost_types::Any {
                type_url: ERROR_INFO.to_owned(),
                value: ErrorInfo {
                    reason: reason.to_owned(),
                    domain: DOMAIN.to_owned(),
                    metadata: HashMap::new(),
                }
                .encode_to_vec(),
            })
            .into_iter()
            .collect(),
    };
    Status::with_details(code, message, details.encode_to_vec().into())
}

fn preconditions() -> Status {
    refused(
        Code::FailedPrecondition,
        String::from("At least one of the pre-conditions you specified did not hold."),
        None,
    )
}

fn no_such(key: &str) -> Status {
    refused(
        Code::NotFound,
        format!("No such object: bucket/{key}"),
        None,
    )
}

fn not_exclusive() -> Status {
    refused(
        Code::FailedPrecondition,
        String::from("A different writer has become the exclusive writer of this object."),
        Some("GRPC_APPENDABLE_OBJECT_NOT_EXCLUSIVE_WRITER"),
    )
}

/// The store's Internal, as a writer whose key was moved over met it: its
/// sentence, then some 3 KB of opaque base64, different each time.
fn internal() -> Status {
    use std::hash::BuildHasher;
    let seed = std::collections::hash_map::RandomState::new().hash_one(Instant::now());
    let opaque: String = (0..3276u64)
        .map(|at| {
            const LETTERS: &[u8] =
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
            let drawn = seed.wrapping_mul(at.wrapping_add(1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
            char::from(LETTERS[usize::try_from(drawn >> 58).unwrap_or(0)])
        })
        .collect();
    refused(
        Code::Internal,
        format!("We encountered an internal error. Please try again. Internal details: {opaque}"),
        None,
    )
}

fn finalized() -> Status {
    refused(
        Code::FailedPrecondition,
        String::from("The object has already been finalized."),
        None,
    )
}

fn wrong_offset(offset: u64, size: u64) -> Status {
    refused(
        Code::OutOfRange,
        format!(
            "Write request to appendable object at offset '{offset}', which does not match the object's current size '{size}'."
        ),
        Some("GRPC_APPENDABLE_OBJECT_INVALID_WRITE_OFFSET"),
    )
}

fn crc_mismatch(computed: u32, given: u32) -> Status {
    refused(
        Code::InvalidArgument,
        format!(
            "Checksummed data message crc32c mismatch: server computed: '{computed:08x}', client provided '{given:08x}'."
        ),
        Some("GRPC_CHECKSUMMED_DATA_CRC_MISMATCH"),
    )
}

/// A redirect as the store gave every one on 21 December 2026: a routing
/// token alone, no handle, no generation, an open's by generation too.
fn redirected() -> Status {
    let redirect = storage::BidiWriteObjectRedirectedError {
        routing_token: Some(ROUTE.to_owned()),
        write_handle: None,
        generation: None,
    };
    let details = Detailed {
        code: Code::Aborted as i32,
        message: String::from(NOT_HERE),
        details: vec![prost_types::Any {
            type_url: REDIRECTED.to_owned(),
            value: redirect.encode_to_vec(),
        }],
    };
    Status::with_details(Code::Aborted, NOT_HERE, details.encode_to_vec().into())
}

const NOT_HERE: &str = "The object is not available from this location.";

fn read_redirected() -> Status {
    let redirect = storage::BidiReadObjectRedirectedError {
        read_handle: None,
        routing_token: Some(ROUTE.to_owned()),
    };
    let details = Detailed {
        code: Code::Aborted as i32,
        message: String::from("The object is not available from this location."),
        details: vec![prost_types::Any {
            type_url: READ_REDIRECTED.to_owned(),
            value: redirect.encode_to_vec(),
        }],
    };
    Status::with_details(
        Code::Aborted,
        "The object is not available from this location.",
        details.encode_to_vec().into(),
    )
}

/// Whether `metadata`'s routing parameters carry the redirect's token.
fn routed(metadata: &MetadataMap) -> bool {
    metadata
        .get("x-goog-request-params")
        .and_then(|params| params.to_str().ok())
        .is_some_and(|params| {
            params
                .split('&')
                .any(|param| param == format!("routing_token={ROUTE}"))
        })
}

fn key_in(bucket: &str, object: &str) -> Result<String, Status> {
    match bucket == BUCKET {
        true => Ok(object.to_owned()),
        false => Err(refused(
            Code::NotFound,
            format!("The specified bucket does not exist: {bucket}"),
            None,
        )),
    }
}

impl State {
    fn now(&mut self) -> Duration {
        let epoch = *self.epoch.get_or_insert_with(Instant::now);
        epoch.elapsed() + self.skew
    }

    /// Whether one more of `what` is within its window, counting it if it
    /// is; asked only once everything else about it holds, so that what is
    /// refused is not counted.
    fn mutate(&mut self, what: Counted) -> Result<(), Status> {
        let Some((most, window)) = self.switches.mutations else {
            return Ok(());
        };
        let now = self.now();
        if let Counted::Move(key) = &what {
            let (burst, rate) = self.switches.moves;
            let (left, since) = self
                .moved
                .entry(key.clone())
                .or_insert((f64::from(burst), now));
            *left =
                (*left + (now.saturating_sub(*since)).as_secs_f64() * rate).min(f64::from(burst));
            *since = now;
            if *left < 1.0 {
                let key = key.clone();
                self.landed(&key, "refused", 0, 0);
                return Err(refused(
                    Code::ResourceExhausted,
                    format!(
                        "The object bucket/{key} exceeded the rate limit for object mutation operations (create, update, and delete). Please reduce your request rate. See https://cloud.google.com/storage/docs/gcs429."
                    ),
                    None,
                ));
            }
            *left -= 1.0;
            return Ok(());
        }
        let key = match &what {
            Counted::Create(key)
            | Counted::Delete(key)
            | Counted::Open(key, _)
            | Counted::Move(key) => key.clone(),
        };
        let entry = self.mutations.entry(what).or_insert((now, 0));
        if now.saturating_sub(entry.0) >= window {
            *entry = (now, 0);
        }
        if entry.1 >= most {
            self.landed(&key, "refused", 0, 0);
            return Err(self.exhausted(format!(
                "The object bucket/{key} exceeded the rate limit for object mutation operations (create, update, and delete). Please reduce your request rate."
            )));
        }
        entry.1 += 1;
        Ok(())
    }

    /// A refusal to slow down, with the delay its switch asks for.
    fn exhausted(&self, message: String) -> Status {
        let Some(delay) = self.switches.retry_delay else {
            return refused(Code::ResourceExhausted, message, None);
        };
        let info = virtax_bucket::google::rpc::RetryInfo {
            retry_delay: Some(prost_types::Duration {
                seconds: i64::try_from(delay.as_secs()).unwrap_or(i64::MAX),
                nanos: i32::try_from(delay.subsec_nanos()).unwrap_or(0),
            }),
        };
        let details = Detailed {
            code: Code::ResourceExhausted as i32,
            message: message.clone(),
            details: vec![prost_types::Any {
                type_url: String::from("type.googleapis.com/google.rpc.RetryInfo"),
                value: info.encode_to_vec(),
            }],
        };
        Status::with_details(
            Code::ResourceExhausted,
            message,
            details.encode_to_vec().into(),
        )
    }

    /// The token, the routing header every request must carry, and the
    /// shares refused.
    fn admit(&mut self, metadata: &MetadataMap, first: bool) -> Result<(), Status> {
        if let Some(token) = &self.switches.token {
            let given = metadata
                .get("authorization")
                .and_then(|value| value.to_str().ok());
            if given != Some(format!("Bearer {token}").as_str()) {
                return Err(Status::unauthenticated(
                    "Request had invalid authentication credentials.",
                ));
            }
        }
        if metadata.get("x-goog-request-params").is_none() {
            return Err(refused(
                Code::InvalidArgument,
                String::from(
                    "An x-goog-request-params request metadata property must be provided for this request.",
                ),
                Some("GRPC_INVALID_X_GOOG_REQUEST_PARAMS"),
            ));
        }
        if !first {
            return Ok(());
        }
        self.asked += 1;
        let roll = (self.asked.wrapping_mul(6_364_136_223_846_793_005) >> 33) % 1000;
        let (exhausted, unavailable) = (
            u64::from(self.switches.exhausted),
            u64::from(self.switches.unavailable),
        );
        if roll < exhausted {
            return Err(self.exhausted(String::from("The stand-in refuses a share.")));
        }
        if roll < exhausted + unavailable {
            return Err(Status::unavailable("The stand-in refuses a share."));
        }
        Ok(())
    }

    fn landed(&mut self, key: &str, what: &'static str, generation: i64, size: usize) {
        self.landings.push(Landing {
            at: Instant::now(),
            key: key.to_owned(),
            what,
            generation,
            size: size as u64,
        });
    }
}

fn resource(key: &str, kept: &Kept) -> storage::Object {
    storage::Object {
        name: key.to_owned(),
        bucket: BUCKET.to_owned(),
        generation: kept.generation,
        metageneration: 1,
        size: kept.data.len() as i64,
        storage_class: String::from("RAPID"),
        finalize_time: kept.finalized.then(prost_types::Timestamp::default),
        checksums: Some(storage::ObjectChecksums {
            crc32c: Some(crc32c::crc32c(&kept.data)),
            md5_hash: Vec::new(),
        }),
        ..storage::Object::default()
    }
}

fn persisted_size(size: usize) -> storage::BidiWriteObjectResponse {
    storage::BidiWriteObjectResponse {
        write_status: Some(
            storage::bidi_write_object_response::WriteStatus::PersistedSize(size as i64),
        ),
        persisted_data_checksums: None,
        write_handle: None,
    }
}

/// One write stream as the store keeps it.
struct Writing {
    id: u64,
    key: String,
    generation: i64,
    /// Where its next write must begin; none before the first write of a
    /// stream opened on a generation, which must begin at the object's size.
    next: Option<u64>,
    buffer: Vec<u8>,
    messages: u64,
    last: Instant,
}

/// What one message of a write stream comes to.
enum Step {
    Answer(Option<storage::BidiWriteObjectResponse>),
    /// One answer, then what the step comes to.
    Before(storage::BidiWriteObjectResponse, Box<Step>),
    End(storage::BidiWriteObjectResponse),
    Fail(Status),
    Cut,
}

impl Zonal {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Changes what the stand-in does from now on.
    pub fn switch(&self, change: impl FnOnce(&mut Switches)) {
        change(&mut locked(&self.state).switches);
    }

    /// Moves the store's clock on, as its windows count it.
    pub fn advance(&self, by: Duration) {
        locked(&self.state).skew += by;
    }

    /// The object `key` as the store holds it: its flushed bytes.
    #[must_use]
    pub fn object(&self, key: &str) -> Option<Kept> {
        locked(&self.state)
            .objects
            .get(key)
            .map(|object| object.kept.clone())
    }

    /// Makes `key` look last updated `ago` before now, as an object a
    /// stopped process left long since.
    pub fn age(&self, key: &str, ago: Duration) {
        if let Some(object) = locked(&self.state).objects.get_mut(key) {
            object.updated = SystemTime::now() - ago;
        }
    }

    /// For tests only: keeps `data` as the object `key` at once, as another
    /// writer's whole write would, finalized, under a new generation; a
    /// stream open on what was there is broken. Counted against no limit.
    pub fn put(&self, key: &str, data: &[u8]) {
        let mut state = locked(&self.state);
        state.generation += 1;
        let generation = 1_797_776_800_000_000 + state.generation;
        if let Some(owner) = state.objects.get(key).and_then(|object| object.owner) {
            state.orphaned.insert(owner);
        }
        let object = Object {
            kept: Kept {
                generation,
                data: data.to_vec(),
                finalized: true,
            },
            flushed: data.len(),
            owner: None,
            closed: Some(data.len()),
            updated: SystemTime::now(),
        };
        state.objects.insert(key.to_owned(), object);
        state.landed(key, "put", generation, data.len());
    }

    /// For tests only: deletes the object `key` at once, as a delete
    /// already done; a stream open on it is broken. Counted against no limit.
    pub fn delete_now(&self, key: &str) {
        let mut state = locked(&self.state);
        if let Some(object) = state.objects.remove(key) {
            if let Some(owner) = object.owner {
                state.orphaned.insert(owner);
            }
            state.landed(key, "delete", object.kept.generation, 0);
        }
    }

    /// Waits as long as the latency switch says, if it is on.
    async fn held_back(&self) {
        let latency = locked(&self.state).switches.latency;
        if let Some(latency) = latency {
            tokio::time::sleep(latency).await;
        }
    }

    /// A stream's answers as its client gets them: each held back by the
    /// latency switch as it was when the answer was made, in order.
    fn late<T: Send + 'static>(
        &self,
        mut answers: mpsc::Receiver<Result<T, Status>>,
    ) -> Answers<T> {
        // Each answer is stamped as it comes, its due time fixed then, so
        // that answers one after another are each held back once, not each
        // behind the wait of the one before it.
        let (stamped, mut due) = mpsc::unbounded_channel();
        let zonal = self.clone();
        tokio::spawn(async move {
            while let Some(answer) = answers.recv().await {
                let latency = locked(&zonal.state).switches.latency;
                let at = latency.map(|latency| tokio::time::Instant::now() + latency);
                if stamped.send((at, answer)).is_err() {
                    return;
                }
            }
        });
        let (sent, late) = mpsc::channel(64);
        tokio::spawn(async move {
            while let Some((at, answer)) = due.recv().await {
                if let Some(at) = at {
                    tokio::time::sleep_until(at).await;
                }
                if sent.send(answer).await.is_err() {
                    return;
                }
            }
        });
        Box::pin(ReceiverStream::new(late))
    }

    /// How many read streams were asked of `key`, found or not.
    #[must_use]
    pub fn read_streams(&self, key: &str) -> u64 {
        locked(&self.state)
            .read_streams
            .get(key)
            .copied()
            .unwrap_or(0)
    }

    /// The keys there, in order.
    #[must_use]
    pub fn keys(&self) -> Vec<String> {
        locked(&self.state).objects.keys().cloned().collect()
    }

    /// Everything the store did to objects, in order.
    #[must_use]
    pub fn landings(&self) -> Vec<Landing> {
        locked(&self.state).landings.clone()
    }

    /// What a client did that a client of this store must never do (send a
    /// write handle).
    #[must_use]
    pub fn violations(&self) -> Vec<String> {
        locked(&self.state).violations.clone()
    }

    /// Serves the store on a port of its own on the loopback.
    ///
    /// # Errors
    ///
    /// When no port can be bound.
    pub async fn serve(&self) -> std::io::Result<(SocketAddr, JoinHandle<()>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let at = listener.local_addr()?;
        let streams = locked(&self.state).switches.streams;
        let service = StorageServer::new(self.clone())
            .max_decoding_message_size(8 << 20)
            .max_encoding_message_size(8 << 20);
        let task = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .max_concurrent_streams(streams)
                .add_service(service)
                // Each accepted socket without Nagle's wait, as the store's
                // own: tonic's tcp_nodelay covers only a server it binds
                // itself, and with Nagle and delayed ACKs every answer
                // waited some 40 ms.
                .serve_with_incoming(tokio_stream::StreamExt::map(
                    TcpListenerStream::new(listener),
                    |accepted| {
                        accepted.and_then(|socket| {
                            socket.set_nodelay(true)?;
                            Ok(socket)
                        })
                    },
                ))
                .await;
        });
        Ok((at, task))
    }

    /// A move as the store does it: its answer, and how late to give it.
    fn moved(
        &self,
        request: &Request<storage::MoveObjectRequest>,
    ) -> Result<(storage::Object, Option<Duration>), Status> {
        let mut state = locked(&self.state);
        state.admit(request.metadata(), true)?;
        let asked = request.get_ref();
        let from = key_in(&asked.bucket, &asked.source_object)?;
        let to = key_in(&asked.bucket, &asked.destination_object)?;
        let (source_generation, source_owner) = state
            .objects
            .get(&from)
            .map(|object| (object.kept.generation, object.owner))
            .ok_or_else(|| no_such(&from))?;
        if asked
            .if_source_generation_match
            .is_some_and(|wanted| wanted != source_generation)
        {
            return Err(preconditions());
        }
        let there = state.objects.get(&to).map(|object| object.kept.generation);
        let holds = match (asked.if_generation_match, there) {
            (None, _) | (Some(0), None) => true,
            (Some(wanted), Some(generation)) => wanted == generation,
            (Some(_), None) => false,
        };
        if !holds {
            // As measured: a move refused on the key's condition breaks the
            // source's own open stream all the same.
            if let Some(owner) = source_owner {
                state.orphaned.insert(owner);
            }
            return Err(preconditions());
        }
        let cut = state.switches.move_cut.take();
        if cut == Some(false) {
            return Err(Status::unavailable("The stand-in cut the move before it."));
        }
        state.mutate(Counted::Move(to.clone()))?;
        let mut moved = state.objects.remove(&from).ok_or_else(|| no_such(&from))?;
        state.generation += 1;
        moved.kept.generation = 1_797_776_800_000_000 + state.generation;
        moved.owner = None;
        moved.closed = Some(moved.kept.data.len());
        moved.updated = SystemTime::now();
        let answer = resource(&to, &moved.kept);
        let (generation, size) = (moved.kept.generation, moved.kept.data.len());
        state.objects.insert(to.clone(), moved);
        state.landed(&to, "move", generation, size);
        let late = state.switches.move_answer_after;
        if cut == Some(true) {
            return Err(Status::unavailable("The stand-in cut the move's answer."));
        }
        Ok((answer, late))
    }

    /// A write stream's first message: a create or an open.
    fn open(
        &self,
        message: &storage::BidiWriteObjectRequest,
        metadata: &MetadataMap,
    ) -> Result<(Writing, storage::BidiWriteObjectResponse), Status> {
        use storage::bidi_write_object_request::FirstMessage;
        let mut state = locked(&self.state);
        state.admit(metadata, true)?;
        let id = state.streams;
        state.streams += 1;
        let handle = Some(storage::BidiWriteHandle {
            handle: format!("stand-in-{id}").into_bytes(),
        });
        match &message.first_message {
            Some(FirstMessage::WriteObjectSpec(spec)) => {
                let object = spec.resource.as_ref().ok_or_else(|| {
                    Status::invalid_argument("A write object spec needs its resource.")
                })?;
                let key = key_in(&object.bucket, &object.name)?;
                if spec.appendable != Some(true) {
                    return Err(refused(
                        Code::FailedPrecondition,
                        String::from("This bucket requires appendable objects."),
                        None,
                    ));
                }
                if state.switches.redirect && !routed(metadata) {
                    return Err(redirected());
                }
                let there = state.objects.get(&key).map(|object| object.kept.generation);
                let holds = match (spec.if_generation_match, there) {
                    (None, _) | (Some(0), None) => true,
                    (Some(wanted), Some(generation)) => wanted == generation,
                    (Some(_), None) => false,
                };
                if !holds {
                    return Err(preconditions());
                }
                state.mutate(Counted::Create(key.clone()))?;
                state.generation += 1;
                let generation = 1_797_776_800_000_000 + state.generation;
                let kept = Kept {
                    generation,
                    data: Vec::new(),
                    finalized: false,
                };
                let answer = resource(&key, &kept);
                state.objects.insert(
                    key.clone(),
                    Object {
                        kept,
                        flushed: 0,
                        owner: Some(id),
                        closed: None,
                        updated: SystemTime::now(),
                    },
                );
                state.landed(&key, "create", generation, 0);
                Ok((
                    Writing {
                        id,
                        key,
                        generation,
                        next: Some(0),
                        buffer: Vec::new(),
                        messages: 0,
                        last: Instant::now(),
                    },
                    storage::BidiWriteObjectResponse {
                        write_status: Some(
                            storage::bidi_write_object_response::WriteStatus::Resource(answer),
                        ),
                        persisted_data_checksums: None,
                        write_handle: handle,
                    },
                ))
            }
            Some(FirstMessage::AppendObjectSpec(spec)) => {
                let key = key_in(&spec.bucket, &spec.object)?;
                if spec.write_handle.is_some() {
                    state
                        .violations
                        .push(format!("a write handle was sent to open {key}"));
                    return Err(Status::invalid_argument(
                        "The stand-in takes no write handle: a reopen is by generation alone.",
                    ));
                }
                let routed = routed(metadata) || spec.routing_token.as_deref() == Some(ROUTE);
                if state.switches.redirect && !routed {
                    return Err(redirected());
                }
                let object = state
                    .objects
                    .get(&key)
                    .filter(|object| object.kept.generation == spec.generation)
                    .ok_or_else(|| no_such(&key))?;
                if object.kept.finalized {
                    return Err(finalized());
                }
                if spec
                    .if_metageneration_match
                    .is_some_and(|wanted| wanted != 1)
                    || spec.if_metageneration_not_match == Some(1)
                {
                    return Err(preconditions());
                }
                state.mutate(Counted::Open(key.clone(), spec.generation))?;
                let object = state.objects.get_mut(&key).ok_or_else(|| no_such(&key))?;
                object.owner = Some(id);
                let answer = resource(&key, &object.kept);
                let size = object.kept.data.len();
                state.landed(&key, "open", spec.generation, size);
                Ok((
                    Writing {
                        id,
                        key,
                        generation: spec.generation,
                        next: None,
                        buffer: Vec::new(),
                        messages: 0,
                        last: Instant::now(),
                    },
                    storage::BidiWriteObjectResponse {
                        write_status: Some(
                            storage::bidi_write_object_response::WriteStatus::Resource(answer),
                        ),
                        persisted_data_checksums: None,
                        write_handle: handle,
                    },
                ))
            }
            Some(FirstMessage::UploadId(_)) => Err(refused(
                Code::FailedPrecondition,
                String::from("This bucket requires appendable objects."),
                None,
            )),
            None => Err(Status::invalid_argument(
                "A write stream's first message names what it writes.",
            )),
        }
    }

    /// A write stream's message after its first, or the rest of its first.
    fn write(&self, writing: &mut Writing, message: storage::BidiWriteObjectRequest) -> Step {
        use storage::bidi_write_object_request::Data;
        let mut state = locked(&self.state);
        if let Some(idle) = state.switches.idle
            && writing.last.elapsed() > idle
        {
            return Step::Fail(Status::internal(
                "Stream removed (RST_STREAM (Received RST_STREAM with error code 2))",
            ));
        }
        writing.last = Instant::now();
        writing.messages += 1;
        if state.orphaned.remove(&writing.id) {
            return Step::Fail(internal());
        }
        if state
            .switches
            .exhausted_at
            .is_some_and(|at| writing.messages >= at)
        {
            let key = writing.key.clone();
            return Step::Fail(state.exhausted(format!(
                "The object bucket/{key} exceeded the rate limit for object mutation operations (create, update, and delete). Please reduce your request rate."
            )));
        }
        let cut = state
            .switches
            .cut
            .filter(|cut| writing.messages >= cut.after);
        let Some(object) = state
            .objects
            .get_mut(&writing.key)
            .filter(|object| object.kept.generation == writing.generation)
        else {
            return Step::Fail(internal());
        };
        if object.owner != Some(writing.id) {
            return Step::Fail(match object.kept.finalized {
                true => finalized(),
                false => not_exclusive(),
            });
        }
        let persisted = object.kept.data.len() as u64;
        let expected = writing.next.unwrap_or(persisted);
        let offset = u64::try_from(message.write_offset).unwrap_or(u64::MAX);
        match &message.data {
            Some(Data::ChecksummedData(data)) => {
                if offset != expected {
                    return Step::Fail(wrong_offset(offset, expected));
                }
                let computed = crc32c::crc32c(&data.content);
                if let Some(given) = data.crc32c
                    && given != computed
                {
                    return Step::Fail(crc_mismatch(computed, given));
                }
                writing.buffer.extend_from_slice(&data.content);
                writing.next = Some(expected + data.content.len() as u64);
                // Each full MiB not flushed is in the object all the same.
                while writing.buffer.len() >= MIB {
                    object.kept.data.extend(writing.buffer.drain(..MIB));
                }
            }
            // A finish with no data is held to no offset: it ends the object
            // at whatever size it has.
            None => {}
        }
        let lands = message.flush || message.finish_write;
        match cut {
            Some(cut) if cut.flush_lands && lands => {
                object.kept.data.append(&mut writing.buffer);
                object.flushed = object.kept.data.len();
                let (generation, size) = (object.kept.generation, object.kept.data.len());
                state.landed(&writing.key, "flush", generation, size);
                return Step::Cut;
            }
            Some(_) => return Step::Cut,
            None => {}
        }
        if lands {
            object.kept.data.append(&mut writing.buffer);
            object.flushed = object.kept.data.len();
            object.updated = SystemTime::now();
        }
        let (generation, size) = (object.kept.generation, object.flushed);
        if message.finish_write {
            if let Some(given) = message
                .object_checksums
                .as_ref()
                .and_then(|sums| sums.crc32c)
            {
                // What a refused finish carried stays in the object.
                let computed = crc32c::crc32c(&object.kept.data);
                if given != computed {
                    return Step::Fail(refused(
                        Code::InvalidArgument,
                        format!(
                            "Object crc32c mismatch: server computed: '{computed:08x}', client provided: '{given:08x}'."
                        ),
                        None,
                    ));
                }
            }
            object.kept.finalized = true;
            object.owner = None;
            let answer = resource(&writing.key, &object.kept);
            let answers_flushes = state.switches.answers_flushes;
            state.landed(&writing.key, "finalize", generation, size);
            let end = Step::End(storage::BidiWriteObjectResponse {
                write_status: Some(storage::bidi_write_object_response::WriteStatus::Resource(
                    answer,
                )),
                persisted_data_checksums: None,
                write_handle: None,
            });
            return match answers_flushes {
                true => Step::Before(persisted_size(size), Box::new(end)),
                false => end,
            };
        }
        if message.flush {
            state.landed(&writing.key, "flush", generation, size);
        }
        let answered = message.state_lookup || (message.flush && state.switches.answers_flushes);
        Step::Answer(answered.then_some(storage::BidiWriteObjectResponse {
            write_status: Some(
                storage::bidi_write_object_response::WriteStatus::PersistedSize(size as i64),
            ),
            persisted_data_checksums: None,
            write_handle: None,
        }))
    }

    /// `writing` was closed by its writer.
    fn closed(&self, writing: &Writing) {
        let mut state = locked(&self.state);
        if let Some(object) = state
            .objects
            .get_mut(&writing.key)
            .filter(|object| object.kept.generation == writing.generation)
            .filter(|object| object.owner == Some(writing.id))
        {
            object.closed = Some(object.kept.data.len());
        }
    }

    /// A read stream's ranges, read now: each as the object has it.
    fn ranges(
        &self,
        key: &str,
        generation: i64,
        ranges: &[storage::ReadRange],
    ) -> Result<Vec<storage::ObjectRangeData>, Status> {
        let state = locked(&self.state);
        let object = state
            .objects
            .get(key)
            .filter(|object| object.kept.generation == generation)
            .ok_or_else(|| no_such(key))?;
        let data = &object.kept.data;
        ranges
            .iter()
            .map(|range| {
                let size = data.len() as u64;
                // A negative offset counts back from the end.
                let offset = match u64::try_from(range.read_offset) {
                    Ok(offset) => offset,
                    Err(_) => size.saturating_sub(range.read_offset.unsigned_abs()),
                };
                if offset > size {
                    return Err(refused(
                        Code::OutOfRange,
                        format!(
                            "Invalid read offset '{offset}' for object 'bucket/{key}#{generation}'. The read offset must not be greater than the object's size ({size} bytes)."
                        ),
                        None,
                    ));
                }
                let end = match range.read_length {
                    0 => size,
                    length => size.min(offset + u64::try_from(length).unwrap_or(0)),
                };
                let content = data[offset as usize..end as usize].to_vec();
                Ok(storage::ObjectRangeData {
                    checksummed_data: Some(storage::ChecksummedData {
                        crc32c: Some(crc32c::crc32c(&content)),
                        content,
                    }),
                    read_range: Some(storage::ReadRange {
                        read_offset: offset as i64,
                        read_length: (end - offset) as i64,
                        read_id: range.read_id,
                    }),
                    range_end: true,
                })
            })
            .collect()
    }
}

type Answers<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

#[tonic::async_trait]
impl Storage for Zonal {
    async fn bidi_write_object(
        &self,
        request: Request<Streaming<storage::BidiWriteObjectRequest>>,
    ) -> Result<Response<Answers<storage::BidiWriteObjectResponse>>, Status> {
        let metadata = request.metadata().clone();
        locked(&self.state).admit(&metadata, false)?;
        let mut inbound = request.into_inner();
        let (sent, answers) = mpsc::channel(64);
        let zonal = self.clone();
        tokio::spawn(async move {
            let mut writing: Option<Writing> = None;
            loop {
                let message = match inbound.message().await {
                    Ok(Some(message)) => message,
                    // Closed by its writer: a unary read of the object's
                    // metadata gives its size from now on.
                    Ok(None) => {
                        if let Some(open) = &writing {
                            zonal.closed(open);
                        }
                        return;
                    }
                    Err(_) => return,
                };
                let step = match writing.as_mut() {
                    None => match zonal.open(&message, &metadata) {
                        Err(status) => Step::Fail(status),
                        Ok((opened, answer)) => {
                            let opened = writing.insert(opened);
                            if sent.send(Ok(answer)).await.is_err() {
                                return;
                            }
                            let rest = storage::BidiWriteObjectRequest {
                                first_message: None,
                                ..message
                            };
                            let bare = rest.data.is_none()
                                && !rest.flush
                                && !rest.finish_write
                                && !rest.state_lookup;
                            match bare {
                                true => continue,
                                false => zonal.write(opened, rest),
                            }
                        }
                    },
                    Some(_) if message.first_message.is_some() => Step::Fail(
                        Status::invalid_argument("Only a stream's first message names its object."),
                    ),
                    Some(open) => zonal.write(open, message),
                };
                let mut step = step;
                while let Step::Before(answer, next) = step {
                    if sent.send(Ok(answer)).await.is_err() {
                        return;
                    }
                    step = *next;
                }
                match step {
                    Step::Before(..) => {}
                    Step::Answer(None) => {}
                    Step::Answer(Some(answer)) => {
                        if sent.send(Ok(answer)).await.is_err() {
                            return;
                        }
                    }
                    Step::End(answer) => {
                        let _ = sent.send(Ok(answer)).await;
                        return;
                    }
                    Step::Fail(status) => {
                        let _ = sent.send(Err(status)).await;
                        return;
                    }
                    Step::Cut => {
                        let _ = sent
                            .send(Err(Status::unavailable("The stand-in cut the stream.")))
                            .await;
                        return;
                    }
                }
            }
        });
        Ok(Response::new(self.late(answers)))
    }

    async fn bidi_read_object(
        &self,
        request: Request<Streaming<storage::BidiReadObjectRequest>>,
    ) -> Result<Response<Answers<storage::BidiReadObjectResponse>>, Status> {
        let metadata = request.metadata().clone();
        let mut inbound = request.into_inner();
        let first = inbound
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("A read stream names its object first."))?;
        let spec = first
            .read_object_spec
            .ok_or_else(|| Status::invalid_argument("A read stream names its object first."))?;
        let key = key_in(&spec.bucket, &spec.object)?;
        let kept = {
            let mut state = locked(&self.state);
            *state.read_streams.entry(key.clone()).or_insert(0) += 1;
            state.admit(&metadata, true)?;
            if state.switches.redirect
                && !routed(&metadata)
                && spec.routing_token.as_deref() != Some(ROUTE)
            {
                return Err(read_redirected());
            }
            if state.switches.internal_reads > 0 {
                state.switches.internal_reads -= 1;
                return Err(internal());
            }
            let kept = state
                .objects
                .get(&key)
                .map(|object| object.kept.clone())
                .filter(|kept| spec.generation == 0 || kept.generation == spec.generation)
                .ok_or_else(|| no_such(&key))?;
            if spec
                .if_generation_match
                .is_some_and(|wanted| wanted != kept.generation)
            {
                return Err(preconditions());
            }
            kept
        };
        let mut ranges = self.ranges(&key, kept.generation, &first.read_ranges)?;
        let mut described = resource(&key, &kept);
        let late = {
            let mut state = locked(&self.state);
            if state.switches.bare_descriptions {
                described.checksums = None;
            }
            if state.switches.split_reads {
                ranges = split(ranges);
            }
            if let Some((left, misread)) = state.switches.misreads.filter(|(left, _)| *left > 0) {
                state.switches.misreads = Some((left - 1, misread));
                match misread {
                    Misread::Overstated(by) => described.size += by as i64,
                    _ => ranges = misanswered(misread, &kept.data, ranges),
                }
            }
            match state.switches.slow_reads {
                Some((left, by)) if left > 0 => {
                    state.switches.slow_reads = Some((left - 1, by));
                    Some(by)
                }
                _ => None,
            }
        };
        let ends_after = locked(&self.state).switches.read_ends_after;
        let (sent, answers) = mpsc::channel(64);
        let zonal = self.clone();
        tokio::spawn(async move {
            if let Some(late) = late {
                tokio::time::sleep(late).await;
            }
            let first = storage::BidiReadObjectResponse {
                object_data_ranges: ranges,
                metadata: Some(described),
                read_handle: None,
            };
            if sent.send(Ok(first)).await.is_err() {
                return;
            }
            while let Ok(Some(message)) = inbound.message().await {
                let answer = zonal
                    .ranges(&key, kept.generation, &message.read_ranges)
                    .map(|ranges| storage::BidiReadObjectResponse {
                        object_data_ranges: ranges,
                        metadata: None,
                        read_handle: None,
                    });
                let failed = answer.is_err();
                if sent.send(answer).await.is_err() || failed {
                    return;
                }
            }
            if let Some(after) = ends_after {
                tokio::time::sleep(after).await;
            }
            drop(sent);
        });
        Ok(Response::new(self.late(answers)))
    }

    async fn delete_object(
        &self,
        request: Request<storage::DeleteObjectRequest>,
    ) -> Result<Response<()>, Status> {
        let answered = (|| -> Result<Response<()>, Status> {
            let mut state = locked(&self.state);
            state.admit(request.metadata(), true)?;
            let asked = request.get_ref();
            let key = key_in(&asked.bucket, &asked.object)?;
            let generation = state
                .objects
                .get(&key)
                .map(|object| object.kept.generation)
                .ok_or_else(|| no_such(&key))?;
            if asked.generation != 0 && asked.generation != generation {
                return Err(no_such(&key));
            }
            if asked
                .if_generation_match
                .is_some_and(|wanted| wanted != generation)
            {
                return Err(preconditions());
            }
            state.mutate(Counted::Delete(key.clone()))?;
            state.objects.remove(&key);
            state.landed(&key, "delete", generation, 0);
            Ok(Response::new(()))
        })();
        self.held_back().await;
        answered
    }

    async fn list_objects(
        &self,
        request: Request<storage::ListObjectsRequest>,
    ) -> Result<Response<storage::ListObjectsResponse>, Status> {
        let answered = (|| -> Result<Response<storage::ListObjectsResponse>, Status> {
            let mut state = locked(&self.state);
            state.admit(request.metadata(), true)?;
            let asked = request.get_ref();
            key_in(&asked.parent, "")?;
            let most = match asked.page_size {
                1.. => asked.page_size as usize,
                _ => 1000,
            };
            let mut objects: Vec<storage::Object> = state
                .objects
                .iter()
                .filter(|(key, _)| key.starts_with(&asked.prefix))
                // A glob as the sweep asks one, `start**end`: what the stand-in
                // answers of the store's own.
                .filter(|(key, _)| match asked.match_glob.split_once("**") {
                    Some((start, end)) => key.starts_with(start) && key.ends_with(end),
                    None => asked.match_glob.is_empty() || **key == asked.match_glob,
                })
                .filter(|(key, _)| asked.page_token.is_empty() || **key > asked.page_token)
                .take(most + 1)
                .map(|(key, object)| {
                    // As seen through its listings: an object not finalized lists
                    // as empty.
                    let mut listed = resource(key, &object.kept);
                    listed.update_time = Some(prost_types::Timestamp::from(object.updated));
                    if !object.kept.finalized {
                        listed.size = 0;
                    }
                    listed
                })
                .collect();
            let next_page_token = match objects.len() > most {
                true => {
                    objects.truncate(most);
                    objects
                        .last()
                        .map(|last| last.name.clone())
                        .unwrap_or_default()
                }
                false => String::new(),
            };
            Ok(Response::new(storage::ListObjectsResponse {
                objects,
                prefixes: Vec::new(),
                next_page_token,
            }))
        })();
        self.held_back().await;
        answered
    }

    async fn get_object(
        &self,
        request: Request<storage::GetObjectRequest>,
    ) -> Result<Response<storage::Object>, Status> {
        let answered = (|| -> Result<Response<storage::Object>, Status> {
            let mut state = locked(&self.state);
            state.admit(request.metadata(), true)?;
            let asked = request.get_ref();
            let key = key_in(&asked.bucket, &asked.object)?;
            let object = state
                .objects
                .get(&key)
                .filter(|object| {
                    asked.generation == 0 || object.kept.generation == asked.generation
                })
                .ok_or_else(|| no_such(&key))?;
            let mut answer = resource(&key, &object.kept);
            // As measured: stale while the object is not finalized, its size as
            // of its writer's last close, or 0.
            if !object.kept.finalized {
                answer.size = object.closed.unwrap_or(0) as i64;
                answer.checksums = Some(storage::ObjectChecksums {
                    crc32c: Some(0),
                    md5_hash: Vec::new(),
                });
            }
            Ok(Response::new(answer))
        })();
        self.held_back().await;
        answered
    }

    async fn move_object(
        &self,
        request: Request<storage::MoveObjectRequest>,
    ) -> Result<Response<storage::Object>, Status> {
        let moved = self.moved(&request);
        if let Ok((_, Some(late))) = &moved {
            tokio::time::sleep(*late).await;
        }
        self.held_back().await;
        moved.map(|(answer, _)| Response::new(answer))
    }

    async fn get_bucket(
        &self,
        request: Request<storage::GetBucketRequest>,
    ) -> Result<Response<storage::Bucket>, Status> {
        let answered = (|| -> Result<Response<storage::Bucket>, Status> {
            let mut state = locked(&self.state);
            state.admit(request.metadata(), true)?;
            key_in(&request.get_ref().name, "")?;
            Ok(Response::new(storage::Bucket {
                name: BUCKET.to_owned(),
                bucket_id: String::from("bucket"),
                location: String::from("US-EAST4"),
                location_type: state.switches.location_type.clone(),
                storage_class: String::from("RAPID"),
                hierarchical_namespace: Some(storage::bucket::HierarchicalNamespace {
                    enabled: true,
                }),
                soft_delete_policy: Some(storage::bucket::SoftDeletePolicy {
                    retention_duration: Some(prost_types::Duration {
                        seconds: 0,
                        nanos: 0,
                    }),
                    effective_time: None,
                }),
                ..storage::Bucket::default()
            }))
        })();
        self.held_back().await;
        answered
    }
}
