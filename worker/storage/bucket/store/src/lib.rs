//! An S3-compatible store in memory, for tests and the benchmark: the `s3s`
//! framework reads the requests and checks their SigV4 signatures; every write
//! takes one lock, so a conditional write or an append is atomic under racing
//! writers. Switches make it refuse what some stores refuse.

pub mod zonal;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use s3s::auth::{S3Auth, SecretKey};
use s3s::config::{S3Config, StaticConfigProvider};
use s3s::dto::{
    CreateSessionInput, CreateSessionOutput, DeleteObjectInput, DeleteObjectOutput,
    DeleteObjectsInput, DeleteObjectsOutput, DeletedObject, ETag, ETagCondition, Error as Failed,
    GetObjectInput, GetObjectOutput, HeadObjectInput, HeadObjectOutput, ListObjectsV2Input,
    ListObjectsV2Output, Object, PutObjectInput, PutObjectOutput, SessionCredentials,
    StreamingBlob, Timestamp,
};
use s3s::service::S3ServiceBuilder;
use s3s::{S3, S3Error, S3ErrorCode, S3Request, S3Response, S3Result, s3_error};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

pub const ACCESS_KEY: &str = "AKIDTESTSTORE";
pub const SECRET_KEY: &str = "test-store-secret";
pub const BUCKET: &str = "bucket";
const MOST_LISTED: usize = 1000;
/// The most parts an object of a directory bucket has: its first writing and
/// each append after it (AWS's "Appending data to objects in directory
/// buckets").
pub const MOST_PARTS: u32 = 10_000;
/// The header a directory bucket's requests carry their session's token in.
const SESSION_TOKEN: &str = "x-amz-s3session-token";

/// What kind of bucket the store is, as AWS documents them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Kind {
    /// Signed for `s3`; no sessions, no appends.
    #[default]
    General,
    /// An S3 Express One Zone directory bucket: signed for `s3express`, every
    /// request but CreateSession with a session's key and its token in
    /// `x-amz-s3session-token`, each session lasting `sessions_last`; appends
    /// at the object's size.
    Directory { sessions_last: std::time::Duration },
}

struct Session {
    secret: String,
    token: String,
    until: std::time::Instant,
}

#[derive(Clone)]
struct Kept {
    data: Bytes,
    parts: u32,
    tag: String,
    /// What the next read gives in place of `data`, while reads lag writes.
    stale: Option<Bytes>,
}

/// One of the probe's questions the store answers wrongly when asked to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wrong {
    /// A ranged GET is answered with the whole object.
    Ranges,
    /// The first read after an overwrite gives the writing before.
    StaleReads,
    /// `If-None-Match: *` is not kept: a create over an object succeeds.
    IfAbsent,
    /// `If-Match` is not kept: a write over another tag succeeds.
    IfMatch,
    /// `If-Match` is not kept on a delete: one on another tag takes the
    /// object.
    DeleteIfMatch,
}

impl Wrong {
    const fn bit(self) -> u8 {
        match self {
            Self::Ranges => 1,
            Self::StaleReads => 2,
            Self::IfAbsent => 4,
            Self::IfMatch => 8,
            Self::DeleteIfMatch => 16,
        }
    }
}

#[derive(Default)]
struct State {
    kind: Kind,
    objects: Mutex<BTreeMap<String, Kept>>,
    sessions: Mutex<BTreeMap<String, Session>>,
    sessions_made: AtomicU64,
    read_bytes: AtomicU64,
    keys: Mutex<BTreeMap<String, String>>,
    seen: Mutex<std::collections::BTreeSet<String>>,
    /// Keys whose token has ended, by their access key.
    ended: Mutex<std::collections::BTreeSet<String>>,
    versions: AtomicU64,
    refuse_batch: AtomicBool,
    refuse_append: AtomicBool,
    /// Whether a whole object's tag is drawn from its bytes, as a general
    /// purpose bucket's is with SSE-S3 or no encryption.
    tags_by_content: AtomicBool,
    wrong: AtomicU8,
    requests: AtomicU64,
    landings: Mutex<Vec<Landing>>,
    /// How many puts (or appends) to come are refused on their condition
    /// though it holds, as a store that refuses a condition wrongly.
    refusing: AtomicU64,
    /// How many GETs and HEADs to come find no object though it is there, as
    /// a store does while an object is moved onto its key.
    missing: AtomicU64,
    /// HEADs, then appends, to answer 503 SlowDown before anything is done.
    slow_heads: AtomicU64,
    slow_appends: AtomicU64,
    /// How many puts (or appends) to come are taken and then answered 408,
    /// as a store that timed out the request after taking it.
    taken_timed_out: AtomicU64,
    /// A key written again whole, with the same bytes as a new writing,
    /// once its next HEAD is answered.
    rewritten_after_head: Mutex<Option<String>>,
}

/// A write or a delete as the store applied or refused it: when, to which
/// key, on which condition, and the tag it made.
#[derive(Clone, Debug)]
pub struct Landing {
    pub at: std::time::Instant,
    pub key: String,
    pub what: &'static str,
    pub condition: String,
    pub tag: String,
}

/// The store, shared by its server and the test that looks into it.
#[derive(Clone, Default)]
pub struct Store {
    state: Arc<State>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Store {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Every write and delete the store applied or refused, in order.
    #[must_use]
    pub fn landings(&self) -> Vec<Landing> {
        locked(&self.state.landings).clone()
    }

    fn landed(&self, key: &str, what: &'static str, condition: String, tag: &str) {
        locked(&self.state.landings).push(Landing {
            at: std::time::Instant::now(),
            key: key.to_owned(),
            what,
            condition,
            tag: tag.to_owned(),
        });
    }

    /// A directory bucket's store, whose sessions last `sessions_last` (five
    /// minutes on AWS).
    #[must_use]
    pub fn directory(sessions_last: std::time::Duration) -> Self {
        Self {
            state: Arc::new(State {
                kind: Kind::Directory { sessions_last },
                ..State::default()
            }),
        }
    }

    #[must_use]
    pub fn kind(&self) -> Kind {
        self.state.kind
    }

    /// Takes requests signed with `access` and `secret` too, as with a host
    /// role's credentials.
    pub fn accept_key(&self, access: &str, secret: &str) {
        locked(&self.state.keys).insert(access.to_owned(), secret.to_owned());
    }

    /// Answers a request signed with `access` ExpiredToken from now on, as
    /// AWS answers a role's key past its end.
    pub fn end_key(&self, access: &str) {
        locked(&self.state.ended).insert(access.to_owned());
    }

    /// Every access key a request was signed with.
    #[must_use]
    pub fn keys_seen(&self) -> Vec<String> {
        locked(&self.state.seen).iter().cloned().collect()
    }

    fn own_key(&self, access: &str) -> bool {
        access == ACCESS_KEY || locked(&self.state.keys).contains_key(access)
    }

    /// How many bytes of objects GETs have given.
    #[must_use]
    pub fn read_bytes(&self) -> u64 {
        self.state.read_bytes.load(Ordering::Relaxed)
    }

    /// Every object kept, by key in order.
    #[must_use]
    pub fn snapshot(&self) -> Vec<(String, Bytes)> {
        locked(&self.state.objects)
            .iter()
            .map(|(key, kept)| (key.clone(), kept.data.clone()))
            .collect()
    }

    /// How many sessions CreateSession has made.
    #[must_use]
    pub fn sessions_made(&self) -> u64 {
        self.state.sessions_made.load(Ordering::Relaxed)
    }

    /// Whether a request may do what it asks: signed for the kind's service,
    /// and in a directory bucket with a session still open and its token.
    fn allowed<T>(&self, request: &S3Request<T>) -> S3Result<()> {
        if let Some(credentials) = &request.credentials {
            locked(&self.state.seen).insert(credentials.access_key.clone());
            if locked(&self.state.ended).contains(&credentials.access_key) {
                return Err(s3_error!(ExpiredToken, "The provided token has expired."));
            }
        }
        let service = request.service.as_deref();
        match self.state.kind {
            Kind::General if service == Some("s3") => Ok(()),
            Kind::General => Err(s3_error!(
                AccessDenied,
                "a general purpose bucket is signed for s3"
            )),
            Kind::Directory { .. } => {
                if service != Some("s3express") {
                    return Err(s3_error!(
                        AccessDenied,
                        "a directory bucket is signed for s3express"
                    ));
                }
                let access = request
                    .credentials
                    .as_ref()
                    .map(|credentials| credentials.access_key.as_str())
                    .ok_or_else(|| s3_error!(AccessDenied))?;
                let sessions = locked(&self.state.sessions);
                let session = sessions.get(access).ok_or_else(|| {
                    s3_error!(AccessDenied, "a directory bucket takes a session's key")
                })?;
                let token = request
                    .headers
                    .get(SESSION_TOKEN)
                    .and_then(|token| token.to_str().ok());
                if token != Some(session.token.as_str()) {
                    return Err(s3_error!(AccessDenied, "the session's token is not there"));
                }
                if session.until <= std::time::Instant::now() {
                    return Err(s3_error!(ExpiredToken, "the session has ended"));
                }
                Ok(())
            }
        }
    }

    /// DeleteObjects answered 501, as a store that only deletes one at a time.
    pub fn refuse_batch_deletes(&self, refuse: bool) {
        self.state.refuse_batch.store(refuse, Ordering::Relaxed);
    }

    /// A write offset answered 501, as a store that does not append.
    pub fn refuse_appends(&self, refuse: bool) {
        self.state.refuse_append.store(refuse, Ordering::Relaxed);
    }

    /// Tags a whole object by its bytes, as a general purpose bucket with
    /// SSE-S3 or no encryption does, or each writing by its own again.
    pub fn tag_by_content(&self, by_content: bool) {
        self.state
            .tags_by_content
            .store(by_content, Ordering::Relaxed);
    }

    /// Answers the next `count` GETs and HEADs 404 though the object is
    /// there, as while an object is moved onto its key.
    pub fn missing_next(&self, count: u64) {
        self.state.missing.store(count, Ordering::SeqCst);
    }

    fn missing_now(&self) -> bool {
        self.state
            .missing
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
    }

    /// Answers the next `count` HEADs 503 SlowDown, doing nothing, as a store
    /// busy for a moment does.
    pub fn slow_next_heads(&self, count: u64) {
        self.state.slow_heads.store(count, Ordering::SeqCst);
    }

    /// Answers the next `count` appends 503 SlowDown, taking none of them.
    pub fn slow_next_appends(&self, count: u64) {
        self.state.slow_appends.store(count, Ordering::SeqCst);
    }

    /// Takes the next `count` puts and appends and answers each 408 Request
    /// Timeout, as when the answer of a write the store took is lost to a
    /// timeout.
    pub fn take_then_time_out_next(&self, count: u64) {
        self.state.taken_timed_out.store(count, Ordering::SeqCst);
    }

    /// Writes `key` again, with the same bytes, as a new writing (a new tag)
    /// once its next HEAD is answered, as another writer between a HEAD and
    /// what follows it would.
    pub fn rewrite_after_next_head(&self, key: &str) {
        *locked(&self.state.rewritten_after_head) = Some(key.to_owned());
    }

    fn one_of(counter: &AtomicU64) -> bool {
        counter
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
    }

    /// Refuses the next `count` puts and appends on their condition (412)
    /// though it holds, applying nothing.
    pub fn refuse_next(&self, count: u64) {
        self.state.refusing.store(count, Ordering::SeqCst);
    }

    /// Answers one of the probe's questions wrongly, as some stores do, or
    /// rightly again.
    pub fn answer_wrongly(&self, wrong: Wrong, wrongly: bool) {
        match wrongly {
            true => self.state.wrong.fetch_or(wrong.bit(), Ordering::Relaxed),
            false => self.state.wrong.fetch_and(!wrong.bit(), Ordering::Relaxed),
        };
    }

    fn wrong(&self, wrong: Wrong) -> bool {
        self.state.wrong.load(Ordering::Relaxed) & wrong.bit() != 0
    }

    #[must_use]
    pub fn object(&self, key: &str) -> Option<Bytes> {
        locked(&self.state.objects)
            .get(key)
            .map(|kept| kept.data.clone())
    }

    #[must_use]
    pub fn keys(&self) -> Vec<String> {
        locked(&self.state.objects).keys().cloned().collect()
    }

    pub fn insert(&self, key: &str, data: Bytes) {
        let tag = self.tag();
        locked(&self.state.objects).insert(
            key.to_owned(),
            Kept {
                data,
                parts: 1,
                tag,
                stale: None,
            },
        );
    }

    /// How many requests the store has answered.
    #[must_use]
    pub fn requests(&self) -> u64 {
        self.state.requests.load(Ordering::Relaxed)
    }

    fn tag(&self) -> String {
        format!(
            "\"v{}\"",
            self.state.versions.fetch_add(1, Ordering::Relaxed)
        )
    }

    fn counted(&self) {
        self.state.requests.fetch_add(1, Ordering::Relaxed);
    }

    /// Serves the store on a port of the loopback; dropping the handle's task
    /// stops it.
    ///
    /// # Errors
    ///
    /// When no port can be bound.
    pub async fn serve(&self) -> std::io::Result<(SocketAddr, JoinHandle<()>)> {
        self.serve_named(None).await
    }

    /// As [`Store::serve`], taking bucket names in the host too, under
    /// `domain` (`bucket.domain/key`), as a directory bucket's zonal endpoint
    /// is reached.
    ///
    /// # Errors
    ///
    /// When no port can be bound or `domain` is not a domain.
    pub async fn serve_named(
        &self,
        domain: Option<&str>,
    ) -> std::io::Result<(SocketAddr, JoinHandle<()>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let at = listener.local_addr()?;
        let mut builder = S3ServiceBuilder::new(self.clone());
        if let Some(domain) = domain {
            builder.set_host(
                s3s::host::SingleDomain::new(domain)
                    .map_err(|error| std::io::Error::other(error.to_string()))?,
            );
        }
        builder.set_auth(Auth {
            state: Arc::clone(&self.state),
        });
        let mut config = S3Config::default();
        config.sig_v4_allowed_services = vec!["s3".to_owned(), "s3express".to_owned()];
        builder.set_config(Arc::new(StaticConfigProvider::new(Arc::new(config))));
        let service = builder.build();
        let task = tokio::spawn(async move {
            let http = Builder::new(TokioExecutor::new());
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    continue;
                };
                let _ = socket.set_nodelay(true);
                let connection = http
                    .serve_connection(TokioIo::new(socket), service.clone())
                    .into_owned();
                tokio::spawn(async move {
                    let _ = connection.await;
                });
            }
        });
        Ok((at, task))
    }
}

struct Auth {
    state: Arc<State>,
}

#[async_trait::async_trait]
impl S3Auth for Auth {
    async fn get_secret_key(&self, access_key: &str) -> S3Result<SecretKey> {
        if access_key == ACCESS_KEY {
            return Ok(SecretKey::from(SECRET_KEY));
        }
        if let Some(secret) = locked(&self.state.keys).get(access_key) {
            return Ok(SecretKey::from(secret.as_str()));
        }
        locked(&self.state.sessions)
            .get(access_key)
            .map(|session| SecretKey::from(session.secret.as_str()))
            .ok_or_else(|| s3_error!(InvalidAccessKeyId))
    }
}

async fn read(body: Option<StreamingBlob>) -> S3Result<Bytes> {
    let Some(body) = body else {
        return Ok(Bytes::new());
    };
    s3s::Body::from(body)
        .store_all_limited(usize::MAX)
        .await
        .map_err(|_| s3_error!(IncompleteBody))
}

fn matches(condition: &ETagCondition, tag: &str) -> bool {
    match condition {
        ETagCondition::Any => true,
        ETagCondition::ETag(ETag::Strong(want) | ETag::Weak(want)) => {
            tag.trim_matches('"') == want.trim_matches('"')
        }
    }
}

fn size(data: &Bytes) -> i64 {
    i64::try_from(data.len()).unwrap_or(i64::MAX)
}

#[async_trait::async_trait]
impl S3 for Store {
    async fn get_object(
        &self,
        req: S3Request<GetObjectInput>,
    ) -> S3Result<S3Response<GetObjectOutput>> {
        self.counted();
        self.allowed(&req)?;
        if self.missing_now() {
            return Err(s3_error!(NoSuchKey, "missing on purpose"));
        }
        let input = req.input;
        let kept = {
            let mut objects = locked(&self.state.objects);
            let kept = objects
                .get_mut(&input.key)
                .ok_or_else(|| s3_error!(NoSuchKey))?;
            if let Some(wanted) = &input.if_match
                && !matches(wanted, &kept.tag)
            {
                return Err(s3_error!(PreconditionFailed, "the tag does not match"));
            }
            let mut read = kept.clone();
            if let Some(stale) = kept.stale.take() {
                read.data = stale;
            }
            read
        };
        let len = u64::try_from(kept.data.len()).unwrap_or(u64::MAX);
        let range = input.range.filter(|_| !self.wrong(Wrong::Ranges));
        let (data, content_range) = match range {
            None => (kept.data.clone(), None),
            Some(range) => {
                let span = range.check(len)?;
                let (start, end) = (
                    usize::try_from(span.start).unwrap_or(usize::MAX),
                    usize::try_from(span.end).unwrap_or(usize::MAX),
                );
                (
                    kept.data.slice(start..end),
                    Some(format!("bytes {}-{}/{len}", span.start, span.end - 1)),
                )
            }
        };
        self.state.read_bytes.fetch_add(
            u64::try_from(data.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        Ok(S3Response::new(GetObjectOutput {
            content_length: Some(size(&data)),
            body: Some(StreamingBlob::from(data)),
            content_range,
            e_tag: Some(ETag::Strong(kept.tag.trim_matches('"').to_owned())),
            ..Default::default()
        }))
    }

    async fn head_object(
        &self,
        req: S3Request<HeadObjectInput>,
    ) -> S3Result<S3Response<HeadObjectOutput>> {
        self.counted();
        self.allowed(&req)?;
        if Self::one_of(&self.state.slow_heads) {
            return Err(s3_error!(SlowDown, "slowed on purpose"));
        }
        if self.missing_now() {
            return Err(s3_error!(NoSuchKey, "missing on purpose"));
        }
        let kept = locked(&self.state.objects)
            .get(&req.input.key)
            .cloned()
            .ok_or_else(|| s3_error!(NoSuchKey))?;
        let rewrite = {
            let mut rewritten = locked(&self.state.rewritten_after_head);
            match rewritten.as_deref() == Some(req.input.key.as_str()) {
                true => rewritten.take(),
                false => None,
            }
        };
        if let Some(key) = rewrite {
            self.insert(&key, kept.data.clone());
        }
        Ok(S3Response::new(HeadObjectOutput {
            content_length: Some(size(&kept.data)),
            e_tag: Some(ETag::Strong(kept.tag.trim_matches('"').to_owned())),
            ..Default::default()
        }))
    }

    async fn put_object(
        &self,
        req: S3Request<PutObjectInput>,
    ) -> S3Result<S3Response<PutObjectOutput>> {
        self.counted();
        self.allowed(&req)?;
        let PutObjectInput {
            body,
            key,
            if_match,
            if_none_match,
            write_offset_bytes,
            ..
        } = req.input;
        if write_offset_bytes.is_some()
            && (self.state.refuse_append.load(Ordering::Relaxed)
                || self.state.kind == Kind::General)
        {
            return Err(s3_error!(
                NotImplemented,
                "a write offset is a directory bucket's"
            ));
        }
        let data = read(body).await?;
        if self
            .state
            .refusing
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return Err(s3_error!(PreconditionFailed, "refused on purpose"));
        }
        if write_offset_bytes.is_some() && Self::one_of(&self.state.slow_appends) {
            return Err(s3_error!(SlowDown, "slowed on purpose"));
        }
        if write_offset_bytes.is_some() && data.is_empty() {
            return Err(s3_error!(
                InvalidRequest,
                "Request body cannot be empty when 'write offset' is specified"
            ));
        }
        let tag = match write_offset_bytes.is_none()
            && self.state.tags_by_content.load(Ordering::Relaxed)
        {
            true => {
                use std::hash::{Hash, Hasher};
                let mut hasher = std::collections::hash_map::DefaultHasher::new();
                data.hash(&mut hasher);
                format!("\"c{:016x}\"", hasher.finish())
            }
            false => self.tag(),
        };
        let condition = format!(
            "{}{}{}",
            if_none_match
                .as_ref()
                .map_or(String::new(), |_| String::from("IfAbsent")),
            if_match
                .as_ref()
                .map_or(String::new(), |tag| format!("IfMatch({tag:?})")),
            write_offset_bytes.map_or(String::new(), |at| format!(" append@{at}")),
        );
        let mut objects = locked(&self.state.objects);
        let there = objects.get(&key);
        let refused = |why: &'static str| self.landed(&key, why, condition.clone(), "");
        if let Some(condition) = &if_none_match
            && !self.wrong(Wrong::IfAbsent)
            && there.is_some()
            && matches(condition, there.map_or("", |kept| kept.tag.as_str()))
        {
            refused("refused: there");
            return Err(s3_error!(PreconditionFailed, "an object has the key"));
        }
        if let Some(condition) = if_match.as_ref().filter(|_| !self.wrong(Wrong::IfMatch)) {
            match there {
                Some(kept) if matches(condition, &kept.tag) => {}
                _ => {
                    refused("refused: tag");
                    return Err(s3_error!(PreconditionFailed, "the tag does not match"));
                }
            }
        }
        let data = match write_offset_bytes {
            None => data,
            Some(offset) if there.is_none() && offset > 0 => {
                return Err(s3_error!(
                    NoSuchKey,
                    "an append past 0 to no object (as AWS answers)"
                ));
            }
            Some(offset) => {
                let had = there.map_or(0, |kept| size(&kept.data));
                if offset != had {
                    return Err(S3Error::with_message(
                        S3ErrorCode::Custom("InvalidWriteOffset".into()),
                        "the offset is not the object's size",
                    ));
                }
                if there.is_some_and(|kept| kept.parts >= MOST_PARTS) {
                    return Err(S3Error::with_message(
                        S3ErrorCode::Custom("TooManyParts".into()),
                        "the object has as many parts as it may",
                    ));
                }
                let mut joined = there.map(|kept| kept.data.to_vec()).unwrap_or_default();
                joined.extend_from_slice(&data);
                Bytes::from(joined)
            }
        };
        let stale = there
            .filter(|_| self.wrong(Wrong::StaleReads))
            .map(|kept| kept.data.clone());
        let parts = match write_offset_bytes {
            Some(_) => there.map_or(1, |kept| kept.parts + 1),
            None => 1,
        };
        self.landed(&key, "put", condition.clone(), &tag);
        objects.insert(
            key,
            Kept {
                data,
                parts,
                tag: tag.clone(),
                stale,
            },
        );
        drop(objects);
        if Self::one_of(&self.state.taken_timed_out) {
            let mut timed_out =
                S3Error::with_message(S3ErrorCode::RequestTimeout, "timed out on purpose");
            timed_out.set_status_code(tonic::codegen::http::StatusCode::REQUEST_TIMEOUT);
            return Err(timed_out);
        }
        Ok(S3Response::new(PutObjectOutput {
            e_tag: Some(ETag::Strong(tag.trim_matches('"').to_owned())),
            ..Default::default()
        }))
    }

    async fn delete_object(
        &self,
        req: S3Request<DeleteObjectInput>,
    ) -> S3Result<S3Response<DeleteObjectOutput>> {
        self.counted();
        self.allowed(&req)?;
        let key = &req.input.key;
        let if_match = req
            .input
            .if_match
            .as_ref()
            .filter(|_| !self.wrong(Wrong::DeleteIfMatch));
        let condition = if_match.map_or(String::new(), |tag| format!("IfMatch({tag:?})"));
        let mut objects = locked(&self.state.objects);
        if let Some(wanted) = if_match {
            match objects.get(key) {
                None => {
                    drop(objects);
                    self.landed(key, "refused: absent", condition, "");
                    return Err(s3_error!(NoSuchKey, "no object has the key"));
                }
                Some(kept) if !matches(wanted, &kept.tag) => {
                    drop(objects);
                    self.landed(key, "refused: tag", condition, "");
                    return Err(s3_error!(PreconditionFailed, "the tag does not match"));
                }
                Some(_) => {}
            }
        }
        objects.remove(key);
        drop(objects);
        self.landed(key, "delete", condition, "");
        Ok(S3Response::new(DeleteObjectOutput::default()))
    }

    async fn delete_objects(
        &self,
        req: S3Request<DeleteObjectsInput>,
    ) -> S3Result<S3Response<DeleteObjectsOutput>> {
        self.counted();
        self.allowed(&req)?;
        if self.state.refuse_batch.load(Ordering::Relaxed) {
            return Err(s3_error!(NotImplemented));
        }
        let mut objects = locked(&self.state.objects);
        let deleted = req
            .input
            .delete
            .objects
            .into_iter()
            .map(|object| {
                objects.remove(&object.key);
                self.landed(&object.key, "delete (batch)", String::new(), "");
                DeletedObject {
                    key: Some(object.key),
                    ..Default::default()
                }
            })
            .collect::<Vec<_>>();
        drop(objects);
        Ok(S3Response::new(DeleteObjectsOutput {
            deleted: Some(deleted),
            errors: Some(Vec::<Failed>::new()),
            ..Default::default()
        }))
    }

    async fn list_objects_v2(
        &self,
        req: S3Request<ListObjectsV2Input>,
    ) -> S3Result<S3Response<ListObjectsV2Output>> {
        self.counted();
        self.allowed(&req)?;
        let input = req.input;
        let prefix = input.prefix.unwrap_or_default();
        let after = input.continuation_token.unwrap_or_default();
        let objects = locked(&self.state.objects);
        let mut listed: Vec<Object> = objects
            .range(after.clone()..)
            .filter(|(key, _)| key.starts_with(&prefix) && **key != after)
            .take(MOST_LISTED + 1)
            .map(|(key, kept)| Object {
                key: Some(key.clone()),
                size: Some(size(&kept.data)),
                e_tag: Some(ETag::Strong(kept.tag.trim_matches('"').to_owned())),
                ..Default::default()
            })
            .collect();
        drop(objects);
        let truncated = listed.len() > MOST_LISTED;
        listed.truncate(MOST_LISTED);
        let next = truncated
            .then(|| listed.last().and_then(|object| object.key.clone()))
            .flatten();
        Ok(S3Response::new(ListObjectsV2Output {
            key_count: Some(i32::try_from(listed.len()).unwrap_or(i32::MAX)),
            contents: Some(listed),
            is_truncated: Some(truncated),
            next_continuation_token: next,
            prefix: Some(prefix),
            ..Default::default()
        }))
    }

    async fn create_session(
        &self,
        req: S3Request<CreateSessionInput>,
    ) -> S3Result<S3Response<CreateSessionOutput>> {
        self.counted();
        let Kind::Directory { sessions_last } = self.state.kind else {
            return Err(s3_error!(
                NotImplemented,
                "only a directory bucket makes sessions"
            ));
        };
        let own = req
            .credentials
            .as_ref()
            .is_some_and(|credentials| self.own_key(&credentials.access_key));
        if let Some(credentials) = &req.credentials {
            locked(&self.state.seen).insert(credentials.access_key.clone());
            if locked(&self.state.ended).contains(&credentials.access_key) {
                return Err(s3_error!(ExpiredToken, "The provided token has expired."));
            }
        }
        if req.service.as_deref() != Some("s3express") || !own {
            return Err(s3_error!(
                AccessDenied,
                "a session is asked for with the bucket's own key, signed for s3express"
            ));
        }
        let n = self.state.versions.fetch_add(1, Ordering::Relaxed);
        self.state.sessions_made.fetch_add(1, Ordering::Relaxed);
        let (access, secret, token) = (
            format!("SESSION{n}"),
            format!("session-secret-{n}"),
            format!("token-{n}"),
        );
        locked(&self.state.sessions).insert(
            access.clone(),
            Session {
                secret: secret.clone(),
                token: token.clone(),
                until: std::time::Instant::now() + sessions_last,
            },
        );
        let expiration = Timestamp::from(std::time::SystemTime::now() + sessions_last);
        Ok(S3Response::new(CreateSessionOutput {
            credentials: SessionCredentials {
                access_key_id: access,
                secret_access_key: secret,
                session_token: token,
                expiration,
            },
            ..Default::default()
        }))
    }
}
