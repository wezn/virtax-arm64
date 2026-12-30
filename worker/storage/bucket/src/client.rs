use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use base64::Engine as _;
use bytes::{Buf as _, Bytes};
use http::header::{CONTENT_LENGTH, CONTENT_TYPE, ETAG, HOST, HeaderName, HeaderValue, RANGE};
use http::{HeaderMap, Method, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use jiff::Timestamp;
use tokio::sync::watch;
use tokio::time::timeout;

use crate::sign::{self, Credentials, Payload, Provider, Secret, Service, Signer, Token};
use crate::transport::{self, Pool, Wire};
use crate::xml::{self, Code};
use crate::{Condition, Deadlines, ETag, Error, Head, Key, Listed, Page, Phase, Piece, Range};

/// How one ranged GET went: the wait for its answer's head (a new
/// connection's opening in it), its body's time and longest gap between
/// frames, and the connection it went over.
#[derive(Clone, Copy, Debug)]
pub struct ReadTimes {
    pub head: Duration,
    pub body: Duration,
    pub longest_gap: Duration,
    pub frames: u32,
    pub bytes: u64,
    /// Requests the connection answered before; 0 for a new one.
    pub served: u32,
    /// How long the connection had waited idle, if it had.
    pub idle: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Traffic {
    pub requests: u64,
    pub sent: u64,
    pub received: u64,
    /// Connections opened, warmed ones too.
    pub opened: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Endpoint {
    pub host: String,
    pub port: u16,
    /// Where to connect in place of what the name gives: the name is still
    /// what requests are signed for and TLS is checked against.
    pub address: Option<std::net::SocketAddr>,
}

impl Endpoint {
    /// A directory bucket's zonal endpoint, from its name
    /// (`base--zone--x-s3`): `s3express-<zone>.<region>.amazonaws.com`.
    ///
    /// # Errors
    ///
    /// When the name is not a directory bucket's.
    pub fn zonal(bucket: &str, region: &str) -> Result<Self, Error> {
        let zone = bucket
            .strip_suffix("--x-s3")
            .and_then(|rest| rest.rsplit_once("--"))
            .map(|(_, zone)| zone)
            .filter(|zone| !zone.is_empty())
            .ok_or_else(|| {
                Error::Request(format!(
                    "{bucket:?} is not a directory bucket's name (base--zone--x-s3)"
                ))
            })?;
        Ok(Self {
            host: format!("s3express-{zone}.{region}.amazonaws.com"),
            port: 443,
            address: None,
        })
    }
}

/// Where the bucket's name goes: in the path (`host/bucket/key`), or in the host
/// (`bucket.host/key`), as a directory bucket's zonal endpoint wants.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Addressing {
    Path,
    VirtualHosted,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub endpoint: Endpoint,
    pub bucket: String,
    pub region: String,
    pub addressing: Addressing,
    /// [`Service::S3Express`] asks for sessions (`CreateSession`) and signs with them.
    pub service: Service,
    pub credentials: Provider,
    pub wire: Wire,
    pub deadlines: Deadlines,
}

#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

struct Inner {
    config: Config,
    host: String,
    pool: Pool,
    keys: Keys,
    batch_refused: AtomicBool,
    /// Asks for a new session at once, as when the store says the last ended.
    renew: Arc<tokio::sync::Notify>,
    /// When a refusal that says no code (a HEAD's) last woke the renewal:
    /// once each [`RENEWAL_AGAIN`] at most.
    renewal_woken: std::sync::Mutex<Option<std::time::Instant>>,
    /// While recorded: how long each GET waited for its answer's head.
    first_bytes: std::sync::Mutex<Option<Vec<Duration>>>,
    reads: std::sync::Mutex<Option<Vec<ReadTimes>>>,
}

enum Keys {
    Provided(Provider),
    Sessions(watch::Receiver<Credentials>),
}

const MOST_ERROR_BODY: usize = 64 * 1024;
const MOST_LISTING_BODY: usize = 16 * 1024 * 1024;
const SESSION_EARLY: Duration = Duration::from_secs(60);
const SESSION_AGAIN: Duration = Duration::from_secs(1);
/// The least time between two wakings of the renewal by refusals that say
/// no code: a HEAD's 400 or 403 has no body to say its key ended.
const RENEWAL_AGAIN: Duration = Duration::from_secs(10);
const SINGLE_DELETES: usize = 32;

struct Asked<'a> {
    method: Method,
    key: Option<&'a Key>,
    query: &'a [(&'a str, &'a str)],
    headers: HeaderMap,
    body: Bytes,
    payload: Payload<'a>,
}

impl Client {
    /// A client of `config`'s bucket. For S3 Express One Zone the first session
    /// is asked for here, so a key that cannot make one fails at once, and a task
    /// keeps a session fresh from then on.
    ///
    /// # Errors
    ///
    /// When the first session cannot be made.
    pub async fn connect(config: Config) -> Result<Self, Error> {
        if let Provider::Host(host) = &config.credentials {
            let expires = host.refresh().await?;
            tokio::spawn(crate::host::refreshing(Arc::downgrade(host), expires));
        }
        if config.service == Service::S3Express && config.addressing == Addressing::Path {
            return Err(Error::Request(
                "a directory bucket is reached with its name in the host, not the path".to_owned(),
            ));
        }
        let host = match config.addressing {
            Addressing::Path => config.endpoint.host.clone(),
            Addressing::VirtualHosted => format!("{}.{}", config.bucket, config.endpoint.host),
        };
        let pool = Pool::new(
            host.clone(),
            config.endpoint.address,
            config.endpoint.port,
            config.wire.clone(),
            config.deadlines,
        );
        let fixed = Keys::Provided(config.credentials.clone());
        let mut inner = Inner {
            config,
            host,
            pool,
            keys: fixed,
            batch_refused: AtomicBool::new(false),
            renew: Arc::new(tokio::sync::Notify::new()),
            renewal_woken: std::sync::Mutex::new(None),
            first_bytes: std::sync::Mutex::new(None),
            reads: std::sync::Mutex::new(None),
        };
        if inner.config.service == Service::S3Express {
            let (first, expires) = inner.session().await?;
            let (send, receive) = watch::channel(first);
            inner.keys = Keys::Sessions(receive);
            let inner = Arc::new(inner);
            tokio::spawn(sessions(
                Arc::downgrade(&inner),
                Arc::clone(&inner.renew),
                send,
                expires,
            ));
            return Ok(Self { inner });
        }
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Bytes `range` of `key` into `into`, which is exactly as long as the range.
    ///
    /// # Errors
    ///
    /// When the object is not there, or not all of the range came.
    pub async fn get(&self, key: &Key, range: Range, into: &mut [u8]) -> Result<(), Error> {
        if u64::try_from(into.len()).ok() != Some(range.length()) {
            return Err(Error::Request(format!(
                "a buffer of {} bytes for a range of {}",
                into.len(),
                range.length()
            )));
        }
        let end = range.start() + range.length();
        match self
            .get_pieces(
                key,
                &mut [Piece {
                    at: range.start(),
                    into,
                }],
            )
            .await?
        {
            reached if reached >= end => Ok(()),
            size => Err(Error::Beyond { size }),
        }
    }

    /// One ranged read from the first piece's start to the last one's end, each
    /// piece's bytes straight into its buffer and the bytes between them dropped.
    /// Gives where the object's bytes stop, if before the range's end: the
    /// pieces past it are left as they were.
    ///
    /// # Errors
    ///
    /// When the pieces are empty, out of order or overlap, when the object is
    /// not there, or not all of the range came.
    pub async fn get_pieces(&self, key: &Key, pieces: &mut [Piece<'_>]) -> Result<u64, Error> {
        self.get_pieces_if(key, pieces, None).await
    }

    /// As [`Client::get_pieces`], only of the writing `tag` names where one
    /// is given (`If-Match`): the bytes are all of that writing.
    ///
    /// # Errors
    ///
    /// As [`Client::get_pieces`]; [`Error::PreconditionFailed`] when the
    /// object is another writing.
    pub async fn get_pieces_if(
        &self,
        key: &Key,
        pieces: &mut [Piece<'_>],
        tag: Option<&ETag>,
    ) -> Result<u64, Error> {
        let range = span(pieces)?;
        let mut headers = HeaderMap::new();
        headers.insert(RANGE, header(&range.header())?);
        if let Some(tag) = tag {
            headers.insert(http::header::IF_MATCH, header(tag.as_str())?);
        }
        let asked = std::time::Instant::now();
        let (status, answer, mut body) = self
            .inner
            .send(Asked {
                method: Method::GET,
                key: Some(key),
                query: &[],
                headers,
                body: Bytes::new(),
                payload: Payload::Empty,
            })
            .await?;
        let end = range.start() + range.length();
        let head = asked.elapsed();
        let (served, idle) = body.connection.as_ref().map_or((0, None), |connection| {
            (
                connection.served,
                connection
                    .idle_since
                    .map(|since| asked.saturating_duration_since(since)),
            )
        });
        match (status, range.start()) {
            (StatusCode::PARTIAL_CONTENT, _) => {
                let until = content_range(&answer, range.start(), end)?;
                let filling = std::time::Instant::now();
                let (shape, _) = fill(
                    &mut body,
                    range.start(),
                    until,
                    Coming::Exactly,
                    pieces,
                    self.inner.config.deadlines.stall,
                )
                .await?;
                self.inner.done(body);
                self.inner.record(ReadTimes {
                    head,
                    body: filling.elapsed(),
                    longest_gap: shape.longest_gap,
                    frames: shape.frames,
                    bytes: until - range.start(),
                    served,
                    idle,
                });
                Ok(until)
            }
            (StatusCode::OK, 0) => {
                // The whole object: as long as it says; unsaid, as long as
                // what comes before the range's end only where its chunks
                // say where it ends. A body ended by the connection's close
                // may be cut anywhere, and is to the range's end, as before.
                let (until, coming) = match (content_length(&answer), chunked(&answer)) {
                    (Some(length), _) => (length, Coming::Exactly),
                    (None, true) => (end, Coming::AtMost),
                    (None, false) => (end, Coming::Exactly),
                };
                if until > end {
                    return Err(Error::LongBody {
                        expected: range.length(),
                    });
                }
                let (_, until) = fill(
                    &mut body,
                    0,
                    until,
                    coming,
                    pieces,
                    self.inner.config.deadlines.stall,
                )
                .await?;
                self.inner.done(body);
                Ok(until)
            }
            (StatusCode::RANGE_NOT_SATISFIABLE, _) => {
                // Nothing at or past the start: the object's size where the
                // answer says one, never past the start.
                let size =
                    unsatisfied(&answer).map_or(range.start(), |size| size.min(range.start()));
                self.inner.drained(body).await;
                Ok(size)
            }
            (StatusCode::OK, _) => {
                drop(body);
                Err(Error::Unsupported("ranged reads"))
            }
            (other, _) => Err(self.inner.failed(other, &answer, body).await),
        }
    }

    /// The whole object `body` at `key`, if `condition` holds.
    ///
    /// # Errors
    ///
    /// [`Error::PreconditionFailed`] when the condition does not hold,
    /// [`Error::Conflict`] when another write raced it.
    pub async fn put(&self, key: &Key, body: Bytes, condition: &Condition) -> Result<ETag, Error> {
        let mut headers = whole(&body)?;
        match condition {
            Condition::Always => {}
            Condition::IfAbsent => {
                headers.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static("*"));
            }
            Condition::IfMatch(tag) => {
                headers.insert(http::header::IF_MATCH, header(tag.as_str())?);
            }
        }
        self.written(key, body, headers).await
    }

    /// `body` added at the end of `key`, which is `offset` bytes long now
    /// (S3 Express One Zone's `x-amz-write-offset-bytes`).
    ///
    /// # Errors
    ///
    /// [`Error::WrongOffset`] when the object is not `offset` bytes long,
    /// [`Error::Unsupported`] on a store that does not append.
    pub async fn append(&self, key: &Key, offset: u64, body: Bytes) -> Result<ETag, Error> {
        let mut headers = whole(&body)?;
        headers.insert(
            HeaderName::from_static("x-amz-write-offset-bytes"),
            header(&offset.to_string())?,
        );
        self.written(key, body, headers).await
    }

    /// As [`Client::append`], only if the object there is still the writing
    /// `tag` names (`If-Match`): the tail's fence kept on an append.
    ///
    /// # Errors
    ///
    /// As [`Client::append`]; [`Error::PreconditionFailed`] when the object
    /// is another writing.
    pub async fn append_if(
        &self,
        key: &Key,
        offset: u64,
        body: Bytes,
        tag: &ETag,
    ) -> Result<ETag, Error> {
        let mut headers = whole(&body)?;
        headers.insert(
            HeaderName::from_static("x-amz-write-offset-bytes"),
            header(&offset.to_string())?,
        );
        headers.insert(http::header::IF_MATCH, header(tag.as_str())?);
        self.written(key, body, headers).await
    }

    async fn written(&self, key: &Key, body: Bytes, headers: HeaderMap) -> Result<ETag, Error> {
        let (status, answer, response) = self
            .inner
            .send(Asked {
                method: Method::PUT,
                key: Some(key),
                query: &[],
                headers,
                body,
                payload: Payload::Unsigned,
            })
            .await?;
        if status != StatusCode::OK {
            return Err(self.inner.failed(status, &answer, response).await);
        }
        let tag = answer
            .get(ETAG)
            .and_then(|tag| tag.to_str().ok())
            .map(ETag::new)
            .ok_or_else(|| Error::Request("a written object came with no ETag".to_owned()))?;
        self.inner.drained(response).await;
        Ok(tag)
    }

    /// # Errors
    ///
    /// When the store refuses; a key that is not there is deleted already.
    pub async fn delete(&self, key: &Key) -> Result<(), Error> {
        self.deleted(key, HeaderMap::new()).await
    }

    /// `key` deleted only if the object there is still the writing `tag`
    /// names (`If-Match`): a delete that lands late takes nothing written
    /// after it was asked.
    ///
    /// # Errors
    ///
    /// [`Error::PreconditionFailed`] when the object is another writing; a
    /// key that is not there is deleted already.
    pub async fn delete_if(&self, key: &Key, tag: &ETag) -> Result<(), Error> {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::IF_MATCH, header(tag.as_str())?);
        self.deleted(key, headers).await
    }

    async fn deleted(&self, key: &Key, headers: HeaderMap) -> Result<(), Error> {
        let (status, answer, body) = self
            .inner
            .send(Asked {
                method: Method::DELETE,
                key: Some(key),
                query: &[],
                headers,
                body: Bytes::new(),
                payload: Payload::Empty,
            })
            .await?;
        match status {
            StatusCode::NO_CONTENT | StatusCode::OK | StatusCode::NOT_FOUND => {
                self.inner.drained(body).await;
                Ok(())
            }
            other => Err(self.inner.failed(other, &answer, body).await),
        }
    }

    /// Every key of `keys` deleted, at most 1,000 a request; on a store that
    /// refuses DeleteObjects, one DELETE each, and every later call goes so too.
    /// What is answered is the keys that were not deleted, with why.
    ///
    /// # Errors
    ///
    /// When a request as a whole fails.
    pub async fn delete_many(&self, keys: &[Key]) -> Result<Vec<(Key, Error)>, Error> {
        let mut left = Vec::new();
        for chunk in keys.chunks(1000) {
            if !self.inner.batch_refused.load(Ordering::Relaxed) {
                match self.batch(chunk).await {
                    Ok(not) => {
                        left.extend(not);
                        continue;
                    }
                    Err(Error::Unsupported(_)) => {
                        tracing::info!(
                            "the store refuses DeleteObjects: keys are deleted one at a time"
                        );
                        self.inner.batch_refused.store(true, Ordering::Relaxed);
                    }
                    Err(other) => return Err(other),
                }
            }
            left.extend(self.singles(chunk).await);
        }
        Ok(left)
    }

    async fn batch(&self, keys: &[Key]) -> Result<Vec<(Key, Error)>, Error> {
        let names: Vec<&str> = keys.iter().map(Key::as_str).collect();
        let body = Bytes::from(xml::delete_request(&names));
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/xml"));
        headers.insert(CONTENT_LENGTH, header(&body.len().to_string())?);
        headers.insert(
            HeaderName::from_static("x-amz-checksum-crc32c"),
            header(&crc(&body))?,
        );
        let hashed = body.clone();
        let (status, answer, response) = self
            .inner
            .send(Asked {
                method: Method::POST,
                key: None,
                query: &[("delete", "")],
                headers,
                body,
                payload: Payload::Hashed(&hashed),
            })
            .await?;
        match status {
            StatusCode::OK => {
                let read = collect(
                    response,
                    MOST_LISTING_BODY,
                    self.inner.config.deadlines.stall,
                )
                .await?;
                Ok(xml::not_deleted(&read)?
                    .into_iter()
                    .filter_map(|not| {
                        let key = Key::new(not.key).ok()?;
                        Some((
                            key,
                            Error::Status {
                                status: 200,
                                code: not.code,
                                message: not.message,
                            },
                        ))
                    })
                    .collect())
            }
            StatusCode::NOT_IMPLEMENTED | StatusCode::METHOD_NOT_ALLOWED => {
                self.inner.drained(response).await;
                Err(Error::Unsupported("DeleteObjects"))
            }
            other => match self.inner.failed(other, &answer, response).await {
                Error::Status {
                    code: Some(Code::NotImplemented | Code::MethodNotAllowed),
                    ..
                } => Err(Error::Unsupported("DeleteObjects")),
                failed => Err(failed),
            },
        }
    }

    async fn singles(&self, keys: &[Key]) -> Vec<(Key, Error)> {
        let mut left = Vec::new();
        for group in keys.chunks(SINGLE_DELETES) {
            let mut running = tokio::task::JoinSet::new();
            for key in group {
                let (client, key) = (self.clone(), key.clone());
                running.spawn(async move {
                    let deleted = client.delete(&key).await;
                    (key, deleted)
                });
            }
            while let Some(joined) = running.join_next().await {
                match joined {
                    Ok((_, Ok(()))) => {}
                    Ok((key, Err(error))) => left.push((key, error)),
                    Err(error) => tracing::warn!(%error, "a delete's task ended"),
                }
            }
        }
        left
    }

    /// What is at `key`, or nothing.
    ///
    /// # Errors
    ///
    /// When the store refuses.
    pub async fn head(&self, key: &Key) -> Result<Option<Head>, Error> {
        let (status, answer, body) = self
            .inner
            .send(Asked {
                method: Method::HEAD,
                key: Some(key),
                query: &[],
                headers: HeaderMap::new(),
                body: Bytes::new(),
                payload: Payload::Empty,
            })
            .await?;
        match status {
            StatusCode::OK => {
                let size = answer
                    .get(CONTENT_LENGTH)
                    .and_then(|length| length.to_str().ok())
                    .and_then(|length| length.parse().ok())
                    .ok_or_else(|| Error::Request("a HEAD came with no length".to_owned()))?;
                let etag = answer
                    .get(ETAG)
                    .and_then(|tag| tag.to_str().ok())
                    .map(ETag::new);
                self.inner.drained(body).await;
                Ok(Some(Head { size, etag }))
            }
            StatusCode::NOT_FOUND => {
                self.inner.drained(body).await;
                Ok(None)
            }
            // A HEAD's refusal has no body to say why: a 400 (as S3 answers
            // ExpiredToken) or a 403 while a session or the host's key is in
            // use may be that it ended.
            other => {
                if matches!(other, StatusCode::BAD_REQUEST | StatusCode::FORBIDDEN) {
                    self.inner.renewal_wanted();
                }
                Err(self.inner.failed(other, &answer, body).await)
            }
        }
    }

    /// One page of the keys under `prefix`, from `after` (the last page's
    /// `next`). For sweeps only: the engine itself never lists.
    ///
    /// # Errors
    ///
    /// When the store refuses.
    pub async fn list(&self, prefix: &str, after: Option<&str>) -> Result<Page, Error> {
        let mut query = vec![("list-type", "2"), ("prefix", prefix)];
        if let Some(after) = after {
            query.push(("continuation-token", after));
        }
        let (status, answer, body) = self
            .inner
            .send(Asked {
                method: Method::GET,
                key: None,
                query: &query,
                headers: HeaderMap::new(),
                body: Bytes::new(),
                payload: Payload::Empty,
            })
            .await?;
        if status != StatusCode::OK {
            return Err(self.inner.failed(status, &answer, body).await);
        }
        let read = collect(body, MOST_LISTING_BODY, self.inner.config.deadlines.stall).await?;
        let listing = xml::listing(&read)?;
        Ok(Page {
            objects: listing
                .objects
                .into_iter()
                .filter_map(|listed| {
                    Some(Listed {
                        key: Key::new(listed.key).ok()?,
                        size: listed.size,
                    })
                })
                .collect(),
            next: listing.next,
        })
    }

    /// How many connections wait idle, warm.
    #[must_use]
    /// Opens `count` connections ahead of need, spread over every address the
    /// endpoint's name gives; how many opened.
    pub async fn warm(&self, count: usize) -> usize {
        self.inner.pool.warm(&self.inner.host, count).await
    }

    /// Records from now on how long each GET waits for its answer's head,
    /// the first byte's time; what was recorded before is let go of.
    pub fn record_first_bytes(&self) {
        *self
            .inner
            .reads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Vec::new());
        *self
            .inner
            .first_bytes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Vec::new());
    }

    /// The ranged GETs recorded since `record_first_bytes`, which goes on
    /// recording.
    #[must_use]
    pub fn reads(&self) -> Vec<ReadTimes> {
        self.inner
            .reads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }

    /// The first bytes' times recorded since `record_first_bytes`, which
    /// goes on recording.
    #[must_use]
    pub fn first_bytes(&self) -> Vec<Duration> {
        self.inner
            .first_bytes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }

    /// Requests asked of the store so far, and the bytes of the bodies sent
    /// and read.
    #[must_use]
    pub fn traffic(&self) -> Traffic {
        let counted = &self.inner.pool.traffic;
        let load = |counter: &std::sync::atomic::AtomicU64| {
            counter.load(std::sync::atomic::Ordering::Relaxed)
        };
        Traffic {
            requests: load(&counted.requests),
            sent: load(&counted.sent),
            received: load(&counted.received),
            opened: load(&counted.opened),
        }
    }

    #[must_use]
    pub fn idle(&self) -> usize {
        self.inner.pool.idle_count()
    }
}

impl Inner {
    fn credentials(&self) -> Result<Credentials, Error> {
        match &self.keys {
            Keys::Provided(provider) => provider.get().map_err(Error::NoKey),
            Keys::Sessions(receive) => Ok(receive.borrow().clone()),
        }
    }

    fn path(&self, key: Option<&Key>) -> String {
        match (self.config.addressing, key) {
            (Addressing::Path, Some(key)) => format!("/{}/{}", self.config.bucket, key.as_str()),
            (Addressing::Path, None) => format!("/{}", self.config.bucket),
            (Addressing::VirtualHosted, Some(key)) => format!("/{}", key.as_str()),
            (Addressing::VirtualHosted, None) => "/".to_owned(),
        }
    }

    fn host_header(&self) -> String {
        let default = match self.config.wire {
            Wire::Plain => 80,
            Wire::Tls(_) => 443,
        };
        match self.config.endpoint.port == default {
            true => self.host.clone(),
            false => format!("{}:{}", self.host, self.config.endpoint.port),
        }
    }

    async fn send(&self, asked: Asked<'_>) -> Result<(StatusCode, HeaderMap, Returned<'_>), Error> {
        let credentials = self.credentials()?;
        self.signed_send(asked, &credentials).await
    }

    async fn signed_send(
        &self,
        asked: Asked<'_>,
        credentials: &Credentials,
    ) -> Result<(StatusCode, HeaderMap, Returned<'_>), Error> {
        let path = self.path(asked.key);
        let mut headers = asked.headers;
        headers.insert(HOST, header(&self.host_header())?);
        Signer {
            region: &self.config.region,
            service: self.config.service,
            credentials,
        }
        .sign(
            &sign::Request {
                method: &asked.method,
                path: &path,
                query: asked.query,
                payload: asked.payload,
            },
            &mut headers,
            Timestamp::now(),
        )?;
        let query = sign::encoded_query(asked.query);
        let target = match query.is_empty() {
            true => sign::encoded_path(&path),
            false => format!("{}?{query}", sign::encoded_path(&path)),
        };
        let mut request = http::Request::builder()
            .method(asked.method)
            .uri(target)
            .body(Full::new(asked.body))
            .map_err(|error| Error::Request(error.to_string()))?;
        *request.headers_mut() = headers;
        transport::Counted::add(&self.pool.traffic.requests, 1);
        transport::Counted::add(
            &self.pool.traffic.sent,
            hyper::body::Body::size_hint(request.body())
                .exact()
                .map_or(0, |len| usize::try_from(len).unwrap_or(usize::MAX)),
        );
        let first_byte = self.config.deadlines.first_byte_after(
            hyper::body::Body::size_hint(request.body())
                .exact()
                .unwrap_or(0),
        );
        let mut connection = self.pool.take(&self.host).await?;
        let reading = request.method() == Method::GET;
        let sent = std::time::Instant::now();
        let response = transport::exchange(&mut connection, request, first_byte).await?;
        if reading
            && let Some(heads) = self
                .first_bytes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_mut()
        {
            heads.push(sent.elapsed());
        }
        let (parts, body) = response.into_parts();
        Ok((
            parts.status,
            parts.headers,
            Returned {
                body,
                connection: Some(connection),
                pool: &self.pool,
            },
        ))
    }

    fn done(&self, returned: Returned<'_>) {
        drop(returned);
    }

    fn record(&self, times: ReadTimes) {
        if let Some(reads) = self
            .reads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_mut()
        {
            reads.push(times);
        }
    }

    async fn drained(&self, returned: Returned<'_>) {
        let _ = collect(returned, MOST_ERROR_BODY, self.config.deadlines.stall).await;
    }

    /// Wakes the renewal of a session or of the host's key, if one is in
    /// use, for a refusal that cannot say whether the key ended: at most
    /// once each [`RENEWAL_AGAIN`].
    fn renewal_wanted(&self) {
        let host = matches!(self.config.credentials, Provider::Host(_));
        if !host && self.config.service != Service::S3Express {
            return;
        }
        {
            let mut woken = self
                .renewal_woken
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if woken.is_some_and(|at| at.elapsed() < RENEWAL_AGAIN) {
                return;
            }
            *woken = Some(std::time::Instant::now());
        }
        self.renew.notify_one();
        if let Provider::Host(host) = &self.config.credentials {
            host.ended();
        }
    }

    async fn failed(&self, status: StatusCode, answer: &HeaderMap, body: Returned<'_>) -> Error {
        let retry_after = answer
            .get(http::header::RETRY_AFTER)
            .and_then(|after| after.to_str().ok())
            .and_then(|after| after.parse().ok())
            .map(Duration::from_secs);
        let read = collect(body, MOST_ERROR_BODY, self.config.deadlines.stall)
            .await
            .unwrap_or_default();
        let problem = xml::problem(&read).unwrap_or_default();
        match (status, problem.code) {
            (StatusCode::NOT_FOUND, _) => Error::NotFound,
            (StatusCode::PRECONDITION_FAILED, _) => Error::PreconditionFailed,
            (StatusCode::CONFLICT, Some(Code::ConditionalRequestConflict) | None) => {
                Error::Conflict
            }
            (StatusCode::SERVICE_UNAVAILABLE | StatusCode::TOO_MANY_REQUESTS, _)
            | (_, Some(Code::SlowDown)) => Error::SlowDown { retry_after },
            // The store gave up waiting on the request, as S3 does with a 400
            // RequestTimeout: a passing fault, asked again as a timeout.
            (StatusCode::REQUEST_TIMEOUT, _) | (_, Some(Code::RequestTimeout)) => {
                Error::Timeout(crate::Phase::Stall)
            }
            (_, Some(Code::InvalidWriteOffset)) => Error::WrongOffset,
            (_, Some(Code::TooManyParts)) => Error::TooManyParts,
            (_, Some(Code::ExpiredToken)) => {
                self.renew.notify_one();
                if let Provider::Host(host) = &self.config.credentials {
                    host.ended();
                }
                Error::NoSession("the session has ended".to_owned())
            }
            (StatusCode::NOT_IMPLEMENTED, _) => Error::Unsupported("this request"),
            (status, code) => Error::Status {
                status: status.as_u16(),
                code,
                message: problem.message,
            },
        }
    }

    async fn session(&self) -> Result<(Credentials, Timestamp), Error> {
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_static("x-amz-create-session-mode"),
            HeaderValue::from_static("ReadWrite"),
        );
        let base = self.config.credentials.get().map_err(Error::NoKey)?;
        let (status, answer, body) = self
            .signed_send(
                Asked {
                    method: Method::GET,
                    key: None,
                    query: &[("session", "")],
                    headers,
                    body: Bytes::new(),
                    payload: Payload::Empty,
                },
                &base,
            )
            .await?;
        if status != StatusCode::OK {
            let failed = self.failed(status, &answer, body).await;
            return Err(Error::NoSession(failed.to_string()));
        }
        let read = collect(body, MOST_ERROR_BODY, self.config.deadlines.stall).await?;
        let session = xml::session(&read)?;
        let expires: Timestamp = session
            .expiration
            .parse()
            .map_err(|_| Error::NoSession("its expiration is not a time".to_owned()))?;
        Ok((
            Credentials {
                access_key: session.access_key,
                secret: Secret::new(session.secret),
                token: Some(Token::Session(Secret::new(session.token))),
            },
            expires,
        ))
    }
}

/// Keeps a session fresh until the client is dropped: a new one a minute before
/// the last expires, and asked again each second while the store refuses.
async fn sessions(
    inner: std::sync::Weak<Inner>,
    renew: Arc<tokio::sync::Notify>,
    send: watch::Sender<Credentials>,
    mut expires: Timestamp,
) {
    loop {
        let left = Timestamp::now().duration_until(expires);
        let left = match left.is_negative() {
            true => Duration::ZERO,
            false => left.unsigned_abs(),
        };
        let wait = left.saturating_sub(SESSION_EARLY).min(left / 2);
        tokio::select! {
            () = tokio::time::sleep(wait.max(SESSION_AGAIN)) => {}
            () = renew.notified() => {}
        }
        let Some(inner) = inner.upgrade() else {
            return;
        };
        match inner.session().await {
            Ok((credentials, until)) => {
                send.send_replace(credentials);
                expires = until;
            }
            Err(error) => {
                tracing::warn!(%error, "a new session was not made; the last is used while it lasts");
                expires = Timestamp::now() + SESSION_AGAIN + SESSION_AGAIN;
            }
        }
    }
}

/// A reply's body, and the connection it came on, given back to the pool once
/// the body has been read to its end.
struct Returned<'a> {
    body: Incoming,
    connection: Option<transport::Connection>,
    pool: &'a Pool,
}

impl Returned<'_> {
    fn ended(&mut self) {
        if let Some(connection) = self.connection.take() {
            self.pool.give(connection);
        }
    }
}

/// Where an answer's bytes stop: `bytes a-b/size` gives `b + 1`, and
/// `bytes */size` (a range past the end) gives the size.
/// Where a ranged answer's bytes end, from its `Content-Range`: they must
/// begin at `start`, where the range asked, and end at `end`, where it
/// ends, or at the object's end before it.
fn content_range(answer: &HeaderMap, start: u64, end: u64) -> Result<u64, Error> {
    let text = answer
        .get(http::header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .ok_or(Error::Unsupported("a ranged answer without Content-Range"))?;
    let unreadable = || {
        Error::Request(format!(
            "a Content-Range of {text:?} for a range from {start} to {end}"
        ))
    };
    let (first, last, size) = text
        .strip_prefix("bytes ")
        .and_then(|rest| rest.split_once('/'))
        .and_then(|(span, size)| {
            let (first, last) = span.split_once('-')?;
            let size = match size {
                "*" => None,
                size => Some(size.parse::<u64>().ok()?),
            };
            Some((first.parse::<u64>().ok()?, last.parse::<u64>().ok()?, size))
        })
        .ok_or_else(unreadable)?;
    let until = last.checked_add(1).ok_or_else(unreadable)?;
    let whole = size.map_or(end, |size| size.min(end));
    match first == start && first <= last && until.min(end) == whole {
        true => Ok(whole),
        false => Err(unreadable()),
    }
}

/// Whether a body's chunks say where it ends.
fn chunked(answer: &HeaderMap) -> bool {
    answer
        .get_all(http::header::TRANSFER_ENCODING)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .last()
        .is_some_and(|coding| coding.trim().eq_ignore_ascii_case("chunked"))
}

/// The object's size a 416's `Content-Range` (`bytes */size`) says.
fn unsatisfied(answer: &HeaderMap) -> Option<u64> {
    answer
        .get(http::header::CONTENT_RANGE)?
        .to_str()
        .ok()?
        .strip_prefix("bytes */")?
        .parse()
        .ok()
}

fn content_length(answer: &HeaderMap) -> Option<u64> {
    answer
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
}

fn span(pieces: &[Piece<'_>]) -> Result<Range, Error> {
    let mut end = None::<u64>;
    for piece in pieces {
        let len = u64::try_from(piece.into.len()).unwrap_or(u64::MAX);
        if len == 0 || end.is_some_and(|end| piece.at < end) {
            return Err(Error::Request(
                "pieces are not empty, in order and apart".to_owned(),
            ));
        }
        end = Some(piece.at.saturating_add(len));
    }
    match (pieces.first(), end) {
        (Some(first), Some(end)) => Ok(Range::new(
            first.at,
            NonZeroU64::new(end - first.at).unwrap_or(NonZeroU64::MIN),
        )),
        _ => Err(Error::Request("no pieces".to_owned())),
    }
}

/// How much of a body is to come: all of it to its end, or up to it.
#[derive(Clone, Copy)]
enum Coming {
    Exactly,
    AtMost,
}

/// The body's bytes from `start` into `pieces`, to `end` as `coming` says;
/// how it came, and where it ended.
async fn fill(
    body: &mut Returned<'_>,
    start: u64,
    end: u64,
    coming: Coming,
    pieces: &mut [Piece<'_>],
    stall: Duration,
) -> Result<(Shape, u64), Error> {
    let mut at = start;
    let mut next = 0;
    let mut shape = Shape::default();
    let mut last = std::time::Instant::now();
    loop {
        let frame = timeout(stall, body.body.frame())
            .await
            .map_err(|_| Error::Timeout(Phase::Stall))?;
        shape.longest_gap = shape.longest_gap.max(last.elapsed());
        last = std::time::Instant::now();
        shape.frames = shape.frames.saturating_add(1);
        let Some(frame) = frame else { break };
        let Ok(mut data) = frame.map_err(Error::Transport)?.into_data() else {
            continue;
        };
        transport::Counted::add(&body.pool.traffic.received, data.len());
        if at + u64::try_from(data.len()).unwrap_or(u64::MAX) > end {
            return Err(Error::LongBody {
                expected: end.saturating_sub(start),
            });
        }
        while !data.is_empty() {
            let Some(piece) = pieces.get_mut(next) else {
                break;
            };
            let within = usize::try_from(at.saturating_sub(piece.at)).unwrap_or(usize::MAX);
            let step = match at < piece.at {
                true => {
                    usize::try_from(piece.at - at).map_or(data.len(), |gap| gap.min(data.len()))
                }
                false => {
                    let room = &mut piece.into[within..];
                    let step = room.len().min(data.len());
                    room[..step].copy_from_slice(&data[..step]);
                    if step == room.len() {
                        next += 1;
                    }
                    step
                }
            };
            data.advance(step);
            at += u64::try_from(step).unwrap_or(u64::MAX);
        }
    }
    if at != end && matches!(coming, Coming::Exactly) {
        return Err(Error::ShortBody {
            expected: end.saturating_sub(start),
            got: at.saturating_sub(start),
        });
    }
    body.ended();
    Ok((shape, at))
}

/// How a body came: its longest wait between two frames, and how many.
#[derive(Default)]
struct Shape {
    longest_gap: Duration,
    frames: u32,
}

async fn collect(mut body: Returned<'_>, most: usize, stall: Duration) -> Result<Vec<u8>, Error> {
    let mut out = Vec::new();
    loop {
        let frame = timeout(stall, body.body.frame())
            .await
            .map_err(|_| Error::Timeout(Phase::Stall))?;
        match frame {
            None => break,
            Some(frame) => {
                let frame = frame.map_err(Error::Transport)?;
                if let Ok(data) = frame.into_data() {
                    if out.len() + data.len() > most {
                        return Err(Error::LongBody {
                            expected: u64::try_from(most).unwrap_or(u64::MAX),
                        });
                    }
                    transport::Counted::add(&body.pool.traffic.received, data.len());
                    out.extend_from_slice(&data);
                }
            }
        }
    }
    body.ended();
    Ok(out)
}

fn whole(body: &Bytes) -> Result<HeaderMap, Error> {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_LENGTH, header(&body.len().to_string())?);
    headers.insert(
        HeaderName::from_static("x-amz-checksum-crc32c"),
        header(&crc(body))?,
    );
    Ok(headers)
}

fn crc(body: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(crc32c::crc32c(body).to_be_bytes())
}

fn header(text: &str) -> Result<HeaderValue, Error> {
    HeaderValue::from_str(text)
        .map_err(|_| Error::Request(format!("not a header's value: {text:?}")))
}
