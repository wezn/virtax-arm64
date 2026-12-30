//! A bucket held in memory, answering each request after a latency put in
//! on purpose: what the pool's tests and the engine's suites run on until a
//! client of a real store does. It keeps the conditions as a store that has
//! them does, or ignores them as one that has none.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::objects::{
    Condition, DeleteAnswer, ETag, Failure, HeadAnswer, Objects, Read, ReadAnswer, Tried,
    WriteAnswer,
};

/// An answer held until the test releases it.
type HeldAnswer = Box<dyn FnOnce() + Send>;

#[derive(Default)]
pub struct MemoryObjects {
    kept: Arc<Mutex<HashMap<String, (bytes::Bytes, ETag)>>>,
    writings: Arc<AtomicU64>,
    /// How long each request takes to be answered, in nanoseconds.
    latency: AtomicU64,
    /// Whether it keeps If-None-Match and If-Match.
    ignores_conditions: bool,
    /// Whether it refuses every If-Match, right or not.
    refuses_if_match: bool,
    /// Whether it deletes on any tag, as a store that ignores If-Match on a
    /// delete would.
    deletes_on_any_tag: bool,
    /// Whether it appends, as a directory bucket does.
    appending: bool,
    whole_over_grows_needs_held: bool,
    /// Whether a writing's tag is drawn from its bytes alone.
    tags_by_content: bool,
    /// While set, every request fails as a store that cannot be reached.
    broken: AtomicBool,
    requests: AtomicU64,
    /// Answers held, while it holds them.
    held: Mutex<Option<Vec<HeldAnswer>>>,
    gets: AtomicU64,
    read_bytes: AtomicU64,
    appended: AtomicU64,
    /// How many writes to come it takes and then answers `Late`, as a store
    /// whose answer is cut after it took the write.
    taken_late: AtomicU64,
    /// How many writes or deletes to come are answered `Late` and land only
    /// `landing_after` later: a request the store had not applied yet when
    /// its answer was cut.
    landing_late: AtomicU64,
    landing_after: AtomicU64,
    /// When each key's request still on its way lands.
    landing: Arc<Mutex<HashMap<String, Instant>>>,
    /// How many requests answered late have yet to land.
    unlanded: Arc<AtomicU64>,
    /// Writings that land on their key right after its next HEAD is
    /// answered, as another writer's might between a HEAD and a GET.
    after_head: Mutex<Vec<(String, bytes::Bytes)>>,
    /// How many HEADs to come fail, as a store out of reach for them.
    heads_failing: AtomicU64,
    /// How many writes and appends to come are refused though their
    /// condition holds, as a store that refuses a condition wrongly.
    refusing: AtomicU64,
    /// How many reads and HEADs to come find no object, though it is there,
    /// as a store does while an object is moved onto its key.
    missing: AtomicU64,
    /// Keys whose HEADs to come find no object, though it is there, and how
    /// many each: as `missing`, for those keys' HEADs alone.
    missing_at: Mutex<HashMap<String, u64>>,
    /// One key's reads to come that find no object, though it is there, and
    /// how many: as `missing`, for that key's reads alone.
    missing_reads_at: Mutex<Option<(String, u64)>>,
    /// How far apart it would have two writings of one name, as a store
    /// that holds a name to a count of writings in a window says it.
    rewrites_apart: Mutex<Option<Duration>>,
}

/// The tag of a new writing of `data`: its own, or one drawn from its bytes
/// alone, as a general purpose bucket's is with SSE-S3 or none.
fn tag_of(writings: &AtomicU64, by_content: bool, data: &[u8]) -> ETag {
    match by_content {
        true => {
            use std::hash::{Hash, Hasher};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            data.hash(&mut hasher);
            ETag(format!("\"c{:016x}\"", hasher.finish()))
        }
        false => ETag(format!("\"{}\"", writings.fetch_add(1, Ordering::Relaxed))),
    }
}

/// A write as the store applies it, when it does: on its condition then.
#[allow(clippy::too_many_arguments)]
fn applied(
    kept: &Mutex<HashMap<String, (bytes::Bytes, ETag)>>,
    writings: &AtomicU64,
    by_content: bool,
    ignores_conditions: bool,
    refuses_if_match: bool,
    key: &str,
    data: bytes::Bytes,
    condition: &Condition,
    tried: Tried,
) -> Option<ETag> {
    let mut kept = kept.lock().unwrap_or_else(PoisonError::into_inner);
    let held = kept.get(key).map(|(_, etag)| etag.clone());
    let allowed = !(refuses_if_match && matches!(condition, Condition::IfMatch(_)))
        && (ignores_conditions
            || match (condition, &held) {
                (Condition::Always, _) => true,
                (Condition::IfAbsent, held) => held.is_none(),
                (Condition::IfMatch(wanted), Some(held)) => wanted == held,
                (Condition::IfMatch(_), None) => false,
            });
    match allowed {
        true => {
            let etag = tag_of(writings, by_content, &data);
            kept.insert(key.to_owned(), (data, etag.clone()));
            Some(etag)
        }
        // Asked again, a writing already there of exactly these bytes is
        // this one's earlier try, taken.
        false => match (tried, kept.get(key)) {
            (Tried::Again, Some((there, etag))) if *there == data => Some(etag.clone()),
            _ => None,
        },
    }
}

/// A delete as the store applies it, when it does: on its tag then. Whether
/// the object there was another writing, and kept.
fn removed(
    kept: &Mutex<HashMap<String, (bytes::Bytes, ETag)>>,
    deletes_on_any_tag: bool,
    key: &str,
    tag: Option<&ETag>,
) -> bool {
    let mut kept = kept.lock().unwrap_or_else(PoisonError::into_inner);
    let other = match (tag, kept.get(key)) {
        (Some(wanted), Some((_, held))) => !deletes_on_any_tag && wanted != held,
        _ => false,
    };
    if !other {
        kept.remove(key);
    }
    other
}

impl MemoryObjects {
    /// A store that takes a delete on a tag no longer the object's.
    pub fn deleting_on_any_tag() -> Self {
        Self {
            deletes_on_any_tag: true,
            ..Self::default()
        }
    }

    /// A store that refuses every write on If-Match, as a broken one might.
    pub fn refusing_every_if_match() -> Self {
        Self {
            refuses_if_match: true,
            ..Self::default()
        }
    }

    /// A store that ignores If-None-Match and If-Match, as some do.
    pub fn without_conditions() -> Self {
        Self {
            ignores_conditions: true,
            ..Self::default()
        }
    }

    /// A store whose tags are drawn from an object's bytes, as a general
    /// purpose bucket's are with SSE-S3 or no encryption.
    pub fn tagging_by_content() -> Self {
        Self {
            tags_by_content: true,
            ..Self::default()
        }
    }

    /// The tag of the object `key`'s writing.
    pub fn tag(&self, key: &str) -> Option<ETag> {
        self.lock().get(key).map(|(_, etag)| etag.clone())
    }

    /// A store that appends at an object's size, as a directory bucket does.
    pub fn appending() -> Self {
        Self {
            appending: true,
            ..Self::default()
        }
    }

    /// A store that appends and writes a growing object whole again only on
    /// its writer's word, as a zonal bucket does.
    pub fn appending_held() -> Self {
        Self {
            appending: true,
            whole_over_grows_needs_held: true,
            ..Self::default()
        }
    }

    pub fn with_latency(latency: Duration) -> Self {
        let objects = Self::default();
        objects.set_latency(latency);
        objects
    }

    /// Sets how long each request from now on takes to be answered.
    /// The next `count` writes or deletes are answered `Late` and land
    /// `after` later, on their condition then.
    pub fn land_late(&self, count: u64, after: Duration) {
        self.landing_after.store(
            u64::try_from(after.as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.landing_late.store(count, Ordering::Relaxed);
    }

    /// Waits until every request answered late has landed, at most
    /// `within`: whether they all have.
    pub fn wait_landed(&self, within: Duration) -> bool {
        let until = Instant::now() + within;
        while self.unlanded.load(Ordering::Acquire) > 0 {
            if Instant::now() >= until {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        true
    }

    /// Whether this request is one answered late to land later, and when.
    fn lands_later(&self, key: &str) -> Option<Instant> {
        self.landing_late
            .try_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                left.checked_sub(1)
            })
            .ok()?;
        self.unlanded.fetch_add(1, Ordering::AcqRel);
        let at = Instant::now() + Duration::from_nanos(self.landing_after.load(Ordering::Relaxed));
        self.landing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key.to_owned(), at);
        Some(at)
    }

    /// Says that two writings of one name should be at least `apart`, as a
    /// store that holds each name to a count of writings in a window would.
    pub fn set_rewrites_apart(&self, apart: Option<Duration>) {
        *self
            .rewrites_apart
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = apart;
    }

    /// Answers the next `count` reads and HEADs as of no object, as while
    /// an object is moved onto its key.
    pub fn missing_next(&self, count: u64) {
        self.missing.store(count, Ordering::SeqCst);
    }

    /// Answers the next `count` HEADs of `key` alone as of no object,
    /// though it is there; its reads find it.
    pub fn missing_heads_next_at(&self, key: &str, count: u64) {
        self.missing_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key.to_owned(), count);
    }

    /// Answers the next `count` reads (GETs) of `key` alone as of no
    /// object, though it is there; its HEADs find it.
    pub fn missing_reads_next_at(&self, key: &str, count: u64) {
        *self
            .missing_reads_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((key.to_owned(), count));
    }

    /// Whether this read of `key` finds no object, as
    /// [`Self::missing_reads_next_at`] asked.
    fn missing_read_now_at(&self, key: &str) -> bool {
        let mut at = self
            .missing_reads_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match at.as_mut() {
            Some((missing, left)) if missing == key && *left > 0 => {
                *left -= 1;
                true
            }
            _ => false,
        }
    }

    /// Whether this HEAD of `key` finds no object, as
    /// [`Self::missing_heads_next_at`] asked.
    fn missing_now_at(&self, key: &str) -> bool {
        let mut at = self
            .missing_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match at.get_mut(key) {
            Some(left) if *left > 0 => {
                *left -= 1;
                true
            }
            _ => false,
        }
    }

    fn missing_now(&self) -> bool {
        self.missing
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
    }

    /// Refuses the next `count` writes and appends though their condition
    /// holds, applying nothing.
    pub fn refuse_next(&self, count: u64) {
        self.refusing.store(count, Ordering::SeqCst);
    }

    fn refused_wrongly(&self) -> bool {
        self.refusing
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
    }

    pub fn set_latency(&self, latency: Duration) {
        let nanos = u64::try_from(latency.as_nanos()).unwrap_or(u64::MAX);
        self.latency.store(nanos, Ordering::Relaxed);
    }

    /// Makes every request fail, as a store that cannot be reached, or not.
    pub fn set_broken(&self, broken: bool) {
        self.broken.store(broken, Ordering::Relaxed);
    }

    /// How many bytes of objects it has given.
    pub fn read_bytes(&self) -> u64 {
        self.read_bytes.load(Ordering::Relaxed)
    }

    /// Writes `piece` as the object `key`, with a header of its own, right
    /// after the next HEAD of it,
    /// as another writer would between that HEAD and the GET after.
    pub fn write_after_next_head(&self, key: &str, piece: bytes::Bytes) {
        self.after_head
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((key.to_owned(), crate::pool::object_of(&piece)));
    }

    /// Fails the next `count` HEADs, as a store out of reach for them.
    pub fn fail_heads(&self, count: u64) {
        self.heads_failing.store(count, Ordering::Relaxed);
    }

    /// Drops the writings still waiting for a HEAD: that writer has gone
    /// quiet.
    pub fn clear_after_head(&self) {
        self.after_head
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    /// Deletes the object `key` at once, as a delete already done.
    pub fn delete_now(&self, key: &str) {
        self.lock().remove(key);
    }

    /// Keeps `data` as the object `key`, as another writer would.
    pub fn put(&self, key: &str, data: bytes::Bytes) {
        let etag = tag_of(&self.writings, self.tags_by_content, &data);
        self.lock().insert(key.to_owned(), (data, etag));
    }

    /// Every object kept, by key in order: what a test compares before and
    /// after to see that nothing was written.
    pub fn snapshot(&self) -> Vec<(String, bytes::Bytes)> {
        let mut all: Vec<(String, bytes::Bytes)> = self
            .lock()
            .iter()
            .map(|(key, (data, _))| (key.clone(), data.clone()))
            .collect();
        all.sort();
        all
    }

    /// The object `key` as kept, if any.
    pub fn get(&self, key: &str) -> Option<bytes::Bytes> {
        self.lock().get(key).map(|(data, _)| data.clone())
    }

    /// The piece the object `key` holds: its header checked, and left out.
    ///
    /// # Panics
    ///
    /// When the object has no header of the pool's layout.
    pub fn piece(&self, key: &str) -> Option<bytes::Bytes> {
        let object = self.get(key)?;
        assert!(crate::pool::of_layout(&object), "{key} has no piece header");
        Some(object.slice(crate::pool::HEADER..))
    }

    /// Keeps `piece` as the object `key`, with a header of its own, as
    /// another writer of a pool would.
    pub fn put_piece(&self, key: &str, piece: impl AsRef<[u8]>) {
        self.put(key, crate::pool::object_of(piece.as_ref()));
    }

    /// Every key kept, in order.
    pub fn keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.lock().keys().cloned().collect();
        keys.sort();
        keys
    }

    /// How many appends it has taken.
    /// Takes the next `count` writes (or appends) and answers each `Late`.
    pub fn take_and_answer_late(&self, count: u64) {
        self.taken_late.store(count, Ordering::SeqCst);
    }

    fn answered_late(&self) -> bool {
        self.taken_late
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
    }

    pub fn appended(&self) -> u64 {
        self.appended.load(Ordering::Relaxed)
    }

    /// How many requests it has been asked.
    /// How many objects it has been asked to give (GETs).
    pub fn gets(&self) -> u64 {
        self.gets.load(Ordering::Relaxed)
    }

    pub fn requests(&self) -> u64 {
        self.requests.load(Ordering::Relaxed)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, (bytes::Bytes, ETag)>> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Answers `answer` after the latency, never before the request is
    /// made and never past its deadline.
    /// Holds every answer from now on until [`Self::release_answers`]: what
    /// is asked is done, as a store does, and only its answer waits.
    pub fn hold_answers(&self) {
        *self.held_answers() = Some(Vec::new());
    }

    /// Gives every answer held, in the order asked, and holds no more.
    pub fn release_answers(&self) {
        let held = self.held_answers().take().unwrap_or_default();
        for answer in held {
            answer();
        }
    }

    fn held_answers(&self) -> std::sync::MutexGuard<'_, Option<Vec<HeldAnswer>>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn later(&self, by: Instant, answer: impl FnOnce(bool) + Send + 'static) {
        self.requests.fetch_add(1, Ordering::Relaxed);
        if let Some(held) = self.held_answers().as_mut() {
            held.push(Box::new(move || answer(true)));
            return;
        }
        let latency = Duration::from_nanos(self.latency.load(Ordering::Relaxed));
        if latency.is_zero() {
            answer(Instant::now() <= by);
            return;
        }
        std::thread::spawn(move || {
            let due = Instant::now() + latency;
            std::thread::sleep(latency);
            answer(due <= by);
        });
    }
}

impl Objects for MemoryObjects {
    fn list(&self, prefix: &str, by: Instant, done: crate::objects::ListAnswer) {
        if self.broken.load(Ordering::Relaxed) {
            return done(Err(Failure::Gone(String::from("broken on purpose"))));
        }
        let keys: Vec<String> = self
            .keys()
            .into_iter()
            .filter(|key| key.starts_with(prefix))
            .collect();
        self.later(by, move |in_time| {
            done(match in_time {
                true => Ok(keys),
                false => Err(Failure::Late),
            });
        });
    }

    fn read_if(
        &self,
        key: &str,
        from: u64,
        into: Vec<u8>,
        tag: ETag,
        by: Instant,
        done: ReadAnswer,
    ) {
        let other = self.lock().get(key).is_some_and(|(_, there)| *there != tag);
        match other {
            true => self.later(by, move |in_time| {
                done(Err(match in_time {
                    true => Failure::Refused,
                    false => Failure::Late,
                }));
            }),
            false => self.read(key, from, into, by, done),
        }
    }

    fn read(&self, key: &str, from: u64, mut into: Vec<u8>, by: Instant, done: ReadAnswer) {
        self.gets.fetch_add(1, Ordering::Relaxed);
        if self.broken.load(Ordering::Relaxed) {
            return done(Err(Failure::Gone(String::from("broken on purpose"))));
        }
        let found = self
            .get(key)
            .filter(|_| !self.missing_now() && !self.missing_read_now_at(key));
        if let Some(data) = &found {
            let from = usize::try_from(from).unwrap_or(usize::MAX).min(data.len());
            let got = (data.len() - from).min(into.len()) as u64;
            self.read_bytes.fetch_add(got, Ordering::Relaxed);
        }
        self.later(by, move |in_time| {
            if !in_time {
                return done(Err(Failure::Late));
            }
            let Some(data) = found else {
                return done(Ok((into, Read::Absent)));
            };
            let from = usize::try_from(from).unwrap_or(usize::MAX).min(data.len());
            let got = (data.len() - from).min(into.len());
            into[..got].copy_from_slice(&data[from..from + got]);
            done(Ok((into, Read::Bytes(got))));
        });
    }

    fn write(
        &self,
        key: &str,
        data: bytes::Bytes,
        condition: Condition,
        tried: Tried,
        _shape: crate::objects::Shape,
        by: Instant,
        done: WriteAnswer,
    ) {
        if self.broken.load(Ordering::Relaxed) {
            return done(Err(Failure::Gone(String::from("broken on purpose"))));
        }
        if self.refused_wrongly() {
            return done(Err(Failure::Refused));
        }
        if let Some(at) = self.lands_later(key) {
            let (kept, writings, key) = (
                Arc::clone(&self.kept),
                Arc::clone(&self.writings),
                key.to_owned(),
            );
            let (ignores, refuses) = (self.ignores_conditions, self.refuses_if_match);
            let by_content = self.tags_by_content;
            let unlanded = Arc::clone(&self.unlanded);
            std::thread::spawn(move || {
                std::thread::sleep(at.saturating_duration_since(Instant::now()));
                let _ = applied(
                    &kept, &writings, by_content, ignores, refuses, &key, data, &condition, tried,
                );
                unlanded.fetch_sub(1, Ordering::AcqRel);
            });
            return done(Err(Failure::Late));
        }
        let written = applied(
            &self.kept,
            &self.writings,
            self.tags_by_content,
            self.ignores_conditions,
            self.refuses_if_match,
            key,
            data,
            &condition,
            tried,
        );
        let late = written.is_some() && self.answered_late();
        self.later(by, move |in_time| {
            done(match (written, in_time && !late) {
                (Some(etag), true) => Ok(etag),
                (None, true) => Err(Failure::Refused),
                (_, false) => Err(Failure::Late),
            });
        });
    }

    fn appends(&self) -> bool {
        self.appending
    }

    fn whole_over_grows_needs_held(&self) -> bool {
        self.whole_over_grows_needs_held
    }

    fn rewrites_apart(&self) -> Option<Duration> {
        *self
            .rewrites_apart
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn settled_by(&self, key: &str) -> Option<Instant> {
        self.landing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)
            .copied()
            .filter(|at| *at > Instant::now())
    }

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
        if !self.appending {
            return done(Err(Failure::Denied(String::from(
                "the store does not append",
            ))));
        }
        if self.broken.load(Ordering::Relaxed) {
            return done(Err(Failure::Gone(String::from("broken on purpose"))));
        }
        if self.refused_wrongly() {
            return done(Err(Failure::Refused));
        }
        let written = {
            let mut kept = self.lock();
            let held = kept.get(key).cloned();
            let allowed = match (&condition, &held) {
                (Condition::IfMatch(wanted), Some((_, held))) => wanted == held,
                (Condition::IfMatch(_), None) => false,
                (Condition::Always | Condition::IfAbsent, _) => true,
            };
            let size = held.as_ref().map_or(0, |(bytes, _)| bytes.len() as u64);
            // Asked again, an object that already ends at offset + data with
            // exactly these bytes holds this append's earlier try, taken.
            let taken_before = match (tried, &held) {
                (Tried::Again, Some((there, etag)))
                    if there.len() as u64 == offset + data.len() as u64
                        && there.ends_with(&data) =>
                {
                    Some(etag.clone())
                }
                _ => None,
            };
            // Asked again, an object that ends within this append, its bytes
            // from `offset` the first of these: an earlier try of it landed
            // in part, or a shorter one landed whole. The rest goes on from
            // where the object ends.
            let rest = match (tried, &held) {
                (Tried::Again, Some((there, _)))
                    if taken_before.is_none()
                        && size > offset
                        && size < offset + data.len() as u64
                        && there[usize::try_from(offset).unwrap_or(usize::MAX)..]
                            == data[..usize::try_from(size - offset).unwrap_or(usize::MAX)] =>
                {
                    Some(data.slice(usize::try_from(size - offset).unwrap_or(usize::MAX)..))
                }
                _ => None,
            };
            if let Some(rest) = rest {
                let mut joined = held.map(|(bytes, _)| bytes.to_vec()).unwrap_or_default();
                joined.extend_from_slice(&rest);
                let etag = ETag(format!(
                    "\"{}\"",
                    self.writings.fetch_add(1, Ordering::Relaxed)
                ));
                kept.insert(key.to_owned(), (bytes::Bytes::from(joined), etag.clone()));
                self.appended.fetch_add(1, Ordering::Relaxed);
                drop(kept);
                return self.later(by, move |in_time| {
                    done(match in_time {
                        true => Ok(etag),
                        false => Err(Failure::Late),
                    });
                });
            }
            if !(allowed && size == offset) {
                let answer = taken_before.ok_or(Failure::Refused);
                drop(kept);
                return self.later(by, move |in_time| {
                    done(match in_time {
                        true => answer,
                        false => Err(Failure::Late),
                    });
                });
            }
            (allowed && size == offset).then(|| {
                let mut joined = held.map(|(bytes, _)| bytes.to_vec()).unwrap_or_default();
                joined.extend_from_slice(&data);
                let etag = ETag(format!(
                    "\"{}\"",
                    self.writings.fetch_add(1, Ordering::Relaxed)
                ));
                kept.insert(key.to_owned(), (bytes::Bytes::from(joined), etag.clone()));
                self.appended.fetch_add(1, Ordering::Relaxed);
                etag
            })
        };
        let late = written.is_some() && self.answered_late();
        self.later(by, move |in_time| {
            done(match (written, in_time && !late) {
                (Some(etag), true) => Ok(etag),
                (None, true) => Err(Failure::Refused),
                (_, false) => Err(Failure::Late),
            });
        });
    }

    fn head(&self, key: &str, by: Instant, done: HeadAnswer) {
        if self.broken.load(Ordering::Relaxed) {
            return done(Err(Failure::Gone(String::from("broken on purpose"))));
        }
        if self.missing_now() || self.missing_now_at(key) {
            return self.later(by, move |in_time| {
                done(match in_time {
                    true => Ok(None),
                    false => Err(Failure::Late),
                });
            });
        }
        if self
            .heads_failing
            .try_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return done(Err(Failure::Gone(String::from("a HEAD failed on purpose"))));
        }
        let found = self
            .lock()
            .get(key)
            .map(|(there, etag)| (there.len() as u64, Some(etag.clone())));
        let landing = {
            let mut after = self
                .after_head
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            after
                .iter()
                .position(|(at, _)| at == key)
                .map(|index| after.remove(index))
        };
        if let Some((key, data)) = landing {
            self.put(&key, data);
        }
        self.later(by, move |in_time| {
            done(match in_time {
                true => Ok(found),
                false => Err(Failure::Late),
            });
        });
    }

    fn delete(&self, key: &str, tag: Option<ETag>, by: Instant, done: DeleteAnswer) {
        if self.broken.load(Ordering::Relaxed) {
            return done(Err(Failure::Gone(String::from("broken on purpose"))));
        }
        let any = self.deletes_on_any_tag;
        if let Some(at) = self.lands_later(key) {
            let (kept, key) = (Arc::clone(&self.kept), key.to_owned());
            let unlanded = Arc::clone(&self.unlanded);
            std::thread::spawn(move || {
                std::thread::sleep(at.saturating_duration_since(Instant::now()));
                removed(&kept, any, &key, tag.as_ref());
                unlanded.fetch_sub(1, Ordering::AcqRel);
            });
            return done(Err(Failure::Late));
        }
        let other = removed(&self.kept, any, key, tag.as_ref());
        self.later(by, move |in_time| {
            done(match (in_time, other) {
                (true, false) => Ok(()),
                (true, true) => Err(Failure::Refused),
                (false, _) => Err(Failure::Late),
            });
        });
    }
}

/// So that one store can serve several pool volumes and be looked at from a
/// test that holds it.
impl Objects for Arc<MemoryObjects> {
    fn list(&self, prefix: &str, by: Instant, done: crate::objects::ListAnswer) {
        (**self).list(prefix, by, done);
    }

    fn read(&self, key: &str, from: u64, into: Vec<u8>, by: Instant, done: ReadAnswer) {
        (**self).read(key, from, into, by, done);
    }

    fn read_if(
        &self,
        key: &str,
        from: u64,
        into: Vec<u8>,
        tag: ETag,
        by: Instant,
        done: ReadAnswer,
    ) {
        (**self).read_if(key, from, into, tag, by, done);
    }

    fn write(
        &self,
        key: &str,
        data: bytes::Bytes,
        condition: Condition,
        tried: Tried,
        shape: crate::objects::Shape,
        by: Instant,
        done: WriteAnswer,
    ) {
        (**self).write(key, data, condition, tried, shape, by, done);
    }

    fn appends(&self) -> bool {
        (**self).appends()
    }

    fn whole_over_grows_needs_held(&self) -> bool {
        (**self).whole_over_grows_needs_held()
    }

    fn rewrites_apart(&self) -> Option<Duration> {
        (**self).rewrites_apart()
    }

    fn settled_by(&self, key: &str) -> Option<Instant> {
        (**self).settled_by(key)
    }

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
        (**self).append(key, offset, data, condition, tried, by, done);
    }

    fn delete(&self, key: &str, tag: Option<ETag>, by: Instant, done: DeleteAnswer) {
        (**self).delete(key, tag, by, done);
    }

    fn head(&self, key: &str, by: Instant, done: HeadAnswer) {
        (**self).head(key, by, done);
    }
}
