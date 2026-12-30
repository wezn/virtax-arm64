//! A pool volume that is a bucket of an S3-compatible object store. Its
//! places are the cluster's segments, as on any pool volume; each segment is
//! kept as pieces of [`Settings::piece`] bytes, one object each. A piece is
//! only ever written whole: what the engine writes is merged into the piece
//! it falls in, here, and the piece is put when it is full or when the
//! engine flushes. The one piece a live layer's log is still filling, its
//! tail, is put again each time it grows, on the condition that it is still
//! the writing this worker made last.
//!
//! # Who may write or delete a piece, and when
//!
//! The store arbitrates: nothing asked of it before a segment changed hands
//! takes effect after the new holder wrote, because every request is on a
//! condition the new holder's writing breaks.
//!
//! - A piece's first write on a fresh grant goes on If-None-Match: `*`. Where
//!   the life before was deleted, it is taken at no extra request.
//! - Every later write goes on If-Match of the tag this worker last got for
//!   the piece. The tag of a piece let go is kept for the grant's life, so a
//!   piece written whole goes on it with no HEAD. After a restart or a
//!   retake, one HEAD a piece gives it, or a fill's GET on its HEAD's tag.
//! - Every delete goes on If-Match of the tag a HEAD gave when it was
//!   ordered.
//! - A put refused on its condition (412) is written again only where this
//!   worker still holds the place by the cluster's record, read as its
//!   leader has it ([`BucketPool::held_by`]): what is there is then no
//!   one's (an earlier life not deleted, or a put of one landed late), and
//!   the piece is put whole on the tag a HEAD gives, a few rounds a try.
//!   Only a worker the record says no longer holds it is fenced. Anything
//!   else that keeps a holder from writing over (rounds lost to a writer
//!   that is not the holder, a HEAD that fails, the record out of reach)
//!   writes nothing over: the put fails as one the store did not answer,
//!   asked again within the patience, then failing a flush, never the pool.
//!   After one such refusal in a segment, the segment's other fresh pieces
//!   take their tag by a HEAD first.
//! - A put written again on the tag there because the record says this
//!   worker holds the place is asked as held ([`Tried::Held`]): a store whose
//!   writer may be displaced (a zonal bucket's open) may take the object back
//!   for it; to the others it is a first try.
//!
//! # What becomes of an object
//!
//! The engine says the shape of each of its places' objects
//! ([`BucketPool::shaped`]), for the place's life here: a log's grow
//! ([`Shape::Grows`]); a map's, memory's or state's are written whole, growing
//! while they are written ([`Shape::Whole`]); a checkpoint slot's are written
//! whole again in place and never appended to ([`Shape::Slot`]). Each put
//! says its shape, so that a store that appends writes one again over bytes
//! it holds as the shape allows: in place for a slot, whose readers pass over
//! a half-written one; in one step no reader sees half done for the others.
//!
//! Each object is a piece header and then the piece's bytes ([`HEADER`]):
//! "VXP", the layout's byte, and twelve random bytes drawn by the writing
//! that puts it whole; an append adds bytes at the end and leaves it. So no
//! two writings of an object are the same bytes, and none has another's
//! tag, on any store, whether it makes tags of the bytes (a general purpose
//! bucket with SSE-S3 or none) or of each writing: a late put or delete on
//! a tag is taken by that writing alone, never by a later writing of the
//! same piece, even of the same bytes (common in layers of memory and
//! state). A request is retried with the same body, so reading back to
//! settle it finds the same writing as its own and any other as not. The
//! layout is named by a marker under the prefix, read at open
//! ([`crate::layout()`]): a pool of another layout, or one made by an earlier
//! build whose objects had no header, is refused in words, not misread.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, mpsc};
use std::time::{Duration, Instant};

#[cfg(test)]
use crate::memory::MemoryObjects;
use crate::objects::{Condition, ETag, Failure, Objects, Read, ReadAnswer, Shape, Tried};
#[cfg(test)]
use crate::probe::{Probed, probe};

/// What a bucket pool volume did not do.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct BucketError(pub String);

/// How a bucket pool volume is laid out and how long it waits.
#[derive(Debug, Clone)]
pub struct Settings {
    /// Where in the bucket this pool volume's objects are.
    pub prefix: String,
    /// How much of the bucket the cluster hands out as this volume.
    pub size: u64,
    /// The cluster's segment, which pieces divide.
    pub segment: u64,
    /// One object's bytes.
    pub piece: u64,
    /// How long one request may take, its client's own retries within it.
    pub request: Duration,
    /// How long the volume goes on asking before what it was asked fails:
    /// as long as a pool volume's paths may take to change.
    pub patience: Duration,
    /// Whether the store keeps conditional writes, as its probe found.
    pub conditional: bool,
    /// How many tails this worker keeps once they are in the bucket, so
    /// that the next writing of each needs no read of it.
    pub tails_kept: usize,
    /// How many bytes of writes a save keeps on their way to the bucket, and
    /// writes between its flushes.
    pub writes_in_flight: u64,
}

/// One object's bytes, unless a pool volume says otherwise.
pub const PIECE: u64 = 4 << 20;

/// The bytes each object holds before its piece's own: "VXP", the layout's
/// byte, and twelve random bytes drawn for the writing that put it whole.
/// No two writings of an object are the same bytes, so none has another's
/// tag, on any store: a request on a tag is taken by that writing alone.
pub const HEADER: usize = 16;
/// The layout of the objects of a pool volume: [`HEADER`] bytes, then the
/// piece's.
pub const LAYOUT: u8 = 1;
const MAGIC: &[u8; 3] = b"VXP";

/// Stamps `header` for a new whole writing.
fn stamp(header: &mut [u8]) {
    header[..3].copy_from_slice(MAGIC);
    header[3] = LAYOUT;
    if getrandom::fill(&mut header[4..HEADER]).is_err() {
        // No randomness from the system: a count and the clock, which no
        // two writings of this process share.
        static WRITINGS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let count = WRITINGS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos() as u64);
        header[4..12].copy_from_slice(&(now ^ count.rotate_left(40)).to_le_bytes());
        header[12..HEADER].copy_from_slice(&(std::process::id() ^ count as u32).to_le_bytes());
    }
}

/// `piece`'s bytes as an object of this layout: a header of a new writing,
/// then the bytes.
pub fn object_of(piece: &[u8]) -> bytes::Bytes {
    let mut object = vec![0; HEADER + piece.len()];
    stamp(&mut object[..HEADER]);
    object[HEADER..].copy_from_slice(piece);
    bytes::Bytes::from(object)
}

/// Whether `object`'s first bytes are a header of this layout.
pub fn of_layout(object: &[u8]) -> bool {
    object.len() >= HEADER && object[..3] == MAGIC[..] && object[3] == LAYOUT
}
const REQUEST: Duration = Duration::from_secs(30);
const PATIENCE: Duration = Duration::from_secs(150);
const TAILS_KEPT: usize = 64;
/// A save's writes on their way: 64 puts of 4 MiB.
pub const WRITES_IN_FLIGHT: u64 = 256 << 20;
const AGAIN_AFTER: Duration = Duration::from_secs(1);

impl Settings {
    pub fn new(prefix: impl Into<String>, size: u64, segment: u64) -> Self {
        Self {
            prefix: prefix.into(),
            size,
            segment,
            piece: PIECE,
            request: REQUEST,
            patience: PATIENCE,
            conditional: true,
            tails_kept: TAILS_KEPT,
            writes_in_flight: WRITES_IN_FLIGHT,
        }
    }
}

/// A piece this worker writes: its bytes as far as written, and what the
/// bucket last took of it.
struct Piece {
    /// [`HEADER`] bytes, then the piece's: an object's body as it is put.
    data: Vec<u8>,
    len: usize,
    etag: Option<ETag>,
    /// How many of its bytes the bucket has, as of `etag`.
    put_len: usize,
    /// The lowest byte written since its last put began.
    changed_from: usize,
    /// Its next put is of the whole piece, not an append.
    whole_next: bool,
    /// An append of it failed past the volume's patience and may have landed
    /// all the same: its next append is asked again from `put_len`, the
    /// store settling what it holds of it, and nothing is put whole for it.
    landed_maybe: bool,
    /// Its tag is that of what an earlier life left, taken by a HEAD after
    /// the record said this worker holds its segment (one of its fresh pieces
    /// was refused as there already): its put over it is asked as held.
    over_held: bool,
    /// The shape its segment had when it was last written into: kept with
    /// the piece, so that a put after the segment was let go (a release's
    /// forget between a write and its flush) goes in the shape it was
    /// written in.
    shape: Option<Shape>,
    /// Written since its last put began.
    dirty: bool,
    /// A whole put of it was denied and said at error.
    denied_said: bool,
    putting: bool,
    /// The piece's bytes handed to its put as they were, with no copy, while
    /// `data` is empty: a full piece put whole.
    sent: Option<bytes::Bytes>,
    /// Writes that filled the piece, answered when its next put is.
    waiting: Vec<Answered>,
    /// Those answered when the put under way is.
    answering: Vec<Answered>,
}

/// A write's answer, for one of the pieces it wrote.
type Answered = Box<dyn FnOnce(Result<(), BucketError>) + Send>;

impl Piece {
    /// The piece's bytes, wherever they are.
    fn bytes(&self) -> &[u8] {
        match &self.sent {
            Some(sent) if self.data.is_empty() => &sent[HEADER..],
            _ => &self.data[HEADER..],
        }
    }

    /// Its bytes as its own again, to be written into: a copy of what was
    /// handed to a put, once.
    fn own(&mut self) {
        if let Some(sent) = self.sent.take()
            && self.data.is_empty()
        {
            self.data = sent.to_vec();
        }
    }
}

/// Answers a write once each of its pieces has: the first failure, or done.
struct Joined {
    left: std::sync::atomic::AtomicUsize,
    failed: Mutex<Option<BucketError>>,
    done: Mutex<Option<WriteThen>>,
}

pub type WriteThen = Box<dyn FnOnce(Result<(), BucketError>) + Send>;

impl Joined {
    fn new(done: WriteThen) -> Arc<Self> {
        Arc::new(Self {
            left: std::sync::atomic::AtomicUsize::new(1),
            failed: Mutex::new(None),
            done: Mutex::new(Some(done)),
        })
    }

    fn part(self: &Arc<Self>) -> Answered {
        self.left.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let joined = Arc::clone(self);
        Box::new(move |answered| joined.answer(answered))
    }

    fn answer(&self, answered: Result<(), BucketError>) {
        if let Err(error) = answered {
            self.failed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get_or_insert(error);
        }
        if self.left.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) == 1 {
            let done = self
                .done
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            let failed = self
                .failed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(done) = done {
                done(failed.map_or(Ok(()), Err));
            }
        }
    }
}

#[derive(Default)]
struct State {
    pieces: HashMap<u64, Piece>,
    /// Each segment's life here, by index: a new one begins each time the
    /// segment is granted or found as another layer's. What was given back
    /// in a life before is let go of in none after.
    lives: HashMap<u64, u64>,
    /// The tails in the bucket that are kept, oldest first.
    kept: VecDeque<u64>,
    putting: usize,
    /// Why a put failed since the last flush; that flush fails, once.
    failed: Option<String>,
    /// Why a put was refused on its condition: another worker wrote the
    /// tail, and nothing more of it is written here.
    fenced: Option<String>,
    /// Pieces of segments granted to this worker and not written yet: empty,
    /// whatever the bucket may still hold of them, so a first write into one
    /// reads nothing from the bucket.
    fresh: std::collections::HashSet<u64>,
    /// The segments written to since this worker last gave them back, or
    /// since it began: one of them is never deleted, unless the delete names
    /// the layer the segment was last made the place of here.
    written: std::collections::HashSet<u64>,
    /// The layer each segment was last made the place of here
    /// ([`BucketPool::owned_by`]): a write for another since is a new life.
    owners: HashMap<u64, String>,
    /// Pieces being deleted: none of them is put until the delete is done,
    /// and a write into one takes it as empty.
    deleting: std::collections::HashSet<u64>,
    /// The tag of each piece this worker wrote or read and let go of since,
    /// for the life of its grant: its next put goes on it, with no HEAD.
    tags: HashMap<u64, ETag>,
    /// The pieces their writer said are written in the bucket (by what it
    /// pushed and was answered), for the life of their grant: known as a
    /// kept tag is, though no tag of them is kept here.
    said_written: std::collections::HashSet<u64>,
    /// Segments one of whose fresh pieces the store refused as there
    /// already: an earlier life not deleted, or a put of it landed late. A
    /// first write of another of their pieces takes its tag first.
    occupied: std::collections::HashSet<u64>,
    /// The shape of the objects of the segments the engine said are not
    /// ones that grow (a checkpoint slot, a map, memory, state), for the
    /// place's life here.
    shapes: HashMap<u64, Shape>,
}

/// Whether this worker still holds the place a put of it was refused at, by
/// the cluster's record as its leader has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Holding {
    /// It does: what the store has there is no one's, and is written over
    /// on its tag.
    Holds,
    /// It does not: another worker writes there now.
    Lost,
    /// The record could not say.
    Unknown(String),
}

/// Asks whether this worker holds the segment that begins at the given
/// place of the pool volume.
pub type Holds = Arc<dyn Fn(u64) -> Holding + Send + Sync>;

/// How many times a refused put is written again on the tag there, while
/// this worker holds its place, before the pool is fenced.
const CONTESTED_ROUNDS: u32 = 4;

/// How often a pool volume says that a refused put waits for a record it
/// could not ask.
const UNASKED_SAID_EVERY: Duration = Duration::from_secs(60);

struct Inner {
    objects: Arc<dyn Objects>,
    /// Run once between a write's holding of a piece and its taking of it,
    /// for a test that lets the piece go there.
    #[cfg(test)]
    between: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Run once after a write's look at the bucket for a piece and before it
    /// holds what it read, for a test that writes the piece there.
    #[cfg(test)]
    while_looked: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// The store's answers that failed, by kind, as `objects` counts them.
    failed: Arc<crate::counted::Failed>,
    settings: Settings,
    state: Mutex<State>,
    changed: Condvar,
    /// Who says whether this worker still holds a place, where someone
    /// does: without, a refused put fences the pool.
    holder: Mutex<Option<Holds>>,
    /// When it last said that a refused put waits for a record it could not
    /// ask: at most once a minute.
    unasked_said: Mutex<Option<Instant>>,
}

/// A put to begin once the state's lock is let go: the whole piece, or the
/// bytes past what the bucket has, appended at `offset`.
#[derive(Clone)]
struct Put {
    id: u64,
    data: bytes::Bytes,
    condition: Condition,
    append: Option<u64>,
    /// An answer to it was lost (late, or the store out of reach): the
    /// store may have taken it, so it is asked again as such, and a refused
    /// condition is settled by reading back before it fences the pool.
    maybe_taken: bool,
    /// How many times it was refused and written again on the tag there.
    rounds: u32,
    /// The record said another worker holds its place: refused, it fences.
    lost: bool,
    /// Asked again on the tag there after the record said this worker holds
    /// the place.
    held: bool,
    /// Whether its object is appended to after, or written whole for good.
    shape: Shape,
}

#[derive(Clone)]
pub struct BucketPool {
    inner: Arc<Inner>,
}

/// The smallest write the engine makes, and so the smallest append: a tail
/// grows by whole blocks, and one grown by less is written whole.
const BLOCK: u32 = 4096;

/// The most parts an object may be made of by appends (S3 Express One Zone):
/// a piece of 4 MiB grown a block at a time takes 1,024.
const MOST_APPENDS: u64 = 10_000;

pub type ReadDone = Box<dyn FnOnce(Result<Vec<u8>, BucketError>) + Send>;

impl BucketPool {
    pub fn new(objects: Arc<dyn Objects>, settings: Settings) -> Self {
        assert!(
            settings.piece > 0 && settings.segment.is_multiple_of(settings.piece),
            "a piece divides a segment"
        );
        assert!(
            settings.piece / u64::from(BLOCK) <= MOST_APPENDS,
            "a piece grown by appends of a block at least never meets the store's {MOST_APPENDS} parts"
        );
        let failed = Arc::default();
        Self {
            inner: Arc::new(Inner {
                #[cfg(test)]
                between: Mutex::new(None),
                #[cfg(test)]
                while_looked: Mutex::new(None),
                objects: Arc::new(crate::counted::Counted {
                    objects,
                    failed: Arc::clone(&failed),
                }),
                failed,
                settings,
                state: Mutex::default(),
                changed: Condvar::new(),
                holder: Mutex::new(None),
                unasked_said: Mutex::new(None),
            }),
        }
    }

    pub fn size(&self) -> u64 {
        self.inner.settings.size
    }

    pub fn block(&self) -> u32 {
        BLOCK
    }

    /// What this pool volume asked of its store: the client's traffic, where
    /// the store has a client, and the answers that failed, by kind.
    pub fn counts(&self) -> crate::counted::Counts {
        crate::counted::Counts {
            traffic: self.inner.objects.traffic(),
            retried: self.inner.objects.retried(),
            failed: self.inner.failed.failures(),
        }
    }

    /// Takes `holds` as who says whether this worker still holds a place
    /// whose put the store refused.
    pub fn held_by(&self, holds: Holds) {
        *self
            .inner
            .holder
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(holds);
    }

    /// Takes `[at, at + len)`, a segment this worker holds, as one whose
    /// objects are of `shape`, for the place's life here: until it is given
    /// back, forgotten or granted afresh, a segment is one that grows unless
    /// said.
    pub fn shaped(&self, at: u64, len: u64, shape: Shape) {
        let segment = self.inner.settings.segment;
        let mut state = self.inner.lock();
        for index in at / segment..(at + len).div_ceil(segment) {
            match shape {
                Shape::Grows => state.shapes.remove(&index),
                _ => state.shapes.insert(index, shape),
            };
        }
    }

    /// The least time apart two writings of one place should be, as its
    /// store holds each name to a count of writings in a window: a
    /// checkpoint slot is written again no sooner. None, for most stores.
    pub fn checkpoints_apart(&self) -> Option<Duration> {
        self.inner.objects.rewrites_apart()
    }

    /// The object that holds piece `id`: its segment, and its place in it.
    pub fn key(&self, id: u64) -> String {
        self.inner.key(id)
    }

    /// Lets go of the pieces of `[at, at + len)`, a segment given back:
    /// forgets what it holds of them; not yet (false) while a put of one is
    /// still on its way, which could land after another worker writes there. The pieces stay in
    /// the bucket, as a pool volume's bytes stay until written over: a
    /// follower that has not learned of the give-back still reads them as
    /// they were. They are deleted only once no one can read them, as
    /// ordered ([`BucketPool::delete`]).
    pub fn give_back(&self, at: u64, len: u64) -> Result<bool, BucketError> {
        self.give_back_of(at, len, None)
            .map(|given| given.unwrap_or(true))
    }

    /// The life the segment holding `at` has here now (see
    /// [`BucketPool::new_life`]).
    pub fn life(&self, at: u64) -> u64 {
        let segment = self.inner.settings.segment;
        self.inner
            .lock()
            .lives
            .get(&(at / segment))
            .copied()
            .unwrap_or(0)
    }

    /// Begins a new life of the segments of `[at, at + len)` here: granted
    /// again, or found as another layer's. A give-back of a life before
    /// lets go of nothing of this one.
    pub fn new_life(&self, at: u64, len: u64) {
        let segment = self.inner.settings.segment;
        let mut state = self.inner.lock();
        for index in at / segment..(at + len).div_ceil(segment) {
            *state.lives.entry(index).or_default() += 1;
        }
    }

    /// As [`BucketPool::give_back`], for a give-back made in `life`: if the
    /// segment has begun another life since, nothing of it is let go of
    /// (None), checked under the same lock as the letting go.
    pub fn give_back_in(&self, at: u64, len: u64, life: u64) -> Result<Option<bool>, BucketError> {
        self.give_back_of(at, len, Some(life))
    }

    fn give_back_of(
        &self,
        at: u64,
        len: u64,
        life: Option<u64>,
    ) -> Result<Option<bool>, BucketError> {
        let piece = self.inner.settings.piece;
        let ids: Vec<u64> = (at / piece..(at + len).div_ceil(piece)).collect();
        let mut unanswered: Vec<Answered> = Vec::new();
        {
            let mut state = self.inner.lock();
            let segment = self.inner.settings.segment;
            if let Some(life) = life
                && state.lives.get(&(at / segment)).copied().unwrap_or(0) != life
            {
                return Ok(None);
            }
            // A put of it still on its way could land after another worker
            // writes there: not yet; it is given back once the put is in.
            if ids
                .iter()
                .any(|id| state.pieces.get(id).is_some_and(|piece| piece.putting))
            {
                return Ok(Some(false));
            }
            for id in &ids {
                if let Some(piece) = state.pieces.remove(id) {
                    unanswered.extend(piece.waiting.into_iter().chain(piece.answering));
                }
            }
            state.kept.retain(|kept| !ids.contains(kept));
            for id in &ids {
                state.fresh.remove(id);
            }
            self.inner.unknown(&mut state, &ids);
            let segment = self.inner.settings.segment;
            for index in at / segment..(at + len).div_ceil(segment) {
                state.written.remove(&index);
                state.owners.remove(&index);
            }
        }
        for answered in unanswered {
            answered(Err(BucketError(String::from(
                "the segment was given back before its write reached the bucket",
            ))));
        }
        Ok(Some(true))
    }

    /// Deletes the pieces of `[at, at + len)`, a segment this worker gave
    /// back and no worker reads any more, asking again within the volume's
    /// patience: not at all (false) when it has been written to here since
    /// it was given back, as it is someone's again. A write into it while the
    /// delete is on its way takes it as empty, and its puts wait for the
    /// delete to be done. Says the pieces the bucket did not delete.
    pub fn delete(&self, at: u64, len: u64, freed: Option<&str>) -> Result<bool, BucketError> {
        let (piece, segment) = (self.inner.settings.piece, self.inner.settings.segment);
        let ids: Vec<u64> = (at / piece..(at + len).div_ceil(piece)).collect();
        let mut unanswered: Vec<Answered> = Vec::new();
        {
            let mut state = self.inner.lock();
            let indexes = at / segment..(at + len).div_ceil(segment);
            // Written to here since, by a life other than the layer the delete
            // names (a grant to another layer made it that layer's first).
            let written = indexes.clone().any(|index| {
                state.written.contains(&index)
                    && freed.is_none_or(|freed| {
                        state.owners.get(&index).map(String::as_str) != Some(freed)
                    })
            });
            if written {
                return Ok(false);
            }
            // The freed layer's own pieces this worker still keeps are let go
            // of with it, written and never put too: no one writes that layer
            // any more. Not while a put of one is on its way, or a delete.
            if freed.is_some() {
                if ids.iter().any(|id| {
                    state.deleting.contains(id)
                        || state.pieces.get(id).is_some_and(|piece| piece.putting)
                }) {
                    return Ok(false);
                }
                for id in &ids {
                    if let Some(piece) = state.pieces.remove(id) {
                        unanswered.extend(piece.waiting.into_iter().chain(piece.answering));
                    }
                }
                state.kept.retain(|kept| !ids.contains(kept));
                for index in indexes {
                    state.written.remove(&index);
                    state.owners.remove(&index);
                }
            }
            if ids
                .iter()
                .any(|id| state.pieces.contains_key(id) || state.deleting.contains(id))
            {
                return Ok(false);
            }
            self.inner.unknown(&mut state, &ids);
            state.deleting.extend(ids.iter().copied());
        }
        for answered in unanswered {
            answered(Err(BucketError(String::from(
                "the layer was freed before this write reached the bucket",
            ))));
        }
        let failed = Inner::delete_pieces(&self.inner, &ids);
        // A delete cut and asked again may land after its last answer: the
        // writes waiting for the segment go on only once none can.
        self.inner.settled(&ids);
        let puts: Vec<Put> = {
            let mut state = self.inner.lock();
            for id in &ids {
                state.deleting.remove(id);
            }
            // Writes that filled a piece while it was being deleted wait for
            // its put, which nothing else begins before a flush.
            let waiting: Vec<u64> = ids
                .iter()
                .copied()
                .filter(|id| {
                    state
                        .pieces
                        .get(id)
                        .is_some_and(|piece| !piece.waiting.is_empty() && !piece.putting)
                })
                .collect();
            let puts = waiting
                .into_iter()
                .filter_map(|id| self.inner.begin(&mut state, id))
                .collect();
            self.inner.changed.notify_all();
            puts
        };
        for put in puts {
            Inner::issue(&self.inner, put, Instant::now());
        }
        match failed.as_slice() {
            [] => Ok(true),
            [(id, failure), ..] => Err(BucketError(format!(
                "the bucket did not delete {} of {} pieces of a segment given back, {} first: {failure}",
                failed.len(),
                ids.len(),
                self.inner.key(*id)
            ))),
        }
    }

    /// How long the bucket is asked again before what it answers is taken:
    /// the volume's patience.
    pub fn patience(&self) -> Duration {
        self.inner.settings.patience
    }

    /// Notes the pieces holding any of `[at, at + len)` as written in the
    /// bucket, as their writer knows from what it pushed and was answered:
    /// one found missing is waited for, never taken as empty, though this
    /// pool keeps no tag of it (after a start, or a forget).
    pub fn written(&self, at: u64, len: u64) {
        if len == 0 {
            return;
        }
        let piece = self.inner.settings.piece;
        let mut state = self.inner.lock();
        for id in at / piece..(at + len).div_ceil(piece) {
            if !state.fresh.contains(&id) {
                state.said_written.insert(id);
            }
        }
    }

    /// Lets go of the writes into `[at, at + len)` the bucket does not have
    /// yet and no one waits on: a save that failed there, to be written
    /// again from its start or in places of its own, whose buffered pieces
    /// a later flush must never put in a place that may be another's by
    /// then. What the bucket has of a piece is known as before (its tag
    /// kept); a piece whose put is on its way, or whose writes wait for it,
    /// is left as it is.
    pub fn let_go_unwritten(&self, at: u64, len: u64) {
        let piece = self.inner.settings.piece;
        let ids: Vec<u64> = (at / piece..(at + len).div_ceil(piece)).collect();
        let mut state = self.inner.lock();
        for id in &ids {
            let unflushed = state.pieces.get(id).is_some_and(|piece| {
                piece.dirty
                    && !piece.putting
                    && piece.waiting.is_empty()
                    && piece.answering.is_empty()
            });
            if unflushed {
                Inner::let_go(&mut state, *id);
            }
        }
        state.kept.retain(|kept| !ids.contains(kept));
        self.inner.changed.notify_all();
    }

    /// Lets go of what it keeps of `[at, at + len)`: the copies of pieces
    /// whose writing the bucket has (clean), and the fresh mark of pieces not
    /// written yet, as another worker writes them from now on. A piece with
    /// writes the bucket lacks is kept: let go of, they would be lost.
    pub fn forget(&self, at: u64, len: u64) {
        let piece = self.inner.settings.piece;
        let ids: Vec<u64> = (at / piece..(at + len).div_ceil(piece)).collect();
        let mut state = self.inner.lock();
        for id in &ids {
            if state
                .pieces
                .get(id)
                .is_some_and(|piece| !piece.dirty && !piece.putting && piece.waiting.is_empty())
            {
                state.pieces.remove(id);
            }
            state.fresh.remove(id);
        }
        state.kept.retain(|kept| !ids.contains(kept));
        self.inner.unknown(&mut state, &ids);
    }

    /// Takes `[at, at + len)`, a segment just granted to this worker, as
    /// empty: what the bucket still holds of it, and any copy this worker
    /// still holds of its life before, is no one's and is written over, so
    /// its first writes read nothing of it first. A piece with writes the
    /// bucket lacks is kept (none can be: a segment is given back only once
    /// its writes have landed).
    pub fn fresh(&self, at: u64, len: u64) {
        let piece = self.inner.settings.piece;
        let ids: Vec<u64> = (at / piece..(at + len).div_ceil(piece)).collect();
        let mut state = self.inner.lock();
        for id in &ids {
            let unsettled = state
                .pieces
                .get(id)
                .is_some_and(|piece| piece.dirty || piece.putting || !piece.waiting.is_empty());
            if unsettled {
                continue;
            }
            state.pieces.remove(id);
            state.fresh.insert(*id);
        }
        state.kept.retain(|kept| !ids.contains(kept));
        self.inner.unknown(&mut state, &ids);
        let segment = self.inner.settings.segment;
        for index in at / segment..(at + len).div_ceil(segment) {
            *state.lives.entry(index).or_default() += 1;
        }
    }

    /// Takes the pieces lying wholly within `[at, at + len)` as holding
    /// nothing of this life, as [`BucketPool::fresh`] does a whole segment:
    /// their first write reads nothing of the bucket and is put on there
    /// being none, so that what an earlier life left there is written over
    /// only on its tag, after the record is asked. A piece holding the
    /// range's first byte but beginning before it is left as it is, and so
    /// is any piece with writes the bucket lacks.
    ///
    /// Only where the store writes a growing object whole again on its
    /// writer's word alone: a fill of an earlier life there would be such a
    /// write without it. Elsewhere (appending or not) a write there fills
    /// from what the bucket has and puts on the fill's tag, as a pool volume
    /// writes over its bytes in place, and the record is not asked.
    pub fn unwritten(&self, at: u64, len: u64) {
        if !self.inner.objects.whole_over_grows_needs_held() {
            return;
        }
        let piece = self.inner.settings.piece;
        let ids: Vec<u64> = (at.div_ceil(piece)..(at + len) / piece).collect();
        let mut state = self.inner.lock();
        for id in &ids {
            let unsettled = state
                .pieces
                .get(id)
                .is_some_and(|piece| piece.dirty || piece.putting || !piece.waiting.is_empty());
            if unsettled {
                continue;
            }
            state.pieces.remove(id);
            state.fresh.insert(*id);
            state.tags.remove(id);
            state.said_written.remove(id);
        }
        state.kept.retain(|kept| !ids.contains(kept));
    }

    /// Notes `[at, at + len)` as made the place of `owner` here: its writes
    /// from now on are that layer's, and a delete that names that layer once
    /// the cluster frees it deletes what they wrote.
    pub fn owned_by(&self, at: u64, len: u64, owner: &str) {
        let segment = self.inner.settings.segment;
        let mut state = self.inner.lock();
        for index in at / segment..(at + len).div_ceil(segment) {
            state.owners.insert(index, owner.to_owned());
        }
    }

    pub fn write(&self, at: u64, data: &[u8]) -> Result<(), BucketError> {
        let (sent, came) = std::sync::mpsc::channel();
        self.write_then(
            at,
            data,
            Box::new(move |written| {
                let _ = sent.send(written);
            }),
        );
        came.recv()
            .map_err(|_| BucketError(String::from("the write was never answered")))?
    }

    /// How many bytes of writes a save keeps on their way, and writes between
    /// its flushes.
    pub fn writes_in_flight(&self) -> u64 {
        self.inner.settings.writes_in_flight
    }

    /// Writes `data` at `at` and answers `done`: a write that fills a piece
    /// once that piece's put is answered, so that what a caller keeps on its
    /// way is what the bucket has not taken yet; a write into a piece not
    /// full yet at once, as only a flush puts it.
    pub fn write_then(&self, at: u64, data: &[u8], done: WriteThen) {
        let joined = Joined::new(done);
        let written = self.write_joined(at, data, &joined);
        joined.answer(written);
    }

    fn write_joined(&self, at: u64, data: &[u8], joined: &Arc<Joined>) -> Result<(), BucketError> {
        let spans = self.inner.spans(at, data.len());
        {
            // Written to: never deleted from here on. A piece being deleted
            // holds no one's bytes, so its first write reads nothing of it.
            let pieces = self.inner.settings.segment / self.inner.settings.piece;
            let mut state = self.inner.lock();
            for (id, ..) in &spans {
                state.written.insert(id / pieces);
                if state.deleting.contains(id) && !state.pieces.contains_key(id) {
                    state.fresh.insert(*id);
                }
            }
        }
        let mut puts = Vec::new();
        for (id, within, from, len) in spans {
            // Held, then taken under the lock it is written under: a piece let
            // go of between the two (put whole and clean, a kept tail let go,
            // forgotten) is held again.
            let mut state = loop {
                let fresh = self
                    .inner
                    .ensure(id, within == 0 && len == self.inner.piece())?;
                #[cfg(test)]
                self.inner.after_ensure();
                let mut state = self.inner.lock();
                if state.pieces.contains_key(&id) || state.fenced.is_some() {
                    break state;
                }
                // Held as empty, it is empty still: never read from the bucket.
                if fresh {
                    state.fresh.insert(id);
                }
            };
            if let Some(why) = &state.fenced {
                return Err(BucketError(why.clone()));
            }
            let whole = self.inner.piece();
            let piece = state.pieces.get_mut(&id).expect("ensured");
            // Bytes the bucket already has of the piece, written again the
            // same (a push behind a lost mark), change nothing: nothing below
            // what the bucket has is put whole for them.
            let known = match piece.etag {
                Some(_) => piece.put_len,
                None => 0,
            };
            let below = known.min(within + len).saturating_sub(within);
            let same =
                below > 0 && piece.bytes()[within..within + below] == data[from..from + below];
            if same && below == len {
                continue;
            }
            piece.own();
            piece.data[HEADER + within..HEADER + within + len]
                .copy_from_slice(&data[from..from + len]);
            piece.len = piece.len.max(within + len);
            piece.changed_from = match same {
                true => piece.changed_from.min(known),
                false => piece.changed_from.min(within),
            };
            piece.dirty = true;
            let full = piece.len == whole;
            if full {
                piece.waiting.push(joined.part());
            }
            let segment = id * self.inner.settings.piece / self.inner.settings.segment;
            let shaped = state.shapes.get(&segment).copied();
            if let Some(piece) = state.pieces.get_mut(&id) {
                piece.shape = Some(shaped.unwrap_or(Shape::Grows));
            }
            state.kept.retain(|kept| *kept != id);
            if full && let Some(put) = self.inner.begin(&mut state, id) {
                puts.push(put);
            }
        }
        for put in puts {
            Inner::issue(&self.inner, put, Instant::now());
        }
        Ok(())
    }

    pub fn write_zeroes(&self, at: u64, len: u64) -> Result<(), BucketError> {
        let mut done = 0u64;
        while done < len {
            let step = (len - done).min(self.inner.settings.piece);
            let zeroes = vec![0u8; usize::try_from(step).expect("a piece fits")];
            self.write(at + done, &zeroes)?;
            done += step;
        }
        Ok(())
    }

    /// Makes every write before it safe: each piece written since its last
    /// put is put, and the flush waits for every put to be answered.
    pub fn flush(&self) -> Result<(), BucketError> {
        let until = Instant::now() + self.inner.settings.patience * 2;
        loop {
            let puts = {
                let mut state = self.inner.lock();
                if let Some(why) = &state.fenced {
                    return Err(BucketError(why.clone()));
                }
                if let Some(why) = state.failed.take() {
                    return Err(BucketError(why));
                }
                let ids: Vec<u64> = state
                    .pieces
                    .iter()
                    .filter(|(_, piece)| piece.dirty && !piece.putting)
                    .map(|(id, _)| *id)
                    .collect();
                if ids.is_empty() && state.putting == 0 {
                    return Ok(());
                }
                let puts: Vec<Put> = ids
                    .into_iter()
                    .filter_map(|id| self.inner.begin(&mut state, id))
                    .collect();
                if puts.is_empty() {
                    let (state, _) = self
                        .inner
                        .changed
                        .wait_timeout(state, Duration::from_millis(100))
                        .unwrap_or_else(PoisonError::into_inner);
                    drop(state);
                }
                puts
            };
            for put in puts {
                Inner::issue(&self.inner, put, Instant::now());
            }
            if Instant::now() > until {
                return Err(BucketError(String::from(
                    "the bucket did not take what was written in time",
                )));
            }
        }
    }

    pub fn read(&self, at: u64, into: &mut [u8]) -> Result<(), BucketError> {
        let (sent, came) = mpsc::channel();
        self.read_into_then(
            at,
            vec![0; into.len()],
            Box::new(move |read| {
                let _ = sent.send(read);
            }),
        );
        let read = came
            .recv()
            .map_err(|_| BucketError(String::from("the read was never answered")))??;
        into.copy_from_slice(&read);
        Ok(())
    }

    pub fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.read_into_then(at, vec![0; len], done);
    }

    /// Reads `into.len()` bytes at `at` into `into`. A read within one piece
    /// goes into `into` itself; one across pieces reads each and joins them.
    pub fn read_into_then(&self, at: u64, mut into: Vec<u8>, done: ReadDone) {
        // What this worker has written and the bucket does not have yet is
        // read from what it holds. A piece the bucket has its writing of is
        // read from the bucket, even one this worker keeps: another worker
        // may have written it since (the layer moved away and back).
        // A piece whose writing this worker knows the tag of is there: found
        // missing, it is not yet (moved onto its key, or written again in
        // place), and is asked again.
        let asked: Vec<(u64, usize, usize, usize, bool)> = {
            let state = self.inner.lock();
            self.inner
                .spans(at, into.len())
                .into_iter()
                .filter_map(|(id, within, from, len)| match state.pieces.get(&id) {
                    Some(piece) if piece.dirty || piece.putting => {
                        into[from..from + len]
                            .copy_from_slice(&piece.bytes()[within..within + len]);
                        None
                    }
                    piece => {
                        let known = piece.is_some_and(|piece| piece.etag.is_some())
                            || state.tags.contains_key(&id)
                            || state.said_written.contains(&id);
                        Some((id, within, from, len, known))
                    }
                })
                .collect()
        };
        match asked.as_slice() {
            [] => done(Ok(into)),
            [(id, within, 0, len, known)] if *len == into.len() => {
                Inner::fetch(
                    &self.inner,
                    *id,
                    *within as u64,
                    into,
                    *known,
                    Instant::now(),
                    done,
                );
            }
            _ => {
                let total = asked.len();
                let joined = Arc::new(Mutex::new((into, 0usize, None::<BucketError>, Some(done))));
                for (id, within, from, len, known) in asked {
                    let joined = Arc::clone(&joined);
                    Inner::fetch(
                        &self.inner,
                        id,
                        within as u64,
                        vec![0; len],
                        known,
                        Instant::now(),
                        Box::new(move |read| {
                            let mut joined = joined.lock().unwrap_or_else(PoisonError::into_inner);
                            match read {
                                Ok(bytes) => joined.0[from..from + len].copy_from_slice(&bytes),
                                Err(error) => joined.2 = Some(error),
                            }
                            joined.1 += 1;
                            if joined.1 == total
                                && let Some(done) = joined.3.take()
                            {
                                let into = std::mem::take(&mut joined.0);
                                let failed = joined.2.take();
                                drop(joined);
                                done(match failed {
                                    Some(error) => Err(error),
                                    None => Ok(into),
                                });
                            }
                        }),
                    );
                }
            }
        }
    }
}

impl Inner {
    #[cfg(test)]
    fn after_ensure(&self) {
        let between = self
            .between
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(between) = between {
            between();
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn piece(&self) -> usize {
        usize::try_from(self.settings.piece).expect("a piece fits in memory")
    }

    /// The segment piece `id` is in, by its index.
    fn segment_of(&self, id: u64) -> u64 {
        id * self.settings.piece / self.settings.segment
    }

    /// Lets go of what this worker knows of pieces `ids` beyond their bytes:
    /// their tags, and their segments found occupied.
    fn unknown(&self, state: &mut State, ids: &[u64]) {
        for id in ids {
            state.tags.remove(id);
            state.said_written.remove(id);
            let segment = self.segment_of(*id);
            state.occupied.remove(&segment);
            state.shapes.remove(&segment);
        }
    }

    /// Lets go of piece `id`'s bytes, keeping the tag of the writing they
    /// are for its next put.
    fn let_go(state: &mut State, id: u64) {
        if let Some(Piece {
            etag: Some(etag), ..
        }) = state.pieces.remove(&id)
        {
            state.tags.insert(id, etag);
        }
    }

    fn key(&self, id: u64) -> String {
        let pieces = self.settings.segment / self.settings.piece;
        format!(
            "{}/{:08x}/{:02x}",
            self.settings.prefix,
            id / pieces,
            id % pieces
        )
    }

    /// The pieces `[at, at + len)` falls in: each piece's id, where in it,
    /// where in the caller's bytes, and how many.
    fn spans(&self, at: u64, len: usize) -> Vec<(u64, usize, usize, usize)> {
        let piece = self.settings.piece;
        let mut spans = Vec::new();
        let mut done = 0usize;
        while done < len {
            let place = at + done as u64;
            let within = place % piece;
            let step =
                usize::try_from((piece - within).min((len - done) as u64)).expect("a span fits");
            spans.push((
                place / piece,
                usize::try_from(within).expect("a piece fits"),
                done,
                step,
            ));
            done += step;
        }
        spans
    }

    /// Has piece `id` held here, read from the bucket first unless it is
    /// to be written whole.
    /// Piece `id`'s length and tag in the bucket, asked again within the
    /// volume's patience: none when there is no such object.
    fn head(&self, id: u64) -> Result<Option<(u64, Option<ETag>)>, BucketError> {
        let key = self.key(id);
        let first = Instant::now();
        loop {
            let (sent, came) = mpsc::channel();
            self.objects.head(
                &key,
                Instant::now() + self.settings.request,
                Box::new(move |head| {
                    let _ = sent.send(head);
                }),
            );
            match came.recv().unwrap_or(Err(Failure::Late)) {
                Ok(head) => {
                    return Ok(head.map(|(len, etag)| (len.saturating_sub(HEADER as u64), etag)));
                }
                Err(Failure::Late | Failure::Throttled | Failure::Gone(_) | Failure::Unsent(_))
                    if first.elapsed() < self.settings.patience =>
                {
                    std::thread::sleep(AGAIN_AFTER);
                }
                Err(failure) => {
                    return Err(BucketError(format!(
                        "the bucket did not say what {key} is: {failure}"
                    )));
                }
            }
        }
    }

    /// Piece `id`'s bytes in the bucket and the tag of the writing they are
    /// of: the tag by a HEAD, then the bytes by a GET on it, so that a put on
    /// the tag writes over exactly what was read. Where the object changed
    /// between the two it is asked again, a few times.
    /// Where this worker knows a writing of it (`known`), an object found
    /// missing is not yet there (moved, or the store between two writings of
    /// it): asked again within the volume's patience, then a failure, never
    /// taken as empty.
    fn filled(
        self: &Arc<Self>,
        id: u64,
        known: bool,
    ) -> Result<(Vec<u8>, usize, Option<ETag>), BucketError> {
        let first = Instant::now();
        let mut rounds = 0;
        while rounds < FILL_ROUNDS {
            let etag = match self.head(id)? {
                None if known && first.elapsed() < self.settings.patience => {
                    std::thread::sleep(AGAIN_AFTER);
                    continue;
                }
                None if known => {
                    return Err(BucketError(format!(
                        "{} is missing though this worker knows a writing of it, and did not come back within the patience",
                        self.key(id)
                    )));
                }
                None => return Ok((vec![0; HEADER + self.piece()], 0, None)),
                Some((_, etag)) => etag,
            };
            rounds += 1;
            let (sent, came) = mpsc::channel();
            Inner::fetch_on(
                self,
                id,
                etag.clone(),
                Instant::now(),
                Box::new(move |read| {
                    let _ = sent.send(read);
                }),
            );
            match came
                .recv()
                .map_err(|_| BucketError(String::from("the read was never answered")))??
            {
                Some((data, len)) => return Ok((data, len, etag)),
                None => continue,
            }
        }
        Err(BucketError(format!(
            "{} was written again under each of {FILL_ROUNDS} reads of it",
            self.key(id)
        )))
    }

    /// Answers whether it was held as empty, a fresh piece.
    fn ensure(self: &Arc<Self>, id: u64, whole: bool) -> Result<bool, BucketError> {
        let (fresh, kept, occupied, written) = {
            let state = self.lock();
            if state.pieces.contains_key(&id) {
                return Ok(false);
            }
            let segment = self.segment_of(id);
            // Read, not taken: a look below that fails leaves the piece's
            // marks as they were, and they are let go only once the piece
            // that replaces them is held.
            (
                state.fresh.contains(&id),
                state.tags.get(&id).cloned(),
                state.occupied.contains(&segment),
                state.said_written.contains(&id),
            )
        };
        // Known to be written: its tag kept, or its writer said so. Found
        // missing, it is waited for, never taken as empty.
        let known = kept.is_some() || written;
        let (data, len, etag) = match (fresh, whole) {
            // Its first write goes on there being none, but where another
            // fresh piece of its segment was found there, on the tag there.
            (true, _) => (
                vec![0; HEADER + self.piece()],
                0,
                match occupied {
                    true => self.head(id)?.and_then(|(_, etag)| etag),
                    false => None,
                },
            ),
            // Written whole over an object the store appends to: read first,
            // so that bytes the bucket already has are told from new ones and
            // not put whole again.
            (false, true) if self.objects.appends() => self.filled(id, known)?,
            // Written whole: on the tag it had when let go, or one HEAD's.
            (false, true) => (
                vec![0; HEADER + self.piece()],
                0,
                match kept.clone() {
                    Some(etag) => Some(etag),
                    None => self.head(id)?.and_then(|(_, etag)| etag),
                },
            ),
            (false, false) => self.filled(id, known)?,
        };
        // What the bucket has of it, and as which writing: its first put is
        // on that writing, and goes on from its end where the store appends.
        let put_len = if etag.is_some() { len } else { 0 };
        let over_held = fresh && occupied && etag.is_some();
        #[cfg(test)]
        {
            let then = self
                .while_looked
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(then) = then {
                then();
            }
        }
        let mut state = self.lock();
        // Held by another write meanwhile, or its marks moved while it was
        // looked at (a put of it settled and let go, a new life, a forget):
        // what was read may be of an older writing, and nothing is held for
        // it. The write looks again, by what is known now.
        if state.pieces.contains_key(&id)
            || state.fresh.contains(&id) != fresh
            || state.tags.get(&id) != kept.as_ref()
        {
            return Ok(false);
        }
        if fresh {
            state.fresh.remove(&id);
        }
        if kept.is_some() {
            state.tags.remove(&id);
        }
        state.pieces.insert(
            id,
            Piece {
                data,
                len,
                etag,
                put_len,
                changed_from: usize::MAX,
                whole_next: false,
                landed_maybe: false,
                over_held,
                shape: None,
                dirty: false,
                denied_said: false,
                putting: false,
                sent: None,
                waiting: Vec::new(),
                answering: Vec::new(),
            },
        );
        Ok(fresh)
    }

    /// Begins the put of piece `id`, unless one is under way.
    fn begin(&self, state: &mut State, id: u64) -> Option<Put> {
        // Put once its delete is done, which begins it then.
        if state.deleting.contains(&id) {
            return None;
        }
        let piece = state.pieces.get_mut(&id)?;
        if piece.putting {
            return None;
        }
        piece.putting = true;
        piece.dirty = false;
        // On the writing this worker last had there, or on there being none:
        // nothing written since by another is written over unasked.
        let condition = match (&piece.etag, self.settings.conditional) {
            (Some(etag), true) => Condition::IfMatch(etag.clone()),
            (None, true) => Condition::IfAbsent,
            (_, false) => Condition::Always,
        };
        // Appended where the store appends and keeps the tail's condition, the
        // bucket's copy is known by its tag, and nothing below its end was
        // written since: a tail grown is written by its new bytes alone.
        // A checkpoint slot's piece is never appended to: each of its
        // writings is put whole.
        let shape = piece
            .shape
            .or_else(|| state.shapes.get(&self.segment_of(id)).copied())
            .unwrap_or(Shape::Grows);
        let appended = self.objects.appends()
            && shape != Shape::Slot
            && matches!(condition, Condition::IfMatch(_))
            && !piece.whole_next
            && piece.put_len > 0
            && piece.changed_from >= piece.put_len
            && piece.len - piece.put_len >= BLOCK as usize;
        // An append goes on at the object's end, after its header; a whole
        // put is a new writing, with a header of its own.
        let (from, append) = match appended {
            true => (piece.put_len, Some((HEADER + piece.put_len) as u64)),
            false => (0, None),
        };
        piece.changed_from = usize::MAX;
        piece.whole_next = false;
        let waiting = std::mem::take(&mut piece.waiting);
        piece.answering.extend(waiting);
        let whole = self.piece();
        if append.is_none() {
            piece.own();
            stamp(&mut piece.data[..HEADER]);
        }
        let data = match (
            from,
            piece.len == whole && piece.data.len() == HEADER + whole,
        ) {
            // A full piece put whole: its buffer is the put's body as it is,
            // and kept for reads until the piece is let go.
            (0, true) => {
                let body = bytes::Bytes::from(std::mem::take(&mut piece.data));
                piece.sent = Some(body.clone());
                body
            }
            (0, false) => bytes::Bytes::copy_from_slice(&piece.data[..HEADER + piece.len]),
            _ => {
                piece.own();
                bytes::Bytes::copy_from_slice(&piece.data[HEADER + from..HEADER + piece.len])
            }
        };
        state.putting += 1;
        // An append that failed may have landed: this one, from the same
        // place, is asked as one that may have been taken.
        let maybe_taken = append.is_some() && piece.landed_maybe;
        let held = piece.over_held && matches!(condition, Condition::IfMatch(_));
        Some(Put {
            id,
            data,
            condition,
            append,
            maybe_taken,
            rounds: 0,
            lost: false,
            held,
            shape,
        })
    }

    fn issue(inner: &Arc<Self>, put: Put, first: Instant) {
        let key = inner.key(put.id);
        let by = Instant::now() + inner.settings.request;
        let again = Arc::clone(inner);
        let answered = put.clone();
        let done: crate::objects::WriteAnswer =
            Box::new(move |written| again.put(answered, first, written));
        // Asked again after an answer was lost: a refused condition may be its
        // own earlier try, which the store settles by reading back.
        let tried = match (put.maybe_taken, put.held) {
            (true, _) => Tried::Again,
            (false, true) => Tried::Held,
            (false, false) => Tried::First,
        };
        match put.append {
            Some(offset) => {
                inner
                    .objects
                    .append(&key, offset, put.data, put.condition, tried, by, done)
            }
            None => inner
                .objects
                .write(&key, put.data, put.condition, tried, put.shape, by, done),
        }
    }

    /// A put the store refused on its condition, while this worker may still
    /// hold its place: written again whole on the tag there now if the
    /// record says it does; answered refused, which fences, only if it says
    /// it does not. Anything else that keeps it from writing over (the
    /// record not asked, a HEAD that fails, the piece let go meanwhile)
    /// fails it as a put not answered: asked again within the patience, then
    /// failing a flush, never the pool.
    fn contested(self: Arc<Self>, put: Put, first: Instant, holder: &Holds) {
        let segment = self.segment_of(put.id);
        let unanswered = |inner: Arc<Self>, put: Put, why: String| {
            inner.put(put, first, Err(Failure::Gone(why)));
        };
        match holder(segment * self.settings.segment) {
            Holding::Holds => {}
            Holding::Lost => {
                tracing::warn!(
                    key = %self.key(put.id),
                    holding = "lost",
                    "a put was refused, and the record says this worker no longer holds its place: this pool writes no more"
                );
                let put = Put { lost: true, ..put };
                return self.put(put, first, Err(Failure::Refused));
            }
            // Not known: nothing is written over, and the put fails as one
            // the store did not answer, asked again within the volume's
            // patience; the pool is not fenced for what it could not learn.
            Holding::Unknown(why) => {
                let say = {
                    let mut said = self
                        .unasked_said
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    let due = said.is_none_or(|at| at.elapsed() >= UNASKED_SAID_EVERY);
                    if due {
                        *said = Some(Instant::now());
                    }
                    due
                };
                if say {
                    tracing::warn!(
                        key = %self.key(put.id),
                        holding = "unknown",
                        %why,
                        "the store refused a put of a piece, and the cluster's record could not be asked whether this worker still holds its place: nothing is written over, and the put is asked again"
                    );
                }
                return self.put(
                    put,
                    first,
                    Err(Failure::Gone(format!(
                        "the store refused the put and the record could not say whether this worker holds the place: {why}"
                    ))),
                );
            }
        }
        let etag = match self.head(put.id) {
            Ok(head) => head.and_then(|(_, etag)| etag),
            Err(failure) => {
                let why = format!(
                    "the store refused the put, and the HEAD to write it over on the tag there failed: {failure}"
                );
                return unanswered(self, put, why);
            }
        };
        // The tag there is the one the put was asked on: no one wrote since,
        // and the refusal was the store's alone. The same put is asked again,
        // an append still an append, never the piece put whole for it; but
        // an append on a writing the store holds finished is never asked
        // again, and the piece is put whole on that tag below.
        if let (Condition::IfMatch(asked), Some(there)) = (&put.condition, &etag)
            && asked == there
            && (put.append.is_none() || self.objects.appends_to(there))
        {
            let again = Put {
                held: true,
                rounds: put.rounds + 1,
                ..put
            };
            tracing::info!(
                key = %self.key(again.id),
                round = again.rounds,
                "a put was refused on the tag the object still has, where this worker holds the place: asked again as it was"
            );
            return Inner::issue(&self, again, first);
        }
        let again = {
            let mut state = self.lock();
            if matches!(put.condition, Condition::IfAbsent) {
                state.occupied.insert(segment);
            }
            let Some(piece) = state.pieces.get_mut(&put.id) else {
                drop(state);
                let why =
                    String::from("the store refused the put, and the piece was let go meanwhile");
                return unanswered(self, put, why);
            };
            piece.own();
            stamp(&mut piece.data[..HEADER]);
            Put {
                id: put.id,
                data: bytes::Bytes::copy_from_slice(&piece.data[..HEADER + piece.len]),
                condition: match etag {
                    Some(etag) => Condition::IfMatch(etag),
                    None => Condition::IfAbsent,
                },
                append: None,
                maybe_taken: false,
                rounds: put.rounds + 1,
                lost: false,
                held: true,
                shape: put.shape,
            }
        };
        tracing::info!(
            key = %self.key(put.id),
            holding = "holds",
            round = again.rounds,
            "a put was refused where this worker still holds the place: written again on the tag there"
        );
        // On the first try's clock: rounds lost again and again end with
        // the patience.
        Inner::issue(&self, again, first);
    }

    fn put(self: Arc<Self>, mut put: Put, first: Instant, written: Result<ETag, Failure>) {
        let holder = self
            .holder
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        // Refused round after round where the record says this worker holds
        // the place: whoever writes between is not the holder, so this one
        // is not fenced for it; the put fails as one not answered.
        if matches!(written, Err(Failure::Refused))
            && holder.is_some()
            && !put.lost
            && put.rounds >= CONTESTED_ROUNDS
        {
            let why = format!(
                "the store refused the put {} rounds, each written over on the tag there, though this worker holds the place",
                put.rounds
            );
            return self.put(Put { rounds: 0, ..put }, first, Err(Failure::Gone(why)));
        }
        // A piece let go is not asked again: its bytes are no one's.
        let retry = matches!(
            written,
            Err(Failure::Late | Failure::Throttled | Failure::Gone(_) | Failure::Unsent(_))
                if first.elapsed() < self.settings.patience
        ) && self.lock().pieces.contains_key(&put.id);
        if retry {
            put.maybe_taken |= matches!(written, Err(Failure::Late | Failure::Gone(_)));
            let inner = Arc::clone(&self);
            std::thread::spawn(move || {
                std::thread::sleep(AGAIN_AFTER);
                Inner::issue(&inner, put, first);
            });
            return;
        }
        // Refused on its condition: another writing is there. Where this
        // worker still holds the place, it is no one's (an earlier life not
        // deleted, or a put of one that landed late), and is written over on
        // its tag; asked off the store's thread, as the record may take a
        // while to answer.
        if let (Err(Failure::Refused), Some(holder)) = (&written, holder)
            && !put.lost
            && put.rounds < CONTESTED_ROUNDS
        {
            std::thread::spawn(move || self.contested(put, first, &holder));
            return;
        }
        let mut state = self.lock();
        state.putting -= 1;
        let key = self.key(put.id);
        let tails_kept = self.settings.tails_kept;
        let Some(piece) = state.pieces.get_mut(&put.id) else {
            self.changed.notify_all();
            return;
        };
        piece.putting = false;
        let (clean, refusal) = match written {
            Ok(etag) => {
                piece.etag = Some(etag);
                piece.landed_maybe = false;
                piece.over_held = false;
                piece.put_len = match put.append {
                    Some(offset) => offset as usize - HEADER + put.data.len(),
                    None => put.data.len() - HEADER,
                };
                (!piece.dirty, None)
            }
            // An append the store would not take (too many parts, or no
            // appends after all): the whole piece is put next, at once.
            Err(Failure::Denied(_)) if put.append.is_some() => {
                piece.dirty = true;
                piece.whole_next = true;
                piece.changed_from = 0;
                (false, None)
            }
            Err(Failure::Refused) => {
                piece.dirty = true;
                (
                    false,
                    Some((
                        true,
                        format!(
                            "the bucket refused to write {key} again: another worker wrote it since this one did, so this one writes no more of it"
                        ),
                    )),
                )
            }
            // An append that was never sent cannot have landed: the next goes
            // on as a first one.
            Err(Failure::Unsent(why)) if put.append.is_some() => {
                piece.dirty = true;
                (
                    false,
                    Some((
                        false,
                        format!("the bucket was not asked to take {key}: {why}"),
                    )),
                )
            }
            // An append not answered in time may have landed: the next is
            // asked again from where the bucket last said it ends, and
            // settled by what is there, so that bytes already answered safe
            // are never put whole again for it.
            Err(failure) if put.append.is_some() => {
                piece.dirty = true;
                piece.landed_maybe = true;
                (
                    false,
                    Some((false, format!("the bucket did not take {key}: {failure}"))),
                )
            }
            Err(failure) => {
                piece.dirty = true;
                piece.whole_next = true;
                // The store refusing a whole put of the key is no passing
                // fault: said at error, once per piece, and counted with the
                // failures.
                if matches!(failure, Failure::Denied(_)) && !piece.denied_said {
                    piece.denied_said = true;
                    tracing::error!(key, %failure, "the bucket denies a whole put; the flush fails");
                }
                (
                    false,
                    Some((false, format!("the bucket did not take {key}: {failure}"))),
                )
            }
        };
        let full = piece.len == self.piece();
        let answers = std::mem::take(&mut piece.answering);
        // Taken: its writes are answered done. Refused or failed: with why.
        // An append the store would not take: they wait for the whole
        // piece's put.
        let answer = match (&refusal, piece.whole_next && !clean) {
            (Some((_, why)), _) => Some(Err(BucketError(why.clone()))),
            (None, true) => None,
            (None, false) => Some(Ok(())),
        };
        let answers = match answer {
            // Fenced: the writes waiting for the piece's next put get the
            // same answer, as no put of it comes.
            Some(Err(why)) if matches!(refusal, Some((true, _))) => {
                let mut answers = answers;
                answers.append(&mut piece.waiting);
                Some((answers, Err(why)))
            }
            Some(answer) => Some((answers, answer)),
            None => {
                piece.waiting.extend(answers);
                None
            }
        };
        match refusal {
            Some((true, why)) => state.fenced = Some(why),
            Some((false, why)) => state.failed = Some(why),
            None => {}
        }
        if clean {
            match full {
                true => Inner::let_go(&mut state, put.id),
                false => {
                    state.kept.push_back(put.id);
                    while state.kept.len() > tails_kept {
                        let Some(oldest) = state.kept.pop_front() else {
                            break;
                        };
                        if state
                            .pieces
                            .get(&oldest)
                            .is_some_and(|piece| !piece.dirty && !piece.putting)
                        {
                            Inner::let_go(&mut state, oldest);
                        }
                    }
                }
            }
        }
        // Writes that filled the piece again while this put was on its way
        // wait for the next: it begins now, as nothing else would begin it
        // before a flush, which may itself wait for them.
        let next = match state.fenced.is_none()
            && state
                .pieces
                .get(&put.id)
                .is_some_and(|piece| !piece.waiting.is_empty() && !piece.putting)
        {
            true => self.begin(&mut state, put.id),
            false => None,
        };
        self.changed.notify_all();
        drop(state);
        if let Some((answers, answer)) = answers {
            for answered in answers {
                answered(answer.clone());
            }
        }
        if let Some(next) = next {
            Inner::issue(&self, next, Instant::now());
        }
    }

    /// Reads part of piece `id` from the bucket into `into`, asking again
    /// within the volume's patience; what the object does not have reads as
    /// zeroes. Where this worker knows the tag of its writing (`known`), an
    /// object found missing is not yet there: asked again within the
    /// patience, then a failure, never zeroes.
    fn fetch(
        inner: &Arc<Self>,
        id: u64,
        from: u64,
        into: Vec<u8>,
        known: bool,
        first: Instant,
        done: ReadDone,
    ) {
        let key = inner.key(id);
        let by = Instant::now() + inner.settings.request;
        let again = Arc::clone(inner);
        let len = into.len();
        let asked = key.clone();
        // The piece's bytes are after the object's header.
        inner.objects.read(
            &asked,
            HEADER as u64 + from,
            into,
            by,
            Box::new(move |read| match read {
                Ok((mut into, Read::Bytes(got))) => {
                    let got = got.min(len);
                    into[got..].fill(0);
                    done(Ok(into));
                }
                Ok((_, Read::Absent)) if known && first.elapsed() < again.settings.patience => {
                    std::thread::spawn(move || {
                        std::thread::sleep(AGAIN_AFTER);
                        Inner::fetch(&again, id, from, vec![0; len], known, first, done);
                    });
                }
                Ok((_, Read::Absent)) if known => done(Err(BucketError(format!(
                    "{key} is missing though this worker knows a writing of it, and did not come back within the patience"
                )))),
                Ok((mut into, Read::Absent)) => {
                    into.fill(0);
                    done(Ok(into));
                }
                Err(Failure::Late | Failure::Throttled | Failure::Gone(_) | Failure::Unsent(_))
                    if first.elapsed() < again.settings.patience =>
                {
                    std::thread::spawn(move || {
                        std::thread::sleep(AGAIN_AFTER);
                        Inner::fetch(&again, id, from, vec![0; len], known, first, done);
                    });
                }
                Err(failure) => done(Err(BucketError(format!(
                    "the bucket did not give {key}: {failure}"
                )))),
            }),
        );
    }
}

impl Inner {
    /// Waits until nothing asked of the store of the pieces `ids` can land.
    fn settled(&self, ids: &[u64]) {
        while let Some(at) = ids
            .iter()
            .filter_map(|id| self.objects.settled_by(&self.key(*id)))
            .max()
            .filter(|at| *at > Instant::now())
        {
            std::thread::sleep(at.saturating_duration_since(Instant::now()));
        }
    }

    /// Piece `id`'s object whole, its header first, of the writing `tag`
    /// names, and how many of the piece's bytes it holds: none when the
    /// object is another writing now. Without a tag, or where the store
    /// reads on none, whatever writing is there. An object without a header
    /// of this layout is refused: no pool made by an earlier build is read.
    fn fetch_on(inner: &Arc<Self>, id: u64, tag: Option<ETag>, first: Instant, done: OnTagDone) {
        let key = inner.key(id);
        let by = Instant::now() + inner.settings.request;
        let again = Arc::clone(inner);
        let len = HEADER + inner.piece();
        let asked = key.clone();
        let tagged = tag.is_some();
        let asking = tag.clone();
        let answer: ReadAnswer = Box::new(move |read| match read {
            Ok((mut into, Read::Bytes(got))) => {
                let got = got.min(len);
                if !of_layout(&into[..got]) {
                    return done(Err(BucketError(format!(
                        "{key} has no piece header of layout {LAYOUT}: it was not written by a pool of this layout (a pool made by an earlier build, whose objects had none, is not read)"
                    ))));
                }
                into[got..].fill(0);
                done(Ok(Some((into, got - HEADER))));
            }
            // None there: a piece never written, unless its HEAD named a
            // writing, which is gone since.
            Ok((mut into, Read::Absent)) => match tagged {
                true => done(Ok(None)),
                false => {
                    into.fill(0);
                    done(Ok(Some((into, 0))))
                }
            },
            // Another writing than the tag's.
            Err(Failure::Refused) => done(Ok(None)),
            Err(Failure::Denied(_)) if tagged => Inner::fetch_on(&again, id, None, first, done),
            Err(Failure::Late | Failure::Throttled | Failure::Gone(_) | Failure::Unsent(_))
                if first.elapsed() < again.settings.patience =>
            {
                std::thread::spawn(move || {
                    std::thread::sleep(AGAIN_AFTER);
                    Inner::fetch_on(&again, id, tag, first, done);
                });
            }
            Err(failure) => done(Err(BucketError(format!(
                "the bucket did not give {key}: {failure}"
            )))),
        });
        match asking {
            Some(tag) => inner
                .objects
                .read_if(&asked, 0, vec![0; len], tag, by, answer),
            None => inner.objects.read(&asked, 0, vec![0; len], by, answer),
        }
    }
}

impl Inner {
    /// Deletes pieces `ids`, all at once, each asked again within the
    /// volume's patience: answers those the bucket did not delete, and why.
    fn delete_pieces(inner: &Arc<Self>, ids: &[u64]) -> Vec<(u64, Failure)> {
        let (sent, came) = mpsc::channel();
        let first = Instant::now();
        for id in ids {
            Inner::tag_to_delete(inner, *id, first, sent.clone());
        }
        drop(sent);
        came.iter()
            .filter_map(|(id, deleted): (u64, Result<(), Failure>)| {
                deleted.err().map(|why| (id, why))
            })
            .collect()
    }

    /// The tag piece `id` has as its delete is ordered, taken once: every try
    /// of the delete is on it, so none that lands late takes a writing made
    /// after. No object there is a piece deleted already.
    fn tag_to_delete(
        inner: &Arc<Self>,
        id: u64,
        first: Instant,
        sent: mpsc::Sender<(u64, Result<(), Failure>)>,
    ) {
        let key = inner.key(id);
        let by = Instant::now() + inner.settings.request;
        let again = Arc::clone(inner);
        inner.objects.head(
            &key,
            by,
            Box::new(move |head| match head {
                Ok(None) => {
                    let _ = sent.send((id, Ok(())));
                }
                Ok(Some((_, Some(tag)))) => Inner::delete_piece(&again, id, tag, first, sent),
                Ok(Some((_, None))) => {
                    let _ = sent.send((
                        id,
                        Err(Failure::Denied(String::from(
                            "the store gave the piece no tag to delete it on",
                        ))),
                    ));
                }
                Err(Failure::Late | Failure::Throttled | Failure::Gone(_) | Failure::Unsent(_))
                    if first.elapsed() < again.settings.patience =>
                {
                    std::thread::spawn(move || {
                        std::thread::sleep(AGAIN_AFTER);
                        Inner::tag_to_delete(&again, id, first, sent);
                    });
                }
                Err(failure) => {
                    let _ = sent.send((id, Err(failure)));
                }
            }),
        );
    }

    /// Piece `id` deleted if it is still the writing `tag` names: another
    /// writing there now (refused) is not ours to delete, and done too.
    fn delete_piece(
        inner: &Arc<Self>,
        id: u64,
        tag: ETag,
        first: Instant,
        sent: mpsc::Sender<(u64, Result<(), Failure>)>,
    ) {
        let key = inner.key(id);
        let by = Instant::now() + inner.settings.request;
        let again = Arc::clone(inner);
        inner.objects.delete(
            &key,
            Some(tag.clone()),
            by,
            Box::new(move |deleted| match deleted {
                Err(Failure::Late | Failure::Throttled | Failure::Gone(_) | Failure::Unsent(_))
                    if first.elapsed() < again.settings.patience =>
                {
                    std::thread::spawn(move || {
                        std::thread::sleep(AGAIN_AFTER);
                        Inner::delete_piece(&again, id, tag, first, sent);
                    });
                }
                Ok(()) | Err(Failure::Refused) => {
                    let _ = sent.send((id, Ok(())));
                }
                deleted => {
                    let _ = sent.send((id, deleted));
                }
            }),
        );
    }
}

type OnTagDone = Box<dyn FnOnce(Result<Option<(Vec<u8>, usize)>, BucketError>) + Send>;

/// How many times a piece is read again on its tag when it was written
/// again between its HEAD and its GET, before the write that needs it fails.
const FILL_ROUNDS: u32 = 4;

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

#[cfg(test)]
impl BucketPool {
    /// Runs `between` once, the next time a write has held a piece and not
    /// yet taken it.
    fn between_ensure_and_write(&self, between: impl FnOnce() + Send + 'static) {
        *self
            .inner
            .between
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Box::new(between));
    }

    /// Runs `then` once, the next time a write has looked at the bucket for
    /// a piece and not yet held what it read.
    fn while_looked(&self, then: impl FnOnce() + Send + 'static) {
        *self
            .inner
            .while_looked
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Box::new(then));
    }
}
