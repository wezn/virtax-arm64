use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard};
use std::time::{Duration, Instant};

use super::EngineError;
use super::cluster::{AnyLayer, LayerName, PoolName, Segment, Told};
use super::extents::{ExtentMap, Piece, Place};
use super::format::{
    BLOCK, BLOCK_U64, Descriptor, EXTENT_BYTES, Entry, EntryKind, Extent, MAX_ENTRIES, MapHeader,
    Pushed, SegmentKind, data_crc, decode_extents, encode_map, tag,
};
use super::place::{PoolPlace, Stream, flush_all};
use super::shared::Shared;
use super::store::{LayerStore, StoreError};

/// How long the log a follower has not read is kept after it last said how
/// far it read: a move tells it every round, so a move called off or ended
/// stops keeping it this long after.
pub const KEPT_FOR_FOLLOWER: Duration = Duration::from_secs(10);
/// The most segments of the log kept for a follower before the newest
/// checkpoint: a follower further behind reads again from the checkpoint,
/// as one that is not kept for does.
pub const KEPT_FOR_FOLLOWER_MOST: u32 = 8;
/// The most bytes of the log kept for a follower before the newest
/// checkpoint, whatever its segments' size: with the pool's segments larger
/// than [`KEPT_FOR_FOLLOWER_MOST`] of them hold, fewer are kept.
pub const KEPT_FOR_FOLLOWER_BYTES: u64 = 256 << 20;
const MAX_PAYLOAD: u64 = 4 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Live,
    Sealing,
    Sealed,
    Whole,
}

#[derive(Debug)]
pub struct Log {
    pub end: u64,
    pub seq: u64,
    pub phase: Phase,
    pub ends: BTreeMap<u32, u64>,
    /// The segments of the copy's log written since they were last synced,
    /// each with the `seq` of its latest write: a sync takes a segment out
    /// only if no write came to it since the sync began, so that a write
    /// laid while a sync of its segment runs is never left out of the next.
    pub dirty: BTreeMap<u32, u64>,
    pub pushed: u64,
    pub failure: Option<String>,
    pub dropped: bool,
    /// Let go for a switch: the log takes no write, the cleaner moves nothing
    /// and no checkpoint is begun, until it is resumed or given up.
    pub released: bool,
    /// Taken over and held until its machine runs here: released, and the
    /// push thread pushes nothing further either, until it is resumed.
    pub held: bool,
    /// The push thread has nothing left to do and waits: no push, checkpoint
    /// or give-back of it is under way.
    pub quiet: bool,
}

pub struct Layer {
    pub name: LayerName,
    pub tag: u64,
    pub store: Arc<LayerStore>,
    map: RwLock<ExtentMap>,
    log: Mutex<Log>,
    /// The log's tail with no place, as the last append or look left it: for
    /// a look that finds the log held (see `Layer::unplaced_tail_seen`).
    tail_seen: std::sync::atomic::AtomicU64,
    changed: Condvar,
    map_places: Mutex<BTreeMap<u32, PoolPlace>>,
    checkpoints: Mutex<Checkpoints>,
    readers: RwLock<()>,
    given_back: Mutex<BTreeSet<u32>>,
    /// Where a worker following this live layer for a move has read its log
    /// up to, and when it said so: the log from there is kept, not given
    /// back, while that is recent and not far behind (see [`give_back`]).
    kept_for_follower: Mutex<Option<(u64, Instant)>>,
    /// How many times the pool had no free segment and what was kept for a
    /// follower was given back for it.
    kept_given_back_for_room: std::sync::atomic::AtomicU64,
    last_read: std::sync::atomic::AtomicU64,
    written: std::sync::atomic::AtomicU64,
    spent: [std::sync::atomic::AtomicU64; 4],
    throttled: std::sync::atomic::AtomicBool,
    /// Whether the push waits for the pool to grant the log a segment.
    starved: std::sync::atomic::AtomicBool,
    /// The layer's volume is gone from the record: nothing of it is written
    /// to the pool any more, and its push ends where it stands.
    removed: std::sync::atomic::AtomicBool,
    /// How many push threads of the layer have not returned.
    pushes: std::sync::atomic::AtomicUsize,
    /// Whether the last segment the push asked for was refused: the
    /// worker's share of the pool is short. Cleared by the next one granted
    /// that leaves room above the reserve, or by the room granted to a
    /// guest's write that waits.
    short: std::sync::atomic::AtomicBool,
    /// Whether the worker's room is within the band over what it keeps for
    /// what is new (see Engine::look_at_room): the guest's writes wait for
    /// room before grants are refused, so that no tail outruns what the
    /// layer could borrow.
    pub(super) pool_short: std::sync::atomic::AtomicBool,
    /// How many times a look has found the pool short for this layer.
    pub(super) short_spells: std::sync::atomic::AtomicU64,
    /// Segments with no place a guest's append began while the layer saw
    /// the pool short: C keeps this at none.
    guest_begun_while_short: std::sync::atomic::AtomicU64,
    /// Segments with no place the cleaner began while the layer saw the
    /// pool short, moving what it empties.
    cleaner_begun_while_short: std::sync::atomic::AtomicU64,
    /// The bytes the cleaner has copied, since the layer was opened here.
    copied: std::sync::atomic::AtomicU64,
    /// The layer's last decisions about room, for a test that stops to say.
    #[cfg(feature = "testing")]
    traced: Mutex<std::collections::VecDeque<String>>,
    /// Set by a test: how many more copy steps the cleaner takes before it
    /// holds, between two steps, until let go; none, it never holds.
    #[cfg(feature = "testing")]
    pub(super) steps_before_held: Mutex<Option<usize>>,
    /// How many segments with no place yet the guest's writes may begin
    /// before the worker's room is looked at again (Engine::look_at_room):
    /// the band holds between looks, whatever the load. u64::MAX while the
    /// worker does not say its room.
    pub(super) may_begin: std::sync::atomic::AtomicU64,
    /// Segments with no place the guest's writes began since the room was
    /// last looked at: whether the layer is writing.
    pub(super) begun_since_look: std::sync::atomic::AtomicU64,
    /// What the push last needed and the layer would have given back when
    /// it was lent nothing: (needed, would give back). Needing more than it
    /// gives back, it is refused a loan; needing no more, the pool had too
    /// few places to lend. Set at each loan refused, so that it says the
    /// last one as it was, not one from before.
    unlent: Mutex<Option<(u32, u32)>>,
    /// One past the last segment a guest's write waits for room in, or 0.
    room_wanted: std::sync::atomic::AtomicU64,
    /// The log's end when cleaning was last refused for room on its way to
    /// a guest's write ([`Layer::relocate_step`]), else `u64::MAX`.
    cleaning_refused_at: std::sync::atomic::AtomicU64,
    /// The bytes the log takes for the largest write that waits for room,
    /// cleared with `room_wanted`.
    room_needed: std::sync::atomic::AtomicU64,
    /// How many of the guest's writes wait for room: `room_wanted` and
    /// `room_needed` say so while any does, and are cleared by the last one
    /// whose wait ends.
    waiters: std::sync::atomic::AtomicU64,
    /// How many looks the guest's writes that wait for room have taken, all
    /// told: each wakes at most every ROOM_LOOK_EVERY on its own, and on
    /// what changes their room.
    room_looks: std::sync::atomic::AtomicU64,
    /// The log's end when the first of the writes that wait began to wait,
    /// else `u64::MAX`.
    wait_began_at: std::sync::atomic::AtomicU64,
    /// Whether room granted for the writes that wait is being taken (its
    /// header written and made safe): while it is, they do not count as
    /// waiting (see `waiting_for`).
    room_taking: std::sync::atomic::AtomicBool,
    /// The log's end when the layer began to make room at a short pool, for
    /// a write that waits or for a tail lent nothing, else `u64::MAX`: while
    /// it makes room, only the segments below it are victims (see `victim`).
    room_began_at: std::sync::atomic::AtomicU64,
    /// The segments of the log whose cleaning failed, by ordinal: left for
    /// later, until when and with the error it said, so that the next
    /// victim is cleaned meanwhile and a failure is said once.
    set_aside: Mutex<BTreeMap<u32, SetAside>>,
    /// How often a segment set aside was said: for a test.
    set_aside_said: std::sync::atomic::AtomicU64,
    /// When room for a waiting write may be asked again, and the wait after
    /// that while it is refused: doubled up to a second, reset by a grant.
    room_asked: Mutex<(Instant, Duration)>,
    /// When room for a waiting write was last asked for: room coming back
    /// from outside asks again no sooner than ROOM_ASKED_FIRST after it, so a
    /// stream of small returns paces the asks, never storms.
    room_last_asked: Mutex<Option<Instant>>,
    /// Segments lent to the layer at a short pool and not given back yet.
    owed: std::sync::atomic::AtomicU64,
    /// Segments ever lent to the layer here.
    borrowed: std::sync::atomic::AtomicU64,
    /// Of those, lent to a checkpoint for its place.
    borrowed_for_checkpoints: std::sync::atomic::AtomicU64,
    escapes: std::sync::atomic::AtomicU64,
    /// Checkpoint slots written, and of those copies of the newest into the
    /// other slot; and the bytes of both.
    slot_writes: std::sync::atomic::AtomicU64,
    slot_copies: std::sync::atomic::AtomicU64,
    slot_bytes: std::sync::atomic::AtomicU64,
    /// When each write that waits now began to (ms since the epoch), and how
    /// many began then: the oldest is the age a caller is told (see
    /// `waiting_for`). Each is kept by the write's `Stamp`, and gone with it.
    waits_began: Mutex<BTreeMap<u64, u32>>,
    queued: Mutex<Vec<Arc<Queued>>>,
    /// Whether this storage server has known every place of the layer from
    /// its first: it began the layer, was not started again since, and never
    /// let it go to another worker.
    knows_all: std::sync::atomic::AtomicBool,
    /// Every place the layer is made of once it is whole, when this storage
    /// server knows them all.
    whole_places: Mutex<Option<Vec<(PoolName, u64)>>>,
    /// Held for as long as a sync of the copy runs: a sync that finds
    /// nothing left to sync waits for one under way to end, so that what
    /// either took up is on the disk once it answers.
    syncing: Mutex<()>,
    /// Segments of the log filled to their end and not synced yet: synced
    /// in the background (see `Layer::sync_filled`), so that what a freeze
    /// finds unsynced is at most the segment the log ends in.
    filled: Mutex<Vec<u32>>,
    /// How far the log's writeback was begun (see `Layer::write_back`).
    written_back: std::sync::atomic::AtomicU64,
    /// Set for a frozen layer whose end, as its freeze recorded it, neither
    /// this worker's copy nor the pool reaches (a power loss took it before
    /// it was safe): it is never told whole, so no point is ready without
    /// the last of what was written to it.
    short_of_frozen: std::sync::atomic::AtomicBool,
    /// Why this layer can go on here no more, once it cannot: a part of its
    /// copy failed a sync and no longer reads back what was written there.
    /// Nothing more of it is pushed, and the disk refuses every read and
    /// write of it.
    lost: std::sync::OnceLock<String>,
    /// Whether the checkpoints held back by a failed part were said, once.
    checkpoints_held_said: std::sync::atomic::AtomicBool,
    /// Whether this layer's record of the layer it follows (see
    /// [`follows`]) is still to be made safe: done before its push writes
    /// anything to the pool.
    follows_unsafe: std::sync::atomic::AtomicBool,
    /// Held while the link is made safe, by the sync thread or the push.
    follows_making: Mutex<()>,
    /// Held while the record of where the layer ends is written or taken
    /// away: a refused freeze's record, written late by a slow disk, is taken
    /// away once written, and never after a later freeze wrote its own.
    recording: Mutex<()>,
    /// The last freeze refused (see `freeze_begun`), 0 for none: its record,
    /// however late its write begins, is never written.
    freeze_refused: std::sync::atomic::AtomicU64,
    /// How many freezes of the layer were begun: a refused one's record is
    /// taken away only while no later one was begun.
    freezes: std::sync::atomic::AtomicU64,
}

/// A guest's writes that wait for the thread that holds the log to append
/// them with its own, in one batch.
struct Queued {
    writes: Vec<Owned>,
    /// Taken from the queue by a holder of the log, to be appended in its
    /// batch: from then on only that holder appends the writes, and their
    /// owner waits for its answer.
    taken: std::sync::atomic::AtomicBool,
    outcome: Mutex<Option<Outcome>>,
    ready: Condvar,
    /// What says the session the writes were asked for has ended (see
    /// `serving`): the batch they are appended in waits for room no more.
    ended: Option<Arc<std::sync::atomic::AtomicBool>>,
}

impl Queued {
    /// Waits for the holder of the log that took these writes to answer
    /// how their append went.
    fn answer(&self) -> Result<(), AppendError> {
        let outcome = self
            .outcome
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut outcome = self
            .ready
            .wait_while(outcome, |outcome| outcome.is_none())
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        outcome
            .take()
            .map_or(Err(AppendError::Sealed), Outcome::result)
    }
}

/// How an append of a guest's writes went: answered, or taken by another
/// holder of the log, whose answer is waited for.
enum Appending {
    Answered(Result<(), AppendError>),
    Taken(Arc<Queued>),
}

/// The writes a holder of the log took from the queue: each is answered
/// once, by [`Drained::answer`] or, if the holder never comes to it (a
/// panic), as failed when they are let go of, so no owner waits forever.
struct Drained {
    queued: Vec<Arc<Queued>>,
    answered: bool,
}

impl Drained {
    fn answer(&mut self, outcome: &Outcome) {
        self.answered = true;
        for queued in &self.queued {
            *queued
                .outcome
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(outcome.clone());
            queued.ready.notify_all();
        }
    }
}

impl Drop for Drained {
    fn drop(&mut self) {
        if !self.answered {
            self.answer(&Outcome::Failed(
                "the writes appended together with others were not appended".to_owned(),
            ));
        }
    }
}

enum Owned {
    Data { sector: u64, data: Vec<u8> },
    Zero { sector: u64, sectors: u64 },
}

impl Owned {
    fn of(write: &Write<'_>) -> Self {
        match *write {
            Write::Data { sector, data } => Self::Data {
                sector,
                data: data.to_vec(),
            },
            Write::Zero { sector, sectors } => Self::Zero { sector, sectors },
        }
    }

    fn write(&self) -> Write<'_> {
        match self {
            Self::Data { sector, data } => Write::Data {
                sector: *sector,
                data,
            },
            Self::Zero { sector, sectors } => Write::Zero {
                sector: *sector,
                sectors: *sectors,
            },
        }
    }
}

#[derive(Clone)]
enum Outcome {
    Done,
    Sealed,
    Ended,
    Failed(String),
}

impl Outcome {
    fn of(appended: &Result<(), AppendError>) -> Self {
        match appended {
            Ok(()) => Self::Done,
            Err(AppendError::Sealed) => Self::Sealed,
            Err(AppendError::Ended) => Self::Ended,
            Err(error) => Self::Failed(error.to_string()),
        }
    }

    fn result(self) -> Result<(), AppendError> {
        match self {
            Self::Done => Ok(()),
            Self::Sealed => Err(AppendError::Sealed),
            Self::Ended => Err(AppendError::Ended),
            Self::Failed(why) => Err(AppendError::Store(StoreError::Io {
                what: "appending writes together with others".to_owned(),
                source: std::io::Error::other(why),
            })),
        }
    }
}

/// The most a write's data may hold to be appended by another thread with
/// its own: a larger one waits for the log itself.
const QUEUED_MOST: usize = 256 << 10;

/// How long a queued write waits to be appended before it tries for the log
/// itself.
const QUEUED_WAIT: Duration = Duration::from_micros(50);
/// The first wait before room refused a waiting write is asked again.
pub(super) const ROOM_ASKED_FIRST: Duration = Duration::from_millis(50);
/// How often a write that waits for room in the pool is said in the log.
const ROOM_SAID_EVERY: Duration = Duration::from_secs(10);

/// How long a guest's write that waits for room sleeps between its looks,
/// when nothing that changes its room wakes it first.
const ROOM_LOOK_EVERY: Duration = Duration::from_millis(20);

fn now_ms() -> u64 {
    static EPOCH: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    let epoch = *EPOCH.get_or_init(Instant::now);
    u64::try_from(epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// A map of a live layer's log as far as `at`, from which the log is read
/// back instead of from its start.
#[derive(Debug, Clone)]
pub struct Checkpoint {
    pub extents: Vec<Extent>,
    pub at: u64,
    pub seq: u64,
    pub slot: u8,
}

/// The checkpoint a layer's writer last wrote whole: the slot it is in and
/// where its log begins. The next checkpoint goes into the other slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NewestCheckpoint {
    pub slot: u8,
    pub at: u64,
}

/// A released live layer as it is left for another worker: the end of its log
/// and the next batch's sequence, all of it in the pool, its newest
/// checkpoint, and every place of the pool it holds.
#[derive(Debug, Clone)]
pub struct ReleasedLog {
    pub end: u64,
    pub seq: u64,
    pub newest: Option<NewestCheckpoint>,
    pub held: Vec<PoolPlace>,
}

#[derive(Debug, Default)]
struct Checkpoints {
    /// When the newest checkpoint's writing began: the next is written no
    /// sooner than the pools' least time apart.
    begun: Option<Instant>,
    /// A checkpoint is due, or taken and waiting to be written, and held
    /// back for that time: the push's idle look asks again, so that it is
    /// written, never dropped.
    held_back: bool,
    next_slot: u8,
    at: u64,
    replayed_from: u64,
    pending: Option<Snapshot>,
    /// The newest checkpoint written, until it is written into the other
    /// slot too: then both slots begin where it does, and what lies dead
    /// below it goes back, as a single slot's give-back would.
    copy: Option<Snapshot>,
    places: [BTreeMap<u32, PoolPlace>; 2],
    refs: [Option<Refs>; 2],
}

/// The segments of the log a checkpoint's map reaches, and where the
/// checkpoint's log begins.
#[derive(Debug, Clone)]
struct Refs {
    at: u64,
    ordinals: BTreeSet<u32>,
}

#[derive(Debug)]
/// A copy of the layer's map for a checkpoint. The copy is taken a piece at
/// a time while writes go on, so it holds the map as it was at `end`, with
/// some of what was written after `end` and before `safe` already in it:
/// replaying the log from `end` puts every one of those writes in place
/// again, in order. It is written only once the pool has the log up to
/// `safe`, so every place it names is there.
struct Snapshot {
    extents: Vec<Extent>,
    end: u64,
    seq: u64,
    safe: u64,
}

/// How many runs a checkpoint copies of the map while it holds the map's
/// lock: the longest a write waits for a checkpoint.
const SNAPSHOT_PIECE: usize = 2048;

/// How many runs the cleaner looks up in the map while it holds the map's
/// lock.
const CLEAN_LOOKUP_PIECE: usize = 256;

/// The most the cleaner writes again of a layer under the log's lock at once.
const RELOCATE_STEP: u64 = 256 << 10;

/// A guest's write counted among those that wait for room
/// (`Layer::waiters`), from its first look on: dropped on every way out of
/// the wait (it goes on, the layer is sealed, dropped or released, or the
/// thread unwinds), it counts the write out, and the last one out clears
/// what the writes waited for. Made and dropped while the log's lock is
/// held, as `wait_for_room` holds it.
struct Waiting<'a> {
    layer: &'a Layer,
    /// When this write began to wait, among the layer's waits.
    _stamp: Stamp<'a>,
}

impl<'a> Waiting<'a> {
    /// Counts a write in, the log ending at `end`: the first one in keeps
    /// where the wait began, and each re-bases a making of room under way
    /// (see `Layer::rebase_making`).
    fn new(layer: &'a Layer, end: u64) -> Self {
        layer.rebase_making(end, "a write begins to wait");
        if layer
            .waiters
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
            == 0
        {
            layer
                .wait_began_at
                .store(end, std::sync::atomic::Ordering::Release);
        }
        Self {
            layer,
            _stamp: Stamp::new(layer),
        }
    }
}

/// When a guest's write began to wait (for room, or for the log to come
/// within its bound), kept among the layer's `waits_began` from its first
/// look on and taken out on every way out, as it drops: no start outlives
/// its write.
struct Stamp<'a> {
    layer: &'a Layer,
    at: u64,
}

impl<'a> Stamp<'a> {
    fn new(layer: &'a Layer) -> Self {
        let at = now_ms().max(1);
        *layer
            .waits_began
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(at)
            .or_insert(0) += 1;
        Self { layer, at }
    }
}

impl Drop for Stamp<'_> {
    fn drop(&mut self) {
        let mut began = self
            .layer
            .waits_began
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = began.get_mut(&self.at) {
            *count -= 1;
            if *count == 0 {
                began.remove(&self.at);
            }
        }
    }
}

/// Room granted for the writes that wait, being taken: set while it lives,
/// cleared as it drops, however the take ends (see `Layer::waiting_for`).
struct Taking<'a>(&'a Layer);

impl<'a> Taking<'a> {
    fn new(layer: &'a Layer) -> Self {
        layer
            .room_taking
            .store(true, std::sync::atomic::Ordering::Release);
        Self(layer)
    }
}

impl Drop for Taking<'_> {
    fn drop(&mut self) {
        self.0
            .room_taking
            .store(false, std::sync::atomic::Ordering::Release);
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let layer = self.layer;
        if layer
            .waiters
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel)
            == 1
        {
            layer
                .room_wanted
                .store(0, std::sync::atomic::Ordering::Release);
            layer
                .room_needed
                .store(0, std::sync::atomic::Ordering::Release);
            layer
                .wait_began_at
                .store(u64::MAX, std::sync::atomic::Ordering::Release);
        }
    }
}

/// What copying `live` bytes takes in the log: the bytes, and two header
/// blocks for each step of at most [`RELOCATE_STEP`] that carries them.
fn copied_bytes(live: u64) -> u64 {
    live + live.div_ceil(RELOCATE_STEP) * 2 * BLOCK_U64
}

fn copied(layer: &Layer) -> Vec<Extent> {
    let mut all = Vec::new();
    let mut after = 0;
    loop {
        let (piece, next) = layer
            .map
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .extents_from(after, SNAPSHOT_PIECE);
        all.extend(piece);
        match next {
            Some(next) => after = next,
            None => return all,
        }
    }
}

/// What a layer's log holds, and how much of each of its segments a read can
/// still reach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogStats {
    pub end: u64,
    pub pushed: u64,
    pub live: BTreeMap<u32, u64>,
    pub checkpoint: u64,
    pub replayed_from: u64,
    pub given_back: BTreeSet<u32>,
    /// The segments of the log kept for a follower that nothing else keeps:
    /// not counted toward the log's bound.
    pub kept_for_follower: u64,
    /// How many times the pool had no free segment and what was kept for a
    /// follower was given back for it.
    pub kept_given_back_for_room: u64,
    /// Where the newest written checkpoint is; nothing at or after it is
    /// given back.
    pub older_checkpoint: Option<u64>,
    /// The pool's segments that hold the two checkpoints.
    pub checkpoint_segments: u64,
    /// The segments of the log the newest checkpoint reaches that the map
    /// does not.
    pub pinned: BTreeSet<u32>,
    /// How long the push thread spent pushing, writing checkpoints, giving
    /// back and cleaning.
    pub spent: [Duration; 4],
    /// How many of the guest's writes waited the longest a write waits for
    /// the log to come within its bound, and went on over it.
    pub escapes: u64,
    /// Checkpoint slots written so far, the copies among them, and their
    /// bytes.
    pub slot_writes: u64,
    pub slot_copies: u64,
    pub slot_bytes: u64,
    pub throttled: bool,
    /// Whether the last segment the push asked for was refused.
    pub short: bool,
    /// Segments lent at a short pool and not given back yet.
    pub owed: u64,
    /// Segments ever lent to the layer here.
    pub borrowed: u64,
    /// Of those, lent to a checkpoint for its place.
    pub borrowed_for_checkpoints: u64,
    /// Segments of the log the layer holds below what is pushed that its map
    /// no longer reaches: room a checkpoint gives back.
    pub unreached: u64,
    /// One past the last segment a guest's write waits for room in, or 0.
    pub room_wanted: u64,
    /// The bytes the log takes for the largest write that waits for room.
    pub room_needed: u64,
    /// How many of the guest's writes wait for room now.
    pub waiters: u64,
    /// How many looks the guest's writes that waited for room have taken.
    pub room_looks: u64,
    /// Whether the worker's room is within the band over what it keeps.
    pub pool_short: bool,
    /// How many times a look has found the pool short: a spell of being
    /// short is the same while this does not change.
    pub short_spells: u64,
    /// Segments with no place a guest's append began while the layer saw
    /// the pool short.
    pub guest_begun_while_short: u64,
    /// Segments with no place the cleaner began while the layer saw the
    /// pool short.
    pub cleaner_begun_while_short: u64,
    /// The bytes the cleaner has copied, since the layer was opened here.
    pub copied: u64,
    /// Whether the push waits for a segment the pool has none of.
    pub starved: bool,
    /// Segments the log has written into, past what is pushed, that hold
    /// no place in the pool yet: what a loan would be for.
    pub unplaced: u64,
    /// When the oldest of the guest's writes that wait now began to (ms
    /// since the epoch), or 0 when none waits.
    pub waiting_since: u64,
    /// How long until a write that waits for room may ask the pool again,
    /// and the backoff after that ask if it is refused.
    pub room_asked: (Duration, Duration),
    /// Where the making of room under way began, if one is: its victims are
    /// the segments below it.
    pub making_from: Option<u64>,
    /// What the push last needed and the layer would have given back, when
    /// it was lent nothing and waits: refused as needing more than it gives
    /// back, or, needing no more, for want of places in the pool.
    pub unlent: Option<(u32, u32)>,
}

/// A run of the map to move: `sectors` from `sector`, at `from` in the log,
/// read into a buffer at `offset`.
#[derive(Debug, Clone, Copy)]
pub struct Moving {
    pub sector: u64,
    pub sectors: u64,
    pub from: u64,
    pub offset: usize,
}

#[derive(Clone, Copy)]
pub enum Write<'a> {
    Data { sector: u64, data: &'a [u8] },
    Zero { sector: u64, sectors: u64 },
}

struct Batcher<'a> {
    batches: Vec<Vec<Write<'a>>>,
    payload: u64,
    max_payload: u64,
}

impl<'a> Batcher<'a> {
    fn push(&mut self, write: Write<'a>, bytes: u64) {
        let full = self.batches.last().is_some_and(|batch| {
            batch.len() >= MAX_ENTRIES || self.payload + bytes > self.max_payload
        });
        if full {
            self.batches.push(Vec::new());
            self.payload = 0;
        }
        self.payload += bytes;
        if let Some(batch) = self.batches.last_mut() {
            batch.push(write);
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum AppendError {
    #[error("the layer is frozen")]
    Sealed,
    /// The session the write was asked in ended while it waited for room:
    /// it is not appended.
    #[error("the session the write was asked in ended while it waited for room")]
    Ended,
    #[error(transparent)]
    Store(#[from] StoreError),
}

pub struct Replayed {
    pub map: ExtentMap,
    pub end: u64,
    pub seq: u64,
    pub ends: BTreeMap<u32, u64>,
    pub from: u64,
}

/// Tells the pools of `store`'s log that the bytes `map` names below
/// `pushed` are written there: what a read of the layer, or a fetch of it
/// into this worker's copy, reads, so that neither ever takes an object
/// found missing as zeros. Bytes not pushed yet are not in the pool and are
/// left as they are.
fn noted_written(store: &LayerStore, map: &ExtentMap, pushed: u64) {
    let segment = store.segment_size();
    for extent in map.extents() {
        let Some(mut at) = extent.place else {
            continue;
        };
        let end = at
            .saturating_add(extent.sectors.saturating_mul(512))
            .min(pushed);
        while at < end {
            let ordinal = u32::try_from(at / segment).unwrap_or(u32::MAX);
            let within = at % segment;
            let len = (segment - within).min(end - at);
            if let Some(place) = store.place(ordinal) {
                place.pool.written(place.at + within, len);
            }
            at += len;
        }
    }
}

impl Layer {
    pub fn new(name: LayerName, store: Arc<LayerStore>, mut map: ExtentMap, log: Log) -> Arc<Self> {
        // Written back from where the log ends as it is opened: what it
        // holds already is no write of this run.
        let opened_at = log.end;
        map.count_in(store.segment_size());
        noted_written(&store, &map, log.pushed);
        Arc::new(Self {
            tag: tag(name.as_str()),
            name,
            store,
            map: RwLock::new(map),
            log: Mutex::new(log),
            tail_seen: std::sync::atomic::AtomicU64::new(0),
            changed: Condvar::new(),
            map_places: Mutex::new(BTreeMap::new()),
            checkpoints: Mutex::new(Checkpoints::default()),
            readers: RwLock::new(()),
            given_back: Mutex::new(BTreeSet::new()),
            kept_for_follower: Mutex::new(None),
            kept_given_back_for_room: std::sync::atomic::AtomicU64::new(0),
            last_read: std::sync::atomic::AtomicU64::new(now_ms()),
            written: std::sync::atomic::AtomicU64::new(0),
            spent: Default::default(),
            throttled: std::sync::atomic::AtomicBool::new(false),
            starved: std::sync::atomic::AtomicBool::new(false),
            removed: std::sync::atomic::AtomicBool::new(false),
            syncing: Mutex::new(()),
            filled: Mutex::new(Vec::new()),
            written_back: std::sync::atomic::AtomicU64::new(opened_at),
            short_of_frozen: std::sync::atomic::AtomicBool::new(false),
            lost: std::sync::OnceLock::new(),
            checkpoints_held_said: std::sync::atomic::AtomicBool::new(false),
            follows_unsafe: std::sync::atomic::AtomicBool::new(false),
            follows_making: Mutex::new(()),
            recording: Mutex::new(()),
            freeze_refused: std::sync::atomic::AtomicU64::new(0),
            freezes: std::sync::atomic::AtomicU64::new(0),
            pushes: std::sync::atomic::AtomicUsize::new(0),
            short: std::sync::atomic::AtomicBool::new(false),
            pool_short: std::sync::atomic::AtomicBool::new(false),
            short_spells: std::sync::atomic::AtomicU64::new(0),
            guest_begun_while_short: std::sync::atomic::AtomicU64::new(0),
            cleaner_begun_while_short: std::sync::atomic::AtomicU64::new(0),
            copied: std::sync::atomic::AtomicU64::new(0),
            #[cfg(feature = "testing")]
            traced: Mutex::default(),
            #[cfg(feature = "testing")]
            steps_before_held: Mutex::new(None),
            may_begin: std::sync::atomic::AtomicU64::new(u64::MAX),
            begun_since_look: std::sync::atomic::AtomicU64::new(0),
            unlent: Mutex::new(None),
            room_wanted: std::sync::atomic::AtomicU64::new(0),
            cleaning_refused_at: std::sync::atomic::AtomicU64::new(u64::MAX),
            room_needed: std::sync::atomic::AtomicU64::new(0),
            waiters: std::sync::atomic::AtomicU64::new(0),
            room_looks: std::sync::atomic::AtomicU64::new(0),
            wait_began_at: std::sync::atomic::AtomicU64::new(u64::MAX),
            room_taking: std::sync::atomic::AtomicBool::new(false),
            room_began_at: std::sync::atomic::AtomicU64::new(u64::MAX),
            set_aside: Mutex::new(BTreeMap::new()),
            set_aside_said: std::sync::atomic::AtomicU64::new(0),
            room_asked: Mutex::new((Instant::now(), ROOM_ASKED_FIRST)),
            room_last_asked: Mutex::new(None),
            owed: std::sync::atomic::AtomicU64::new(0),
            borrowed: std::sync::atomic::AtomicU64::new(0),
            borrowed_for_checkpoints: std::sync::atomic::AtomicU64::new(0),
            escapes: std::sync::atomic::AtomicU64::new(0),
            slot_writes: std::sync::atomic::AtomicU64::new(0),
            slot_copies: std::sync::atomic::AtomicU64::new(0),
            slot_bytes: std::sync::atomic::AtomicU64::new(0),
            waits_began: Mutex::new(BTreeMap::new()),
            queued: Mutex::new(Vec::new()),
            knows_all: std::sync::atomic::AtomicBool::new(false),
            whole_places: Mutex::new(None),
        })
    }

    /// Says that this storage server began the layer, and so knows every
    /// place it is ever given: only a freeze's new live layer and an import,
    /// never a layer an open finds nothing of, since the view that answered
    /// the open may lag behind places already written for it.
    pub fn began_here(&self) {
        self.knows_all
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Every place of the layer, whole, when this storage server knows them
    /// all: none at all when it does not, never a part of them.
    pub fn whole_places(&self) -> Option<Vec<(PoolName, u64)>> {
        self.whole_places
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Records the places a layer whole in the pool was found to be made of,
    /// by reading the header of every place the cluster has for it.
    pub fn found_whole_at(&self, places: Vec<(PoolName, u64)>) {
        *self
            .whole_places
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(places);
    }

    /// When a read last went into the layer, in milliseconds of this process.
    pub fn last_read(&self) -> u64 {
        self.last_read.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How far the layer's local copies may go: all of a layer that is whole
    /// in the pool, and of a live one the segments wholly pushed. None while
    /// it is sealing or dropped.
    pub fn droppable_to(&self) -> Option<u64> {
        let segment = self.store.segment_size();
        let log = self.log();
        match log.phase {
            _ if log.dropped => None,
            Phase::Whole => Some(log.end.div_ceil(segment).saturating_mul(segment)),
            Phase::Live => Some(log.pushed / segment * segment),
            Phase::Sealing | Phase::Sealed => None,
        }
    }

    /// Lets go of the local copies below `to` (see `droppable_to`) while no
    /// read is in the layer, and answers the files to delete, which the
    /// caller deletes after this, with no lock held.
    pub fn drop_local(&self, to: u64) -> Result<Vec<std::path::PathBuf>, StoreError> {
        let _writing = self
            .readers
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match self.droppable_to() {
            Some(allowed) => self.store.drop_below(to.min(allowed)),
            None => Ok(Vec::new()),
        }
    }

    /// What the push has put of the log where a part of the copy failed a
    /// sync, else 0: below it such a part is read from the pool, which has it
    /// as the machine wrote it.
    pub fn pushed_where_failed(&self) -> u64 {
        match self.store.sync_failed() {
            true => self.log().pushed,
            false => 0,
        }
    }

    /// Where a machine's read of `len` bytes from `at` lies in a part of the
    /// copy whose sync failed that the pool does not have all of yet: the
    /// end the push must reach before the read is read from the pool. None
    /// otherwise, at once and with no lock, unless a sync of the copy failed.
    pub fn awaits_push(&self, at: u64, len: u64) -> Option<u64> {
        if !self.store.failed_in(at, len) {
            return None;
        }
        let end = at + len;
        (self.log().pushed < end).then_some(end)
    }

    /// Waits until the push has put the log through `end`, or `until`: for a
    /// machine's read of a part whose sync failed, which waits holding none
    /// of the layer's read guards (the push's give-back and let-go take them
    /// for writing). Why not, when the layer is lost meanwhile (the push
    /// found the part no longer as written), dropped, or the wait ran out.
    pub fn wait_for_push(&self, end: u64, until: Instant) -> Result<(), NotPushed> {
        let mut log = self.log();
        loop {
            if let Some(why) = self.lost() {
                return Err(NotPushed::Lost(why.to_owned()));
            }
            if log.pushed >= end {
                return Ok(());
            }
            let now = Instant::now();
            if now >= until || log.dropped {
                return Err(NotPushed::Waited);
            }
            log = match self.changed.wait_timeout(log, until - now) {
                Ok((log, _)) => log,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
    }

    /// Held while a read goes from the map to the log, so that no segment it
    /// was sent to is given back under it.
    pub fn reading(&self) -> RwLockReadGuard<'_, ()> {
        self.last_read
            .store(now_ms(), std::sync::atomic::Ordering::Relaxed);
        self.readers
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Appends again at the log's end each run in `runs`, whose bytes lie in
    /// `data` from its offset, for the sectors whose map still sends them to
    /// the run's place: what was written over since is left as it is. Answers
    /// how many bytes it moved. It goes a step of at most [`RELOCATE_STEP`]
    /// bytes at a time, so a guest's write waits behind at most one step.
    /// None when a step was refused for room already on its way to a
    /// guest's write ([`Layer::relocate_step`]): the pass ends there.
    pub fn relocate(
        &self,
        runs: &[Moving],
        data: &[u8],
        copy_for: CopyFor,
    ) -> Result<Option<u64>, AppendError> {
        let mut moved = 0;
        let mut start = 0;
        while start < runs.len() {
            self.held_between_steps();
            // Made for a write that waits, which has landed: no step more.
            if copy_for == CopyFor::AWrite && !self.wants_room() {
                return Ok(Some(moved));
            }
            let mut end = start + 1;
            let mut bytes = runs[start].sectors * 512;
            while end < runs.len() && bytes + runs[end].sectors * 512 <= RELOCATE_STEP {
                bytes += runs[end].sectors * 512;
                end += 1;
            }
            let Some(step) = self.relocate_step(&runs[start..end], data, copy_for)? else {
                return Ok(None);
            };
            moved += step;
            start = end;
        }
        Ok(Some(moved))
    }

    fn relocate_step(
        &self,
        runs: &[Moving],
        data: &[u8],
        copy_for: CopyFor,
    ) -> Result<Option<u64>, AppendError> {
        let mut log = self.log();
        if log.phase != Phase::Live || log.released {
            return Err(AppendError::Sealed);
        }
        let mut pieces = Vec::new();
        let mut writes = Vec::new();
        let mut moved = 0;
        for run in runs {
            pieces.clear();
            self.pieces(run.sector, run.sectors, &mut pieces);
            for piece in &pieces {
                if let Piece::Found {
                    sector: at,
                    sectors: count,
                    place: Place::Data(place),
                } = *piece
                    && place == run.from + (at - run.sector) * 512
                {
                    let offset = run.offset + ((at - run.sector) * 512) as usize;
                    let len = (count * 512) as usize;
                    writes.push(Write::Data {
                        sector: at,
                        data: &data[offset..offset + len],
                    });
                    moved += count * 512;
                }
            }
        }
        if writes.is_empty() {
            return Ok(Some(0));
        }
        // While the pool is short the guest's writes are appended only by
        // their own, which wait for room (Layer::wait_for_room).
        let short = self.is_short();
        let mut drained = match self.throttled.load(std::sync::atomic::Ordering::Acquire) || short {
            true => Drained {
                queued: Vec::new(),
                answered: false,
            },
            false => self.drained(),
        };
        writes.extend(
            drained
                .queued
                .iter()
                .flat_map(|queued| queued.writes.iter().map(Owned::write)),
        );
        if short {
            let (_, begun) = self.reach(&log, &writes);
            // A guest's write waits for room. A segment the cleaner begins
            // takes room, and the one it empties comes back only after a
            // checkpoint its copy makes due again: begun on end, a pool a
            // write takes time to reach would clean and checkpoint on end
            // while the guest waits. So the cleaner begins none while room is
            // already on its way (segments below what is pushed that the map
            // no longer reaches, beyond what repays a loan), nor while the
            // segment the log ends in has room for the waiting write: that
            // room is the write's, and cleaning stops there (see `clean`);
            // nor while the tail's loan is short (more segments with no place
            // than returns): a segment begun would be one more to borrow for,
            // where a copy into room the log holds adds a return and none to
            // borrow for; unless the segment begun would take enough segments,
            // read least first, to make the loan whole with it. A segment it
            // begins leaves room for the write (see `victim`).
            self.trace(|| {
                format!(
                    "copy {moved} begins {begun} at end {} pushed {}: wants {} room_for_write {} on_its_way {} loan_short {} repays {} unlent {:?} needed {}",
                    log.end,
                    log.pushed,
                    self.wants_room(),
                    self.room_for_the_write(&log),
                    self.room_on_its_way(&log),
                    self.loan_short(),
                    self.a_begun_segment_repays(&log),
                    self.unlent_now(),
                    self.room_needed.load(std::sync::atomic::Ordering::Acquire),
                )
            });
            if self.copy_refused_for_the_write(&log, self.needs(&writes)) {
                self.trace(|| "copy refused: it would take the waiting write's room".to_owned());
                return Ok(None);
            }
            if begun > 0 && copy_for == CopyFor::Cleaning {
                self.trace(|| {
                    "copy refused: ordinary cleaning begins no segment at a short pool".to_owned()
                });
                return Ok(None);
            }
            if begun > 0 && self.refuses_to_begin(&log) {
                self.cleaning_refused_at
                    .store(log.end, std::sync::atomic::Ordering::Release);
                return Ok(None);
            }
            self.cleaner_begun_while_short
                .fetch_add(begun, std::sync::atomic::Ordering::AcqRel);
        }
        let appended = self.append_locked(&mut log, &writes);
        drained.answer(&Outcome::of(&appended));
        drop(log);
        self.changed.notify_all();
        if appended.is_ok() {
            self.copied
                .fetch_add(moved, std::sync::atomic::Ordering::AcqRel);
        }
        appended.map(|()| Some(moved))
    }

    /// Whether ordinary cleaning's first step of `step` bytes (its data and
    /// its batch's headers) would begin a segment with no place at a short
    /// pool, which it never does (see `relocate_step`): a pass that would only
    /// be refused reads nothing.
    ///
    /// At a short pool only cleaning for room begins segments, and that is
    /// all a layer needs there: a write that waits, or a tail lent nothing,
    /// is for room. Such a making of room copies each of a fixed set at most
    /// once (see `victim`) and ends: its write landed, its tail lent, or an
    /// honest wait. With the guest writing nothing more, nothing outside a
    /// making of room begins a segment, so nothing opens another: at most one
    /// follows a write. Ordinary cleaning copies only into the end segment's
    /// spare room until the pool is no longer short.
    fn ordinary_begin_refused(&self, step: u64) -> bool {
        if !self.is_short() {
            return false;
        }
        let log = self.log();
        let segment = self.store.segment_size();
        log.end % segment + step > segment
            && self.store.place(self.store.ordinal(log.end) + 1).is_none()
    }

    /// Whether a copy step that appends `step` bytes to the log (its data
    /// and its batches' headers) would take the room the segment the log
    /// ends in holds for a guest's write that waits, where the copy it is part
    /// of is not a plan that makes the tail's loan whole by itself.
    ///
    /// With a write waiting, a copy may take the end segment's room held for
    /// it only as part of a batch that reaches the end alone: copying the
    /// segments below what is pushed, read least first, into the end
    /// segment's room and at most one segment more, beside the write, the
    /// returns and the segments the batch empties pay for every segment the
    /// tail lacks, the one segment the batch and the write begin, and the
    /// next checkpoint's place:
    ///
    ///   returns + emptied ≥ unplaced + begun + checkpoint's place
    ///
    /// A copy is charged its data and each step's batch headers, so the count
    /// holds as the batch runs: each step leaves the room and the batch by
    /// the same bytes, a segment the batch begins moves from `begun` to
    /// `unplaced`, and a victim emptied from `emptied` to `returns`. Derived
    /// from four states, and not to be widened without one like them:
    /// - the spin: whole-segment victims (3.9 MB), the loan whole. Each
    ///   segment begun empties one, and the batch of one never pays for the
    ///   write's spill: 0 + 1 < 1 + 1. Refused. Before this rule it copied on,
    ///   3.9 MB moved to free 3.9 MB, the log walking a segment a cycle and
    ///   the write never landing.
    /// - three segments with no place against two returns, the end segment
    ///   with room for the write, one victim of 2.7 MB: 2 + 1 < 3 + 1.
    ///   Refused: the layer cannot end the write without room from outside,
    ///   and waits, saying so.
    /// - a push that lagged, one segment from outside: three with no place
    ///   against one return, victims of 256 KiB, 1 MiB and 1 MiB that fit
    ///   beside the write: 1 + 3 ≥ 3 + 1. Allowed, and every write ends.
    /// - the quiet layer: no write waits, so nothing is taken; a copy into
    ///   the tail's room is the return its loan lacks (see `victim`).
    ///
    /// The room is the write's only while it waits and the end segment holds
    /// what it needs: once the write lands, the rule is off. So is it once the
    /// end segment lacks the write's room (this answers false at once), until
    /// a segment is begun, where the room is the write's again and the count
    /// is made afresh; the begin rule (`refuses_to_begin`) bounds that to one
    /// segment more for each write that waits. A step carries at most the
    /// headers charged where its pieces fill it; a victim of runs too small to
    /// fill a step can take more than charged, and so a batch allowed at its
    /// first step can be refused half way: the rule is then off for the rest
    /// of that segment, by the same bound. A refused crossing moves nothing,
    /// and a pass's start makes the count on its victim's first step and ends
    /// before reading, so a refused state reads nothing.
    fn copy_refused_for_the_write(&self, log: &Log, step: u64) -> bool {
        if !self.wants_room() || !self.room_for_the_write(log) {
            return false;
        }
        let segment = self.store.segment_size();
        let left = (log.end / segment + 1) * segment - log.end;
        let needed = self.room_needed.load(std::sync::atomic::Ordering::Acquire);
        if left.saturating_sub(step) >= needed {
            return false;
        }
        let returns = self
            .unreached_below(log.pushed)
            .saturating_sub(self.owed.load(std::sync::atomic::Ordering::Acquire));
        let before = self.store.ordinal(log.pushed.min(log.end));
        let mut read: Vec<u64> = self
            .map
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .live()
            .range(..before)
            .map(|(_, bytes)| copied_bytes(*bytes))
            .collect();
        read.sort_unstable();
        let room = (left + segment).saturating_sub(needed);
        let mut batch = 0u64;
        let mut emptied = 0u64;
        for bytes in read {
            if batch + bytes > room {
                break;
            }
            batch += bytes;
            emptied += 1;
        }
        let begun = u64::from(batch + needed > left);
        returns + emptied
            < self.unplaced_in(log) + begun + u64::from(self.checkpoint_room_lacking())
    }

    /// Holds the cleaner between two copy steps while a test says so (see
    /// `steps_before_held`).
    #[cfg(feature = "testing")]
    fn held_between_steps(&self) {
        loop {
            {
                let mut left = self
                    .steps_before_held
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match *left {
                    None => return,
                    Some(0) => {}
                    Some(more) => {
                        *left = Some(more - 1);
                        return;
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    #[cfg(not(feature = "testing"))]
    fn held_between_steps(&self) {}

    /// Keeps what `what` says among the layer's last decisions about room,
    /// for a test: nothing is kept, nor said, in a build for machines.
    #[cfg(feature = "testing")]
    pub(super) fn trace(&self, what: impl FnOnce() -> String) {
        let line = format!("{:?} {}", std::time::SystemTime::now(), what());
        let mut traced = self
            .traced
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if traced.len() >= 300 {
            traced.pop_front();
        }
        traced.push_back(line);
    }

    #[cfg(not(feature = "testing"))]
    pub(super) fn trace(&self, _what: impl FnOnce() -> String) {}

    /// The layer's map's extents: for a test.
    #[cfg(feature = "testing")]
    pub(super) fn map_extents(&self) -> Vec<Extent> {
        self.map
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extents()
    }

    /// The layer's last decisions about room, oldest first.
    #[cfg(feature = "testing")]
    pub(super) fn traced(&self) -> Vec<String> {
        self.traced
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .cloned()
            .collect()
    }

    fn unlent_now(&self) -> Option<(u32, u32)> {
        *self
            .unlent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether room is on its way to a guest's write that waits: the layer
    /// holds segments below what is pushed that its map no longer reaches,
    /// more than repay what it was lent, which a checkpoint and a give-back
    /// free; and only while the tail is wholly placed: that checkpoint is
    /// written once the push reaches the log's end, which a tail with no
    /// place keeps it from.
    fn room_on_its_way(&self, log: &Log) -> bool {
        self.unreached_below(log.pushed) > self.owed.load(std::sync::atomic::Ordering::Acquire)
            && self.unplaced_in(log) == 0
    }

    /// The bytes the log takes for `writes`: theirs and their batches'.
    fn needs(&self, writes: &[Write<'_>]) -> u64 {
        let data: u64 = writes
            .iter()
            .map(|write| match write {
                Write::Data { data, .. } => data.len() as u64,
                Write::Zero { .. } => 0,
            })
            .sum();
        data + self.batches(writes).len() as u64 * 2 * BLOCK_U64
    }

    /// Whether the segment the log ends in has room for the guest's write
    /// that waits for room.
    fn room_for_the_write(&self, log: &Log) -> bool {
        let segment = self.store.segment_size();
        let left = (log.end / segment + 1) * segment - log.end;
        left >= self.room_needed.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Whether a guest's write waits for room the log already has for it,
    /// and the loan its tail waits for lacks nothing (each segment emptied
    /// repays one): no more is cleaned for room until the write takes it.
    fn room_made_for_the_write(&self) -> bool {
        self.wants_room() && !self.loan_short() && self.room_for_the_write(&self.log())
    }

    /// Whether a segment begun to copy into would take enough of the segments
    /// below what is pushed, read least first, to make the tail's loan whole
    /// with it: emptied, each is a return, and the segment begun is one more
    /// to borrow for.
    fn a_begun_segment_repays(&self, log: &Log) -> bool {
        let Some((needed, returns)) = *self
            .unlent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        else {
            return true;
        };
        let segment = self.store.segment_size();
        let room = (log.end / segment + 1) * segment - log.end + segment;
        let before = self.store.ordinal(log.pushed.min(log.end));
        let map = self
            .map
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut read: Vec<u64> = map
            .live()
            .range(..before)
            .map(|(_, bytes)| *bytes)
            .collect();
        drop(map);
        read.sort_unstable();
        let mut taken = 0u64;
        let mut emptied = 0u32;
        for bytes in read {
            if taken + bytes > room {
                break;
            }
            taken += bytes;
            emptied += 1;
        }
        returns + emptied > needed + self.checkpoint_room_lacking()
    }

    /// How many of the layer's two checkpoint slots hold no place for their
    /// first segment yet: the room it takes before its log grows (see
    /// `log_place`), kept for it by the look at the worker's room.
    pub(super) fn checkpoint_places_lacking(&self) -> u64 {
        let held = self.checkpoints();
        (0..2)
            .filter(|slot| !held.places[*slot].contains_key(&0))
            .count() as u64
    }

    /// How many places the layer's next checkpoint lacks in its slot, which a
    /// loan of the tail must leave a return for: one while that slot holds
    /// none (its first is taken only while the pool has room), else none.
    pub(super) fn checkpoint_room_lacking(&self) -> u32 {
        let held = self.checkpoints();
        u32::from(!held.places[usize::from(held.next_slot)].contains_key(&0))
    }

    /// Whether the log's tail has more segments with no place than the
    /// layer gives back, so that no loan is lent it.
    fn loan_short(&self) -> bool {
        self.unlent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some_and(|(needed, returns)| needed > returns)
    }

    /// Whether a pass of cleaning would only be refused again, and need not
    /// read what it would copy: one was refused at the log's end as it is,
    /// and the write that waits has room there still, or room is on its way;
    /// or, with no write waiting, the tail's loan is short still and a
    /// segment begun would not make it whole.
    fn cleaning_waits_for_room(&self) -> bool {
        let log = self.log();
        self.is_short()
            && self
                .cleaning_refused_at
                .load(std::sync::atomic::Ordering::Acquire)
                == log.end
            && self.refuses_to_begin(&log)
    }

    /// Whether the tail is lent nothing while the log is not all pushed: a
    /// layer whose loan lacks returns, with or without a write waiting.
    fn tail_lent_nothing(&self, log: &Log) -> bool {
        self.loan_short() && log.pushed < log.end
    }

    /// Whether, at a short pool, the cleaner begins no segment: while a
    /// guest's write waits, as `relocate_step` says; with none waiting, while
    /// the tail's loan is short and the segment begun would not make it whole.
    fn refuses_to_begin(&self, log: &Log) -> bool {
        match self.wants_room() {
            true => {
                self.room_for_the_write(log)
                    || self.room_on_its_way(log)
                    || (self.loan_short() && !self.a_begun_segment_repays(log))
            }
            false => self.loan_short() && !self.a_begun_segment_repays(log),
        }
    }

    /// Keeps the log from `from` on, not given back, until `until`, for a
    /// worker that follows the layer for a move and has read it up to there.
    pub fn keep_for_follower(&self, from: u64, until: Instant) {
        *self
            .kept_for_follower
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some((from, until));
    }

    /// Keeps nothing for a follower any more; whether something was kept.
    fn keep_nothing_for_follower(&self) -> bool {
        self.kept_for_follower
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .is_some()
    }

    /// The first segment of the log kept for a follower, if one is: it said
    /// where it read up to recently enough (see [`KEPT_FOR_FOLLOWER`]), that
    /// is at most [`KEPT_FOR_FOLLOWER_MOST`] segments and
    /// [`KEPT_FOR_FOLLOWER_BYTES`] before `before`, and the push does not
    /// wait for the pool's room: then nothing is kept for a follower.
    fn kept_from(&self, before: u32) -> Option<u32> {
        if self.starved.load(std::sync::atomic::Ordering::Acquire) || self.is_short() {
            // At a short pool what is kept for a follower goes first.
            if self.keep_nothing_for_follower() {
                self.kept_given_back_for_room
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::info!(layer = %self.name, "the pool is short: the log kept for a follower is given back");
            }
            return None;
        }
        let kept = *self
            .kept_for_follower
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (from, until) = kept?;
        let from = self.store.ordinal(from);
        let most = u32::try_from(KEPT_FOR_FOLLOWER_BYTES / self.store.segment_size().max(1))
            .unwrap_or(u32::MAX)
            .min(KEPT_FOR_FOLLOWER_MOST);
        (Instant::now() < until && before.saturating_sub(from) <= most).then_some(from)
    }

    fn given_back(&self) -> MutexGuard<'_, BTreeSet<u32>> {
        self.given_back
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn checkpoints(&self) -> MutexGuard<'_, Checkpoints> {
        self.checkpoints
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Takes up the checkpoints found for the layer: their segments in the
    /// pool are written again in turn, and the next one goes into the slot
    /// the newest is not in.
    pub fn set_checkpoints(
        &self,
        pooled: &BTreeMap<u32, PoolPlace>,
        newest: Option<&Checkpoint>,
        replayed_from: u64,
    ) {
        self.set_newest_checkpoint(
            pooled,
            newest.map(|checkpoint| NewestCheckpoint {
                slot: checkpoint.slot,
                at: checkpoint.at,
            }),
            replayed_from,
        );
    }

    /// As [`Self::set_checkpoints`], for a newest checkpoint known by where
    /// it is rather than read back.
    pub fn set_newest_checkpoint(
        &self,
        pooled: &BTreeMap<u32, PoolPlace>,
        newest: Option<NewestCheckpoint>,
        replayed_from: u64,
    ) {
        let mut held = self.checkpoints();
        held.places = slots(pooled);
        held.refs = [None, None];
        held.next_slot = newest.map_or(0, |checkpoint| 1 - checkpoint.slot);
        held.at = newest.map_or(0, |checkpoint| checkpoint.at);
        held.replayed_from = replayed_from;
    }

    /// Whether the layer's log takes, or is about to take, more of the pool
    /// than its bound: what the map reaches and a quarter again, the segment
    /// the log's end is in and the one cleaning copies into, and the
    /// checkpoints'. It counts every place the log holds, the dead segments a
    /// checkpoint still reaches among them, and each segment of the unpushed
    /// tail that has no place yet, since the push gives it one, unless the
    /// push is failing or waits for the pool to grant a segment. The guest's
    /// writes wait while it does.
    fn over_bound(&self) -> bool {
        let log = self.log();
        self.over_bound_at(&log)
    }

    fn over_bound_at(&self, log: &Log) -> bool {
        let segment = self.store.segment_size();
        let starved = self.starved.load(std::sync::atomic::Ordering::Acquire);
        let unplaced = match (&log.failure, starved) {
            (None, false) => self.unplaced(log.end, log.pushed),
            (Some(_), _) | (_, true) => 0,
        };
        let held = self.store.places_held() + unplaced;
        let (checkpoints, newest) = {
            let held = self.checkpoints();
            (
                (held.places[0].len() + held.places[1].len()) as u64,
                held.refs
                    .iter()
                    .flatten()
                    .max_by_key(|refs| refs.at)
                    .map(|refs| (refs.at, refs.ordinals.clone())),
            )
        };
        let (reached, live): (u64, BTreeSet<u32>) = {
            let map = self
                .map
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            (
                map.live().values().sum(),
                map.live().keys().copied().collect(),
            )
        };
        let bound = bound_segments(reached, segment, LOG_BOUND_PERCENT);
        let kept = newest.map_or(0, |(at, reached)| {
            self.kept_unreached(self.store.ordinal(at), &live, &reached)
        });
        THROTTLE && held.saturating_sub(kept) > bound + checkpoints
    }

    /// The segments of the log before the newest checkpoint, at `before`,
    /// that are kept for a follower only: the map reaches none of them, and
    /// they would have been given back. They do not count toward the log's
    /// bound, so that keeping them never makes the guest's writes wait.
    /// The newest checkpoint's own segments (`reached`) are never given
    /// back, and are not counted here either.
    fn kept_unreached(&self, before: u32, live: &BTreeSet<u32>, reached: &BTreeSet<u32>) -> u64 {
        let Some(from) = self.kept_from(before) else {
            return 0;
        };
        let given_back = self.given_back().clone();
        (from..before)
            .filter(|ordinal| {
                !live.contains(ordinal)
                    && !reached.contains(ordinal)
                    && !given_back.contains(ordinal)
                    && (self.store.has_ordinal(*ordinal).unwrap_or(true)
                        || self.store.place(*ordinal).is_some())
            })
            .count() as u64
    }

    /// The segments of the log between `pushed` and `end` that have no place
    /// in the pool yet.
    fn unplaced(&self, end: u64, pushed: u64) -> u64 {
        if end <= pushed {
            return 0;
        }
        let first = self.store.ordinal(pushed);
        let last = self.store.ordinal(end - 1);
        u64::from(last - first + 1) - self.store.placed_between(first, last)
    }

    /// Moves the start of a making of room under way to `end`, the log's end
    /// now: what the guest wrote since it began, below `end`, is among its
    /// victims (see `victim`). Done when a write begins to wait, and when the
    /// guest writes while a write waits: a writer that lands and writes over
    /// its fresh data leaves segments past where the making began light, that
    /// a write still waiting could be paid with. Each re-base costs a guest's
    /// write, so with the guest quiet none comes and the making's set stays
    /// fixed; a write's own landing re-bases nothing, so the quiet tail after
    /// a wait copies nothing the wait copied.
    fn rebase_making(&self, end: u64, why: &str) {
        let began = self
            .room_began_at
            .load(std::sync::atomic::Ordering::Acquire);
        if began == u64::MAX || began >= end {
            return;
        }
        if self
            .room_began_at
            .compare_exchange(
                began,
                end,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            )
            .is_ok()
        {
            self.trace(|| format!("making of room re-based from {began} to {end}: {why}"));
        }
    }

    /// Whether a write has waited at least `long` for the log to come within
    /// its bound in the pool, and waits still: not while room granted for it
    /// is being taken, which ends its wait. On a pool whose store asks
    /// checkpoints apart (a zonal bucket), a short pool's room, which
    /// checkpoints give back, comes up to that much later: a write there
    /// waits longer, and is said waiting more often, without being stalled.
    pub fn waiting_for(&self, long: Duration) -> bool {
        if self.room_taking.load(std::sync::atomic::Ordering::Acquire) {
            return false;
        }
        let oldest = self.oldest_wait();
        oldest != 0 && now_ms().saturating_sub(oldest) >= long.as_millis() as u64
    }

    /// When the oldest write that waits now began to (ms since the epoch),
    /// or 0 when none waits.
    fn oldest_wait(&self) -> u64 {
        self.waits_began
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .next()
            .copied()
            .unwrap_or(0)
    }

    fn judge(&self) {
        let over = self.over_bound();
        if self
            .throttled
            .swap(over, std::sync::atomic::Ordering::AcqRel)
            && !over
        {
            self.changed.notify_all();
        }
    }

    fn spend(&self, on: usize, since: Instant) {
        let nanos = u64::try_from(since.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.spent[on].fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn stats(&self) -> LogStats {
        let (end, pushed) = {
            let log = self.log();
            (log.end, log.pushed)
        };
        let live = match self.map.read() {
            Ok(map) => map.live().clone(),
            Err(poisoned) => poisoned.into_inner().live().clone(),
        };
        let (checkpoint, replayed_from, older_checkpoint, checkpoint_segments, pinned) = {
            let held = self.checkpoints();
            let newest = held.refs.iter().flatten().max_by_key(|refs| refs.at);
            let older = newest.map(|refs| refs.at);
            let pinned: BTreeSet<u32> = newest
                .into_iter()
                .flat_map(|refs| refs.ordinals.iter().copied())
                .filter(|ordinal| !live.contains_key(ordinal))
                .collect();
            (
                held.at,
                held.replayed_from,
                older,
                (held.places[0].len() + held.places[1].len()) as u64,
                pinned,
            )
        };
        let kept_for_follower = older_checkpoint.map_or(0, |at| {
            let reaching: BTreeSet<u32> = live.keys().copied().collect();
            let reached: BTreeSet<u32> = {
                let held = self.checkpoints();
                held.refs
                    .iter()
                    .flatten()
                    .max_by_key(|refs| refs.at)
                    .map(|refs| refs.ordinals.clone())
                    .unwrap_or_default()
            };
            self.kept_unreached(self.store.ordinal(at), &reaching, &reached)
        });
        let unreached = {
            let before = self.store.ordinal(pushed);
            self.store
                .placed()
                .into_iter()
                .filter(|placed| *placed < before && !live.contains_key(placed))
                .count() as u64
        };
        let unplaced = self.unplaced_tail();
        LogStats {
            end,
            pushed,
            live,
            checkpoint,
            replayed_from,
            kept_for_follower,
            kept_given_back_for_room: self
                .kept_given_back_for_room
                .load(std::sync::atomic::Ordering::Relaxed),
            given_back: self.given_back().clone(),
            older_checkpoint,
            checkpoint_segments,
            pinned,
            escapes: self.escapes.load(std::sync::atomic::Ordering::Relaxed),
            slot_writes: self.slot_writes.load(std::sync::atomic::Ordering::Relaxed),
            slot_copies: self.slot_copies.load(std::sync::atomic::Ordering::Relaxed),
            slot_bytes: self.slot_bytes.load(std::sync::atomic::Ordering::Relaxed),
            short: self.short.load(std::sync::atomic::Ordering::Acquire),
            owed: self.owed.load(std::sync::atomic::Ordering::Acquire),
            borrowed: self.borrowed.load(std::sync::atomic::Ordering::Acquire),
            borrowed_for_checkpoints: self
                .borrowed_for_checkpoints
                .load(std::sync::atomic::Ordering::Acquire),
            unreached,
            room_wanted: self.room_wanted.load(std::sync::atomic::Ordering::Acquire),
            room_needed: self.room_needed.load(std::sync::atomic::Ordering::Acquire),
            waiters: self.waiters.load(std::sync::atomic::Ordering::Acquire),
            room_looks: self.room_looks.load(std::sync::atomic::Ordering::Acquire),
            pool_short: self.pool_short.load(std::sync::atomic::Ordering::Acquire),
            short_spells: self.short_spells.load(std::sync::atomic::Ordering::Acquire),
            guest_begun_while_short: self
                .guest_begun_while_short
                .load(std::sync::atomic::Ordering::Acquire),
            cleaner_begun_while_short: self
                .cleaner_begun_while_short
                .load(std::sync::atomic::Ordering::Acquire),
            copied: self.copied.load(std::sync::atomic::Ordering::Acquire),
            starved: self.starved.load(std::sync::atomic::Ordering::Acquire),
            unplaced,
            making_from: match self
                .room_began_at
                .load(std::sync::atomic::Ordering::Acquire)
            {
                u64::MAX => None,
                began => Some(began),
            },
            room_asked: {
                let asked = self
                    .room_asked
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                (asked.0.saturating_duration_since(Instant::now()), asked.1)
            },
            waiting_since: self.oldest_wait(),
            unlent: *self
                .unlent
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            throttled: self.throttled.load(std::sync::atomic::Ordering::Relaxed),
            spent: std::array::from_fn(|at| {
                Duration::from_nanos(self.spent[at].load(std::sync::atomic::Ordering::Relaxed))
            }),
        }
    }

    pub fn set_map_places(&self, places: BTreeMap<u32, PoolPlace>) {
        if let Ok(mut held) = self.map_places.lock() {
            *held = places;
        }
    }

    fn log(&self) -> MutexGuard<'_, Log> {
        self.log
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn phase(&self) -> Phase {
        self.log().phase
    }

    pub fn pieces(&self, sector: u64, sectors: u64, out: &mut Vec<Piece>) {
        match self.map.read() {
            Ok(map) => map.pieces(sector, sectors, out),
            Err(poisoned) => poisoned.into_inner().pieces(sector, sectors, out),
        }
    }

    pub fn extents(&self) -> usize {
        self.map.read().map(|map| map.len()).unwrap_or(0)
    }

    /// Whether the layer's map has no extent at all: no sector written,
    /// zeroed or discarded. A map whose lock was poisoned (a thread panicked
    /// while it changed it) is not known to hold nothing, and is answered
    /// as holding something.
    pub fn holds_nothing(&self) -> bool {
        self.map.read().is_ok_and(|map| map.len() == 0)
    }

    /// Appends a guest's writes. When another thread holds the log, small
    /// writes wait to be appended by it, in the same batch as its own and
    /// every other that waits: one hold of the log and one write of the local
    /// segment for all of them.
    pub fn append(&self, writes: &[Write<'_>]) -> Result<(), AppendError> {
        loop {
            match self.append_once(writes) {
                // Batched with a write whose session ended, and so not
                // appended: a write whose own session goes on is appended
                // again.
                Err(AppendError::Ended) if !super::serving::ended() => {}
                appended => return appended,
            }
        }
    }

    fn append_once(&self, writes: &[Write<'_>]) -> Result<(), AppendError> {
        match self.append_or_taken(writes) {
            Appending::Answered(appended) => appended,
            Appending::Taken(mine) => mine.answer(),
        }
    }

    fn append_or_taken(&self, writes: &[Write<'_>]) -> Appending {
        let bytes: usize = writes
            .iter()
            .map(|write| match write {
                Write::Data { data, .. } => data.len(),
                Write::Zero { .. } => 0,
            })
            .sum();
        if bytes > QUEUED_MOST {
            return self.append_leading(self.log(), writes, None);
        }
        let mut mine: Option<Arc<Queued>> = None;
        loop {
            match self.log.try_lock() {
                Ok(log) => return self.append_leading(log, writes, mine),
                Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                    return self.append_leading(poisoned.into_inner(), writes, mine);
                }
                Err(std::sync::TryLockError::WouldBlock) => {}
            }
            let queued = mine.get_or_insert_with(|| {
                let queued = Arc::new(Queued {
                    writes: writes.iter().map(Owned::of).collect(),
                    taken: std::sync::atomic::AtomicBool::new(false),
                    outcome: Mutex::new(None),
                    ready: Condvar::new(),
                    ended: super::serving::current(),
                });
                self.queued
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .push(Arc::clone(&queued));
                queued
            });
            let outcome = queued
                .outcome
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let (mut outcome, _) = queued
                .ready
                .wait_timeout_while(outcome, QUEUED_WAIT, |outcome| outcome.is_none())
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(outcome) = outcome.take() {
                return Appending::Answered(outcome.result());
            }
            drop(outcome);
            // Taken by a holder of the log: its answer is the one to wait
            // for, not the log.
            if queued.taken.load(std::sync::atomic::Ordering::Acquire) {
                return Appending::Taken(Arc::clone(queued));
            }
        }
    }

    /// Takes every write that waits to be appended by whoever holds the log,
    /// with the log held: each is marked taken, so its owner never appends
    /// it too, even while this holder lets go of the log to wait for room.
    fn drained(&self) -> Drained {
        let drained = std::mem::take(
            &mut *self
                .queued
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        for queued in &drained {
            queued
                .taken
                .store(true, std::sync::atomic::Ordering::Release);
        }
        Drained {
            queued: drained,
            answered: false,
        }
    }

    fn append_leading(
        &self,
        mut log: MutexGuard<'_, Log>,
        writes: &[Write<'_>],
        mine: Option<Arc<Queued>>,
    ) -> Appending {
        let started = Instant::now();
        let mut waited = false;
        let mut stamp: Option<Stamp<'_>> = None;
        // A write whose session has ended while it waited behind the bound
        // waits no more, and is not appended, as one that waited for room.
        let mut ended_behind_bound = false;
        while self.throttled.load(std::sync::atomic::Ordering::Acquire)
            && log.phase == Phase::Live
            && !log.dropped
        {
            if super::serving::ended() {
                ended_behind_bound = true;
                break;
            }
            stamp.get_or_insert_with(|| Stamp::new(self));
            waited = true;
            if started.elapsed() > THROTTLE_MOST {
                self.escapes
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::warn!(layer = %self.name, waited = ?started.elapsed(), "a write waited its longest for the log to come within its bound in the pool, and goes on over it");
                crate::metered::waited(started, true);
                waited = false;
                break;
            }
            log = match self.changed.wait_timeout(log, Duration::from_millis(20)) {
                Ok((log, _)) => log,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
        if waited {
            crate::metered::waited(started, false);
        }
        if let Some(mine) = &mine
            && let Some(outcome) = mine
                .outcome
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .take()
        {
            return Appending::Answered(outcome.result());
        }
        // Taken by another holder of the log, which let go of it to wait for
        // room: that holder appends the write, and answers it.
        if let Some(mine) = &mine
            && mine.taken.load(std::sync::atomic::Ordering::Acquire)
        {
            drop(log);
            return Appending::Taken(Arc::clone(mine));
        }
        let mut drained = self.drained();
        let mut all: Vec<Write<'_>> = Vec::new();
        let queued_mine = mine.as_ref().is_some_and(|mine| {
            drained
                .queued
                .iter()
                .any(|queued| Arc::ptr_eq(queued, mine))
        });
        if !queued_mine {
            all.extend_from_slice(writes);
        }
        for queued in &drained.queued {
            all.extend(queued.writes.iter().map(Owned::write));
        }
        // The batch waits for room no more once the session of any write in
        // it has ended: each write whose own session goes on is appended
        // again (see `append`).
        let ends: Vec<_> = super::serving::current()
            .into_iter()
            .chain(
                drained
                    .queued
                    .iter()
                    .filter_map(|queued| queued.ended.clone()),
            )
            .collect();
        let (mut log, saw_short, ended_for_room) = self.wait_for_room(log, &all, &ends);
        let ended = ended_behind_bound || ended_for_room;
        // A write that waited for the bound and then for room waited since
        // the first.
        drop(stamp);
        let others_wait = self.waiters.load(std::sync::atomic::Ordering::Acquire) > 0;
        self.spend_begun(&log, &all, saw_short);
        let appended = if ended {
            Err(AppendError::Ended)
        } else if log.phase == Phase::Live && !log.released {
            let before = log.end;
            let appended = self.append_locked(&mut log, &all);
            if others_wait && appended.is_ok() {
                self.rebase_making(log.end, "the guest wrote while a write waits");
            }
            self.written.fetch_add(
                log.end.saturating_sub(before),
                std::sync::atomic::Ordering::Relaxed,
            );
            if self.store.ordinal(log.end) != self.store.ordinal(before) && self.over_bound_at(&log)
            {
                self.throttled
                    .store(true, std::sync::atomic::Ordering::Release);
            }
            appended
        } else {
            Err(AppendError::Sealed)
        };
        drained.answer(&Outcome::of(&appended));
        drop(log);
        self.changed.notify_all();
        Appending::Answered(appended)
    }

    fn append_locked(&self, log: &mut Log, writes: &[Write<'_>]) -> Result<(), AppendError> {
        for batch in self
            .batches(writes)
            .iter()
            .filter(|batch| !batch.is_empty())
        {
            self.append_batch(log, batch)?;
        }
        self.tail_seen
            .store(self.unplaced_in(log), std::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// The batches `writes` are appended in.
    fn batches<'a>(&self, writes: &[Write<'a>]) -> Vec<Vec<Write<'a>>> {
        let segment = self.store.segment_size();
        let max_payload = MAX_PAYLOAD.min(segment - 2 * BLOCK_U64);
        let mut batcher = Batcher {
            batches: vec![Vec::new()],
            payload: 0,
            max_payload,
        };
        for write in writes {
            match *write {
                Write::Data { sector, data } => {
                    let step = (max_payload / 512 * 512) as usize;
                    for (index, part) in data.chunks(step).enumerate() {
                        let sector = sector + (index * step / 512) as u64;
                        batcher.push(Write::Data { sector, data: part }, part.len() as u64);
                    }
                }
                Write::Zero { sector, sectors } => {
                    let mut done = 0;
                    while done < sectors {
                        let step = (sectors - done).min(u64::from(u32::MAX) / 8 * 8);
                        let zero = Write::Zero {
                            sector: sector + done,
                            sectors: step,
                        };
                        batcher.push(zero, 0);
                        done += step;
                    }
                }
            }
        }
        batcher.batches
    }

    /// Whether the pool is short for this layer: a grant was refused it, or
    /// the worker's room is within the band.
    fn is_short(&self) -> bool {
        self.short.load(std::sync::atomic::Ordering::Acquire)
            || self.pool_short.load(std::sync::atomic::Ordering::Acquire)
    }

    /// The segments of the log the map reaches, below where the local copy
    /// begins, that no place in the pool holds: a log that has lost them.
    pub(super) fn reached_unplaced(&self) -> Vec<u32> {
        let (segment, local_from) = (self.store.segment_size(), self.store.local_from());
        let reached: Vec<u32> = self
            .map
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .live()
            .keys()
            .copied()
            .collect();
        reached
            .into_iter()
            .filter(|ordinal| u64::from(*ordinal) * segment < local_from)
            .filter(|ordinal| self.store.place(*ordinal).is_none())
            .collect()
    }

    /// How many segments of the log below what is pushed the layer holds
    /// that its map no longer reaches: what a checkpoint gives back.
    pub(super) fn unreached_below_pushed(&self) -> u64 {
        let pushed = self.log().pushed;
        self.unreached_below(pushed)
    }

    /// As [`Layer::unreached_below_pushed`], below `pushed`.
    fn unreached_below(&self, pushed: u64) -> u64 {
        let before = self.store.ordinal(pushed);
        let map = self
            .map
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let live = map.live();
        self.store
            .placed()
            .into_iter()
            .filter(|placed| *placed < before && !live.contains_key(placed))
            .count() as u64
    }

    /// Counts as owed, at an open, every segment the layer holds below its
    /// log's end that its map no longer reaches: a loan made before the open
    /// (before a restart, or by the worker it was taken over from) is
    /// repaid by them, and they may not back another until a checkpoint has
    /// given them back.
    pub(super) fn owe_what_it_would_give_back(&self) {
        let unreached = {
            let end = self.store.ordinal(self.log().end);
            let map = self
                .map
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let live = map.live();
            self.store
                .placed()
                .into_iter()
                .filter(|placed| *placed < end && !live.contains_key(placed))
                .count() as u64
        };
        self.owed
            .fetch_max(unreached, std::sync::atomic::Ordering::AcqRel);
    }

    /// Whether a guest's write waits for room the layer holds no place for.
    pub(super) fn wants_room(&self) -> bool {
        self.room_wanted.load(std::sync::atomic::Ordering::Acquire) != 0
    }

    /// Whether the layer takes the guest's writes here, without waiting for
    /// the log: one held is being written to, and so live.
    pub(super) fn is_live_seen(&self) -> bool {
        match self.log.try_lock() {
            Ok(log) => log.phase == Phase::Live && !log.released && !log.dropped,
            Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                let log = poisoned.into_inner();
                log.phase == Phase::Live && !log.released && !log.dropped
            }
            Err(std::sync::TryLockError::WouldBlock) => true,
        }
    }

    /// As [`Layer::unplaced_tail`], without waiting for the log: one held
    /// answers as its last append left it.
    pub(super) fn unplaced_tail_seen(&self) -> u64 {
        match self.log.try_lock() {
            Ok(log) => {
                let tail = self.unplaced_in(&log);
                self.tail_seen
                    .store(tail, std::sync::atomic::Ordering::Release);
                tail
            }
            Err(_) => self.tail_seen.load(std::sync::atomic::Ordering::Acquire),
        }
    }

    /// How many segments the log has written into, past what is pushed, that
    /// hold no place in the pool yet.
    pub(super) fn unplaced_tail(&self) -> u64 {
        let log = self.log();
        self.unplaced_in(&log)
    }

    /// As [`Layer::unplaced_tail`], of `log` as it is held.
    fn unplaced_in(&self, log: &Log) -> u64 {
        // Nothing written past what is pushed: no tail, even in a segment
        // the log has not been given a place for yet.
        if log.phase != Phase::Live || log.released || log.dropped || log.pushed >= log.end {
            return 0;
        }
        let first = self.store.ordinal(log.pushed.min(log.end));
        let last = self
            .store
            .ordinal(log.end.saturating_sub(BLOCK_U64 + 1).max(log.pushed));
        (first..=last)
            .filter(|ordinal| self.store.place(*ordinal).is_none())
            .count() as u64
    }

    /// The last segment the guest's `writes`, appended at the log's end,
    /// would go into with no place in the pool, and how many such segments
    /// they would begin past the one the log ends in: where each batch would
    /// go, as [`Layer::append_batch`] places it.
    fn reach(&self, log: &Log, writes: &[Write<'_>]) -> (Option<u32>, u64) {
        let segment = self.store.segment_size();
        let current = self.store.ordinal(log.end);
        let mut end = log.end;
        let mut unheld = None;
        let mut begun = std::collections::BTreeSet::new();
        for batch in self
            .batches(writes)
            .iter()
            .filter(|batch| !batch.is_empty())
        {
            let data: usize = batch
                .iter()
                .map(|write| match write {
                    Write::Data { data, .. } => data.len(),
                    Write::Zero { .. } => 0,
                })
                .sum();
            let bytes = BLOCK_U64 * (1 + data.div_ceil(BLOCK) as u64);
            if end % segment + bytes > segment {
                end = (end / segment + 1) * segment + BLOCK_U64;
            }
            let ordinal = self.store.ordinal(end);
            if self.store.place(ordinal).is_none() {
                unheld = Some(ordinal);
                if ordinal > current {
                    begun.insert(ordinal);
                }
            }
            end += bytes;
            if end.is_multiple_of(segment) {
                end += BLOCK_U64;
            }
        }
        (unheld, begun.len() as u64)
    }

    /// The last segment the guest's `writes` may not go into yet, if any.
    /// While the pool is short: any the layer holds no place for. Else,
    /// when they would begin a segment with no place and the layer has spent
    /// what it may begin before the worker's room is looked at again. With room, none:
    /// the guest's writes never wait for the pool.
    /// Also answers whether the layer saw the pool short.
    fn guest_waits_through(&self, log: &Log, writes: &[Write<'_>]) -> (Option<u32>, bool) {
        let short = self.is_short();
        let budget = self.may_begin.load(std::sync::atomic::Ordering::Acquire);
        if !short && budget == u64::MAX {
            return (None, short);
        }
        let (unheld, begun) = self.reach(log, writes);
        let through = match short {
            true => unheld,
            // A budget not yet spent lets a write begin what it begins: a
            // write that begins more than is left would else wait at every
            // look for a share it never gets.
            false => unheld.filter(|_| begun > 0 && budget == 0),
        };
        (through, short)
    }

    /// Counts against the layer's budget the segments with no place that
    /// `writes`, about to be appended, begin.
    fn spend_begun(&self, log: &Log, writes: &[Write<'_>], saw_short: bool) {
        let (_, begun) = self.reach(log, writes);
        if saw_short {
            self.guest_begun_while_short
                .fetch_add(begun, std::sync::atomic::Ordering::AcqRel);
        }
        self.begun_since_look
            .fetch_add(begun, std::sync::atomic::Ordering::AcqRel);
        if self.may_begin.load(std::sync::atomic::Ordering::Acquire) == u64::MAX {
            return;
        }
        if begun > 0 {
            let _ = self.may_begin.try_update(
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
                |left| {
                    Some(if left == u64::MAX {
                        left
                    } else {
                        left.saturating_sub(begun)
                    })
                },
            );
        }
    }

    /// Waits, while the pool is short, as long as the guest's `writes` would
    /// reach past what the layer holds in the pool: the unpushed tail stays a
    /// segment or two, and a loan with it. The push asks for room again as
    /// the layer gives some back. The wait is said as the bound's is (the
    /// volume is waiting), and in the log every ROOM_SAID_EVERY. Also answers
    /// whether the layer saw the pool short when the write went on, and
    /// whether it waits no more because the session of one of its writes
    /// ended (any of `ends`, see `serving`): then none is appended.
    fn wait_for_room<'g>(
        &self,
        mut log: MutexGuard<'g, Log>,
        writes: &[Write<'_>],
        ends: &[Arc<std::sync::atomic::AtomicBool>],
    ) -> (MutexGuard<'g, Log>, bool, bool) {
        let mut since: Option<(Instant, Instant)> = None;
        // Counted among the writes that wait from its first look on, and no
        // longer on every way out (see `Waiting`).
        let mut waiting: Option<Waiting<'_>> = None;
        let mut saw_short = false;
        let mut ended = false;
        while log.phase == Phase::Live && !log.dropped && !log.released {
            let (through, short) = self.guest_waits_through(&log, writes);
            saw_short = short;
            let Some(through) = through else {
                break;
            };
            if ends
                .iter()
                .any(|ended| ended.load(std::sync::atomic::Ordering::Acquire))
            {
                ended = true;
                break;
            }
            let (began, said) = since.get_or_insert_with(|| {
                self.trace(|| {
                    format!(
                        "guest waits through {through} needing {} at end {} pushed {} short {short} unlent {:?}",
                        self.needs(writes),
                        log.end,
                        log.pushed,
                        self.unlent_now()
                    )
                });
                let now = Instant::now();
                (now, now)
            });
            let end = log.end;
            waiting.get_or_insert_with(|| Waiting::new(self, end));
            // The largest of the writes that wait, at each look: a write that
            // waits again after a grant cleared it is guarded again. The room
            // guarded for them is the room each needs.
            let needs = self.needs(writes);
            let needed_more = match self.room_wanted.load(std::sync::atomic::Ordering::Acquire) {
                0 => {
                    self.room_needed
                        .swap(needs, std::sync::atomic::Ordering::AcqRel)
                        < needs
                }
                _ => {
                    self.room_needed
                        .fetch_max(needs, std::sync::atomic::Ordering::AcqRel)
                        < needs
                }
            };
            let wanted = u64::from(through) + 1;
            let wanted_more = self
                .room_wanted
                .fetch_max(wanted, std::sync::atomic::Ordering::AcqRel)
                < wanted;
            self.room_looks
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            // The push and the cleaner hear of a wait, and of one that asks
            // for more, at once: they ask for that room. Nothing else is said
            // by a look: the writes that wait beside this one are woken by
            // what gives them room, and by their own time out, never by each
            // other's looks, which would wake them in turn without end.
            if wanted_more || needed_more {
                self.changed.notify_all();
            }
            if said.elapsed() >= ROOM_SAID_EVERY {
                *said = Instant::now();
                tracing::warn!(layer = %self.name, waited_ms = began.elapsed().as_millis(), "a write waits for room in the pool: the worker's share of the pool is short, and the live layer holds no place for where the write would go");
            }
            log = match self.changed.wait_timeout(log, ROOM_LOOK_EVERY) {
                Ok((log, _)) => log,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
        if let Some((began, _)) = since {
            self.trace(|| {
                format!(
                    "guest goes on after {:?} at end {} pushed {} short {saw_short}",
                    began.elapsed(),
                    log.end,
                    log.pushed
                )
            });
        }
        if ended {
            tracing::info!(layer = %self.name, waited_ms = since.map_or(0, |(began, _)| began.elapsed().as_millis()), "a write that waited for room in the pool is not written: the session it was asked in ended");
        } else if let Some((began, _)) = since
            && began.elapsed() >= ROOM_SAID_EVERY
        {
            tracing::info!(layer = %self.name, waited_ms = began.elapsed().as_millis(), "a write that waited for room in the pool is written");
        }
        (log, saw_short, ended)
    }

    fn append_batch(&self, log: &mut Log, writes: &[Write<'_>]) -> Result<(), AppendError> {
        let mut entries = Vec::with_capacity(writes.len());
        let mut data_len = 0usize;
        for write in writes {
            match *write {
                Write::Data { sector, data } => {
                    entries.push(Entry {
                        sector,
                        sectors: (data.len() / 512) as u32,
                        kind: EntryKind::Data {
                            crc: data_crc(data),
                        },
                    });
                    data_len += data.len();
                }
                Write::Zero { sector, sectors } => entries.push(Entry {
                    sector,
                    sectors: sectors as u32,
                    kind: EntryKind::Zero,
                }),
            }
        }
        let payload_blocks = data_len.div_ceil(BLOCK);
        let descriptor = Descriptor {
            tag: self.tag,
            seq: log.seq,
            payload_blocks: payload_blocks as u32,
            entries,
        };
        let mut batch = descriptor.encode().map_err(|error| StoreError::Io {
            what: format!("encoding a batch of layer {}", self.name),
            source: std::io::Error::other(error),
        })?;
        batch.reserve(payload_blocks * BLOCK);
        for write in writes {
            if let Write::Data { data, .. } = write {
                batch.extend_from_slice(data);
            }
        }
        batch.resize((1 + payload_blocks) * BLOCK, 0);
        let segment = self.store.segment_size();
        let bytes = batch.len() as u64;
        if log.end % segment + bytes > segment {
            let ordinal = self.store.ordinal(log.end);
            log.ends.insert(ordinal, log.end);
            self.filled
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(ordinal);
            log.end = (u64::from(ordinal) + 1) * segment + BLOCK_U64;
        }
        let at = log.end;
        self.store.write_local(at, &batch)?;
        {
            let mut map = self
                .map
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut offset = at + BLOCK_U64;
            for write in writes {
                match *write {
                    Write::Data { sector, data } => {
                        map.set(sector, (data.len() / 512) as u64, Place::Data(offset));
                        offset += data.len() as u64;
                    }
                    Write::Zero { sector, sectors } => map.set(sector, sectors, Place::Zero),
                }
            }
        }
        log.end = at + bytes;
        log.seq += 1;
        log.dirty.insert(self.store.ordinal(at), log.seq);
        if log.end.is_multiple_of(segment) {
            log.ends.insert(self.store.ordinal(at), log.end);
            self.filled
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(self.store.ordinal(at));
            log.end += BLOCK_U64;
        }
        Ok(())
    }

    /// Begins the writeback of what the log holds past where it was begun
    /// last, without waiting for it: so that little of the copy is left dirty
    /// for a hold's sync of its small files to write out, on a file system
    /// that writes a file's new data with the next commit of its journal.
    pub fn write_back(&self) {
        let end = self.log().end;
        // Never below where this copy's own log begins, nor into a file the
        // log does not have: a write back makes nothing.
        let from = self
            .written_back
            .swap(end, std::sync::atomic::Ordering::AcqRel)
            .max(self.store.local_from());
        if end <= from {
            return;
        }
        let segment = self.store.segment_size();
        let mut at = from;
        while at < end {
            let ordinal = self.store.ordinal(at);
            let stop = end.min((u64::from(ordinal) + 1) * segment);
            if let Ok(file) = self.store.existing(ordinal) {
                use std::os::fd::AsRawFd as _;
                // SAFETY: a valid fd, a range within its file, and a flag that
                // only begins writeback.
                let _ = unsafe {
                    libc::sync_file_range(
                        file.as_raw_fd(),
                        (at % segment) as libc::off64_t,
                        (stop - at) as libc::off64_t,
                        libc::SYNC_FILE_RANGE_WRITE,
                    )
                };
            }
            at = stop;
        }
    }

    /// Syncs the segments of the copy's log filled since the last time: off
    /// every guest path and every hold (see `filled`). One whose sync fails
    /// stays dirty, for the next sync of the layer.
    pub fn sync_filled(&self) {
        let filled = std::mem::take(
            &mut *self
                .filled
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        if filled.is_empty() {
            return;
        }
        let _syncing = self
            .syncing
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for ordinal in filled {
            let Some(written) = self.log().dirty.get(&ordinal).copied() else {
                continue;
            };
            match self.store.sync(ordinal) {
                Ok(()) => self.synced(ordinal, written),
                Err(error) => {
                    tracing::warn!(layer = %self.name, ordinal, %error, "a filled segment of the log was not synced on this worker's disk; it is synced again with the layer");
                }
            }
        }
    }

    /// Syncs what of the copy's log lies from segment `from` on: the part
    /// the pool does not have yet, at a freeze with the push behind.
    pub fn sync_from(&self, from: u32) -> Result<(), StoreError> {
        let _syncing = self
            .syncing
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let tail: Vec<(u32, u64)> = self
            .log()
            .dirty
            .range(from..)
            .map(|(ordinal, written)| (*ordinal, *written))
            .collect();
        for (ordinal, written) in tail {
            self.store.sync(ordinal)?;
            self.synced(ordinal, written);
        }
        // A part from `from` on whose sync failed, here or in another sync
        // of it, is not made safe whatever this one answered: nothing on this
        // worker's disk speaks for it, and the pool is waited for instead.
        let failed: Vec<u32> = self
            .store
            .failed_parts()
            .into_iter()
            .filter(|ordinal| *ordinal >= from)
            .collect();
        if !failed.is_empty() {
            return Err(StoreError::Io {
                what: format!("syncing layer {} locally from part {from}", self.name),
                source: std::io::Error::other(format!(
                    "parts {failed:?} of the copy failed a sync: they are not made safe here"
                )),
            });
        }
        Ok(())
    }

    /// Segment `ordinal` is synced as it was at its write `written`: it
    /// leaves the dirty segments only if no write came to it since.
    fn synced(&self, ordinal: u32, written: u64) {
        let mut log = self.log();
        if log.dirty.get(&ordinal) == Some(&written) {
            log.dirty.remove(&ordinal);
        }
    }

    pub fn sync(&self) -> Result<(), StoreError> {
        let _syncing = self
            .syncing
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let dirty = std::mem::take(&mut self.log().dirty);
        for ordinal in dirty.keys() {
            if let Err(error) = self.store.sync(*ordinal) {
                // A write since keeps its own, later, mark.
                let mut log = self.log();
                for (ordinal, written) in &dirty {
                    log.dirty.entry(*ordinal).or_insert(*written);
                }
                return Err(error);
            }
        }
        Ok(())
    }

    /// Waits, at most `within`, until the push has the log through `end` in
    /// the pool: whether it has.
    pub fn wait_pushed(&self, end: u64, within: Duration) -> bool {
        let until = Instant::now() + within;
        let mut log = self.log();
        while log.pushed < end {
            let now = Instant::now();
            if now >= until || log.dropped {
                return false;
            }
            log = match self.changed.wait_timeout(log, until - now) {
                Ok((log, _)) => log,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
        true
    }

    /// Takes writes again after a seal whose freeze was refused.
    pub fn unseal(&self) {
        let mut log = self.log();
        if log.phase == Phase::Sealing {
            log.phase = Phase::Live;
        }
        drop(log);
        self.changed.notify_all();
    }

    /// Room came back to the worker from outside this layer: a write that
    /// waits for room asks for it again at once, no sooner than
    /// ROOM_ASKED_FIRST after the last ask, and the push is woken to.
    pub(super) fn room_back(&self) {
        if self.room_wanted.load(std::sync::atomic::Ordering::Acquire) == 0 {
            return;
        }
        let now = Instant::now();
        let earliest = self
            .room_last_asked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .map_or(now, |asked| (asked + ROOM_ASKED_FIRST).max(now));
        *self
            .room_asked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = (earliest, ROOM_ASKED_FIRST);
        self.changed.notify_all();
    }

    /// This frozen layer reaches less than where its freeze recorded it
    /// ends: it is never told whole.
    pub fn short_of_frozen(&self) {
        self.short_of_frozen
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Seals the layer and answers where it ends: the end of its last batch.
    /// A log whose segment was ended early ([`end_failed_tail`]) sits at the
    /// next segment's header with nothing there, and a replay reaches only
    /// the last batch before it, so that is where it ends.
    pub fn seal(&self) -> u64 {
        let mut log = self.log();
        if log.phase == Phase::Live {
            log.phase = Phase::Sealing;
        }
        let segment = self.store.segment_size();
        let tail = self.store.ordinal(log.end);
        match log.end % segment == BLOCK_U64 && tail > 0 {
            true => log
                .ends
                .get(&(tail - 1))
                .copied()
                .filter(|last| !last.is_multiple_of(segment))
                .unwrap_or(log.end),
            false => log.end,
        }
    }

    pub fn sealed(&self) {
        let mut log = self.log();
        if matches!(log.phase, Phase::Live | Phase::Sealing) {
            log.phase = Phase::Sealed;
        }
        drop(log);
        self.changed.notify_all();
    }

    pub fn wake(&self) {
        self.changed.notify_all();
    }

    /// The layer's volume is gone from the record: the guest's writes and the
    /// cleaner end as for a drop, and its push ends before it writes anything
    /// more to the pool.
    pub fn removed(&self) {
        let _recording = self
            .recording
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.removed
            .store(true, std::sync::atomic::Ordering::Release);
        self.log().dropped = true;
        self.changed.notify_all();
    }

    pub fn is_removed(&self) -> bool {
        self.removed.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Waits at most `within` for the layer to change.
    pub fn wait_changed(&self, within: Duration) {
        let log = self.log();
        let _ = self.changed.wait_timeout(log, within);
    }

    /// A push thread of the layer is about to start.
    pub fn push_began(&self) {
        self.pushes
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    /// A push thread counted as about to start did not start.
    pub fn push_never_began(&self) {
        self.pushes
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        self.changed.notify_all();
    }

    /// Whether every push thread of the layer has returned: no write of it
    /// is on its way to a block pool.
    pub fn pushes_ended(&self) -> bool {
        self.pushes.load(std::sync::atomic::Ordering::Acquire) == 0
    }

    /// Every place the layer holds: its log's segments, both checkpoint
    /// slots' places and its map's. Those kept for a follower are among the
    /// log's segments (a give-back passes them by), and a place lent is set
    /// in the log's or a slot's: none is left out at a let-go. A segment
    /// already given back whose put is still on its way is the engine's, not
    /// the layer's (see `Shared::keep_for_later`).
    pub fn every_place(&self) -> Vec<PoolPlace> {
        let mut places = self.store.places();
        places.extend(
            self.checkpoints()
                .places
                .iter()
                .flat_map(|slot| slot.values().cloned()),
        );
        if let Ok(map) = self.map_places.lock() {
            places.extend(map.values().cloned());
        }
        places
    }

    pub fn dropped(&self) {
        // Under the recording lock: a record of the copy being written now
        // is written before the layer is dropped, and none is begun after.
        let _recording = self
            .recording
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.log().dropped = true;
        self.changed.notify_all();
        // Another worker may write its places from here: what the pool keeps
        // of them here (copies, a grant's fresh pieces not written yet) is
        // let go of, so that if the layer comes back it reads them as they
        // are then.
        let segment = self.store.segment_size();
        for place in self.store.places() {
            place.pool.forget(place.at, segment);
        }
    }

    /// Lets the live layer go for a switch, still live, and waits until the
    /// pool has its log through its end and its push thread is quiet: from
    /// then on nothing of it changes here until it is resumed. A layer not
    /// let go by `until` is resumed, and answers none.
    pub fn release(&self, until: Instant) -> Option<ReleasedLog> {
        {
            let mut log = self.log();
            if log.phase != Phase::Live || log.dropped {
                return None;
            }
            log.released = true;
            log.quiet = false;
        }
        self.knows_all
            .store(false, std::sync::atomic::Ordering::Release);
        self.changed.notify_all();
        let mut log = self.log();
        loop {
            if log.dropped {
                return None;
            }
            if log.pushed >= log.end && log.quiet {
                break;
            }
            let now = Instant::now();
            if now >= until {
                log.released = false;
                drop(log);
                self.changed.notify_all();
                return None;
            }
            log = match self.changed.wait_timeout(log, until - now) {
                Ok((log, _)) => log,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
        let (end, seq) = (log.end, log.seq);
        drop(log);
        let checkpoints = self.checkpoints();
        let newest = (checkpoints.at > 0).then(|| NewestCheckpoint {
            slot: 1 - checkpoints.next_slot,
            at: checkpoints.at,
        });
        let mut held: Vec<PoolPlace> = self.store.places();
        held.extend(
            checkpoints
                .places
                .iter()
                .flat_map(|slot| slot.values().cloned()),
        );
        Some(ReleasedLog {
            end,
            seq,
            newest,
            held,
        })
    }

    /// Holds a layer taken over as released: it takes no write, is not
    /// cleaned and gives nothing back until it is resumed.
    pub fn hold_released(&self) {
        {
            let mut log = self.log();
            log.released = true;
            log.held = true;
        }
        self.changed.notify_all();
    }

    /// Tells the pools that the parts of this layer's log places wholly past
    /// its log's end, their headers apart, hold nothing of this life: a
    /// released layer taken back by the worker it came from, which no one
    /// wrote since.
    pub fn unwritten_past_end(&self) {
        let end = self.log().end;
        self.unwritten_past(end);
    }

    /// Tells the pools that the parts of this layer's log places wholly past
    /// what its push has pushed, their headers apart, hold nothing of this
    /// life: the layer opened for writing, before its push begins. What
    /// lies there is an earlier life's, a deposed writer's, or this life's
    /// pushed again from the local copy from its first byte; none is read as
    /// the layer's.
    pub fn unwritten_past_pushed(&self) {
        let pushed = self.log().pushed;
        self.unwritten_past(pushed);
    }

    /// Tells the pools that what lies past `boundary` in this layer's log
    /// places, a segment's header block apart, holds nothing of this life. A
    /// bucket that keeps nothing of those places would otherwise read what an
    /// earlier life left there as this one's and write over it in place; told
    /// so, it writes there as on a fresh place, over an earlier life only on
    /// the record's word. The piece holding the boundary keeps what it has.
    fn unwritten_past(&self, boundary: u64) {
        let segment = self.store.segment_size();
        let tail = self.store.ordinal(boundary);
        // Every place past it, a segment not placed between them passed
        // over: room placed ahead of one the log has not reached yet.
        for (ordinal, place) in self.store.placed_from(tail) {
            // A segment's first block is its header, written once at the
            // grant and never by the push: it is this life's, and kept.
            let from = match ordinal == tail {
                true => (boundary % segment).max(BLOCK_U64),
                false => BLOCK_U64,
            };
            if from < segment {
                place.pool.unwritten(place.at + from, segment - from);
            }
        }
    }

    /// Lets a released layer take writes again, clean and checkpoint.
    pub fn resume(&self) {
        {
            let mut log = self.log();
            log.released = false;
            log.held = false;
        }
        self.changed.notify_all();
    }

    pub fn is_released(&self) -> bool {
        self.log().released
    }

    pub fn is_dropped(&self) -> bool {
        self.log().dropped
    }

    /// Whether the layer was taken over and is held until its machine runs
    /// here.
    pub fn is_held(&self) -> bool {
        self.log().held
    }

    /// Waits at most `within` while the layer is released and not dropped:
    /// answers as soon as it is resumed or given up.
    pub fn wait_released(&self, within: Duration) {
        let until = Instant::now() + within;
        let mut log = self.log();
        while log.released && !log.dropped {
            let now = Instant::now();
            if now >= until {
                return;
            }
            log = match self.changed.wait_timeout(log, until - now) {
                Ok((log, _)) => log,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
    }

    pub fn settled(&self, until: Instant) -> bool {
        let mut log = self.log();
        loop {
            let done = match log.phase {
                Phase::Live => log.pushed >= log.end,
                Phase::Sealing | Phase::Sealed => false,
                Phase::Whole => true,
            };
            if done {
                return true;
            }
            let now = Instant::now();
            if now >= until {
                return false;
            }
            log = match self.changed.wait_timeout(log, until - now) {
                Ok((log, _)) => log,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
    }

    /// Waits until `until` for the log to be in the pool as far as `mark`,
    /// or the layer to be whole: what is written past the mark is not
    /// waited for. Answers whether it is.
    pub fn settled_to(&self, mark: u64, until: Instant) -> bool {
        let mut log = self.log();
        loop {
            // A layer dropped since the mark (given up for a switch, its
            // log the next holder's) has nothing more to push here.
            if log.phase == Phase::Whole || log.dropped || log.pushed >= mark {
                return true;
            }
            let now = Instant::now();
            if now >= until {
                return false;
            }
            log = match self.changed.wait_timeout(log, until - now) {
                Ok((log, _)) => log,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
    }

    pub fn unpushed(&self) -> u64 {
        let log = self.log();
        log.end.saturating_sub(log.pushed)
    }

    /// How far the pool has the log, and the log's end.
    pub fn pushed_and_end(&self) -> (u64, u64) {
        let log = self.log();
        (log.pushed, log.end)
    }

    /// The sequence of the next batch of the log.
    pub fn next_seq(&self) -> u64 {
        self.log().seq
    }

    pub fn written(&self) -> bool {
        self.log().end > BLOCK_U64
    }

    pub fn in_the_pool(&self) -> bool {
        let log = self.log();
        match log.phase {
            Phase::Live => log.pushed >= log.end,
            Phase::Sealing | Phase::Sealed => false,
            Phase::Whole => true,
        }
    }

    pub fn failure(&self) -> Option<String> {
        self.log().failure.clone()
    }

    /// Why this layer can go on here no more; none while it can.
    pub fn lost(&self) -> Option<&str> {
        self.lost.get().map(String::as_str)
    }
}

/// Where a replay reads a layer's log: this worker's store, or the pool's
/// places of a layer another worker writes.
pub trait LogBytes {
    fn has(&self, ordinal: u32) -> Result<bool, StoreError>;
    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), StoreError>;
    /// Reads the payload of a batch whose descriptor read back whole: where
    /// a reader may read on ahead, as more batches likely follow.
    fn read_payload(&self, at: u64, into: &mut [u8]) -> Result<(), StoreError> {
        self.read(at, into)
    }
    /// Whether `len` bytes at `at` lie wholly in what the log's part there
    /// holds: false where the part ends before them, as a part made and not
    /// yet given its size, or cut short, does when its server ended.
    fn reads_whole(&self, _at: u64, _len: u64) -> Result<bool, StoreError> {
        Ok(true)
    }
}

impl LogBytes for Arc<LayerStore> {
    fn has(&self, ordinal: u32) -> Result<bool, StoreError> {
        self.has_ordinal(ordinal)
    }

    fn reads_whole(&self, at: u64, len: u64) -> Result<bool, StoreError> {
        self.holds_locally(at, len)
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), StoreError> {
        LayerStore::read(self, at, into)
    }
}

/// Why a replay bounded by what the pool has stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stopped {
    /// It read every batch up to the bound.
    Caught,
    /// It needs segment `ordinal` of the log, which it has no place for.
    Lacks(u32),
    /// Before the bound, at `at`, the log holds no batch of this layer that
    /// reads back whole: what it read is not the layer's log any more.
    Broken(u64),
}

enum Batch {
    Whole(Descriptor),
    Unpushed,
    Torn,
    Absent,
    /// The part of the log ends before what would be read next: made and
    /// not yet sized, or cut short, when its server ended.
    Short,
}

/// A replay of a layer's log that can be taken further as the log grows.
pub struct Replay {
    pub map: ExtentMap,
    pub at: u64,
    pub seq: u64,
    pub ends: BTreeMap<u32, u64>,
    pub from: u64,
    /// Whether the read back ended at a part of the log that ends early.
    pub ended_short: bool,
    tag: u64,
    segment: u64,
}

impl Replay {
    pub fn starting(layer_tag: u64, segment: u64, from: Option<&Checkpoint>) -> Self {
        let (map, at, seq) = match from {
            Some(checkpoint) => (
                ExtentMap::from_extents(&checkpoint.extents),
                checkpoint.at,
                checkpoint.seq,
            ),
            None => (ExtentMap::default(), BLOCK_U64, 0),
        };
        Self {
            map,
            at,
            seq,
            ends: BTreeMap::new(),
            from: at,
            ended_short: false,
            tag: layer_tag,
            segment,
        }
    }

    fn ordinal(&self, at: u64) -> u32 {
        u32::try_from(at / self.segment).unwrap_or(u32::MAX)
    }

    fn batch(&self, log: &dyn LogBytes, through: Option<u64>) -> Result<Batch, StoreError> {
        if !log.has(self.ordinal(self.at))? {
            return Ok(Batch::Absent);
        }
        // A part that ends before a descriptor holds none: the log's end.
        if !log.reads_whole(self.at, BLOCK_U64)? {
            return Ok(Batch::Short);
        }
        let mut block = vec![0; BLOCK];
        log.read(self.at, &mut block)?;
        let descriptor = match Descriptor::decode(&block) {
            Ok(descriptor)
                if descriptor.tag == self.tag
                    && descriptor.seq == self.seq
                    && self.at % self.segment + descriptor.bytes() <= self.segment =>
            {
                descriptor
            }
            _ => return Ok(Batch::Absent),
        };
        if through.is_some_and(|through| self.at + descriptor.bytes() > through) {
            return Ok(Batch::Unpushed);
        }
        let mut payload = vec![0; descriptor.payload_blocks as usize * BLOCK];
        // A batch whose payload goes past the part's end was cut short. One
        // with no payload is whole once its descriptor reads: nothing past
        // it is read.
        if !payload.is_empty() {
            if !log.reads_whole(self.at + BLOCK_U64, payload.len() as u64)? {
                return Ok(Batch::Short);
            }
            log.read_payload(self.at + BLOCK_U64, &mut payload)?;
        }
        let mut offset = 0usize;
        let sound = descriptor.entries.iter().all(|entry| match entry.kind {
            EntryKind::Data { crc } => {
                let len = entry.sectors as usize * 512;
                let fits = offset + len <= payload.len();
                let good = fits && data_crc(&payload[offset..offset + len]) == crc;
                offset += len;
                good
            }
            EntryKind::Zero => true,
        });
        Ok(match sound {
            true => Batch::Whole(descriptor),
            false => Batch::Torn,
        })
    }

    fn apply(&mut self, descriptor: &Descriptor) {
        let mut offset = self.at + BLOCK_U64;
        for entry in &descriptor.entries {
            let sectors = u64::from(entry.sectors);
            match entry.kind {
                EntryKind::Data { .. } => {
                    self.map.set(entry.sector, sectors, Place::Data(offset));
                    offset += sectors * 512;
                }
                EntryKind::Zero => self.map.set(entry.sector, sectors, Place::Zero),
            }
        }
        self.at += descriptor.bytes();
        self.seq += 1;
        if self.at.is_multiple_of(self.segment) {
            self.ends.insert(self.ordinal(self.at - 1), self.at);
            self.at += BLOCK_U64;
        }
    }

    /// Reads on while the log holds batches that read back whole: up to where
    /// its writer stopped, which it finds by a batch missing in a segment and
    /// in the next.
    pub fn through_end(&mut self, log: &dyn LogBytes) -> Result<(), StoreError> {
        let mut turned = false;
        let mut short = false;
        loop {
            match self.batch(log, None)? {
                Batch::Whole(descriptor) => {
                    self.apply(&descriptor);
                    turned = false;
                    short = false;
                }
                missed @ (Batch::Unpushed | Batch::Torn | Batch::Absent | Batch::Short)
                    if turned =>
                {
                    let ordinal = self.ordinal(self.at) - 1;
                    self.at = self.ends.remove(&ordinal).unwrap_or(self.at);
                    self.ended_short = short || matches!(missed, Batch::Short);
                    return Ok(());
                }
                missed @ (Batch::Unpushed | Batch::Torn | Batch::Absent | Batch::Short) => {
                    short = matches!(missed, Batch::Short);
                    let ordinal = self.ordinal(self.at);
                    self.ends.insert(ordinal, self.at);
                    self.at = (u64::from(ordinal) + 1) * self.segment + BLOCK_U64;
                    turned = true;
                }
            }
        }
    }

    /// Reads on up to `through`, the end of what the pool has of a log another
    /// worker writes, and never past it.
    pub fn up_to(&mut self, log: &dyn LogBytes, through: u64) -> Result<Stopped, StoreError> {
        loop {
            if self.at >= through || self.at + BLOCK_U64 > through {
                return Ok(Stopped::Caught);
            }
            let ordinal = self.ordinal(self.at);
            if !log.has(ordinal)? {
                return Ok(Stopped::Lacks(ordinal));
            }
            match self.batch(log, Some(through))? {
                Batch::Whole(descriptor) => self.apply(&descriptor),
                Batch::Unpushed => return Ok(Stopped::Caught),
                Batch::Torn => return Ok(Stopped::Broken(self.at)),
                Batch::Absent | Batch::Short => {
                    let next = (u64::from(ordinal) + 1) * self.segment + BLOCK_U64;
                    if through < next {
                        return Ok(Stopped::Broken(self.at));
                    }
                    self.ends.insert(ordinal, self.at);
                    self.at = next;
                }
            }
        }
    }

    /// The first of `ordinals` past the segment this replay ended in whose
    /// first batch is this layer's, at or past the sequence the replay would
    /// read next: a log that goes on past where it read back to. A place
    /// asked for ahead (its header alone), another layer's bytes, or an
    /// earlier batch of this layer is none of that.
    pub fn later_batch(
        &self,
        log: &dyn LogBytes,
        ordinals: impl IntoIterator<Item = u32>,
    ) -> Result<Option<(u32, u64)>, StoreError> {
        let ended = self.ordinal(self.at);
        for ordinal in ordinals {
            if ordinal <= ended || !log.has(ordinal)? {
                continue;
            }
            let at = u64::from(ordinal) * self.segment + BLOCK_U64;
            if !log.reads_whole(at, BLOCK_U64)? {
                continue;
            }
            let mut block = vec![0; BLOCK];
            log.read(at, &mut block)?;
            if let Ok(descriptor) = Descriptor::decode(&block)
                && descriptor.tag == self.tag
                && descriptor.seq >= self.seq
            {
                return Ok(Some((ordinal, descriptor.seq)));
            }
        }
        Ok(None)
    }

    /// Whether `log` has a batch that reads back whole where this replay
    /// would read on: at its end, or first in the segment after, where a
    /// segment's batches ended there.
    pub fn goes_on_in(&self, log: &dyn LogBytes) -> Result<bool, StoreError> {
        let mut probe = Self {
            map: ExtentMap::default(),
            at: self.at,
            seq: self.seq,
            ends: BTreeMap::new(),
            from: self.at,
            ended_short: false,
            tag: self.tag,
            segment: self.segment,
        };
        if matches!(probe.batch(log, None)?, Batch::Whole(_)) {
            return Ok(true);
        }
        probe.at = (u64::from(probe.ordinal(probe.at)) + 1) * probe.segment + BLOCK_U64;
        Ok(matches!(probe.batch(log, None)?, Batch::Whole(_)))
    }

    pub fn replayed(self) -> Replayed {
        Replayed {
            map: self.map,
            end: self.at,
            seq: self.seq,
            ends: self.ends,
            from: self.from,
        }
    }
}

/// The layer's log replayed from `from` through its end, and the first of `ordinals` past where it ended that holds a
/// later batch of the layer (see [`Replay::later_batch`]).
pub fn replay_seeing_past(
    store: &Arc<LayerStore>,
    layer_tag: u64,
    from: Option<&Checkpoint>,
    ordinals: impl IntoIterator<Item = u32>,
) -> Result<(Replayed, Option<(u32, u64)>), StoreError> {
    let mut replay = Replay::starting(layer_tag, store.segment_size(), from);
    replay.through_end(store)?;
    let later = replay.later_batch(store, ordinals)?;
    Ok((replay.replayed(), later))
}

fn slots(pooled: &BTreeMap<u32, PoolPlace>) -> [BTreeMap<u32, PoolPlace>; 2] {
    let mut slots = [BTreeMap::new(), BTreeMap::new()];
    for (ordinal, place) in pooled {
        slots[(ordinal % 2) as usize].insert(ordinal / 2, place.clone());
    }
    slots
}

fn local_slot(dir: &Path, slot: u8) -> std::path::PathBuf {
    dir.join(format!("checkpoint-{slot}"))
}

/// The checkpoint in a slot whose stream can hold `held` bytes: none where
/// it is not whole there, and damaged where its map claims a length no
/// stream can have.
fn decoded(
    layer_tag: u64,
    slot: u8,
    held: u64,
    read: impl Fn(u64, &mut [u8]) -> Result<Option<()>, EngineError>,
) -> Result<Option<Checkpoint>, EngineError> {
    let mut head = vec![0; BLOCK];
    if read(0, &mut head)?.is_none() {
        return Ok(None);
    }
    let Ok(header) = MapHeader::decode(&head) else {
        return Ok(None);
    };
    if header.tag != layer_tag || header.log_end < BLOCK_U64 {
        return Ok(None);
    }
    if header.body_bytes().is_none() {
        return Err(EngineError::Damaged(format!(
            "its checkpoint in slot {slot} claims {} extents, more than any map holds",
            header.extents
        )));
    }
    let Some(len) = header.body_within(held) else {
        return Ok(None);
    };
    let mut body = vec![0; len];
    // A head of this layer whose body does not read back whole (a checkpoint
    // cut before its last piece was made safe): no checkpoint here, and the
    // other slot is read, as two slots are kept for.
    let not_whole = || {
        tracing::warn!(
            slot,
            at = header.log_end,
            "a checkpoint slot's head names a body that does not read back whole: no checkpoint is taken from it, and the other slot is read"
        );
        Ok(None)
    };
    if read(BLOCK_U64, &mut body)?.is_none() {
        return not_whole();
    }
    let Ok(extents) = decode_extents(&header, &body) else {
        return not_whole();
    };
    Ok(Some(Checkpoint {
        extents,
        at: header.log_end,
        seq: header.next_seq,
        slot,
    }))
}

/// Reads `into` at `from` of a checkpoint stream held in `places`: none
/// where the stream has no place there (a slot not whole), and the pool's
/// failure as a failure, never as a slot with nothing in it.
fn read_slot(
    layout: Stream,
    places: &BTreeMap<u32, PoolPlace>,
    from: u64,
    into: &mut [u8],
) -> Result<Option<()>, EngineError> {
    match layout.read(places, from, into) {
        Ok(()) => Ok(Some(())),
        Err(EngineError::Invalid(_)) => Ok(None),
        Err(failure) => Err(failure),
    }
}

/// A checkpoint slot of a layer that held two places or more for one of its
/// segments, settled by its writer: the places, and the one taken for each
/// segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settled {
    pub slot: u8,
    pub places: Vec<(PoolName, u64)>,
    pub took: Vec<(PoolName, u64)>,
    /// The sequence of the checkpoint read whole from what was taken; none
    /// when no choice read whole, and the other slot's checkpoint is the
    /// newest.
    pub seq: Option<u64>,
}

/// The most ways a slot with two places for its segments is read: a slot of
/// that many choices is refused, not guessed at.
const SETTLE_MOST: usize = 16;

/// Settles each checkpoint slot of `found` that holds two places or more for
/// one of its segments (`Found::checkpoint_twice`), as only the layer's
/// writer does, at its open or take-over: the slot is read with each choice
/// of places, and the choice whose stream reads back whole (every place of
/// it, its checksum good) with the higher sequence is the slot's. Two that
/// read whole with the same sequence are refused, naming the places: nothing
/// shows which the layer wrote last. When no choice reads whole, the slot
/// keeps for each segment its place lowest in the pool, to be written over
/// by its next checkpoint, and the other slot's checkpoint is the newest. The
/// places not taken join `found.strays`, given back once the layer is
/// opened from what was taken. A layer with one place a segment is left as
/// it is, and read as before. A follower refuses such a slot at every follow
/// until the writer's next open or take-over, and a running writer reads its
/// slots only at open: a move of its volume fails until its worker's storage
/// server is started again, and a rolling restart onto this build settles
/// them all.
pub fn settle_checkpoint_slots(
    found: &mut super::place::Found,
    segment: u64,
    layer: &AnyLayer,
) -> Result<Vec<Settled>, EngineError> {
    if found.checkpoint_twice.is_empty() {
        return Ok(Vec::new());
    }
    let layer_tag = tag(layer.as_str());
    let layout = Stream { segment };
    let twice = std::mem::take(&mut found.checkpoint_twice);
    let mut settled = Vec::new();
    for slot in 0..2u8 {
        // Each segment of the slot, by its index, with every place it has.
        let mut choices: BTreeMap<u32, Vec<PoolPlace>> = BTreeMap::new();
        for (ordinal, place) in &found.checkpoint {
            if ordinal % 2 == u32::from(slot) {
                choices.entry(ordinal / 2).or_default().push(place.clone());
            }
        }
        let mut doubled = false;
        for (ordinal, place) in &twice {
            if ordinal % 2 == u32::from(slot) {
                choices.entry(ordinal / 2).or_default().push(place.clone());
                doubled = true;
            }
        }
        if !doubled {
            continue;
        }
        for places in choices.values_mut() {
            places.sort_by_key(|place| (place.name.clone(), place.at));
        }
        let ways: usize = choices.values().map(Vec::len).product();
        let named = || {
            choices
                .values()
                .flatten()
                .map(|place| format!("{} at {}", place.name, place.at))
                .collect::<Vec<_>>()
                .join(", ")
        };
        if ways > SETTLE_MOST {
            return Err(EngineError::Corrupt(
                layer.clone(),
                format!(
                    "its checkpoint slot {slot} has {ways} ways to be read: {}",
                    named()
                ),
            ));
        }
        let mut best: Option<(u64, BTreeMap<u32, PoolPlace>)> = None;
        let mut tied = false;
        for way in 0..ways {
            let mut rest = way;
            let chosen: BTreeMap<u32, PoolPlace> = choices
                .iter()
                .map(|(index, places)| {
                    let place = places[rest % places.len()].clone();
                    rest /= places.len();
                    (*index, place)
                })
                .collect();
            let Some(read) = decoded(layer_tag, slot, layout.held(&chosen), |from, into| {
                read_slot(layout, &chosen, from, into)
            })?
            else {
                continue;
            };
            match &best {
                Some((seq, _)) if read.seq < *seq => {}
                Some((seq, _)) if read.seq == *seq => tied = true,
                _ => {
                    tied = false;
                    best = Some((read.seq, chosen));
                }
            }
        }
        if tied {
            return Err(EngineError::Corrupt(
                layer.clone(),
                format!(
                    "its checkpoint slot {slot} reads whole two ways with the same sequence: {}",
                    named()
                ),
            ));
        }
        let (seq, taken) = match best {
            Some((seq, taken)) => (Some(seq), taken),
            None => (
                None,
                choices
                    .iter()
                    .map(|(index, places)| (*index, places[0].clone()))
                    .collect(),
            ),
        };
        let places: Vec<(PoolName, u64)> = choices
            .values()
            .flatten()
            .map(|place| (place.name.clone(), place.at))
            .collect();
        let took: Vec<(PoolName, u64)> = taken
            .values()
            .map(|place| (place.name.clone(), place.at))
            .collect();
        for (index, place) in taken {
            found.checkpoint.insert(index * 2 + u32::from(slot), place);
        }
        found
            .strays
            .extend(places.iter().filter(|place| !took.contains(place)).cloned());
        settled.push(Settled {
            slot,
            places,
            took,
            seq,
        });
    }
    Ok(settled)
}

/// The newest of the layer's checkpoints that reads back whole, on this
/// worker's disk (`dir`) or in the pool; none for a log written before
/// checkpoints were, which is read back from its start.
pub fn newest_checkpoint(
    dir: Option<&Path>,
    pooled: &BTreeMap<u32, PoolPlace>,
    segment: u64,
    layer_tag: u64,
) -> Result<Option<Checkpoint>, EngineError> {
    let mut found = Vec::new();
    if let Some(dir) = dir {
        for slot in 0..2u8 {
            // A slot that cannot be read is said: an older checkpoint would
            // have the log read back from parts given back since.
            let path = local_slot(dir, slot);
            let Some(stream) =
                super::store::read_unless_gone(&path).map_err(|source| EngineError::Io {
                    what: format!("reading checkpoint {}", path.display()),
                    source,
                })?
            else {
                continue;
            };
            let held = u64::try_from(stream.len()).unwrap_or(u64::MAX);
            found.extend(decoded(layer_tag, slot, held, |from, into| {
                let Some(local) = usize::try_from(from)
                    .ok()
                    .and_then(|from| stream.get(from..from + into.len()))
                else {
                    return Ok(None);
                };
                into.copy_from_slice(local);
                Ok(Some(()))
            })?);
        }
    }
    let layout = Stream { segment };
    for (slot, places) in slots(pooled).iter().enumerate() {
        if places.is_empty() {
            continue;
        }
        found.extend(decoded(
            layer_tag,
            slot as u8,
            layout.held(places),
            |from, into| read_slot(layout, places, from, into),
        )?);
    }
    Ok(found.into_iter().max_by_key(|checkpoint| checkpoint.seq))
}

/// A failure to read layer `name`'s checkpoints from the pool, said as such.
pub fn checkpoints_unread(name: &LayerName, failure: EngineError) -> EngineError {
    match failure {
        EngineError::Damaged(why) => EngineError::Corrupt(AnyLayer::Disk(name.clone()), why),
        EngineError::Pool(super::pool::PoolFailure(why)) => {
            EngineError::Pool(super::pool::PoolFailure(format!(
                "the checkpoints of layer {name} could not be read from the pool: {why}"
            )))
        }
        failure => failure,
    }
}

/// Takes a snapshot of the map once the log has grown enough since the last
/// checkpoint, and writes it as the next checkpoint once the push has passed
/// its end: with the log on this worker's disk synced through that end
/// first, then into the pool, then onto this worker's disk. The snapshot is
/// copied a piece at a time while writes go on, and at once while they wait
/// for the log to come within its bound, so that the dead segments it reaches
/// are given back as soon as the push passes the log's end of that moment.
fn checkpoint(shared: &Arc<Shared>, layer: &Arc<Layer>, pushed: u64) {
    if shared
        .checkpoints_held
        .load(std::sync::atomic::Ordering::Acquire)
    {
        return;
    }
    checkpoint_turn(shared, layer, pushed);
}

/// One give-back turn of `layer`: a test's.
#[cfg(feature = "testing")]
pub(super) fn give_back_turn(shared: &Arc<Shared>, layer: &Arc<Layer>) {
    give_back(shared, layer);
}

/// One checkpoint's turn of `layer`, at what its log has pushed: a test's.
#[cfg(feature = "testing")]
pub(super) fn checkpoint_turn_at_pushed(shared: &Arc<Shared>, layer: &Arc<Layer>) {
    let pushed = layer.log().pushed;
    checkpoint_turn(shared, layer, pushed);
}

/// One checkpoint's turn of `layer`, whose log is pushed to `pushed`.
pub(super) fn checkpoint_turn(shared: &Arc<Shared>, layer: &Arc<Layer>, pushed: u64) {
    copy_newest(shared, layer);
    let begun = {
        let log = layer.log();
        if log.phase != Phase::Live || log.dropped || log.released {
            return;
        }
        let mut held = layer.checkpoints();
        let map = layer
            .map
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let stream = BLOCK_U64 + map.len() as u64 * EXTENT_BYTES as u64;
        let gap = shared.segment.max(4 * stream);
        let throttled = layer.throttled.load(std::sync::atomic::Ordering::Acquire);
        // While the pool is short, what a checkpoint frees is the room the
        // guest's writes wait for, and what repays a loan: due at once.
        // So is one that repays what the layer was lent.
        let short = layer.is_short() || layer.owed.load(std::sync::atomic::Ordering::Acquire) > 0;
        // Where a pool's store holds a name to a count of writings in a
        // window, the writing waits until it asks after the last, deferred
        // to the first look after, never dropped (a short or owing layer
        // looks again at every idle round, with no push needed). The
        // snapshot does not wait: taken when due, at an end the push can
        // reach, so that a push stalled at a short pool for room still
        // passes it, and the dead segments it reaches are given back. The
        // spacing is the layer's, both slots together: the two slots are two
        // names written in turn, so each is written at most every twice
        // `apart`. That is the safe reading of a store's count: one per name
        // has room to spare, and one per prefix or bucket is kept too.
        // Only a layer that wrote since: a fresh one that wrote nothing has
        // nothing to give back.
        // The other slot is brought to the newest checkpoint by copying it as
        // it is (`copy_newest`), never by a checkpoint of its own: one taken
        // afresh would be one more end the push must reach first, at a full
        // pool the one it cannot.
        let wanted = log.end.saturating_sub(held.at) >= gap
            || ((throttled || short) && log.end > held.at.max(BLOCK_U64));
        let due = wanted;
        held.held_back = soon(shared, &held) && (wanted || held.pending.is_some());
        match (held.pending.is_none() && due, throttled) {
            (true, true) => {
                held.pending = Some(Snapshot {
                    extents: map.extents(),
                    end: log.end,
                    seq: log.seq,
                    safe: log.end,
                });
                None
            }
            (true, false) => Some((log.end, log.seq)),
            (false, _) => None,
        }
    };
    if let Some((end, seq)) = begun {
        let extents = copied(layer);
        let safe = layer.log().end;
        layer.checkpoints().pending = Some(Snapshot {
            extents,
            end,
            seq,
            safe,
        });
    }
    let due = {
        let mut held = layer.checkpoints();
        let soon = soon(shared, &held);
        held.held_back = soon && held.pending.is_some();
        match &held.pending {
            Some(snapshot) if snapshot.safe <= pushed && !soon => {
                held.begun = Some(Instant::now());
                held.pending.take()
            }
            Some(_) | None => None,
        }
    };
    let Some(snapshot) = due else {
        return;
    };
    // Held back while a part that failed a sync is ahead of the push: said
    // once, at warn, and asked at every turn until the push has passed it.
    if let Some(failed) = failed_ahead(shared, layer) {
        if !layer
            .checkpoints_held_said
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            tracing::warn!(layer = %layer.name, parts = ?failed, pushed = layer.log().pushed, "no checkpoint of this layer is written while parts of its copy that failed a sync are ahead of the push: its checkpoints and give-backs wait until the push has passed them");
        }
        layer.checkpoints().pending = Some(snapshot);
        return;
    }
    layer
        .checkpoints_held_said
        .store(false, std::sync::atomic::Ordering::Release);
    match write_checkpoint(shared, layer, &snapshot) {
        Ok(slot) => {
            tracing::debug!(layer = %layer.name, at = snapshot.end, extents = snapshot.extents.len(), slot, "a checkpoint of the layer's log is written");
            let ordinals = referenced(&snapshot.extents, shared.segment);
            let mut held = layer.checkpoints();
            held.at = snapshot.end;
            held.next_slot = 1 - slot;
            held.refs[usize::from(slot)] = Some(Refs {
                at: snapshot.end,
                ordinals,
            });
            // Where checkpoints are held apart, the log may have grown past
            // this one while it waited: the idle look asks once more, and the
            // next is taken, or said not wanted.
            held.held_back = shared.pools.checkpoints_apart().is_some();
            held.copy = Some(snapshot);
            drop(held);
            copy_newest(shared, layer);
        }
        Err(error) => {
            tracing::warn!(layer = %layer.name, %error, "a checkpoint of the layer's log was not written; trying again later");
            layer.checkpoints().pending = Some(snapshot);
        }
    }
}

/// Writes the newest checkpoint into the other slot as it is, once the
/// pools' least time apart allows: then both slots begin where the newest
/// does, and what is dead below it goes back now, as a single slot's
/// give-back would free it, with no snapshot, no push past the log's end and
/// no new place. Asked at every checkpoint turn and while the push waits for
/// a segment.
pub(super) fn copy_newest(shared: &Arc<Shared>, layer: &Arc<Layer>) {
    #[cfg(feature = "testing")]
    if shared
        .copies_held
        .load(std::sync::atomic::Ordering::Acquire)
    {
        return;
    }
    {
        let log = layer.log();
        if log.phase != Phase::Live || log.dropped || log.released {
            return;
        }
    }
    let snapshot = {
        let mut held = layer.checkpoints();
        let Some(copy) = held.copy.as_ref() else {
            return;
        };
        // One the log has a newer checkpoint than: nothing to copy. On a
        // store that keeps slot writes apart nothing waits on the copy (what
        // is given back there lies below the newest slot), and its turns
        // are kept for checkpoints of their own.
        if copy.end != held.at || shared.pools.checkpoints_apart().is_some() {
            held.copy = None;
            return;
        }
        if soon(shared, &held) {
            held.held_back = true;
            return;
        }
        held.begun = Some(Instant::now());
        held.copy.take()
    };
    let Some(snapshot) = snapshot else {
        return;
    };
    match write_checkpoint(shared, layer, &snapshot) {
        Ok(slot) => {
            tracing::debug!(layer = %layer.name, at = snapshot.end, slot, "the newest checkpoint is written into the other slot too");
            layer
                .slot_copies
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let ordinals = referenced(&snapshot.extents, shared.segment);
            let mut held = layer.checkpoints();
            held.next_slot = 1 - slot;
            held.refs[usize::from(slot)] = Some(Refs {
                at: snapshot.end,
                ordinals,
            });
            drop(held);
            give_back(shared, layer);
        }
        Err(error) => {
            tracing::warn!(layer = %layer.name, %error, "the newest checkpoint was not written into the other slot; trying again later");
            let mut held = layer.checkpoints();
            if held.copy.is_none() {
                held.copy = Some(snapshot);
            }
        }
    }
}

/// Whether the pools' least time apart has not passed since the newest
/// checkpoint's writing began.
fn soon(shared: &Shared, held: &Checkpoints) -> bool {
    shared
        .pools
        .checkpoints_apart()
        .is_some_and(|apart| held.begun.is_some_and(|begun| begun.elapsed() < apart))
}

/// Ends the segment a live log ends in where its part of the copy failed a
/// sync, as a batch that does not fit it ends it: the log goes on in the
/// next segment, so the push passes the part once it has put what the part
/// holds, and no checkpoint or give-back waits for writes to fill it. A
/// quiet layer has its checkpoints back within an idle look. Whether it did.
fn end_failed_tail(layer: &Layer, log: &mut Log, segment: u64) -> bool {
    if !layer.store.sync_failed() || log.phase != Phase::Live || log.released || log.dropped {
        return false;
    }
    let tail = layer.store.ordinal(log.end);
    if log.ends.contains_key(&tail) || !layer.store.failed_parts().contains(&tail) {
        return false;
    }
    tracing::warn!(layer = %layer.name, part = tail, end = log.end, "the segment this layer's log ends in is ended early, as its part of this worker's copy failed a sync: the log goes on in the next one, and the push passes the part once it has put it");
    log.ends.insert(tail, log.end);
    layer
        .filled
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(tail);
    log.end = (u64::from(tail) + 1) * segment + BLOCK_U64;
    true
}

/// How long a machine's read of a part whose sync failed waits for the push
/// to put it in the pool: within a guest's own block timeout.
pub const FAILED_READ_WAITS: Duration = Duration::from_secs(10);

/// Why a machine's read of a part whose sync failed is not answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotPushed {
    /// The layer can go on here no more: the push found the part no longer
    /// as written.
    Lost(String),
    /// The push did not put it in the pool within [`FAILED_READ_WAITS`], or
    /// the layer was let go meanwhile.
    Waited,
}

/// The parts of `layer`'s copy that failed a sync and that the push has not
/// passed whole yet; none when there are none.
fn failed_ahead(shared: &Shared, layer: &Layer) -> Option<Vec<u32>> {
    let failed = layer.store.failed_parts();
    let pushed = layer.log().pushed / shared.segment * shared.segment;
    let ahead: Vec<u32> = failed
        .into_iter()
        .filter(|ordinal| (u64::from(*ordinal) + 1) * shared.segment > pushed)
        .collect();
    (!ahead.is_empty()).then_some(ahead)
}

fn write_checkpoint(
    shared: &Arc<Shared>,
    layer: &Arc<Layer>,
    snapshot: &Snapshot,
) -> Result<u8, EngineError> {
    // No slot speaks for a part whose sync failed: once the push has passed
    // every such part, the copy lets go of its own log below what is pushed,
    // which is then read from the pool; until then no checkpoint is written.
    // The look, the syncs and the look again are under `syncing`, as every
    // other sync of the copy's log is: a disk tells a write-back's error to
    // one sync of the file alone, so a sync of a part here may answer well
    // where another's of it failed, and that one is marked first.
    let syncing = layer
        .syncing
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let failed = layer.store.failed_parts();
    if !failed.is_empty() {
        let pushed = layer.log().pushed / shared.segment * shared.segment;
        if failed_ahead(shared, layer).is_some() {
            return Err(EngineError::Invalid(format!(
                "parts {failed:?} of the copy failed a sync, and the push has not passed them yet: no checkpoint speaks for them"
            )));
        }
        let doomed = layer
            .drop_local(pushed)
            .map_err(|error| EngineError::Invalid(error.to_string()))?;
        tracing::warn!(layer = %layer.name, parts = ?failed, below = pushed, "this worker's copy of the layer lets go of its own log below what is pushed, as parts of it failed a sync: that is read from the pool from now on");
        super::room::deleted(&doomed);
        if !layer.store.failed_parts().is_empty() {
            return Err(EngineError::Invalid(format!(
                "parts {failed:?} of the copy failed a sync, and the copy could not let go of them"
            )));
        }
    }
    let since = layer.checkpoints().at.max(layer.store.local_from());
    let first = layer.store.ordinal(since);
    let last = layer.store.ordinal(snapshot.safe.saturating_sub(1));
    for ordinal in first..=last {
        if u64::from(ordinal + 1) * shared.segment > layer.store.local_from()
            && layer.store.has_ordinal(ordinal)?
        {
            layer
                .store
                .sync(ordinal)
                .map_err(|error| EngineError::Invalid(error.to_string()))?;
        }
    }
    let failed = layer.store.failed_parts();
    if !failed.is_empty() {
        return Err(EngineError::Invalid(format!(
            "parts {failed:?} of the copy failed a sync while the checkpoint's syncs ran: no checkpoint speaks for them"
        )));
    }
    drop(syncing);
    let mark = shared.pools.mark();
    let stream = encode_map(layer.tag, snapshot.end, snapshot.seq, &snapshot.extents);
    let layout = Stream {
        segment: shared.segment,
    };
    let any = AnyLayer::Disk(layer.name.clone());
    let slot = layer.checkpoints().next_slot;
    for index in 0..layout.segments_for(stream.len() as u64) {
        if layer.checkpoints().places[usize::from(slot)].contains_key(&index) {
            continue;
        }
        let segment = checkpoint_segment(shared, layer, &any)?;
        let place = taken(
            shared,
            &layer.name,
            segment,
            SegmentKind::Checkpoint,
            index * 2 + u32::from(slot),
        )?;
        hold_slot_place(shared, layer, slot, index, place);
    }
    // The other slot's first place is taken now, while the pool has room,
    // without waiting: a checkpoint at a short pool then needs a place it
    // does not hold only when the map outgrows a segment.
    let other = 1 - slot;
    if !layer.checkpoints().places[usize::from(other)].contains_key(&0)
        && let Ok(segment) = shared.segment(any.clone())
        && let Ok(place) = taken(
            shared,
            &layer.name,
            segment,
            SegmentKind::Checkpoint,
            u32::from(other),
        )
    {
        hold_slot_place(shared, layer, other, 0, place);
    }
    let places = layer.checkpoints().places[usize::from(slot)].clone();
    layout.write(&places, 0, &stream, SegmentKind::Checkpoint)?;
    let all: Vec<&PoolPlace> = places.values().collect();
    flush_all(&all, mark)?;
    layer
        .slot_writes
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    layer
        .slot_bytes
        .fetch_add(stream.len() as u64, std::sync::atomic::Ordering::Relaxed);
    let path = local_slot(layer.store.dir(), slot);
    let temporary = layer.store.dir().join(format!("checkpoint-{slot}.new"));
    let local = fs::File::create(&temporary)
        .and_then(|mut file| {
            file.write_all(&stream)?;
            file.sync_data()
        })
        .and_then(|()| fs::rename(&temporary, &path));
    match local {
        Ok(()) => crate::durable::synced(&path),
        Err(error) => {
            tracing::warn!(layer = %layer.name, %error, "a checkpoint was not kept on this worker's disk; the pool has it");
        }
    }
    Ok(slot)
}

pub fn push(shared: &Arc<Shared>, layer: &Arc<Layer>) {
    let _ended = PushEnded(layer);
    // What the layer follows is safe before anything of it is: a power loss
    // never leaves its pushed writes with nothing that finds them.
    if !layer.link_made_safe(shared) {
        return;
    }
    let segment = shared.segment;
    // What the pool holds of the segment the push goes on in, below where it
    // goes on: answered pushes of this worker's, or the writes before it
    // came to write the layer, and the segment's header, written at its
    // grant. The pool is told, as it may know nothing of them now (after a
    // start, or the layer written elsewhere a while): a first write into one
    // of those pieces never takes it as empty.
    let pushed = layer.log().pushed;
    if !pushed.is_multiple_of(segment)
        && let Some(place) = layer.store.place(layer.store.ordinal(pushed))
    {
        place.pool.written(place.at, pushed % segment);
    }
    let mut told_at = Instant::now();
    let mut rooms_seen = shared.rooms_back();
    let mut wait = Duration::from_millis(50);
    loop {
        let mut crossed = false;
        let range = {
            let mut log = layer.log();
            loop {
                if shared.is_stopped() || layer.is_removed() {
                    return;
                }
                // A copy whose failed parts could not be noted safe is not to
                // be trusted past a start: it goes on here no more.
                if let Some(why) = layer.store.failed_unkept() {
                    let why = why.to_owned();
                    drop(log);
                    let _ = lose(shared, layer, why);
                    return;
                }
                #[cfg(feature = "testing")]
                if super::engine::lost_untold(&layer.name) {
                    drop(log);
                    let _ = lose(shared, layer, "lost for a test".to_owned());
                    return;
                }
                if log.held && !log.dropped {
                    if !log.quiet {
                        log.quiet = true;
                        layer.changed.notify_all();
                    }
                    log = match layer.changed.wait_timeout(log, Duration::from_secs(1)) {
                        Ok((log, _)) => log,
                        Err(poisoned) => poisoned.into_inner().0,
                    };
                    continue;
                }
                if log.pushed.is_multiple_of(segment) {
                    log.pushed += BLOCK_U64;
                    continue;
                }
                if end_failed_tail(layer, &mut log, segment) {
                    continue;
                }
                let ordinal = layer.store.ordinal(log.pushed);
                if let Some(&ordinal_end) = log.ends.get(&ordinal)
                    && log.pushed >= ordinal_end
                    && log.end > ordinal_end
                {
                    log.pushed = (u64::from(ordinal) + 1) * segment + BLOCK_U64;
                    crossed = true;
                    continue;
                }
                if log.pushed < log.end {
                    let until = log.ends.get(&ordinal).copied().unwrap_or(log.end);
                    log.quiet = false;
                    break Some((log.pushed, until.min(log.pushed + segment)));
                }
                if log.phase == Phase::Sealed {
                    break None;
                }
                if log.dropped {
                    return;
                }
                let throttled = layer.throttled.load(std::sync::atomic::Ordering::Acquire);
                let short =
                    layer.is_short() || layer.owed.load(std::sync::atomic::Ordering::Acquire) > 0;
                // A checkpoint held back by the pools' least time apart is
                // asked for again at each idle look until it is taken, the
                // look no later than when the time apart has passed.
                let (held_back, left) = {
                    let held = layer.checkpoints();
                    let left = shared
                        .pools
                        .checkpoints_apart()
                        .zip(held.begun)
                        .map(|(apart, begun)| apart.saturating_sub(begun.elapsed()));
                    (held.held_back, left)
                };
                // A segment given back while a put of it was on its way goes
                // back once that put has landed, at the first idle look after:
                // a quiet layer tells nothing more that would hand it back.
                if shared.keeps_any() {
                    drop(log);
                    hand_back_kept(shared, layer);
                    log = layer.log();
                }
                if (throttled || short || held_back) && !log.released {
                    let pushed = log.pushed;
                    drop(log);
                    checkpoint(shared, layer, pushed);
                    give_back(shared, layer);
                    layer.judge();
                    room_for_waiting(shared, layer);
                    log = layer.log();
                }
                let idle = match (throttled, short) {
                    (true, _) => Duration::from_millis(20),
                    // Asked again for room a write waits for no more often
                    // than this: a pool with nothing to give does not spin.
                    (false, true) => Duration::from_millis(100),
                    (false, false) => Duration::from_secs(1),
                };
                let idle = match (held_back, left) {
                    (true, Some(left)) => idle.min(left.max(Duration::from_millis(1))),
                    _ => idle,
                };
                // A waiting write's next ask is made when it is due, not at
                // the next idle look after it: room coming back from outside
                // makes it due at once.
                let idle = match layer.room_wanted.load(std::sync::atomic::Ordering::Acquire) {
                    0 => idle,
                    _ => {
                        let next = layer
                            .room_asked
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .0;
                        idle.min(
                            next.saturating_duration_since(Instant::now())
                                .max(Duration::from_millis(1)),
                        )
                    }
                };
                // A segment pushed through by a jump is said before the
                // loop idles, with the log let go of, not once it breaks.
                if std::mem::take(&mut crossed) {
                    drop(log);
                    shared.may_drop();
                    log = layer.log();
                    // What was written or sealed while the log was let go of
                    // is looked at before any wait.
                    continue;
                }
                if !log.quiet {
                    log.quiet = true;
                    layer.changed.notify_all();
                }
                log = match layer.changed.wait_timeout(log, idle) {
                    Ok((log, _)) => log,
                    Err(poisoned) => poisoned.into_inner().0,
                };
            }
        };
        // Past a sealed segment's end, the whole segment is pushed: more of
        // the local copy is droppable.
        if crossed {
            shared.may_drop();
        }
        let done = match range {
            Some((from, to)) => {
                let started = std::time::Instant::now();
                rooms_seen = shared.rooms_back();
                let res = push_range(shared, layer, from, to);
                layer.spend(0, started);
                crate::metered::pushed(
                    match &res {
                        Ok(()) => crate::metered::Moved::Bytes(to.saturating_sub(from)),
                        Err(_) => crate::metered::Moved::Failed,
                    },
                    started,
                );
                res.map(|()| Some(to))
            }
            None => finish(shared, layer).map(|()| None),
        };
        match done {
            Ok(Some(to)) => {
                wait = Duration::from_millis(50);
                let marker = Pushed {
                    tag: layer.tag,
                    through: to,
                };
                let path = layer.store.dir().join("pushed");
                let temporary = layer.store.dir().join("pushed.new");
                if let Err(error) = fs::write(&temporary, marker.encode())
                    .and_then(|()| fs::rename(&temporary, &path))
                {
                    tracing::warn!(layer = %layer.name, %error, "the push marker was not written");
                }
                let end = layer.log().end;
                shared.tell(Told::Pushed {
                    layer: layer.name.clone(),
                    through: to,
                    end,
                });
                let segment = layer.store.segment_size();
                let further = {
                    let mut log = layer.log();
                    let further = to / segment > log.pushed / segment;
                    log.pushed = to;
                    log.failure = None;
                    further
                };
                layer.changed.notify_all();
                // Only a push through another whole segment makes more of the
                // layer's local copy droppable.
                if further {
                    shared.may_drop();
                }
                let started = Instant::now();
                checkpoint(shared, layer, to);
                layer.spend(1, started);
                let started = Instant::now();
                give_back(shared, layer);
                layer.judge();
                layer.spend(2, started);

                if told_at.elapsed() >= Duration::from_secs(60) {
                    told_at = Instant::now();
                    let stats = layer.stats();
                    tracing::info!(
                        layer = %layer.name,
                        log_end = stats.end,
                        segments_reached = stats.live.len(),
                        bytes_reached = stats.live.values().sum::<u64>(),
                        given_back = stats.given_back.len(),
                        checkpoint = stats.checkpoint,
                        "the layer's log"
                    );
                }
            }
            Ok(None) => return,
            Err(EngineError::Stopped) => return,
            Err(_) if layer.lost().is_some() => return,
            Err(error) => {
                tracing::warn!(layer = %layer.name, %error, "pushing a layer failed; trying again");
                layer.log().failure = Some(error.to_string());
                layer.judge();
                // Room that comes back from outside ends the wait of a push
                // that failed for want of a segment, which may go now; any
                // other failure keeps its backoff.
                let (stopped, room_back) = match error {
                    EngineError::PoolFull(_) => shared.pause_for_room(rooms_seen, wait),
                    _ => (shared.pause(wait), false),
                };
                if stopped {
                    return;
                }
                wait = match room_back {
                    true => Duration::from_millis(50),
                    false => (wait * 2).min(Duration::from_secs(5)),
                };
            }
        }
    }
}

/// How large the log may grow in the pool next to what its map reaches, in
/// hundredths: the guest's writes wait while it is larger, and beyond it
/// mostly live segments are cleaned too, whatever it costs.
pub const LOG_BOUND_PERCENT: u64 = 125;

/// The bytes the log may take of the pool when its map reaches `reached`,
/// at a bound of `percent` hundredths.
fn bounded(reached: u64, percent: u64) -> u64 {
    reached / 100 * percent
}

/// The segments the log may hold before the guest's writes wait: its bound,
/// the segment the log's end is in and the one cleaning copies into.
fn bound_segments(reached: u64, segment: u64, percent: u64) -> u64 {
    bounded(reached, percent).div_ceil(segment) + 2
}

#[cfg(test)]
#[path = "bound_tests.rs"]
mod bound_tests;
/// Whether the guest's writes wait while the log is over its bound.
const THROTTLE: bool = true;
/// The longest a guest's write waits for the log to come within its bound.
const THROTTLE_MOST: Duration = Duration::from_secs(10);
/// The most a cleaning pass copies for each byte written, over the bound.
const CLEAN_MOST: u64 = 8;
/// What a pass may take as written over the bound, as a share of a segment,
/// when the guest wrote less: a log left over its bound by a restart, or by
/// writes that stopped, comes back within it.
const CLEAN_FLOOR: u64 = 16;
/// The most a cleaning pass reads at once.
const CLEAN_READ: u64 = 4 << 20;

/// A segment the pool grants the layer's log; while the push waits for one,
/// the log's unpushed tail does not hold the guest's writes back.
fn segment_for(
    shared: &Arc<Shared>,
    layer: &Arc<Layer>,
    any: &AnyLayer,
) -> Result<Segment, EngineError> {
    if let Ok(segment) = shared.segment(any.clone()) {
        return Ok(segment);
    }
    // The pool is short: what is kept for a follower goes first, and its
    // segments are given back before the push waits for any.
    if layer.keep_nothing_for_follower() {
        layer
            .kept_given_back_for_room
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::info!(layer = %layer.name, "the pool has no free segment: the log kept for a follower is given back");
        give_back(shared, layer);
        if let Ok(segment) = shared.segment(any.clone()) {
            return Ok(segment);
        }
    }
    layer
        .starved
        .store(true, std::sync::atomic::Ordering::Release);
    layer.judge();
    let granted = shared.segment_waiting(any);
    layer
        .starved
        .store(false, std::sync::atomic::Ordering::Release);
    granted
}

/// A place granted to disk layer `layer` made its `kind` segment `ordinal`:
/// its header written. A grant whose header is not written is given back at
/// once, so that it is never sealed for the layer while holding another's.
fn taken(
    shared: &Shared,
    layer: &LayerName,
    segment: Segment,
    kind: SegmentKind,
    ordinal: u32,
) -> Result<PoolPlace, EngineError> {
    let (on, at) = (segment.on.clone(), segment.at);
    let made = shared.take(segment, kind, ordinal, &AnyLayer::Disk(layer.clone()));
    if let Err(error) = &made {
        tracing::warn!(%layer, %on, at, %error, "a place granted to the layer was not made its own; it is given back");
        shared.tell(Told::GivenBack {
            layer: AnyLayer::Disk(layer.clone()),
            segments: vec![(on, at)],
        });
    }
    made
}

pub(super) fn referenced(extents: &[Extent], segment: u64) -> BTreeSet<u32> {
    let mut ordinals = BTreeSet::new();
    for extent in extents {
        if let Some(at) = extent.place {
            let first = at / segment;
            let last = (at + extent.sectors * 512 - 1) / segment;
            for ordinal in first..=last {
                ordinals.insert(u32::try_from(ordinal).unwrap_or(u32::MAX));
            }
        }
    }
    ordinals
}

/// The segment of the log to clean next: of those wholly pushed, the one
/// with the fewest live bytes, once it is less than half live, or less than
/// nine tenths live while the segments holding live bytes come to more than
/// a quarter over what the map reaches.
fn victim(shared: &Shared, layer: &Layer) -> Option<Victim> {
    let log = layer.log();
    if log.phase != Phase::Live || log.dropped {
        return None;
    }
    let tail = layer.store.ordinal(log.end);
    let pushed = layer.store.ordinal(log.pushed.min(log.end));
    // What the log still holds room for past its end, in the segment it
    // ends in, placed already: a copy goes there before it begins one.
    let held_room = match layer.store.place(tail) {
        Some(_) => (u64::from(tail) + 1) * shared.segment - log.end,
        None => 0,
    };
    let quiet = layer.tail_lent_nothing(&log);
    let end = log.end;
    drop(log);
    let map = layer
        .map
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let live = map.live();
    let reached: u64 = live.values().sum();
    let holding = live.len() as u64 * shared.segment;
    let over = holding > bounded(reached, LOG_BOUND_PERCENT) + 2 * shared.segment;
    // While the pool is short and a guest's write waits for room, the
    // segment the fewest bytes are read from is cleaned if its copy, past
    // the room the log holds, leaves room for the write in the segment it
    // begins: that room, and the segment it empties, are what the layer
    // makes itself for the write. One read more than that leaves the write
    // too little, and copied on end would only grow the log. With no such
    // segment, the layer holds more than leaves it room: the write
    // waits for room from outside (the pool is full, an operator's matter),
    // the log's end does not move and no pass reads, and the engine says
    // the volume waits (Engine::waiting_volumes, told to the worker, and a
    // warning every ROOM_SAID_EVERY). So does a layer whose tail is already
    // longer than every return below what is pushed at a pool at its
    // reserve, which the push lagging as the pool fills leaves: no loan is
    // lent it (see `borrow`), and it waits for another layer's give-back or
    // an operator. A volume `waiting_volumes` names is one of these, not a
    // hang.
    // So is a layer whose tail is lent nothing while no write waits: a quiet
    // guest at the reserve, whose last writes would else stay off the pool
    // until it writes again, though a segment of its own copied into the
    // tail may be the return the loan lacks.
    let for_room = layer.is_short()
        && (layer.room_wanted.load(std::sync::atomic::Ordering::Acquire) != 0 || quiet);
    let most = match (for_room, over) {
        (true, _) => {
            let needed = layer
                .room_needed
                .load(std::sync::atomic::Ordering::Acquire)
                .min(shared.segment);
            held_room + shared.segment - needed
        }
        (false, true) => shared.segment / 10 * 9,
        (false, false) => shared.segment / 2,
    };
    // While the layer makes room at a short pool (a write waits, or its tail
    // is lent nothing), only the segments below the end the log had when it
    // began to: what it copies meanwhile lands at or above that end and is
    // never a victim of it, so each victim is copied at most once, however
    // long the push takes to place what the copies begin. That fixed set
    // ends the making of room: a write's wait and the quiet tail after it
    // are one, so what a wait copied is not copied again for the tail.
    let room_from = match for_room {
        true => {
            let began = layer
                .room_began_at
                .load(std::sync::atomic::Ordering::Acquire);
            match began {
                u64::MAX => {
                    let from = layer
                        .wait_began_at
                        .load(std::sync::atomic::Ordering::Acquire)
                        .min(end);
                    layer
                        .room_began_at
                        .store(from, std::sync::atomic::Ordering::Release);
                    from
                }
                began => began,
            }
        }
        false => {
            layer
                .room_began_at
                .store(u64::MAX, std::sync::atomic::Ordering::Release);
            u64::MAX
        }
    };
    let room_from = layer.store.ordinal(room_from.min(u64::MAX - 1));
    let aside = layer.set_aside_now();
    live.range(..pushed.min(tail).min(room_from))
        .filter(|(ordinal, _)| !aside.contains(*ordinal))
        .min_by_key(|(_, bytes)| **bytes)
        .filter(|(_, bytes)| **bytes < most)
        .map(|(ordinal, bytes)| Victim {
            ordinal: *ordinal,
            live: *bytes,
            over,
            for_room,
            for_write: for_room && layer.wants_room(),
        })
}

/// What a copy of the cleaner is for.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum CopyFor {
    /// Room a guest's write waits for at a short pool: the copy ends at its
    /// next step once no write waits.
    AWrite,
    /// The return a quiet layer's tail, lent nothing at a short pool, lacks.
    TheTail,
    /// Ordinary cleaning, of mostly dead segments.
    Cleaning,
}

impl Victim {
    fn copy_for(&self) -> CopyFor {
        match (self.for_write, self.for_room) {
            (true, _) => CopyFor::AWrite,
            (false, true) => CopyFor::TheTail,
            (false, false) => CopyFor::Cleaning,
        }
    }
}

/// How long a segment whose cleaning failed is left before it is tried
/// again: a pool that was away comes back.
const SET_ASIDE_FOR: Duration = Duration::from_secs(10);

/// [`SET_ASIDE_FOR`] as a test sets it, in milliseconds; 0 for the constant.
static SET_ASIDE_FOR_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Sets how long a segment whose cleaning failed is left, for a test; zero
/// for [`SET_ASIDE_FOR`].
#[cfg(feature = "testing")]
pub fn set_aside_cleaning_for(left: Duration) {
    SET_ASIDE_FOR_MS.store(
        u64::try_from(left.as_millis()).unwrap_or(u64::MAX),
        std::sync::atomic::Ordering::Relaxed,
    );
}

fn set_aside_for() -> Duration {
    match SET_ASIDE_FOR_MS.load(std::sync::atomic::Ordering::Relaxed) {
        0 => SET_ASIDE_FOR,
        ms => Duration::from_millis(ms),
    }
}

/// A segment of the log whose cleaning failed: tried again from `until`,
/// and `said` the error it failed with, so that the same one is not said
/// again.
struct SetAside {
    until: Instant,
    said: String,
}

impl Layer {
    /// The segments of the log left for later now.
    fn set_aside_now(&self) -> BTreeSet<u32> {
        let now = Instant::now();
        self.set_aside
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(_, aside)| aside.until > now)
            .map(|(ordinal, _)| *ordinal)
            .collect()
    }

    /// Leaves segment `ordinal`, whose cleaning failed with `error`, for
    /// later: said the first time, and again only for another error.
    fn set_aside(&self, ordinal: u32, error: &str) {
        let mut aside = self
            .set_aside
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let left = set_aside_for();
        let until = Instant::now() + left;
        let said = aside.get(&ordinal).is_some_and(|was| was.said == error);
        if !said {
            self.set_aside_said
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::warn!(layer = %self.name, ordinal, %error, again_in = ?left, "cleaning a segment of the log failed: it is left for later, and the next is cleaned meanwhile");
        }
        aside.insert(
            ordinal,
            SetAside {
                until,
                said: error.to_owned(),
            },
        );
    }

    /// Segment `ordinal` is cleaned: if its cleaning had failed, it is
    /// said cleaned at last.
    fn cleaned_at_last(&self, ordinal: u32) {
        let was = self
            .set_aside
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&ordinal);
        if was.is_some() {
            tracing::info!(layer = %self.name, ordinal, "a segment of the log whose cleaning had failed is cleaned");
        }
    }

    /// The segments left for later now, and how often one was said: for a
    /// test.
    #[cfg(feature = "testing")]
    pub fn cleaning_set_aside(&self) -> (BTreeSet<u32>, u64) {
        (
            self.set_aside_now(),
            self.set_aside_said
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }
}

struct Victim {
    ordinal: u32,
    live: u64,
    over: bool,
    /// Cleaned for room a guest's write waits for, at a short pool.
    for_room: bool,
    /// Cleaned for a write that waits, not for a quiet layer's tail: the
    /// pass ends once no write waits.
    for_write: bool,
}

/// What cleaning may copy for `written` bytes the guest appended since the
/// last pass (never for its own copies, so that within its bound cleaning
/// cannot feed itself): as much while the log is within its bound; over it,
/// what freeing `victim` costs for each byte it frees, at most
/// [`CLEAN_MOST`] times as much, and at least for [`CLEAN_FLOOR`].
fn allowance(written: u64, segment: u64, victim: &Victim) -> u64 {
    if victim.for_room {
        return victim.live.max(1);
    }
    if !victim.over {
        return written;
    }
    let freed = segment.saturating_sub(victim.live).max(1);
    let cost = victim.live.div_ceil(freed).clamp(1, CLEAN_MOST);
    written.max(segment / CLEAN_FLOOR) * cost
}

/// Copies what a read can still reach in mostly dead segments to the log's
/// end, for the `written` bytes the guest wrote since the last pass (see
/// [`allowance`]), so that the segments hold nothing a read needs and can be
/// given back behind a checkpoint.
/// Cleans the live layer's log as the guest writes, on a thread of its own,
/// so that pushing the log, and so the checkpoints that free its dead
/// segments, never wait for cleaning.
pub fn keep_clean(shared: &Arc<Shared>, layer: &Arc<Layer>) {
    loop {
        {
            let log = layer.log();
            if shared.is_stopped() || log.dropped || log.phase != Phase::Live {
                return;
            }
            if log.released {
                drop(layer.changed.wait_timeout(log, Duration::from_millis(100)));
                continue;
            }
            if layer.written.load(std::sync::atomic::Ordering::Relaxed) == 0
                && !layer.throttled.load(std::sync::atomic::Ordering::Acquire)
                && layer.room_wanted.load(std::sync::atomic::Ordering::Acquire) == 0
            {
                drop(layer.changed.wait_timeout(log, Duration::from_millis(100)));
            }
        }
        if shared.is_stopped() {
            return;
        }
        if shared
            .cleaning_held
            .load(std::sync::atomic::Ordering::Acquire)
        {
            let log = layer.log();
            drop(layer.changed.wait_timeout(log, Duration::from_millis(100)));
            continue;
        }
        let started = Instant::now();
        let cleaned = clean(
            shared,
            layer,
            layer.written.swap(0, std::sync::atomic::Ordering::Relaxed),
        );
        layer.judge();
        layer.spend(3, started);
        if !cleaned {
            let log = layer.log();
            drop(layer.changed.wait_timeout(log, Duration::from_millis(20)));
        }
    }
}

/// Cleans what [`allowance`] lets a pass copy; whether it cleaned anything.
fn clean(shared: &Arc<Shared>, layer: &Arc<Layer>, written: u64) -> bool {
    let mut budget = None;
    let mut cleaned = false;
    loop {
        if shared.is_stopped() {
            return cleaned;
        }
        if layer.is_short() && layer.room_made_for_the_write() {
            return cleaned;
        }
        let Some(chosen) = victim(shared, layer) else {
            return cleaned;
        };
        layer.trace(|| {
            format!(
                "victim {} live {} for_room {} over {}",
                chosen.ordinal, chosen.live, chosen.for_room, chosen.over
            )
        });
        // A pass whose first step the rule for a waiting write's room would
        // refuse reads nothing (see `Layer::copy_refused_for_the_write`). The
        // rule holds at a short pool only, as `relocate_step` applies it: a
        // write that waits for a look (`may_begin`) at a pool with room is
        // no write it guards.
        if layer.is_short()
            && layer.copy_refused_for_the_write(
                &layer.log(),
                copied_bytes(chosen.live.min(RELOCATE_STEP)),
            )
        {
            return cleaned;
        }
        // Ordinary cleaning whose first step would begin a segment at a short
        // pool reads nothing (see `Layer::ordinary_begin_refused`).
        if chosen.copy_for() == CopyFor::Cleaning
            && layer.ordinary_begin_refused(copied_bytes(chosen.live.min(RELOCATE_STEP)))
        {
            return cleaned;
        }
        let left = budget.get_or_insert_with(|| allowance(written, shared.segment, &chosen));
        if *left == 0 {
            return cleaned;
        }
        let ordinal = chosen.ordinal;
        let started = Instant::now();
        // Refused already at the log's end as it is: nothing is read to be
        // refused again until the log or the room changes.
        if layer.cleaning_waits_for_room() {
            return cleaned;
        }
        match clean_segment(shared, layer, ordinal, left, chosen.copy_for()) {
            // Refused for room on its way to a guest's write: the pass ends.
            Ok(None) => return cleaned,
            Ok(Some(moved)) => {
                cleaned = true;
                layer.cleaned_at_last(ordinal);
                tracing::debug!(layer = %layer.name, ordinal, moved, took = ?started.elapsed(), "a segment of the log is cleaned");
            }
            Err(AppendError::Sealed | AppendError::Ended) => return cleaned,
            // Left for later, said once: the next victim is cleaned
            // meanwhile, and this one is tried again once its while is over.
            Err(AppendError::Store(error)) => layer.set_aside(ordinal, &error.to_string()),
        }
    }
}

/// Copies what segment `ordinal` holds that a read can reach, within
/// `budget`. A copy made for a write that waits (`for_write`) ends at its next
/// step once no write waits: what it was for has landed.
fn clean_segment(
    shared: &Shared,
    layer: &Layer,
    ordinal: u32,
    budget: &mut u64,
    copy_for: CopyFor,
) -> Result<Option<u64>, AppendError> {
    let from = u64::from(ordinal) * shared.segment;
    let to = from + shared.segment;
    let mut runs: Vec<Extent> = Vec::new();
    let mut cursor = (from, 0);
    loop {
        let (piece, next) = layer
            .map
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .extents_placed_from(cursor, to, CLEAN_LOOKUP_PIECE);
        runs.extend(piece);
        match next {
            Some(next) => cursor = next,
            None => break,
        }
    }
    let mut moved = 0;
    let mut data = Vec::new();
    let mut moving = Vec::new();
    for run in runs {
        let Some(place) = run.place else {
            continue;
        };
        let mut done = 0;
        while done < run.sectors {
            let sectors = (run.sectors - done).min(RELOCATE_STEP / 512);
            let offset = data.len();
            data.resize(offset + (sectors * 512) as usize, 0);
            {
                let _reading = layer.reading();
                layer.store.read_through(
                    place + done * 512,
                    &mut data[offset..],
                    layer.pushed_where_failed(),
                )?;
            }
            moving.push(Moving {
                sector: run.sector + done,
                sectors,
                from: place + done * 512,
                offset,
            });
            done += sectors;
            *budget = budget.saturating_sub(sectors * 512);
            if copy_for == CopyFor::AWrite && !layer.wants_room() {
                return Ok(Some(moved));
            }
            if data.len() as u64 >= CLEAN_READ || *budget == 0 {
                let Some(step) = layer.relocate(&moving, &data, copy_for)? else {
                    return Ok(None);
                };
                moved += step;
                moving.clear();
                data.clear();
                if *budget == 0 {
                    return Ok(Some(moved));
                }
            }
        }
    }
    if !moving.is_empty() {
        let Some(step) = layer.relocate(&moving, &data, copy_for)? else {
            return Ok(None);
        };
        moved += step;
    }
    Ok(Some(moved))
}

/// Gives back the segments of the log that lie wholly before the newest
/// written checkpoint and that neither it nor the map reaches: their local
/// files are deleted and the pool's segments told given back. The older
/// checkpoint is not needed: the next one is written over its slot, and
/// should that write be torn, the newest is read back. A segment the
/// pool still holds for the layer is offered again after a restart though
/// its local file is gone: the tell that gave it back may not have arrived.
fn give_back(shared: &Arc<Shared>, layer: &Arc<Layer>) {
    if shared
        .give_back_held
        .load(std::sync::atomic::Ordering::Acquire)
    {
        return;
    }
    let candidates: Vec<u32> = {
        let held = layer.checkpoints();
        // On a store that keeps no time between slot writes: only once both
        // slots hold a checkpoint, and only below where the older one begins,
        // named by neither, so that an open that finds the newer slot not
        // whole replays from the other and finds every segment that replay
        // reads. On a store that keeps slot writes apart, the older slot
        // trails by that time, and holding what lies between would hold the
        // log over its bound: below the newest slot there, named by it.
        let spaced = shared.pools.checkpoints_apart().is_some();
        let slots: Vec<&Refs> = match (&held.refs, spaced) {
            ([Some(one), Some(other)], false) => vec![one, other],
            (refs, true) => match refs.iter().flatten().max_by_key(|refs| refs.at) {
                Some(newest) => vec![newest],
                None => return,
            },
            (_, false) => return,
        };
        let older = slots.iter().map(|slot| slot.at).min().unwrap_or(0);
        let before = layer.store.ordinal(older);
        let before = layer
            .kept_from(before)
            .map_or(before, |kept| kept.min(before));
        let given_back = layer.given_back().clone();
        let live: BTreeSet<u32> = layer
            .map
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .live()
            .keys()
            .copied()
            .collect();
        (0..before)
            .filter(|ordinal| {
                !given_back.contains(ordinal)
                    && !live.contains(ordinal)
                    && !slots.iter().any(|slot| slot.ordinals.contains(ordinal))
                    && (layer.store.has_ordinal(*ordinal).unwrap_or(true)
                        || layer.store.place(*ordinal).is_some())
            })
            .collect()
    };
    if candidates.is_empty() {
        return;
    }
    let _writing = layer
        .readers
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    {
        let log = layer.log();
        if log.phase != Phase::Live || log.dropped || log.released {
            return;
        }
    }
    let mut segments = Vec::new();
    let mut given = Vec::new();
    for ordinal in candidates {
        let live = layer
            .map
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .live()
            .contains_key(&ordinal);
        if live {
            continue;
        }
        match layer.store.give_back(ordinal) {
            Ok(place) => {
                layer.given_back().insert(ordinal);
                given.push(ordinal);
                segments.extend(place.map(|place| ((place.name, place.at), ordinal)));
            }
            Err(error) => {
                tracing::warn!(layer = %layer.name, ordinal, %error, "a segment of the log was not given back");
            }
        }
    }
    if segments.is_empty() {
        return;
    }
    tracing::info!(layer = %layer.name, segments = segments.len(), "segments of the log nothing reads any more are given back");
    layer.trace(|| format!("given back {} segments: {given:?}", segments.len()));
    repaid(layer, segments.len());
    shared.give_back_log(&AnyLayer::Disk(layer.name.clone()), segments);
    // What the layer gave back is in the pool once told: a write that waits for
    // room asks for it at once (`room_for_waiting`, next in the push's
    // step), not after the backoff that the pool's refusals ran up.
    if layer.room_wanted.load(std::sync::atomic::Ordering::Acquire) != 0 {
        let was = std::mem::replace(
            &mut *layer
                .room_asked
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            (Instant::now(), ROOM_ASKED_FIRST),
        );
        layer.trace(|| {
            format!(
                "room for the waiting write asked at once: the backoff was {:?} ({:?} left) ({:?})",
                was.1,
                was.0.saturating_duration_since(Instant::now()),
                std::thread::current().id()
            )
        });
    }
}

/// Counts `given` segments given back against what the layer was lent.
fn repaid(layer: &Layer, given: usize) {
    let given = given as u64;
    let _ = layer.owed.try_update(
        std::sync::atomic::Ordering::AcqRel,
        std::sync::atomic::Ordering::Acquire,
        |owed| Some(owed.saturating_sub(given)),
    );
}

/// A layer made whole while it owes segments it was lent gives back the
/// segments of its log its map no longer reaches: what the checkpoints of a
/// live layer would have given back, and what repays the loan.
fn give_back_unreached(shared: &Shared, layer: &Layer) {
    if layer.owed.load(std::sync::atomic::Ordering::Acquire) == 0 {
        return;
    }
    let live: BTreeSet<u32> = layer
        .map
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .live()
        .keys()
        .copied()
        .collect();
    // What is kept for a follower stays, as give_back keeps it, unless the
    // pool is short: then it goes first.
    let kept = match layer.is_short() {
        true => None,
        false => layer.kept_from(layer.store.ordinal(layer.log().end)),
    };
    let mut segments = Vec::new();
    for ordinal in layer.store.placed() {
        if live.contains(&ordinal) || kept.is_some_and(|kept| ordinal >= kept) {
            continue;
        }
        match layer.store.give_back(ordinal) {
            Ok(place) => {
                layer.given_back().insert(ordinal);
                segments.extend(place.map(|place| ((place.name, place.at), ordinal)));
            }
            Err(error) => {
                tracing::warn!(layer = %layer.name, ordinal, %error, "a segment of the log was not given back");
            }
        }
    }
    if segments.is_empty() {
        return;
    }
    tracing::info!(layer = %layer.name, segments = segments.len(), "a layer made whole gives back what its map no longer reaches, repaying what it was lent");
    repaid(layer, segments.len());
    shared.give_back_log(&AnyLayer::Disk(layer.name.clone()), segments);
}

/// A place for segment `ordinal` of the log, which the push has reached: a
/// grant, at once while the pool has room. At a short pool, what is kept for
/// a follower goes first; then the layer is lent what its log lacks up to its
/// end, when it holds at least as many segments its map no longer reaches
/// (see [`borrow`]); else it asks again, no more than once a second.
fn log_place(
    shared: &Arc<Shared>,
    layer: &Arc<Layer>,
    ordinal: u32,
) -> Result<PoolPlace, EngineError> {
    let any = AnyLayer::Disk(layer.name.clone());
    let mut wait = Duration::from_millis(50);
    let segment = loop {
        // Whether the pool refused for want of room, rather than left the
        // ask unanswered: only that wait ends as room comes back.
        let mut for_room = false;
        if layer.is_removed() {
            layer
                .starved
                .store(false, std::sync::atomic::Ordering::Release);
            // An ordered end, as a stop: the push returns, saying nothing.
            return Err(EngineError::Stopped);
        }
        let rooms_seen = shared.rooms_back();
        match shared.segment(any.clone()) {
            // What gives room back is held first: a checkpoint slot of a live
            // layer that has no place yet takes the grant, and the log asks
            // again. The two slots then hold their places before the log
            // grows past its first segment, so no checkpoint, which is what
            // frees the segments its map no longer reaches, ever waits for a
            // place.
            Ok(segment) if ordinal > 0 && layer.log().phase == Phase::Live => {
                match slot_without_place(layer) {
                    Some(slot) => {
                        let place = taken(
                            shared,
                            &layer.name,
                            segment,
                            SegmentKind::Checkpoint,
                            u32::from(slot),
                        )?;
                        if hold_slot_place(shared, layer, slot, 0, place) {
                            layer.trace(|| format!("checkpoint slot {slot} takes its place before segment {ordinal} of the log"));
                        }
                        continue;
                    }
                    None => break segment,
                }
            }
            Ok(segment) => break segment,
            // A question not answered is not a short pool: asked again.
            Err(super::cluster::Asking::Unanswered(why)) => {
                tracing::warn!(layer = %layer.name, why, "no answer to a segment asked for; asking again");
            }
            Err(super::cluster::Asking::No(_)) => {
                for_room = true;
                layer
                    .short
                    .store(true, std::sync::atomic::Ordering::Release);
                layer.changed.notify_all();
                if layer.keep_nothing_for_follower() {
                    layer
                        .kept_given_back_for_room
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tracing::info!(layer = %layer.name, "the pool has no free segment: the log kept for a follower is given back");
                    give_back(shared, layer);
                    continue;
                }
                // Asked again at every turn: what the layer could give back
                // grows as the cleaner and the guest's overwrites empty more
                // of its segments.
                if let Some(place) = borrow(shared, layer, ordinal)? {
                    layer
                        .starved
                        .store(false, std::sync::atomic::Ordering::Release);
                    return Ok(place);
                }
                let unlent = *layer
                    .unlent
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match unlent {
                    Some((needed, returns)) => {
                        tracing::warn!(layer = %layer.name, needed, returns, "the pool has no free segment: the layer needs more segments than it would give back once pushed, is lent none, and waits for room")
                    }
                    None => {
                        tracing::warn!(layer = %layer.name, "the pool has no free segment, and the layer is lent none; asking again")
                    }
                }
            }
        }
        layer
            .starved
            .store(true, std::sync::atomic::Ordering::Release);
        layer.judge();
        // While the push waits for a place, the newest checkpoint is copied
        // into the other slot once it may be: what that frees may be the
        // place it waits for.
        if for_room {
            copy_newest(shared, layer);
        }
        let (stopped, room_back) = match for_room {
            true => shared.pause_for_room(rooms_seen, wait),
            false => (shared.pause(wait), false),
        };
        if stopped {
            layer
                .starved
                .store(false, std::sync::atomic::Ordering::Release);
            return Err(EngineError::Stopped);
        }
        wait = match room_back {
            true => Duration::from_millis(50),
            false => (wait * 2).min(Duration::from_secs(1)),
        };
    };
    layer
        .starved
        .store(false, std::sync::atomic::Ordering::Release);
    // A grant says the pool is no longer short only where it leaves room
    // above the reserve: one that takes the last segment over it leaves the
    // pool as short as the refusal before, and the guest's writes that wait
    // go on only once their own room is granted. Asked only after a refusal,
    // so a grant at a pool with room asks nothing more.
    // Asked only after a refusal of the push's own (not while the pool is
    // only within the band over its reserve, which its looks clear).
    let still_short = layer.short.load(std::sync::atomic::Ordering::Acquire)
        && shared
            .cluster
            .room()
            .is_some_and(|(free, kept)| free <= kept);
    layer.trace(|| {
        format!("the push is granted segment {ordinal}: the pool is short still: {still_short}")
    });
    if !still_short {
        layer
            .short
            .store(false, std::sync::atomic::Ordering::Release);
    }
    let place = taken(shared, &layer.name, segment, SegmentKind::Log, ordinal)?;
    layer.store.set_place(ordinal, place.clone());
    layer.changed.notify_all();
    Ok(place)
}

/// Holds `place` as segment `index` of `layer`'s checkpoint slot `slot`, only
/// if the slot has none there yet, under one look at the checkpoints: the
/// push and the checkpoint's writer each take a grant for a slot without
/// holding them, and the later of two would else put the other's place out
/// of the slot, held and known to no one. One that comes second is given
/// back. Whether it was held.
fn hold_slot_place(shared: &Shared, layer: &Layer, slot: u8, index: u32, place: PoolPlace) -> bool {
    let mut held = layer.checkpoints();
    let places = &mut held.places[usize::from(slot)];
    if places.contains_key(&index) {
        drop(held);
        tracing::info!(layer = %layer.name, slot, index, on = %place.name, at = place.at, "a checkpoint slot was given a place twice: the second is given back");
        shared.tell(Told::GivenBack {
            layer: AnyLayer::Disk(layer.name.clone()),
            segments: vec![(place.name.clone(), place.at)],
        });
        return false;
    }
    places.insert(index, place);
    true
}

/// The checkpoint slot of `layer` that holds no place for its first segment,
/// if one does not.
fn slot_without_place(layer: &Layer) -> Option<u8> {
    let held = layer.checkpoints();
    (0..2u8).find(|slot| !held.places[usize::from(*slot)].contains_key(&0))
}

/// Gives back the places of the checkpoint slot `layer` writes next, for a
/// test of a layer of the build before: how many.
#[cfg(feature = "testing")]
pub(super) fn give_back_next_checkpoint_slot(shared: &Shared, layer: &Layer) -> usize {
    let places: Vec<PoolPlace> = {
        let mut held = layer.checkpoints();
        let slot = usize::from(held.next_slot);
        std::mem::take(&mut held.places[slot])
            .into_values()
            .collect()
    };
    if !places.is_empty() {
        shared.tell(Told::GivenBack {
            layer: AnyLayer::Disk(layer.name.clone()),
            segments: places
                .iter()
                .map(|place| (place.name.clone(), place.at))
                .collect(),
        });
    }
    places.len()
}

/// A place of the pool, by its pool volume and where in it.
#[cfg(feature = "testing")]
pub type PlaceAt = (PoolName, u64);

/// How a test leaves a checkpoint slot with a second place for its first
/// segment.
#[cfg(feature = "testing")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Twice {
    /// The slot written next has a new place taken as its own, the one it
    /// had kept held: its next checkpoint goes to the new place, and the
    /// old keeps the older one, as a take-over that missed it left it.
    Newer,
    /// The newest written slot has a second place with its header and no
    /// checkpoint in it: as a take-over stopped before it wrote there.
    HeaderOnly,
    /// The newest written slot's checkpoint copied whole to a second place:
    /// the same sequence twice.
    SameStream,
}

/// Leaves a checkpoint slot of `layer` with a second place for its first
/// segment, as `twice` says: the place it had, and the second.
#[cfg(feature = "testing")]
pub(super) fn checkpoint_slot_twice(
    shared: &Shared,
    layer: &Layer,
    twice: Twice,
) -> Result<(PlaceAt, PlaceAt), EngineError> {
    let slot = {
        let held = layer.checkpoints();
        match twice {
            Twice::Newer => held.next_slot,
            Twice::HeaderOnly | Twice::SameStream => 1 - held.next_slot,
        }
    };
    let had = layer.checkpoints().places[usize::from(slot)]
        .get(&0)
        .map(|place| (place.name.clone(), place.at))
        .ok_or_else(|| EngineError::Invalid(String::from("the slot has no place")))?;
    let segment = shared
        .cluster
        .segment(AnyLayer::Disk(layer.name.clone()))
        .map_err(|_| EngineError::Invalid(String::from("no segment for a second place")))?;
    let place = taken(
        shared,
        &layer.name,
        segment,
        SegmentKind::Checkpoint,
        u32::from(slot),
    )?;
    let second = (place.name.clone(), place.at);
    match twice {
        Twice::Newer => {
            layer.checkpoints().places[usize::from(slot)].insert(0, place);
        }
        Twice::HeaderOnly => {}
        Twice::SameStream => {
            let first = layer.checkpoints().places[usize::from(slot)]
                .get(&0)
                .cloned()
                .ok_or_else(|| EngineError::Invalid(String::from("the slot has no place")))?;
            let mut body = vec![0; usize::try_from(shared.segment - BLOCK_U64).unwrap_or(0)];
            first.pool.read(first.at + BLOCK_U64, &mut body)?;
            place.pool.write(place.at + BLOCK_U64, &body)?;
            place.pool.flush()?;
        }
    }
    Ok((had, second))
}

/// A place for a checkpoint: a grant without waiting. At a short pool a
/// checkpoint is what gives room back, so it is a second kind of loan, under
/// the same rule as the push's: lent its place only when the layer holds
/// more segments its map no longer reaches than it owes already, and counted
/// as owed until what the checkpoint frees is given back. It is never left
/// open: let go for a switch, the place is the layer's like any of its
/// checkpoint places and goes with it; dropped, the layer is made whole and
/// gives back what its map no longer reaches; at a crash before the
/// checkpoint is written, the place is found at the next open as the
/// layer's checkpoint place (its header written) or as a stray given back
/// (not). Lent nothing, the checkpoint waits for its next turn: it never
/// holds up the push.
fn checkpoint_segment(
    shared: &Shared,
    layer: &Layer,
    any: &AnyLayer,
) -> Result<Segment, EngineError> {
    if let Ok(segment) = shared.segment(any.clone()) {
        return Ok(segment);
    }
    layer
        .short
        .store(true, std::sync::atomic::Ordering::Release);
    let returns = layer.unreached_below_pushed();
    let owed = layer.owed.load(std::sync::atomic::Ordering::Acquire);
    if owed < returns {
        let mut lent = shared.lend(
            any.clone(),
            1,
            u32::try_from(returns - owed).unwrap_or(u32::MAX),
        );
        if lent.len() == 1 {
            layer.owed.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            layer
                .borrowed
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            layer
                .borrowed_for_checkpoints
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            tracing::info!(layer = %layer.name, returns, "the pool is short: a checkpoint is lent its place, and repays it with what it gives back");
            return Ok(lent.remove(0));
        }
        if !lent.is_empty() {
            shared.tell(Told::GivenBack {
                layer: any.clone(),
                segments: lent
                    .into_iter()
                    .map(|segment| (segment.on, segment.at))
                    .collect(),
            });
        }
    }
    Err(EngineError::Invalid(format!(
        "the pool has no free segment for a checkpoint of {}, and the layer is lent none; it is written at its next turn",
        layer.name
    )))
}

/// At a short pool, borrows the segments the log lacks from `ordinal` up to
/// the last it has written into, all of them or none, out of what the worker
/// keeps for what is new: only as many as the segments its map no longer
/// reaches, those it holds and those of the tail itself, which a checkpoint
/// past what is borrowed for gives back.
/// None when the worker lends none, or not all.
///
/// So what a layer has borrowed is at every instant at most what it gives
/// back (its returns: placed segments below what is pushed that the map no
/// longer reaches, less what it owes already), and those returns are
/// certain: a loan places the whole tail, so the push reaches the log's end,
/// the checkpoint is written there (a checkpoint is taken at the log's end
/// and written once the push has reached it), and it gives them back. A loan
/// of part of the tail would leave the push short of the end and the
/// checkpoint unwritten: repaid only by room from outside, it would hold part
/// of what is kept for what is new with nothing on its way back. For the same
/// reason a loan leaves one return for the next checkpoint's place while its
/// slot holds none (`checkpoint_room_lacking`): lent it, the checkpoint can be
/// written, and the rest comes back.
fn borrow(shared: &Shared, layer: &Layer, ordinal: u32) -> Result<Option<PoolPlace>, EngineError> {
    let (wanted, returns, parts) = {
        let log = layer.log();
        let last = layer
            .store
            .ordinal(log.end.saturating_sub(BLOCK_U64 + 1).max(log.pushed));
        let wanted: Vec<u32> = (ordinal..=last)
            .filter(|ordinal| layer.store.place(*ordinal).is_none())
            .collect();
        let before = layer.store.ordinal(log.pushed);
        let end = log.end;
        drop(log);
        let map = layer
            .map
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let live = map.live();
        let returns = layer
            .store
            .placed()
            .into_iter()
            .filter(|placed| *placed < before && !live.contains_key(placed))
            .count();
        // The tail's own segments the map no longer reaches come back with
        // the rest once the push and the checkpoint pass them: written over
        // already, the log never reaches them again. Not the one the log
        // ends in, where the next writes go: it may be reached yet.
        let ends_in = layer.store.ordinal(end);
        let unreached = wanted
            .iter()
            .filter(|ordinal| **ordinal != ends_in && !live.contains_key(ordinal))
            .count();
        let parts = format!(
            "{returns} held below the push + {unreached} of the tail; the log ends in {ends_in}"
        );
        (wanted, returns + unreached, parts)
    };
    let (Ok(count), Ok(returns)) = (u32::try_from(wanted.len()), u32::try_from(returns)) else {
        return Ok(None);
    };
    let owed =
        u32::try_from(layer.owed.load(std::sync::atomic::Ordering::Acquire)).unwrap_or(u32::MAX);
    // What the next checkpoint needs a place for is kept out of what is lent:
    // that checkpoint is what turns the returns into room.
    let returns = returns
        .saturating_sub(owed)
        .saturating_sub(layer.checkpoint_room_lacking());
    if count == 0 || count > returns {
        if layer.unlent_now() != Some((count, returns)) {
            layer.trace(|| format!("unlent: wanted {wanted:?}, returns {returns} ({parts}), owed {owed}, checkpoint lacking {}", layer.checkpoint_room_lacking()));
        }
        // A tail longer than what the layer gives back is a layer that
        // grows: lent nothing, it waits for room, and says by how much.
        *layer
            .unlent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((count, returns));
        return Ok(None);
    }
    let any = AnyLayer::Disk(layer.name.clone());
    let lent = shared.lend(any.clone(), count, returns);
    layer.trace(|| {
        format!(
            "lend {wanted:?} on {returns} returns ({parts}): lent {}",
            lent.len()
        )
    });
    if lent.len() != wanted.len() {
        // Lent nothing though the layer gives back enough: the pool had too
        // few places. Said as it is now, not as an earlier refusal had it.
        *layer
            .unlent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((count, returns));
        if !lent.is_empty() {
            tracing::info!(layer = %layer.name, asked = count, lent = lent.len(), "a loan lent in part is given back");
            shared.tell(Told::GivenBack {
                layer: any,
                segments: lent
                    .into_iter()
                    .map(|segment| (segment.on, segment.at))
                    .collect(),
            });
        }
        return Ok(None);
    }
    // All of the loan or none of it: each place is made the layer's (its
    // header written) before any is set in the store, so nothing reads or
    // writes a place of a loan that may yet be given back. One whose header
    // the pool refuses is given back by `taken`; then those made before it
    // are given back as a give-back of the log's segments gives them back,
    // and the rest as they were lent, and the layer owes nothing for it:
    // the next borrow asks for the whole tail again.
    let mut made = Vec::with_capacity(wanted.len());
    let mut lent = lent.into_iter();
    for at in &wanted {
        let Some(segment) = lent.next() else { break };
        match taken(shared, &layer.name, segment, SegmentKind::Log, *at) {
            Ok(place) => made.push((*at, place)),
            Err(error) => {
                let rest: Vec<_> = lent.map(|segment| (segment.on, segment.at)).collect();
                tracing::info!(layer = %layer.name, made = made.len(), rest = rest.len(), "a loan one of whose places was not made the layer's is given back whole");
                if !made.is_empty() {
                    shared.give_back_log(
                        &any,
                        made.into_iter()
                            .map(|(at, place)| ((place.name, place.at), at))
                            .collect(),
                    );
                }
                if !rest.is_empty() {
                    shared.tell(Told::GivenBack {
                        layer: any,
                        segments: rest,
                    });
                }
                return Err(error);
            }
        }
    }
    for (at, place) in made {
        layer.store.set_place(at, place);
    }
    layer
        .owed
        .fetch_add(u64::from(count), std::sync::atomic::Ordering::AcqRel);
    layer
        .borrowed
        .fetch_add(u64::from(count), std::sync::atomic::Ordering::AcqRel);
    *layer
        .unlent
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    tracing::info!(layer = %layer.name, borrowed = count, returns, "the pool is short: the layer borrows what its log lacks, and gives back what its map no longer reaches once it is pushed and checkpointed");
    layer.changed.notify_all();
    Ok(layer.store.place(ordinal))
}

/// Hands back what was kept for a put on its way, now landed. A place so
/// given back is room in the pool: a write of this layer's that waits for
/// room asks for it at once, not after the backoff the pool's refusals ran
/// up.
fn hand_back_kept(shared: &Shared, layer: &Layer) {
    if shared.give_back_later() && layer.room_wanted.load(std::sync::atomic::Ordering::Acquire) != 0
    {
        *layer
            .room_asked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            (Instant::now(), ROOM_ASKED_FIRST);
    }
}

/// Asks again, without waiting, for room a guest's write waits for at a
/// short pool: a place for each segment it needs, from the one the log ends
/// in. What the layer gave back meanwhile is among what the pool has.
fn room_for_waiting(shared: &Shared, layer: &Arc<Layer>) {
    let wanted = layer.room_wanted.load(std::sync::atomic::Ordering::Acquire);
    if wanted == 0 {
        return;
    }
    if shared
        .room_asks_held
        .load(std::sync::atomic::Ordering::Acquire)
    {
        return;
    }
    hand_back_kept(shared, layer);
    let first = {
        let log = layer.log();
        if log.phase != Phase::Live || log.released || log.dropped {
            return;
        }
        layer.store.ordinal(log.end)
    };
    let last = u32::try_from(wanted - 1).unwrap_or(u32::MAX);
    // Granted already: the writes that wait go on as they look again.
    if (first..=last).all(|ordinal| layer.store.place(ordinal).is_some()) {
        return;
    }
    let any = AnyLayer::Disk(layer.name.clone());
    {
        let asked = layer
            .room_asked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if Instant::now() < asked.0 {
            return;
        }
    }
    for ordinal in first..=last {
        if layer.store.place(ordinal).is_some() {
            continue;
        }
        layer.trace(|| format!("room for the waiting write asked for {ordinal}"));
        *layer
            .room_last_asked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Instant::now());
        let back = shared.room_back_count();
        let Ok(segment) = shared.segment(any.clone()) else {
            let mut asked = layer
                .room_asked
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let next = asked.1;
            *asked = (
                Instant::now() + next,
                (next * 2).min(Duration::from_secs(1)),
            );
            drop(asked);
            layer.trace(|| {
                format!(
                    "room for the waiting write refused for {ordinal}: asked again in {next:?} ({:?})",
                    std::thread::current().id()
                )
            });
            // After the backoff is set, so room that comes back from now on
            // resets it.
            shared.wait_for_room_back(layer, back);
            return;
        };
        layer.trace(|| {
            format!("room for the waiting write: {ordinal} granted by the pool, taking it")
        });
        // Granted: the writes that wait have their room, being taken.
        let taking = Taking::new(layer);
        let Ok(place) = taken(shared, &layer.name, segment, SegmentKind::Log, ordinal) else {
            return;
        };
        layer.store.set_place(ordinal, place);
        drop(taking);
    }
    layer.trace(|| {
        format!(
            "room for the waiting write granted, {first}..={last} ({:?})",
            std::thread::current().id()
        )
    });
    layer
        .short
        .store(false, std::sync::atomic::Ordering::Release);
    *layer
        .unlent
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    *layer
        .room_asked
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = (Instant::now(), ROOM_ASKED_FIRST);
    layer.changed.notify_all();
}

/// Counts a push thread of the layer ended, whatever way it returns.
struct PushEnded<'a>(&'a Layer);

impl Drop for PushEnded<'_> {
    fn drop(&mut self) {
        self.0
            .pushes
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        self.0.changed.notify_all();
    }
}

fn push_range(
    shared: &Arc<Shared>,
    layer: &Arc<Layer>,
    from: u64,
    to: u64,
) -> Result<(), EngineError> {
    let mark = shared.pools.mark();
    let ordinal = layer.store.ordinal(from);
    let place = match layer.store.place(ordinal) {
        Some(place) => place,
        None => log_place(shared, layer, ordinal)?,
    };
    let mut data = vec![0; (to - from) as usize];
    layer
        .store
        .read_local(from, &mut data)
        .map_err(|error| EngineError::Invalid(error.to_string()))?;
    // A part whose sync failed goes to the pool only as its machine wrote it:
    // every batch of the range is read whole first (its descriptor, each data
    // entry's checksum), or nothing of it is put. Only such a part is read so.
    if layer.store.failed_parts().contains(&ordinal)
        && let Some(torn) = torn_at(&data, from, layer.tag, shared.segment)
    {
        return Err(lost_here(shared, layer, ordinal, torn));
    }
    let (sender, receiver) = std::sync::mpsc::channel();
    let pieces = data.chunks(super::format::PIECE as usize).count();
    let base = place.at + from % shared.segment;
    for (index, piece) in data.chunks(super::format::PIECE as usize).enumerate() {
        let sender = sender.clone();
        place.pool.write_then(
            base + (index as u64) * super::format::PIECE,
            Arc::from(piece),
            Box::new(move |written| {
                let _ = sender.send(written);
            }),
        );
    }
    drop(sender);
    super::place::every_answer(&receiver, pieces)?;
    flush_all(&[&place], mark)?;
    Ok(())
}

/// Where in `data`, read from `from` of a layer's log (whole batches, within
/// one segment), the first batch lies that does not read back whole: its
/// descriptor not one of the layer's (`tag`), past the segment's end, or a
/// data entry whose checksum does not match. None when every batch does.
fn torn_at(data: &[u8], from: u64, tag: u64, segment: u64) -> Option<u64> {
    let mut at = 0usize;
    while at < data.len() {
        let here = from + at as u64;
        let descriptor = data
            .get(at..at + BLOCK)
            .and_then(|block| Descriptor::decode(block).ok())
            .filter(|descriptor| {
                descriptor.tag == tag && here % segment + descriptor.bytes() <= segment
            });
        let Some(descriptor) = descriptor else {
            return Some(here);
        };
        let end = at + usize::try_from(descriptor.bytes()).unwrap_or(usize::MAX);
        let Some(payload) = data.get(at + BLOCK..end) else {
            return Some(here);
        };
        let mut offset = 0usize;
        for entry in &descriptor.entries {
            if let EntryKind::Data { crc } = entry.kind {
                let len = entry.sectors as usize * 512;
                if payload
                    .get(offset..offset + len)
                    .is_none_or(|bytes| data_crc(bytes) != crc)
                {
                    return Some(here);
                }
                offset += len;
            }
        }
        at = end;
    }
    None
}

/// Layer `layer` can go on here no more: part `ordinal` of its copy failed a
/// sync and no longer reads back what was written there (a batch at `torn`
/// does not read whole). Nothing of the part is put in the pool; the layer
/// is lost here, its volumes served here no longer, and the worker is told
/// why. The copy is kept as it is, to be looked at.
fn lost_here(shared: &Shared, layer: &Layer, ordinal: u32, torn: u64) -> EngineError {
    let part = layer.store.dir().join(ordinal.to_string());
    let why = format!(
        "part {} of this worker's copy of layer {} failed a sync and no longer reads back what was written there (the batch at {torn} does not read whole): nothing of it is put in the pool, and the layer is carried on from what the pool has",
        part.display(),
        layer.name
    );
    tracing::error!(layer = %layer.name, part = %part.display(), torn, "a part of this worker's copy that failed a sync no longer reads back what was written there: nothing of it is put in the pool, and its volume is served here no longer");
    lose(shared, layer, why)
}

/// Layer `layer` can go on here no more, for `why`: it is lost here, its
/// volumes are served here no longer, and the worker is told why, once.
pub(super) fn lose(shared: &Shared, layer: &Layer, why: String) -> EngineError {
    if layer.lost.set(why.clone()).is_ok() {
        layer.changed.notify_all();
        shared.lost(&layer.name, &why);
    }
    EngineError::Corrupt(AnyLayer::Disk(layer.name.clone()), why)
}

/// Every place a frozen layer this storage server wrote from its first is
/// made of: each segment its log still holds, each place of both checkpoint
/// slots, and the map's places just written. The same as a switch names
/// for a live layer, with the map.
fn made_of(layer: &Layer, map: &BTreeMap<u32, PoolPlace>) -> Vec<(PoolName, u64)> {
    let checkpoints = layer.checkpoints();
    let mut places: Vec<(PoolName, u64)> = layer
        .store
        .places()
        .iter()
        .chain(checkpoints.places.iter().flat_map(|slot| slot.values()))
        .chain(map.values())
        .map(|place| (place.name.clone(), place.at))
        .collect();
    places.sort();
    places.dedup();
    places
}

/// The file in a layer's dir that says its copy was made safe on this
/// worker's disk, through where, before the layer was told whole: a copy of
/// a whole layer without it (of an older build, or left by a power loss) is
/// not read past its fetched chunks.
pub const SAFE: &str = "safe";

/// The file in a frozen layer's dir that says where its freeze found it
/// ends, written and made safe before the freeze is told.
pub const FROZEN: &str = "frozen";

pub use super::store::FOLLOWS;

/// How long a new live layer's push waits for its link to be made safe by
/// the freeze's sync thread before it makes it safe itself.
const LINK_WAITS: Duration = Duration::from_secs(5);

/// Records that new live layer `next`, made by a freeze of `frozen` with its
/// link already in its dir (see [`LayerStore::open_following`]), follows it:
/// its link is made safe off the hold, before anything of it is pushed (see
/// [`Layer::make_follows_safe`]). A link torn or left empty (the program
/// ended between the file's making and its write, before the layer took any
/// write) reads as no link: the layer it would name holds nothing.
pub fn follows(followers: &Followers, next: &Layer, frozen: &LayerName) {
    // After the file, which the layer's opening wrote: the table never
    // names a link the disk lacks for long, and no walk of this layer runs
    // meanwhile (its volume is warm here).
    followers.add(frozen, &next.name, next.store.dir().to_path_buf());
    next.follows_unsafe
        .store(true, std::sync::atomic::Ordering::Release);
}

/// The link the layer whose dir is `dir` has: the layer followed, and the
/// one that follows it. None when it has none, or one torn (bytes that are
/// not text among them: a write cut inside a name); a failure to read it
/// otherwise is said as such.
fn link_at(dir: &Path) -> std::io::Result<Option<(LayerName, LayerName)>> {
    Ok(super::store::link_of(dir)?
        .map(|(frozen, follower)| (LayerName::from(frozen), LayerName::from(follower))))
}

/// How often the dirs held as unread are read again, besides at each open.
pub const SWEEP_UNREAD: Duration = Duration::from_secs(10);

/// The record, in the layers' root, of the layers opened live while a dir
/// could not be read: lines of the dir's file name and the layer's name,
/// escaped, a tab between.
const OPENED_WHILE_UNREAD: &str = "%opened-while-unread";

/// The most pairs the record of what was opened live while a dir could not
/// be read holds: one a pair of a dir held and a layer opened live meanwhile,
/// so it grows only while a dir stays unread and new layers are opened live.
/// Past it, a live open that would add a pair is refused, saying which dir
/// to mend: the record is rewritten whole at each pair added (about 80
/// bytes a pair, so at most about 330 KB).
pub const MOST_OPENED_WHILE_UNREAD: usize = 4096;

fn opened_while_unread(root: &Path) -> Result<BTreeSet<(String, String)>, EngineError> {
    let path = root.join(OPENED_WHILE_UNREAD);
    let record = super::store::read_unless_gone(&path).map_err(|source| EngineError::Io {
        what: format!("reading {}", path.display()),
        source,
    })?;
    Ok(record
        .map(|record| {
            String::from_utf8_lossy(&record)
                .lines()
                .filter_map(|line| {
                    let (dir, layer) = line.split_once('\t')?;
                    Some((dir.to_owned(), super::store::unescaped(layer)?))
                })
                .collect()
        })
        .unwrap_or_default())
}

fn write_opened_while_unread(
    root: &Path,
    opened: &BTreeSet<(String, String)>,
) -> std::io::Result<()> {
    let path = root.join(OPENED_WHILE_UNREAD);
    if opened.is_empty() {
        return match fs::remove_file(&path) {
            Ok(()) => fs::File::open(root)?.sync_all(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        };
    }
    let text: String = opened
        .iter()
        .map(|(dir, layer)| format!("{dir}\t{}\n", super::store::escaped(layer)))
        .collect();
    let temporary = root.join(format!("{OPENED_WHILE_UNREAD}.new"));
    fs::write(&temporary, text)?;
    fs::File::open(&temporary)?.sync_all()?;
    fs::rename(&temporary, &path)?;
    fs::File::open(root)?.sync_all()?;
    crate::durable::synced(&path);
    Ok(())
}

/// The record of what was opened live while a dir could not be read, as
/// last read or written: read from the root once, the first time it is
/// needed (and again after a read that failed).
fn record<'a>(
    kept: &'a mut Option<BTreeSet<(String, String)>>,
    root: &Path,
) -> Result<&'a mut BTreeSet<(String, String)>, EngineError> {
    if kept.is_none() {
        *kept = Some(opened_while_unread(root)?);
    }
    Ok(kept.get_or_insert_with(BTreeSet::new))
}

/// Writes `opened` as the record, and keeps it as last written once it is.
fn rewrite(
    kept: &mut Option<BTreeSet<(String, String)>>,
    root: &Path,
    opened: BTreeSet<(String, String)>,
) -> std::io::Result<()> {
    // Not known as written until it is: read again at the next need.
    *kept = None;
    write_opened_while_unread(root, &opened)?;
    *kept = Some(opened);
    Ok(())
}

/// Takes `dir`'s lines out of the record of what was opened while it could
/// not be read, once it reads.
fn settled_unread(
    kept: &mut Option<BTreeSet<(String, String)>>,
    root: &Path,
    dir: &Path,
) -> Result<(), EngineError> {
    let Some(file) = dir.file_name().and_then(|file| file.to_str()) else {
        return Ok(());
    };
    let opened = record(kept, root)?;
    if !opened.iter().any(|(held, _)| held == file) {
        return Ok(());
    }
    let left = opened
        .iter()
        .filter(|(held, _)| held != file)
        .cloned()
        .collect();
    rewrite(kept, root, left).map_err(|source| EngineError::Io {
        what: format!("rewriting {}", root.join(OPENED_WHILE_UNREAD).display()),
        source,
    })
}

fn unread(path: &Path, source: std::io::Error) -> EngineError {
    EngineError::Io {
        what: format!(
            "reading {}, which says whether a layer here follows another",
            path.display()
        ),
        source,
    }
}

/// Which layers here follow which, by the links in their dirs (a `follows`
/// file, or a record that carries the link): read from every dir once, as
/// the storage server starts (after the copies an open held aside are put
/// back), and kept in step by the freezes that make links, the copies put
/// back and the openings that forget them, so that opening a disk reads no
/// dir but those a link names. What it holds is every link on the disk and
/// perhaps more: a dir let go takes its link with it, and a link asked for
/// is read again from its dir, so one gone (or torn) is no link and leaves
/// the table as it is found. What cannot be read is never taken as no link:
/// its dir is held as unread, and the opens it may matter to fail saying so
/// until it reads.
#[derive(Default)]
pub struct Followers {
    by_frozen: Mutex<BTreeMap<LayerName, BTreeMap<LayerName, PathBuf>>>,
    /// The layers' dirs whose links could not be read, and why: their links
    /// are not in the table. While any is here, no layer is gone on in, or
    /// opened live, on the word that nothing follows it (see
    /// [`Self::all_known`], [`Self::forget`]); each is read again at every
    /// open and at the sweep, and leaves once it reads or is gone.
    unread: Mutex<BTreeMap<PathBuf, String>>,
    /// The record of the layers opened live while a dir could not be read,
    /// as last read or written (None until it is needed), held over every
    /// read and write of it: an open and the sweep never write it over each
    /// other.
    marking: Mutex<Option<BTreeSet<(String, String)>>>,
    /// Whether the record could not be read or written at the last need of
    /// it: said once until it can be again.
    record_failed: std::sync::atomic::AtomicBool,
    /// The dirs of links to a layer whose removal was not made safe (its
    /// dir's sync failed): made safe at the next forgetting of the layer,
    /// before its open goes on.
    unsafe_removals: Mutex<BTreeMap<LayerName, Vec<PathBuf>>>,
}

impl Followers {
    /// Adds every link in the layers' dirs under `root`.
    /// The dirs are looked in from up to READERS threads at once: on a cold
    /// cache each look is a read of the disk, and the disk answers many at
    /// once faster than one after another. The table is the same in any
    /// order. A dir that cannot be read is held as unread (see
    /// [`Self::hold_unread`]): only a root that cannot be listed fails.
    pub fn read(&self, root: &Path) -> Result<(), EngineError> {
        const READERS: usize = 16;
        let started = Instant::now();
        let dirs = fs::read_dir(root)
            .map_err(|source| unread(root, source))?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<Result<Vec<PathBuf>, _>>()
            .map_err(|source| unread(root, source))?;
        let each = dirs.len().div_ceil(READERS).max(1);
        std::thread::scope(|scope| {
            // Every reader is joined, whatever an earlier one answered: the
            // first failure is the read's.
            let mut failed = None;
            let mut readers = Vec::new();
            for (at, dirs) in dirs.chunks(each).enumerate() {
                let reader = std::thread::Builder::new()
                    .name(format!("virtax-links-{at}"))
                    .spawn_scoped(scope, move || {
                        for dir in dirs {
                            self.add_dir_or_hold(root, dir);
                        }
                        Ok::<(), EngineError>(())
                    });
                let reader = match reader {
                    Ok(reader) => reader,
                    // No thread for these: they are read here.
                    Err(_) => {
                        for dir in dirs {
                            self.add_dir_or_hold(root, dir);
                        }
                        continue;
                    }
                };
                readers.push((reader, dirs));
            }
            for (reader, dirs) in readers {
                let read = reader.join().unwrap_or_else(|_| {
                    Err(EngineError::Invalid(format!(
                        "a reader of the links of the layers here panicked, reading the dirs from {} to {}",
                        dirs.first().map_or_else(String::new, |dir| dir.display().to_string()),
                        dirs.last().map_or_else(String::new, |dir| dir.display().to_string()),
                    )))
                });
                if let Err(error) = read {
                    failed.get_or_insert(error);
                }
            }
            failed.map_or(Ok(()), Err)
        })?;
        tracing::info!(dirs = dirs.len(), took = ?started.elapsed(), "the links of the layers here to those they follow are read");
        Ok(())
    }

    /// Adds the link of the dir `dir`, or, if it cannot be read (nor
    /// settled with what was opened live while it could not), holds the dir
    /// as unread: one dir that cannot be read fails nothing but the opens it
    /// may matter to. A dir that reads is no longer held (one put back at
    /// the start is read again by the start's read), and has its lines taken
    /// out of the record
    /// of what was opened live while it could not be read (a dir unread in
    /// an earlier life, read at this start): they are applied, and needed no
    /// more.
    pub fn add_dir_or_hold(&self, root: &Path, dir: &Path) {
        let added = match link_at(dir) {
            Ok(Some((frozen, follower))) => self.add_unless_older(root, dir, &frozen, &follower),
            Ok(None) => Ok(()),
            Err(source) => Err(unread(dir, source)),
        };
        if let Err(why) = added {
            self.hold_unread(dir, &why);
            return;
        }
        // Read now, its link is known: no longer held, as at a read again.
        self.unread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(dir);
        let settled = {
            let mut marking = self
                .marking
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            settled_unread(&mut marking, root, dir)
        };
        if let Err(error) = settled {
            tracing::warn!(dir = %dir.display(), %error, "the record of the layers opened live while a dir could not be read is kept: it is settled again once the dir is read again");
        }
    }

    /// Adds the link of `follower`, in `dir`, to `frozen`, unless `frozen`
    /// was opened live here while `dir` could not be read: the link is then
    /// of an older life of it, and is taken away for good as an open live
    /// takes it away (see [`Self::forget`]).
    fn add_unless_older(
        &self,
        root: &Path,
        dir: &Path,
        frozen: &LayerName,
        follower: &LayerName,
    ) -> Result<(), EngineError> {
        let mut marking = self
            .marking
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let opened = record(&mut marking, root)?;
        let older = dir
            .file_name()
            .and_then(|file| file.to_str())
            .is_some_and(|file| opened.contains(&(file.to_owned(), frozen.to_string())));
        if !older {
            self.add(frozen, follower, dir.to_path_buf());
            return Ok(());
        }
        tracing::warn!(layer = %frozen, %follower, "a layer whose dir could not be read follows a layer opened live here meanwhile: its link is taken away, as an open live takes it away; the layer is left on this worker's disk, never told and never served");
        super::store::forget_link(dir).map_err(|source| EngineError::Io {
            what: format!(
                "taking away the record that layer {follower} follows layer {frozen}, which was opened live here while it could not be read"
            ),
            source,
        })?;
        Ok(())
    }

    /// Holds `dir` as unread, saying so once.
    fn hold_unread(&self, dir: &Path, why: &EngineError) {
        let mut unread = self
            .unread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if unread.insert(dir.to_path_buf(), why.to_string()).is_none() {
            tracing::error!(dir = %dir.display(), %why, "a layer's dir on this worker's disk cannot be read: its layer is not opened, and no disk this worker had open is opened again, nor any layer opened live without a record of it, until it reads; nothing in it is touched, and it is read again at each open and every {} s", SWEEP_UNREAD.as_secs());
        }
    }

    /// Reads again every dir held as unread: each that reads now has its
    /// link added, or is gone, and is no longer held.
    pub fn read_unread_again(&self, root: &Path) {
        let held: Vec<PathBuf> = self
            .unread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .cloned()
            .collect();
        for dir in held {
            let read = match link_at(&dir) {
                Ok(Some((frozen, follower))) => {
                    self.add_unless_older(root, &dir, &frozen, &follower)
                }
                Ok(None) => Ok(()),
                Err(_) => continue,
            };
            if let Err(error) = read {
                tracing::warn!(dir = %dir.display(), %error, "a layer's dir that could not be read reads now, and what was opened meanwhile could not be settled with it: it stays held");
                continue;
            }
            self.unread
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&dir);
            let settled = {
                let mut marking = self
                    .marking
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                settled_unread(&mut marking, root, &dir)
            };
            if let Err(error) = settled {
                tracing::warn!(dir = %dir.display(), %error, "the record of the layers opened live while a dir could not be read is kept: it is settled again at the next read");
            }
            tracing::info!(dir = %dir.display(), "a layer's dir that could not be read reads again: its layer opens, and what follows which here is known again");
        }
    }

    /// Why `dir` is held as unread, if it is.
    pub fn unread_why(&self, dir: &Path) -> Option<String> {
        self.unread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(dir)
            .cloned()
    }

    /// Whether every link here is known: no dir is held as unread (as last
    /// read: see [`Self::read_unread_again`]); one still held is said.
    pub fn all_known(&self) -> Result<(), (PathBuf, String)> {
        match self
            .unread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .next()
        {
            Some((dir, why)) => Err((dir.clone(), why.clone())),
            None => Ok(()),
        }
    }

    /// Records, made safe, that `live` is opened live here while dirs are
    /// held as unread: a link to it any of them is found to hold once it
    /// reads is of an older life of it, never gone on in. Nothing is
    /// recorded while every link is known.
    pub fn opening_live(&self, root: &Path, live: &LayerName) -> Result<(), EngineError> {
        let held: Vec<String> = self
            .unread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .filter_map(|dir| dir.file_name()?.to_str().map(str::to_owned))
            .collect();
        if held.is_empty() {
            return Ok(());
        }
        let mut marking = self
            .marking
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let recorded = record(&mut marking, root)
            .map(|opened| {
                let new: Vec<(String, String)> = held
                    .iter()
                    .map(|dir| (dir.clone(), live.to_string()))
                    .filter(|pair| !opened.contains(pair))
                    .collect();
                (opened.clone(), new)
            })
            .inspect_err(|error| self.record_failed_once(error))?;
        let (mut opened, new) = recorded;
        if new.is_empty() {
            return Ok(());
        }
        if opened.len() + new.len() > MOST_OPENED_WHILE_UNREAD {
            let (dir, _) = &new[0];
            return Err(EngineError::Unread(format!(
                "layer {live} is not opened live here: {MOST_OPENED_WHILE_UNREAD} layers have been opened live while {dir} in the layers' dir on this worker's disk could not be read, and no more are recorded until it reads or is removed"
            )));
        }
        opened.extend(new);
        let path = root.join(OPENED_WHILE_UNREAD);
        match rewrite(&mut marking, root, opened) {
            Ok(()) => {
                if self
                    .record_failed
                    .swap(false, std::sync::atomic::Ordering::AcqRel)
                {
                    tracing::info!(record = %path.display(), "the record of the layers opened live while a layer's dir cannot be read is written again: live opens go on");
                }
                Ok(())
            }
            Err(source) => {
                let error = EngineError::Io {
                    what: format!(
                        "recording, in {}, that layer {live} is opened live while a layer's dir here cannot be read",
                        path.display()
                    ),
                    source,
                };
                self.record_failed_once(&error);
                Err(error)
            }
        }
    }

    /// Says once that the record of what was opened live while a dir could
    /// not be read cannot be read or written.
    fn record_failed_once(&self, error: &EngineError) {
        if !self
            .record_failed
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            tracing::error!(%error, "the record of the layers opened live while a layer's dir cannot be read cannot be read or written: a layer not recorded in it is not opened live here until it can be (a disk new to this worker, or one taken over); one recorded already is");
        }
    }

    fn links(
        &self,
    ) -> std::sync::MutexGuard<'_, BTreeMap<LayerName, BTreeMap<LayerName, PathBuf>>> {
        self.by_frozen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn add(&self, frozen: &LayerName, follower: &LayerName, dir: PathBuf) {
        self.links()
            .entry(frozen.clone())
            .or_default()
            .insert(follower.clone(), dir);
    }

    /// Takes away the link of `follower` to `frozen`, whose dir no longer
    /// says it.
    pub fn remove(&self, frozen: &LayerName, follower: &LayerName) {
        let mut links = self.links();
        if let Some(followers) = links.get_mut(frozen) {
            followers.remove(follower);
            if followers.is_empty() {
                links.remove(frozen);
            }
        }
    }

    /// The links to `frozen` whose dirs still say so. A row goes only when
    /// its dir says no such link; one that cannot be read stays, and the ask
    /// fails, to be read again at the next.
    fn of(&self, frozen: &LayerName) -> Result<Vec<(LayerName, PathBuf)>, EngineError> {
        let mut links = self.links();
        let Some(followers) = links.get_mut(frozen) else {
            return Ok(Vec::new());
        };
        let mut failed = None;
        followers.retain(|follower, dir| match link_at(dir) {
            Ok(link) => link.is_some_and(|(to, by)| to == *frozen && by == *follower),
            Err(source) => {
                failed.get_or_insert_with(|| unread(dir, source));
                true
            }
        });
        if let Some(failed) = failed {
            return Err(failed);
        }
        let found = followers
            .iter()
            .map(|(follower, dir)| (follower.clone(), dir.clone()))
            .collect();
        if followers.is_empty() {
            links.remove(frozen);
        }
        Ok(found)
    }

    /// The layers here that record that they follow `frozen`: the live
    /// layer a freeze here made of it, one at the most.
    pub fn followed_by(&self, frozen: &LayerName) -> Result<Vec<LayerName>, EngineError> {
        Ok(self
            .of(frozen)?
            .into_iter()
            .map(|(follower, _)| follower)
            .collect())
    }

    /// Takes away every link here to `live`, which is opened live and
    /// written again: a layer a freeze made of an older life of it is never
    /// gone on in. A link in a dir that cannot be read cannot be taken away:
    /// that `live` is opened meanwhile is recorded first, made safe, and the
    /// link is taken away once the dir reads (see [`Self::opening_live`]).
    pub fn forget(&self, root: &Path, live: &LayerName) -> Result<(), EngineError> {
        self.read_unread_again(root);
        self.opening_live(root, live)?;
        let pending = self
            .unsafe_removals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(live)
            .unwrap_or_default();
        for (at, dir) in pending.iter().enumerate() {
            if let Err(source) = super::store::sync_dir(dir) {
                self.unsafe_removals
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .entry(live.clone())
                    .or_default()
                    .extend(pending[at..].iter().cloned());
                return Err(EngineError::Io {
                    what: format!(
                        "making safe the removal of a record that a layer follows layer {live}, which is opened live again ({})",
                        dir.display()
                    ),
                    source,
                });
            }
        }
        for (follower, dir) in self.of(live)? {
            tracing::warn!(layer = %live, %follower, "a layer this worker froze, and the cluster did not hear of, is written again here: the layer the freeze made is left on this worker's disk, never told and never served; what was written to it was lost when another worker went on with the layer");
            // Not taken away for good, the layer is not opened: written again
            // with the link left, a power loss could have the next start go
            // on in the layer the freeze made. The row stays, for the next
            // open to try again.
            if let Err(source) = super::store::forget_link(&dir) {
                // The file may be gone already, its removal not safe: the
                // next forgetting makes it safe whatever the row says then.
                self.unsafe_removals
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .entry(live.clone())
                    .or_default()
                    .push(dir.clone());
                tracing::error!(layer = %live, %follower, %source, "the record that a layer follows one opened live again was not taken away: the layer is not opened");
                return Err(EngineError::Io {
                    what: format!(
                        "taking away the record that layer {follower} follows layer {live}, which is opened live again"
                    ),
                    source,
                });
            }
            self.remove(live, &follower);
        }
        Ok(())
    }
}

impl Layer {
    /// Makes this layer's record of the layer it follows safe, if a freeze
    /// wrote one not made safe yet: whether it is safe now. One whose sync
    /// fails stays to be made safe, and nothing of the layer is made safe
    /// ahead of it: its push waits and tries again, and a write-out leaves
    /// the layer's log as it is.
    pub fn make_follows_safe(&self) -> bool {
        let _making = self
            .follows_making
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !self
            .follows_unsafe
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return true;
        }
        // Its place in the dir was made safe with the layer's record, on the
        // hold: only what it holds is left.
        let path = self.store.dir().join(FOLLOWS);
        let synced = match crate::durable::sync_fails(&path) {
            true => Err(std::io::Error::other(
                "the disk failed to write the link out",
            )),
            false => fs::File::open(&path).and_then(|file| file.sync_all()),
        };
        if let Err(error) = synced {
            // A layer given up here meanwhile has no link left to keep: its
            // dir went with it, and that is not said.
            if self.log().dropped {
                return false;
            }
            tracing::warn!(layer = %self.name, %error, "the record of the layer this one follows was not made safe: nothing of the layer is made safe before it is");
            return false;
        }
        crate::durable::synced(&path);
        self.follows_unsafe
            .store(false, std::sync::atomic::Ordering::Release);
        self.changed.notify_all();
        true
    }

    /// Waits for this layer's link to be made safe by the freeze's sync
    /// thread, beside the frozen layer's copy; made safe here if that has not
    /// come within LINK_WAITS, or never was wanted. False if the layer's push
    /// is to end first.
    fn link_made_safe(&self, shared: &Shared) -> bool {
        let began = Instant::now();
        while self
            .follows_unsafe
            .load(std::sync::atomic::Ordering::Acquire)
        {
            // A layer given up here (dropped) has no link left to make
            // safe: its dir is gone with it, and its push ends.
            if shared.is_stopped() || self.is_removed() || self.log().dropped {
                return false;
            }
            // Made safe here past LINK_WAITS, tried again each second while
            // it fails.
            if began.elapsed() >= LINK_WAITS {
                if self.make_follows_safe() {
                    break;
                }
                self.wait_changed(Duration::from_secs(1));
                continue;
            }
            self.wait_changed(Duration::from_millis(20));
        }
        true
    }
}

/// Records, made safe itself, that `layer`'s copy is safe through `end`.
fn made_safe(layer: &Layer, end: u64) -> Result<(), EngineError> {
    record_safely(layer, SAFE, end)
}

/// Records, made safe itself, where `layer`, frozen by freeze `attempt`,
/// ends: only while that freeze is the last begun and was not refused, so a
/// write begun late never leaves the record of a refused freeze, or of an
/// earlier one over a later one's.
pub fn frozen_at(layer: &Layer, end: u64, attempt: u64) -> Result<(), EngineError> {
    crate::durable::start_waits(&layer.store.dir().join(FROZEN));
    let _recording = layer
        .recording
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if layer.freezes.load(std::sync::atomic::Ordering::Acquire) != attempt
        || layer
            .freeze_refused
            .load(std::sync::atomic::Ordering::Acquire)
            == attempt
    {
        return Err(EngineError::Invalid(format!(
            "where layer {} ends is not recorded: its freeze was refused, or another begun since",
            layer.name
        )));
    }
    record_safely(layer, FROZEN, end)
}

/// Begins a freeze of `layer`: which one it is.
pub fn freeze_begun(layer: &Layer) -> u64 {
    layer
        .freezes
        .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
        + 1
}

/// Takes away the record of where `layer` ends, of freeze `refused`, which
/// was refused: once any write of it under way has ended, and only while no
/// later freeze was begun. "Frozen" stays what the record means: a freeze
/// that was told.
pub fn not_frozen(layer: &Layer, refused: u64) {
    let _recording = layer
        .recording
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if layer.freezes.load(std::sync::atomic::Ordering::Acquire) != refused {
        return;
    }
    // A record of it not begun yet is never written.
    layer
        .freeze_refused
        .store(refused, std::sync::atomic::Ordering::Release);
    let dir = layer.store.dir();
    match fs::remove_file(dir.join(FROZEN)) {
        Ok(()) => {
            if let Err(error) = fs::File::open(dir).and_then(|directory| directory.sync_all()) {
                tracing::warn!(layer = %layer.name, %error, "the record of a refused freeze was taken away, and its directory not synced");
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            tracing::error!(layer = %layer.name, %error, "the record of a refused freeze was not taken away");
        }
    }
}

/// Where frozen layer `name`'s freeze recorded it ends, in its `dir`, if it
/// did.
/// A failure to read the record but its absence is said.
pub fn recorded_frozen_at(dir: &Path, name: &str) -> Result<Option<u64>, EngineError> {
    let path = dir.join(FROZEN);
    let record = super::store::read_unless_gone(&path).map_err(|source| EngineError::Io {
        what: format!("reading {}", path.display()),
        source,
    })?;
    Ok(record
        .and_then(|record| Pushed::decode(&record).ok())
        .filter(|marker| marker.tag == tag(name))
        .map(|marker| marker.through))
}

fn record_safely(layer: &Layer, file: &str, end: u64) -> Result<(), EngineError> {
    record_in(layer.store.dir(), file, layer.tag, end).map_err(|source| EngineError::Io {
        what: format!("recording {file} for layer {}", layer.name),
        source,
    })
}

/// Writes record `file` (a layer's tag and an end) in layer dir `dir`, made
/// safe: synced, renamed into place, its directory synced.
pub fn record_in(dir: &Path, file: &str, layer_tag: u64, end: u64) -> std::io::Result<()> {
    let path = dir.join(file);
    let temporary = dir.join(format!("{file}.new"));
    let marker = Pushed {
        tag: layer_tag,
        through: end,
    };
    fs::File::create(&temporary)
        .and_then(|mut file| {
            file.write_all(&marker.encode())?;
            crate::durable::sync_waits(&path);
            match crate::durable::sync_fails(&path) {
                true => Err(std::io::Error::other(
                    "the disk failed to write the record out",
                )),
                false => file.sync_all(),
            }
        })
        .and_then(|()| fs::rename(&temporary, &path))
        .and_then(|()| fs::File::open(dir)?.sync_all())?;
    crate::durable::synced(&path);
    Ok(())
}

/// Writes frozen `layer`'s map to the pool and flushes it: the places it
/// is in, the log's end and how many extents it has.
fn write_whole_map(
    shared: &Arc<Shared>,
    layer: &Arc<Layer>,
) -> Result<(BTreeMap<u32, PoolPlace>, u64, usize), EngineError> {
    let mark = shared.pools.mark();
    let (end, seq) = {
        let log = layer.log();
        (log.end, log.seq)
    };
    // A map whose lock was poisoned is not known whole: the layer is not
    // made whole from it (an empty map written for it would lose all it
    // holds), and its push says why at each turn.
    let extents = layer.map.read().map(|map| map.extents()).map_err(|_| {
        EngineError::Invalid(format!(
            "layer {}'s map was left half changed by a thread that panicked: it is not made whole",
            layer.name
        ))
    })?;
    let stream = encode_map(layer.tag, end, seq, &extents);
    let layout = Stream {
        segment: shared.segment,
    };
    let any = AnyLayer::Disk(layer.name.clone());
    let mut places = layer
        .map_places
        .lock()
        .map(|places| places.clone())
        .unwrap_or_default();
    for ordinal in 0..layout.segments_for(stream.len() as u64) {
        if let std::collections::btree_map::Entry::Vacant(vacant) = places.entry(ordinal) {
            let segment = segment_for(shared, layer, &any)?;
            vacant.insert(taken(
                shared,
                &layer.name,
                segment,
                SegmentKind::Map,
                ordinal,
            )?);
            layer.set_map_places(places.clone());
        }
    }
    layout.write(&places, 0, &stream, SegmentKind::Map)?;
    let all: Vec<&PoolPlace> = places.values().collect();
    flush_all(&all, mark)?;
    Ok((places, end, extents.len()))
}

/// For a test: the dirs under which frozen layers' whole maps are not
/// written, in any engine of this process: those layers stay sealed in the
/// pool, not whole, across a stop and the start after it. By dir, so that
/// one test's hold reaches no other test's layers.
#[cfg(feature = "testing")]
static WHOLE_HELD: std::sync::Mutex<Vec<std::path::PathBuf>> = std::sync::Mutex::new(Vec::new());

#[cfg(feature = "testing")]
fn whole_held(dir: &std::path::Path) -> bool {
    WHOLE_HELD
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .any(|root| dir.starts_with(root))
}

/// Holds back, while `held`, the whole map of every frozen layer whose copy
/// lies under `root` (a test's own dir), in every engine of this process.
#[cfg(feature = "testing")]
pub fn hold_whole_under(root: &std::path::Path, held: bool) {
    let mut roots = WHOLE_HELD
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    roots.retain(|kept| kept != root);
    if held {
        roots.push(root.to_path_buf());
    }
}

fn finish(shared: &Arc<Shared>, layer: &Arc<Layer>) -> Result<(), EngineError> {
    if layer
        .short_of_frozen
        .load(std::sync::atomic::Ordering::Acquire)
    {
        tracing::error!(layer = %layer.name, end = layer.log().end, "a frozen layer reaches less than where its freeze recorded it ends, in this worker's copy and in the pool: a power loss took the rest before it was safe. It is never told whole, and no point of it becomes ready");
        return Ok(());
    }
    #[cfg(feature = "testing")]
    if whole_held(layer.store.dir()) {
        return Ok(());
    }
    // Whole in the pool once its map is written there: a power loss costs
    // nothing of it. The copy is made safe behind (see `made_safe_behind`),
    // for this worker's own reads after a restart, which read a copy only as
    // far as its `safe` says.
    let (places, end, extents) = write_whole_map(shared, layer)?;
    give_back_unreached(shared, layer);
    let any = AnyLayer::Disk(layer.name.clone());
    let of = layer
        .knows_all
        .load(std::sync::atomic::Ordering::Acquire)
        .then(|| made_of(layer, &places));
    if let Some(of) = &of {
        layer.found_whole_at(of.clone());
    }
    // Told only once its give-backs kept for a put have gone back, as a
    // let-go and a drop wait: past the bound, the layer is finished again at
    // its next look.
    shared.kept_gone_before(&any, "whole")?;
    tracing::info!(layer = %layer.name, extents, end, places = of.as_ref().map(Vec::len), "a frozen layer is whole in the pool");
    // The copy's sync behind the Whole is begun before the Whole is told: a
    // stop takes the engine's threads, this one with them, so that a copy
    // synced well is recorded safe at a stop too.
    let syncing = Arc::clone(layer);
    let _ = shared.spawn(format!("virtax-safe-{}", layer.name), move || {
        made_safe_behind(&syncing, end);
    });
    shared.tell(Told::Whole { layer: any, of });
    layer.log().phase = Phase::Whole;
    // Made whole holding nothing: said so, for the record to take it out of
    // its chains (rules 10).
    if extents == 0 {
        shared.say_empty(&layer.name);
    }
    layer.changed.notify_all();
    shared.may_drop();
    Ok(())
}

/// Makes the copy of `layer`, told whole through `end`, safe behind its
/// Whole: synced, then recorded safe. This worker reads a whole layer's log
/// from its own copy without a checksum, after a restart only as far as the
/// record says. A copy whose sync fails is never recorded safe, and what it
/// wrote of its own log is read from the pool from now on. A stop waits for
/// it, so a copy synced well is recorded safe at a stop too; one let go
/// meanwhile is left unrecorded, and a dir set aside meanwhile takes no
/// record.
fn made_safe_behind(layer: &Layer, end: u64) {
    let synced = layer.sync();
    if synced.is_err() || layer.store.sync_failed() {
        tracing::error!(layer = %layer.name, error = ?synced.err(), "a sync of this frozen layer's copy failed: the copy is never recorded safe, and the layer is read from the pool");
        layer.store.distrust_own_log(end);
        return;
    }
    // The check and the record under the recording lock that dropped()
    // takes: a copy let go of on purpose is never recorded, nor said.
    let _recording = layer
        .recording
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if layer.is_removed() || layer.log().dropped {
        return;
    }
    if let Err(error) = made_safe(layer, end) {
        tracing::warn!(layer = %layer.name, %error, "a whole layer's copy was not recorded safe: it is read from the pool after a restart");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn over_its_bound_cleaning_copies_what_freeing_a_segment_costs_and_no_more_than_eight_times() {
        let segment = 64 << 20;
        let victim = |live: u64, over: bool| Victim {
            ordinal: 0,
            live,
            over,
            for_room: false,
            for_write: false,
        };
        let written = 32 << 20;
        assert_eq!(
            allowance(written, segment, &victim(48 << 20, false)),
            written
        );
        assert_eq!(
            allowance(written, segment, &victim(32 << 20, true)),
            written
        );
        assert_eq!(
            allowance(written, segment, &victim(48 << 20, true)),
            3 * written
        );
        assert_eq!(
            allowance(written, segment, &victim(51 << 20, true)),
            4 * written,
            "a segment four fifths live costs four bytes copied for each byte freed"
        );
        assert_eq!(
            allowance(written, segment, &victim(63 << 20, true)),
            8 * written
        );
        assert_eq!(
            allowance(0, segment, &victim(48 << 20, false)),
            0,
            "within its bound nothing is cleaned for a layer nothing is written to"
        );
        assert_eq!(
            allowance(0, segment, &victim(48 << 20, true)),
            3 * (4 << 20),
            "over its bound a layer nothing is written to is still cleaned"
        );
    }

    fn extents(count: u64) -> Vec<Extent> {
        (0..count)
            .map(|index| Extent {
                sector: index * 16,
                sectors: 8,
                place: (index % 3 != 0).then_some(8192 + index * 4096),
            })
            .collect()
    }

    #[test]
    fn the_newest_checkpoint_that_reads_back_whole_is_taken_and_a_torn_one_is_not() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let layer_tag = tag("v-0");
        let older = encode_map(layer_tag, 5 * 4096, 5, &extents(10));
        let newer = encode_map(layer_tag, 9 * 4096, 9, &extents(20));
        fs::write(local_slot(dir.path(), 0), &older).expect("slot 0");
        fs::write(local_slot(dir.path(), 1), &newer).expect("slot 1");
        let none = BTreeMap::new();
        let found = newest_checkpoint(Some(dir.path()), &none, 1 << 26, layer_tag)
            .expect("a read")
            .expect("a checkpoint");
        assert_eq!((found.slot, found.at, found.seq), (1, 9 * 4096, 9));
        assert_eq!(found.extents, extents(20));
        let mut torn = newer.clone();
        torn[BLOCK + 30] ^= 0xff;
        fs::write(local_slot(dir.path(), 1), &torn).expect("a torn slot 1");
        let found = newest_checkpoint(Some(dir.path()), &none, 1 << 26, layer_tag)
            .expect("a read")
            .expect("the other checkpoint");
        assert_eq!((found.slot, found.at, found.seq), (0, 5 * 4096, 5));
        fs::write(local_slot(dir.path(), 1), &newer[..BLOCK]).expect("a short slot 1");
        let found = newest_checkpoint(Some(dir.path()), &none, 1 << 26, layer_tag).expect("a read");
        assert_eq!(found.map(|found| found.slot), Some(0));
        assert!(
            newest_checkpoint(Some(dir.path()), &none, 1 << 26, tag("other"))
                .expect("a read")
                .is_none()
        );
    }

    /// A checkpoint slot whose map claims 2^40 extents (24 TiB of map) in a
    /// stream of one block is read only as far as the stream holds: not
    /// taken, and nothing allocated for it; one whose count of extents no
    /// map can have is damaged.
    #[test]
    fn a_checkpoints_map_is_read_only_as_far_as_its_stream_holds() {
        let dir = tempfile::tempdir().expect("a temporary dir");
        let layer_tag = tag("v-0");
        let slot = |extents: u64| {
            let header = MapHeader {
                tag: layer_tag,
                log_end: BLOCK_U64,
                next_seq: 1,
                extents,
                crc: 0,
            };
            fs::write(local_slot(dir.path(), 0), header.encode()).expect("a write");
        };
        slot(1 << 40);
        let found = newest_checkpoint(Some(dir.path()), &BTreeMap::new(), 4 << 20, layer_tag);
        assert!(matches!(found, Ok(None)), "not taken: {found:?}");
        slot(u64::MAX / 8);
        let found = newest_checkpoint(Some(dir.path()), &BTreeMap::new(), 4 << 20, layer_tag);
        assert!(
            matches!(found, Err(EngineError::Damaged(_))),
            "damaged: {found:?}"
        );
    }

    /// A checkpoint kept on this worker's disk that cannot be read fails the
    /// look for the newest, never taken as none.
    #[test]
    fn a_checkpoint_here_that_cannot_be_read_is_never_taken_as_none() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().expect("a temporary dir");
        let slot = local_slot(dir.path(), 0);
        fs::write(&slot, [0u8; 4096]).expect("a write");
        fs::set_permissions(&slot, fs::Permissions::from_mode(0o000)).expect("a mode");
        if fs::read(&slot).is_ok() {
            return;
        }
        assert!(newest_checkpoint(Some(dir.path()), &BTreeMap::new(), 4 << 20, 1).is_err());
        fs::set_permissions(&slot, fs::Permissions::from_mode(0o644)).expect("a mode");
        assert!(newest_checkpoint(Some(dir.path()), &BTreeMap::new(), 4 << 20, 1).is_ok());
    }
}
