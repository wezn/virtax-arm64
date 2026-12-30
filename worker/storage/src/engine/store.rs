use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

use super::format::{HAVE_BYTES, LayerState, PIECE, decode_have, encode_have};

const GRAIN: u64 = 64 << 10;
const DROPPING: &str = ".dropping";
/// The ending of a part of the log set aside because it lay past where the
/// log was found to end: never a part's name.
pub(super) const PAST_THE_END: &str = ".past-the-end";
/// The record, in a layer's dir, of the parts of its copy whose sync failed:
/// made safe as the layer's own record is, and read back at an open, so that
/// a storage server started again trusts them no more than the one that saw
/// the failure did.
const FAILED: &str = "failed";
const FAILED_MAGIC: &[u8; 4] = b"VXFP";
/// How long a part set aside past the log's end is kept, unless room runs
/// short first.
const KEPT_ASIDE: Duration = Duration::from_secs(7 * 24 * 3600);

/// Keeps in `into`, a layer's dir, the parts of the copy in `from` from
/// segment `first` on, under names a part set aside past the log's end has
/// (kept a week, unless room runs short first): linked, or copied where a
/// link cannot be made, so `from` keeps them until it goes. Each is synced
/// and then `into` is, so that they are safe before `from` may go. Answers
/// the names; a failure to make them safe is the failure it is.
pub(super) fn keep_past(from: &Path, into: &Path, first: u32) -> Result<Vec<PathBuf>, StoreError> {
    let entries = fs::read_dir(from)
        .and_then(|entries| entries.collect::<Result<Vec<_>, _>>())
        .map_err(io(format!("reading the parts in {}", from.display())))?;
    let mut kept = Vec::new();
    for entry in entries {
        let Some(ordinal) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
            .filter(|ordinal| *ordinal >= first)
        else {
            continue;
        };
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos());
        let to = into.join(format!("{ordinal}.{nanos:x}{PAST_THE_END}"));
        fs::hard_link(entry.path(), &to)
            .or_else(|_| fs::copy(entry.path(), &to).map(|_| ()))
            .and_then(|()| fs::File::open(&to)?.sync_all())
            .map_err(io(format!(
                "keeping {} as {}",
                entry.path().display(),
                to.display()
            )))?;
        crate::durable::synced(&to);
        kept.push(to);
    }
    if !kept.is_empty() {
        fs::File::open(into)
            .and_then(|dir| dir.sync_all())
            .map_err(io(format!("syncing {}", into.display())))?;
        crate::durable::dir_synced(into);
    }
    Ok(kept)
}

/// Removes every part set aside past a log's end under `root`, the layers'
/// dir, and answers the bytes freed: room comes before what was kept to be
/// looked at.
pub(super) fn free_set_aside(root: &Path) -> u64 {
    let mut freed = 0;
    let Ok(layers) = fs::read_dir(root) else {
        return 0;
    };
    for layer in layers.filter_map(Result::ok) {
        let Ok(entries) = fs::read_dir(layer.path()) else {
            continue;
        };
        for entry in entries.filter_map(Result::ok) {
            let aside = entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.ends_with(PAST_THE_END));
            if !aside {
                continue;
            }
            let bytes = entry.metadata().map_or(0, |found| found.len());
            match fs::remove_file(entry.path()) {
                Ok(()) => {
                    tracing::warn!(path = %entry.path().display(), bytes, "a part set aside past a log's end is removed: the worker's disk is short of room");
                    freed += bytes;
                }
                Err(error) => {
                    tracing::warn!(path = %entry.path().display(), %error, "a part set aside past a log's end was not removed");
                }
            }
        }
    }
    freed
}
use super::place::PoolPlace;
use super::pool::PoolFailure;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("{what}: {source}")]
    Io {
        what: String,
        #[source]
        source: io::Error,
    },
    #[error(transparent)]
    Pool(#[from] PoolFailure),
    #[error("no segment holds the layer's bytes at {0}")]
    NoSegment(u64),
    #[error("the store of fetched chunks has stopped")]
    Stopped,
}

fn io(what: impl Into<String>) -> impl FnOnce(io::Error) -> StoreError {
    let what = what.into();
    move |source| StoreError::Io { what, source }
}

#[derive(Debug, Clone)]
enum PieceState {
    Waiting,
    Here,
    Failed(PoolFailure),
}

struct FetchState {
    /// The chunk's parts as the pool reads them, each in a buffer of its own
    /// in order of where it begins, none until it has come.
    parts: Vec<(u64, Option<Vec<u8>>)>,
    pieces: Vec<PieceState>,
}

/// A whole chunk's parts, each in the buffer the pool read it into, in order
/// of where it begins; given back to be used again once no one holds it.
struct Whole(Vec<(u64, Vec<u8>)>);

impl Whole {
    fn copy(&self, within: u64, into: &mut [u8]) {
        copy_parts(
            self.0.iter().map(|(from, data)| (*from, &data[..])),
            within,
            into,
        );
    }
}

impl Drop for Whole {
    fn drop(&mut self) {
        for (_, data) in self.0.drain(..) {
            BUFFERS.give(data);
        }
    }
}

/// Copies bytes `within ..` of a chunk from those of its parts that cover them.
fn copy_parts<'a>(parts: impl Iterator<Item = (u64, &'a [u8])>, within: u64, into: &mut [u8]) {
    let end = within + into.len() as u64;
    for (from, data) in parts {
        let to = from + data.len() as u64;
        let (start, stop) = (from.max(within), to.min(end));
        if start < stop {
            into[(start - within) as usize..(stop - within) as usize]
                .copy_from_slice(&data[(start - from) as usize..(stop - from) as usize]);
        }
    }
}

/// The most buffers of a piece kept for fetches to come: what one reader in
/// order uses again, not what a burst held.
const BUFFERS_KEPT: usize = 64;

/// Buffers of a piece, used again rather than allocated and zeroed for each
/// chunk fetched.
struct Buffers {
    free: Mutex<Vec<Vec<u8>>>,
}

static BUFFERS: Buffers = Buffers {
    free: Mutex::new(Vec::new()),
};

impl Buffers {
    fn take(&self, len: usize) -> Vec<u8> {
        let mut buffer = self
            .free
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(PIECE as usize));
        buffer.resize(len, 0);
        buffer
    }

    /// Keeps `buffer` for a fetch to come if it is one of a piece, exactly:
    /// so that what the list holds is never more than `BUFFERS_KEPT` pieces.
    fn give(&self, buffer: Vec<u8>) {
        if buffer.capacity() != PIECE as usize {
            return;
        }
        let mut free = self.free.lock().unwrap_or_else(PoisonError::into_inner);
        if free.len() < BUFFERS_KEPT {
            free.push(buffer);
        }
    }
}

pub struct Fetch {
    chunk: u64,
    started: Instant,
    recorded: std::sync::atomic::AtomicBool,
    state: Mutex<FetchState>,
    arrived: Condvar,
    /// The chunk's bytes once every piece has come: read by its readers and
    /// written by the keeper with no lock between them.
    whole: std::sync::OnceLock<Whole>,
}

pub struct Stored {
    store: Arc<LayerStore>,
    fetch: Arc<Fetch>,
}

/// How many threads keep fetched chunks on the worker's disk.
const KEEPERS: usize = 4;
/// The most a keeper writes before one sync of the segments it wrote.
const KEEP_BATCH: usize = 8;
/// The most memory fetched chunks may hold while they wait to be kept; a chunk
/// fetched past it is handed to its readers and not kept, as when the disk is
/// tight, and is fetched again when it is read again.
pub const KEEP_WAITING_MOST: u64 = 1 << 30;
/// How often at most the store says that chunks go unkept.
const UNKEPT_SAID_EVERY: Duration = Duration::from_secs(60);

/// Keeps each fetched chunk on the worker's disk, unless the disk is `tight`:
/// then the chunk is only handed to whoever waits for it, so that what a read
/// brings from the pool does not fill the disk again as room is being made.
/// A chunk kept is a copy of what the pool has: it is said on the writer's
/// `droppable`.
pub fn chunk_writer(tight: Arc<std::sync::atomic::AtomicBool>) -> ChunkWriter {
    chunk_writer_with(tight, KEEPERS, KEEP_WAITING_MOST)
}

fn chunk_writer_with(
    tight: Arc<std::sync::atomic::AtomicBool>,
    keepers: usize,
    most: u64,
) -> ChunkWriter {
    let (keeping, queue) = Keeping::new(most);
    let droppable = super::shared::Droppable::default();
    for _ in 0..keepers {
        let (queue, tight, said) = (
            Arc::clone(&queue),
            Arc::clone(&tight),
            Arc::clone(&droppable),
        );
        std::thread::Builder::new()
            .name("virtax-chunks".to_owned())
            .spawn(move || {
                while let Some(batch) = queue.batch(KEEP_BATCH) {
                    if tight.load(Ordering::Acquire) {
                        for stored in &batch {
                            stored.store.fetch_ended(&stored.fetch);
                        }
                    } else if keep_all(&batch) {
                        super::shared::said_droppable(&said);
                    }
                    for stored in &batch {
                        queue.went(stored.store.chunk);
                    }
                    queue.batch_ended();
                }
            })
            .map_err(|error| tracing::error!(%error, "a chunk keeper did not start"))
            .ok();
    }
    ChunkWriter {
        chunks: keeping,
        droppable,
    }
}

/// Keeps a batch, each store's chunks together; answers whether any was kept.
fn keep_all(batch: &[Stored]) -> bool {
    let mut kept = false;
    let mut done = vec![false; batch.len()];
    for at in 0..batch.len() {
        if done[at] {
            continue;
        }
        let store = &batch[at].store;
        let together: Vec<usize> = (at..batch.len())
            .filter(|other| !done[*other] && Arc::ptr_eq(&batch[*other].store, store))
            .collect();
        let fetches: Vec<&Fetch> = together.iter().map(|other| &*batch[*other].fetch).collect();
        kept |= store.keep_batch(&fetches).into_iter().any(|one| one);
        for other in together {
            done[other] = true;
        }
    }
    kept
}

/// Where fetched chunks wait to be kept: in memory, within a bound.
#[derive(Clone)]
pub struct Keeping {
    handle: Arc<KeepHandle>,
}

/// Stops the keepers once no store can hand them a chunk.
struct KeepHandle {
    queue: Arc<KeepQueue>,
}

impl Drop for KeepHandle {
    fn drop(&mut self) {
        self.queue.stop();
    }
}

struct KeepQueue {
    waiting: Mutex<(std::collections::VecDeque<Stored>, bool)>,
    more: Condvar,
    /// How many batches keepers have taken and not yet ended (written and
    /// recorded, or let go): counted under `waiting`'s lock.
    busy: std::sync::atomic::AtomicUsize,
    /// Told whenever a keeper ends a batch.
    idle: Condvar,
    bytes: AtomicU64,
    most: u64,
    most_held: AtomicU64,
    unkept: AtomicU64,
    said: Mutex<Option<Instant>>,
}

impl Keeping {
    fn new(most: u64) -> (Self, Arc<KeepQueue>) {
        let queue = Arc::new(KeepQueue {
            waiting: Mutex::new((std::collections::VecDeque::new(), false)),
            more: Condvar::new(),
            busy: std::sync::atomic::AtomicUsize::new(0),
            idle: Condvar::new(),
            bytes: AtomicU64::new(0),
            most,
            most_held: AtomicU64::new(0),
            unkept: AtomicU64::new(0),
            said: Mutex::new(None),
        });
        let handle = Arc::new(KeepHandle {
            queue: Arc::clone(&queue),
        });
        (Self { handle }, queue)
    }

    /// Takes no more chunks to keep, and waits until `until` for every one
    /// taken already to be kept or let go (see [`Engine::stop_within`]):
    /// whether none is left.
    ///
    /// [`Engine::stop_within`]: super::Engine::stop_within
    pub(super) fn stop_within(&self, until: Instant) -> bool {
        self.handle.queue.stop_within(until)
    }

    /// Takes `stored` to be kept, or hands it back when the chunks waiting
    /// already hold the bound.
    fn offer(&self, stored: Stored) -> Result<(), Stored> {
        let queue = &self.handle.queue;
        let bytes = stored.store.chunk;
        let held = queue.bytes.fetch_add(bytes, Ordering::AcqRel) + bytes;
        if held > queue.most {
            queue.bytes.fetch_sub(bytes, Ordering::AcqRel);
            queue.unkept(bytes);
            return Err(stored);
        }
        queue.most_held.fetch_max(held, Ordering::AcqRel);
        let mut waiting = queue.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        if waiting.1 {
            drop(waiting);
            queue.bytes.fetch_sub(bytes, Ordering::AcqRel);
            return Err(stored);
        }
        waiting.0.push_back(stored);
        queue.more.notify_one();
        Ok(())
    }

    /// The memory fetched chunks hold while they wait to be kept, now and at
    /// the most since the start, and what went unkept for want of room.
    #[cfg(test)]
    fn held(&self) -> (u64, u64, u64) {
        let queue = &self.handle.queue;
        (
            queue.bytes.load(Ordering::Acquire),
            queue.most_held.load(Ordering::Acquire),
            queue.unkept.load(Ordering::Acquire),
        )
    }

    /// The next chunk waiting, for a test that keeps by hand.
    #[cfg(test)]
    fn next(&self, within: Duration) -> Option<Stored> {
        let queue = &self.handle.queue;
        let deadline = Instant::now() + within;
        let mut waiting = queue.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if let Some(stored) = waiting.0.pop_front() {
                drop(waiting);
                queue.went(stored.store.chunk);
                return Some(stored);
            }
            let left = deadline.checked_duration_since(Instant::now())?;
            waiting = queue
                .more
                .wait_timeout(waiting, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

impl KeepQueue {
    /// A keeper has ended a batch it took.
    fn batch_ended(&self) {
        let _waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        self.busy.fetch_sub(1, Ordering::AcqRel);
        self.idle.notify_all();
    }

    /// Takes no more chunks to keep, and waits until `until` for every
    /// chunk taken already to be kept or let go: whether none is left, so
    /// that nothing of them is written after.
    fn stop_within(&self, until: Instant) -> bool {
        let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        waiting.1 = true;
        self.more.notify_all();
        loop {
            if waiting.0.is_empty() && self.busy.load(Ordering::Acquire) == 0 {
                return true;
            }
            let Some(left) = until.checked_duration_since(Instant::now()) else {
                return false;
            };
            waiting = self
                .idle
                .wait_timeout(waiting, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    fn stop(&self) {
        self.waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .1 = true;
        self.more.notify_all();
    }

    /// Up to `most` chunks, waiting for one; none once stopped and empty.
    fn batch(&self, most: usize) -> Option<Vec<Stored>> {
        let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if !waiting.0.is_empty() {
                let take = waiting.0.len().min(most);
                self.busy.fetch_add(1, Ordering::AcqRel);
                return Some(waiting.0.drain(..take).collect());
            }
            if waiting.1 {
                return None;
            }
            waiting = self
                .more
                .wait(waiting)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Takes out every chunk of `store` waiting to be kept, ending its
    /// fetch: a copy of what the pool has, fetched again when it is read.
    fn withdraw(&self, store: &LayerStore) {
        let mut taken = Vec::new();
        {
            let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
            let all = std::mem::take(&mut waiting.0);
            for stored in all {
                match std::ptr::eq(Arc::as_ptr(&stored.store), store) {
                    true => taken.push(stored),
                    false => waiting.0.push_back(stored),
                }
            }
        }
        for stored in taken {
            self.went(stored.store.chunk);
            store.fetch_ended(&stored.fetch);
        }
    }

    fn went(&self, bytes: u64) {
        self.bytes.fetch_sub(bytes, Ordering::AcqRel);
    }

    fn unkept(&self, bytes: u64) {
        self.unkept.fetch_add(bytes, Ordering::AcqRel);
        crate::metered::unkept(bytes);
        let mut said = self.said.lock().unwrap_or_else(PoisonError::into_inner);
        if said.is_none_or(|at| at.elapsed() >= UNKEPT_SAID_EVERY) {
            *said = Some(Instant::now());
            tracing::warn!(
                waiting = self.bytes.load(Ordering::Acquire),
                bound = self.most,
                "fetched chunks come faster than this worker's disk keeps them: past the bound of memory they may hold while they wait, they are handed to their readers and not kept, and are fetched again when read again"
            );
        }
    }
}

/// Where fetched chunks go to be kept, and the count each one kept is said on.
pub struct ChunkWriter {
    pub chunks: Keeping,
    pub droppable: super::shared::Droppable,
}

pub struct LayerStore {
    name: String,
    dir: PathBuf,
    segment: u64,
    chunk: u64,
    local_from: AtomicU64,
    files: RwLock<HashMap<u32, Arc<File>>>,
    /// The parts of the log this process made or gave their size, whose
    /// names in the layer's dir are made safe at their first sync.
    new_parts: Mutex<std::collections::BTreeSet<u32>>,
    places: RwLock<BTreeMap<u32, PoolPlace>>,
    have: RwLock<Vec<AtomicU64>>,
    have_file: Mutex<Option<File>>,
    fetching: Mutex<HashMap<u64, Arc<Fetch>>>,
    fetched: Condvar,
    /// Set while a drop lets go of local copies: a chunk that comes whole is
    /// handed to its readers and not kept.
    dropping: std::sync::atomic::AtomicBool,
    /// Set for good once the store is let go of by an open that will not be:
    /// nothing fetched is kept in its dir from then on, as that dir may hold
    /// another copy of the layer by then.
    closed: std::sync::atomic::AtomicBool,
    writer: Keeping,
    /// Set once a sync of this copy failed, for the life of the process: the
    /// kernel says a failed writeback once and marks its pages clean, so a
    /// later sync answers well with the bytes not on the disk. The copy is
    /// never recorded safe again.
    sync_failed: std::sync::atomic::AtomicBool,
    /// The parts whose sync failed, of the copy's own log: no slot speaks
    /// for them (their pages may be lost while a later sync answers well),
    /// until the copy lets go of its log below them.
    failed_parts: Mutex<std::collections::BTreeSet<u32>>,
    /// Why the record of the failed parts could not be made safe, once it
    /// could not: the copy then cannot be trusted past a start, and its
    /// layer is served here no longer.
    failed_unkept: std::sync::OnceLock<String>,
    /// Held while the record of the failed parts is written: one writer of
    /// it at a time, from the set as it stands under the lock.
    keeping_failed: Mutex<()>,
    /// The layer this one follows, made by a freeze here, as its record or
    /// its `follows` file had it when it was opened: kept in every record
    /// written of it.
    follows: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Came {
    Here,
    Fetched(Duration),
    Joined,
}

/// Whether a layer's local record is put on the disk before it is used, or
/// is only a cache's: a whole layer opened from the pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Record {
    Synced,
    Cache,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Opening {
    Fresh {
        local_from: u64,
    },
    /// As `Fresh`, for a layer read from the pool: its record is written
    /// only once the open is taken ([`LayerStore::taken`]), so a dir such a
    /// read leaves without one, failed or cut short, is never this worker's
    /// copy of the layer.
    Replaying {
        local_from: u64,
    },
    Pooled {
        end: u64,
    },
    Recover,
}

fn commands(chunk: u64, within: u64, len: u64) -> Vec<(u64, u64)> {
    let first_from = within / GRAIN * GRAIN;
    let wanted_to = (within + len.max(1)).min(chunk).div_ceil(GRAIN) * GRAIN;
    let first_to = wanted_to.min(first_from + PIECE).min(chunk);
    let mut commands = vec![(first_from, first_to)];
    let mut split = |from: u64, to: u64| {
        let mut at = from;
        while at < to {
            let next = (at + PIECE).min(to);
            commands.push((at, next));
            at = next;
        }
    };
    split(first_to, chunk);
    split(0, first_from);
    commands
}

pub fn escaped(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for byte in name.bytes() {
        match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' => out.push(char::from(byte)),
            other => out.push_str(&format!("%{other:02x}")),
        }
    }
    out
}

pub fn unescaped(file: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(file.len());
    let mut rest = file.as_bytes();
    while let [first, after @ ..] = rest {
        match (first, after) {
            (b'%', [high, low, after @ ..]) => {
                let hex = [*high, *low];
                bytes.push(u8::from_str_radix(std::str::from_utf8(&hex).ok()?, 16).ok()?);
                rest = after;
            }
            (b'%', _) => return None,
            (byte, after) => {
                bytes.push(*byte);
                rest = after;
            }
        }
    }
    let name = String::from_utf8(bytes).ok()?;
    (!name.is_empty() && escaped(&name) == file).then_some(name)
}

/// The file in a live layer's dir, made by a freeze, that names the layer
/// it follows: what a restart goes on in when the cluster never heard of
/// the freeze.
pub const FOLLOWS: &str = "follows";

/// What a `follows` file holds: the layer followed, and the one that
/// follows it.
fn link_text(follows: &str, name: &str) -> String {
    format!("{follows}\n{name}\n")
}

/// The layer `name`'s `follows` file in `dir` says it follows, if it names
/// `name` and is whole.
/// A failure to read it but its absence (or a torn name) is said.
fn link_in_file(dir: &Path, name: &str) -> io::Result<Option<String>> {
    let record = match fs::read_to_string(dir.join(FOLLOWS)) {
        Ok(record) => record,
        Err(error) if absent(&error) => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut lines = record.lines();
    Ok(match (lines.next(), lines.next()) {
        (Some(follows), Some(by)) if by == name && !follows.is_empty() => Some(follows.to_owned()),
        _ => None,
    })
}

/// Before a record of `state` without its link is written over one that
/// may have carried it: the link, if any, in a `follows` file of its own,
/// made safe, where this build reads and keeps it.
fn keep_link(dir: &Path, state: &LayerState) -> Result<(), StoreError> {
    let Some(follows) = &state.follows else {
        return Ok(());
    };
    let kept = link_in_file(dir, &state.layer)
        .map_err(io(format!("reading which layer {} follows", state.layer)))?;
    if kept.as_deref() == Some(follows.as_str()) {
        // The file holds the link already, but may not be safe yet (written
        // in place): where the record about to be replaced carries the link,
        // the file and its entry are made safe before that record goes.
        if !record_carries_link(dir) {
            return Ok(());
        }
        let path = dir.join(FOLLOWS);
        fs::File::open(&path)
            .and_then(|file| file.sync_all())
            .map_err(io(format!("recording which layer {} follows", state.layer)))?;
        crate::durable::synced(&path);
        return sync_dir(dir).map_err(io(format!(
            "making safe which layer {} follows",
            state.layer
        )));
    }
    let path = dir.join(FOLLOWS);
    fs::write(&path, link_text(follows, &state.layer))
        .and_then(|()| fs::File::open(&path)?.sync_all())
        .map_err(io(format!("recording which layer {} follows", state.layer)))?;
    crate::durable::synced(&path);
    // The file's entry is safe before the record without the link is
    // renamed over the one with it: a power loss never keeps the rename and
    // loses the file.
    sync_dir(dir).map_err(io(format!(
        "making safe which layer {} follows",
        state.layer
    )))?;
    Ok(())
}

/// Whether the record in `dir` names the layer it follows, as a later build
/// writes it: one that cannot be read is taken as carrying it.
fn record_carries_link(dir: &Path) -> bool {
    match read_unless_gone(&dir.join("layer")) {
        Ok(Some(record)) => {
            LayerState::decode(&record).map_or(true, |state| state.follows.is_some())
        }
        Ok(None) => false,
        Err(_) => true,
    }
}

/// Whether a failed read of a file in a layer's dir says only that it
/// holds no link: it is not there, the root's entry is not a dir, or its
/// bytes are not text (a link torn inside a name).
fn absent(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory | io::ErrorKind::InvalidData
    )
}

/// The bytes of the file at `path`; None only when it is not there. Any
/// other failure to read it is said, never taken as no file.
///
/// The rule for every read of the worker's own files (a layer's record,
/// parts, links, checkpoints, markers): it goes through here, or answers a
/// `Result` of its own. A failure to read is never turned into a default
/// (none, empty, short, another layer's): nothing on the worker's disk is
/// removed, cut, cleared or let go because it could not be read; only what
/// was read and found to end is the end.
pub fn read_unless_gone(path: &Path) -> io::Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// The link of the layer whose dir is `dir`: the layer it follows and its
/// own name, from its `follows` file, or else from its record. None when
/// neither says one (gone, torn or empty); a failure to read either
/// otherwise is said as such, never taken as no link.
pub fn link_of(dir: &Path) -> io::Result<Option<(String, String)>> {
    match fs::read_to_string(dir.join(FOLLOWS)) {
        Ok(record) => {
            let mut lines = record.lines();
            let own = dir
                .file_name()
                .and_then(|file| file.to_str())
                .and_then(unescaped);
            if let (Some(follows), Some(name)) = (lines.next(), lines.next())
                && !follows.is_empty()
                && own.as_deref() == Some(name)
            {
                return Ok(Some((follows.to_owned(), name.to_owned())));
            }
        }
        Err(error) if absent(&error) => {}
        Err(error) => return Err(error),
    }
    let record = match fs::read(dir.join("layer")) {
        Ok(record) => record,
        Err(error) if absent(&error) => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok(LayerState::decode(&record)
        .ok()
        .and_then(|state| Some((state.follows?, state.layer))))
}

/// Takes away the link of the layer whose dir is `dir`, for good: its
/// `follows` file, its removal made safe, and the link in its record if the
/// record carries one, the record written again without it and made safe.
/// Removes the `follows` file of the layer whose dir is `dir`, for good: the
/// dir is synced after, so that a power loss never puts the file back. Every
/// removal of a link goes through here: a file put back, whole or torn,
/// beside the layer's record would be taken as a link again.
pub fn remove_link(dir: &Path) -> std::io::Result<()> {
    let link = dir.join(FOLLOWS);
    match fs::remove_file(&link) {
        Ok(()) => {
            crate::durable::removed(&link);
            sync_dir(dir)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Syncs layer dir `dir`: what was removed from it is removed for good.
pub fn sync_dir(dir: &Path) -> std::io::Result<()> {
    if crate::durable::sync_fails(dir) {
        return Err(io::Error::other("the sync of the layer's dir failed"));
    }
    fs::File::open(dir)?.sync_all()?;
    crate::durable::dir_synced(dir);
    Ok(())
}

pub fn forget_link(dir: &Path) -> std::io::Result<()> {
    // For good before the layer it named is written again: a power loss that
    // put the link back would have the next start go on in the layer the
    // freeze made, over what was written since.
    remove_link(dir)?;
    let path = dir.join("layer");
    let Some(state) = read_unless_gone(&path)?
        .and_then(|record| LayerState::decode(&record).ok())
        .filter(|state| state.follows.is_some())
    else {
        return Ok(());
    };
    let temporary = dir.join("layer.new");
    let unlinked = LayerState {
        follows: None,
        ..state
    };
    fs::write(&temporary, unlinked.encode())
        .and_then(|()| fs::File::open(&temporary)?.sync_all())
        .and_then(|()| fs::rename(&temporary, &path))
        .and_then(|()| fs::File::open(dir)?.sync_all())?;
    crate::durable::synced(&path);
    Ok(())
}

/// For a test: the dirs under which a keeper waits this long before it
/// writes the chunks it took, as a slow disk would have it.
#[cfg(feature = "testing")]
static KEEPS_SLOWLY: Mutex<Vec<(PathBuf, Duration)>> = Mutex::new(Vec::new());

/// Has a keeper wait `wait` before it writes the chunks of a store under
/// `under`, for a test; None to stop.
#[cfg(feature = "testing")]
pub fn keeps_slowly(under: &Path, wait: Option<Duration>) {
    let mut slow = KEEPS_SLOWLY.lock().unwrap_or_else(PoisonError::into_inner);
    slow.retain(|(dir, _)| dir != under);
    if let Some(wait) = wait {
        slow.push((under.to_path_buf(), wait));
    }
}

#[cfg(feature = "testing")]
fn keeps_slowly_here(dir: &Path) -> Option<Duration> {
    KEEPS_SLOWLY
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .find(|(under, _)| dir.starts_with(under))
        .map(|(_, wait)| *wait)
}

/// For a test of a disk a later build wrote: the link of layer `name` under
/// `root` moved from its `follows` file into its record, as that build
/// writes it. Whether it had one.
#[cfg(feature = "testing")]
pub fn link_into_record(root: &Path, name: &str) -> io::Result<bool> {
    let dir = root.join(escaped(name));
    let Some(follows) = link_in_file(&dir, name)? else {
        return Ok(false);
    };
    let path = dir.join("layer");
    let state = LayerState::decode(&fs::read(&path)?)
        .map_err(|error| io::Error::other(format!("{error:?}")))?;
    let linked = LayerState {
        follows: Some(follows),
        ..state
    };
    fs::write(&path, linked.encode_with_link())?;
    fs::remove_file(dir.join(FOLLOWS))?;
    Ok(true)
}

impl LayerStore {
    pub fn open(
        root: &Path,
        name: &str,
        segment: u64,
        chunk: u64,
        opening: Opening,
        writer: Keeping,
    ) -> Result<Option<Arc<Self>>, StoreError> {
        Self::open_with(root, name, segment, chunk, opening, writer, None)
    }

    /// As [`LayerStore::open`] for a fresh layer a freeze makes of `follows`:
    /// the link is written into the layer's dir before its record, so that
    /// the record's own syncs make the file's place safe; what the file holds
    /// is synced later, off the hold (see [`LayerStore::sync_link`]).
    pub fn open_following(
        root: &Path,
        name: &str,
        segment: u64,
        chunk: u64,
        writer: Keeping,
        follows: &str,
    ) -> Result<Option<Arc<Self>>, StoreError> {
        Self::open_with(
            root,
            name,
            segment,
            chunk,
            Opening::Fresh { local_from: 0 },
            writer,
            Some(follows),
        )
    }

    fn open_with(
        root: &Path,
        name: &str,
        segment: u64,
        chunk: u64,
        opening: Opening,
        writer: Keeping,
        link: Option<&str>,
    ) -> Result<Option<Arc<Self>>, StoreError> {
        let dir = root.join(escaped(name));
        let found = read_unless_gone(&dir.join("layer"))
            .map_err(io(format!("reading the record of {}", dir.display())))?
            .and_then(|record| LayerState::decode(&record).ok())
            .filter(|state| {
                state.layer == name && state.segment == segment && state.chunk == chunk
            });
        let (local_from, pooled_end, keep, record) = match (opening, &found) {
            (Opening::Fresh { local_from } | Opening::Replaying { local_from }, _) => {
                (local_from, local_from, false, Record::Synced)
            }
            (Opening::Pooled { end }, Some(state)) => (state.local_from, end, true, Record::Synced),
            (Opening::Pooled { end }, None) => (u64::MAX, end, false, Record::Cache),
            (Opening::Recover, Some(state)) => {
                (state.local_from, state.local_from, true, Record::Synced)
            }
            (Opening::Recover, None) => return Ok(None),
        };
        let cleared = !keep
            && dir
                .try_exists()
                .map_err(io(format!("looking for {}", dir.display())))?;
        if cleared {
            fs::remove_dir_all(&dir).map_err(io(format!("clearing {}", dir.display())))?;
        }
        let made = !dir.exists();
        fs::create_dir_all(&dir).map_err(io(format!("creating {}", dir.display())))?;
        if cleared && record == Record::Cache {
            fs::File::open(root)
                .and_then(|parent| parent.sync_all())
                .map_err(io(format!("syncing {}", root.display())))?;
            #[cfg(test)]
            tests::synced();
        }
        let follows = match (link, keep) {
            (Some(link), _) => {
                fs::write(dir.join(FOLLOWS), link_text(link, name))
                    .map_err(io(format!("recording which layer {name} follows")))?;
                Some(link.to_owned())
            }
            (None, true) => match found.as_ref().and_then(|state| state.follows.clone()) {
                Some(follows) => Some(follows),
                None => link_in_file(&dir, name)
                    .map_err(io(format!("reading which layer {name} follows")))?,
            },
            (None, false) => None,
        };
        let state = LayerState {
            layer: name.to_owned(),
            segment,
            chunk,
            local_from,
            follows: follows.clone(),
        };
        let pooled_chunks = pooled_end.min(local_from).div_ceil(chunk);
        let have: Vec<AtomicU64> = (0..pooled_chunks.div_ceil(64))
            .map(|_| AtomicU64::new(0))
            .collect();
        let store = Arc::new(Self {
            name: name.to_owned(),
            dir,
            segment,
            chunk,
            local_from: AtomicU64::new(local_from),
            files: RwLock::new(HashMap::new()),
            new_parts: Mutex::new(std::collections::BTreeSet::new()),
            places: RwLock::new(BTreeMap::new()),
            have: RwLock::new(have),
            have_file: Mutex::new(None),
            fetching: Mutex::new(HashMap::new()),
            fetched: Condvar::new(),
            dropping: std::sync::atomic::AtomicBool::new(false),
            closed: std::sync::atomic::AtomicBool::new(false),
            sync_failed: std::sync::atomic::AtomicBool::new(false),
            failed_parts: Mutex::new(std::collections::BTreeSet::new()),
            failed_unkept: std::sync::OnceLock::new(),
            keeping_failed: Mutex::new(()),
            writer,
            follows,
        });
        if keep {
            store.load_have()?;
            store.load_failed()?;
            store.remove_strays();
            // Parts found from where the copy's own log begins may have been
            // made by a process that ended before their names were made
            // safe: made safe with their first sync in this one.
            let own = store.ordinal(store.local_from().min(u64::MAX - 1));
            let found_parts = store.ordinal_files()?;
            if let Ok(mut new) = store.new_parts.lock() {
                new.extend(found_parts.into_iter().filter(|ordinal| *ordinal >= own));
            }
        }
        let replaying = matches!(opening, Opening::Replaying { .. });
        if !replaying && (!keep || found.as_ref() != Some(&state)) {
            store.save_state(&state, record)?;
        }
        // A layer this worker begins (a freeze's new live layer) is here for
        // good before anyone is told of it: a storage server that starts
        // again knows the layer it was writing by the last of the record's
        // layers it has, and a frozen layer whose successor a power loss took
        // would be written again. After the record's own syncs, which on ext4
        // and xfs have already committed the dir's making, so this one most
        // often finds nothing left to write.
        if made && record == Record::Synced && !replaying {
            if crate::durable::record_fails(store.dir()) {
                return Err(io(format!("syncing {}", root.display()))(io::Error::other(
                    "the sync of the layers' root failed",
                )));
            }
            fs::File::open(root)
                .and_then(|parent| parent.sync_all())
                .map_err(io(format!("syncing {}", root.display())))?;
        }
        Ok(Some(store))
    }

    /// Writes the record of a store opened `Replaying`, synced with the
    /// layers' root, once its open is taken: from then on it is this
    /// worker's copy of the layer.
    pub(super) fn taken(&self) -> Result<(), StoreError> {
        let state = LayerState {
            layer: self.name.clone(),
            segment: self.segment,
            chunk: self.chunk,
            local_from: self.local_from(),
            follows: self.follows.clone(),
        };
        self.save_state(&state, Record::Synced)?;
        let root = self.dir.parent().unwrap_or(&self.dir);
        fs::File::open(root)
            .and_then(|parent| parent.sync_all())
            .map_err(io(format!("syncing {}", root.display())))
    }

    pub fn exists(root: &Path, name: &str) -> Result<bool, StoreError> {
        let path = root.join(escaped(name)).join("layer");
        path.try_exists()
            .map_err(io(format!("looking for {}", path.display())))
    }

    /// Where this worker's copy of layer `name` holds a log of its own,
    /// written here as a live layer's copy is: from that address of the log
    /// on (0, or where a take-over began it). None when it keeps no copy of
    /// it, or one that only keeps chunks of a whole layer.
    /// A failure to read its record but its absence is said.
    pub fn own_log_from(root: &Path, name: &str) -> Result<Option<Option<u64>>, StoreError> {
        let path = root.join(escaped(name)).join("layer");
        let Some(record) =
            read_unless_gone(&path).map_err(io(format!("reading {}", path.display())))?
        else {
            return Ok(None);
        };
        Ok(LayerState::decode(&record)
            .ok()
            .map(|state| (state.local_from != u64::MAX).then_some(state.local_from)))
    }

    /// The dir of layer `name`'s copy under `root`.
    pub fn dir_of(root: &Path, name: &str) -> PathBuf {
        root.join(escaped(name))
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn local_from(&self) -> u64 {
        self.local_from.load(Ordering::Acquire)
    }

    /// Puts the layer's record in place whole: written aside and renamed over
    /// the record. A [`Record::Synced`] has the record and the directory
    /// synced, so that a power loss leaves the record before or the one after,
    /// never an empty one that names no layer. A [`Record::Cache`], a whole
    /// layer opened from the pool, keeps only copies of what the pool has: a
    /// record lost or torn decodes as none, and the next open clears the
    /// directory and reads from the pool again. A directory such an open
    /// cleared was synced away before the record is written.
    fn save_state(&self, state: &LayerState, record: Record) -> Result<(), StoreError> {
        if record == Record::Synced {
            keep_link(&self.dir, state)?;
        }
        let path = self.dir.join("layer");
        let temporary = self.dir.join("layer.new");
        let mut file =
            fs::File::create(&temporary).map_err(io(format!("writing {}", temporary.display())))?;
        std::io::Write::write_all(&mut file, &state.encode())
            .map_err(io(format!("writing {}", temporary.display())))?;
        if record == Record::Cache {
            debug_assert_eq!(
                state.local_from,
                u64::MAX,
                "only a whole layer's record is a cache"
            );
            #[cfg(test)]
            tests::cached();
            drop(file);
            return fs::rename(&temporary, &path)
                .map_err(io(format!("renaming {}", path.display())));
        }
        file.sync_all()
            .map_err(io(format!("syncing {}", temporary.display())))?;
        #[cfg(test)]
        tests::synced();
        drop(file);
        fs::rename(&temporary, &path).map_err(io(format!("renaming {}", path.display())))?;
        crate::durable::synced(&path);
        fs::File::open(&self.dir)
            .and_then(|directory| directory.sync_all())
            .map_err(io(format!("syncing {}", self.dir.display())))?;
        #[cfg(test)]
        tests::synced();
        Ok(())
    }

    fn load_have(&self) -> Result<(), StoreError> {
        let path = self.dir.join("have");
        let records = match fs::read(&path) {
            Ok(records) => records,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(io(format!("reading {}", path.display()))(error)),
        };
        let chunks: Vec<u64> = records
            .as_chunks::<HAVE_BYTES>()
            .0
            .iter()
            .map_while(|record| decode_have(record))
            .collect();
        let local_from = self.local_from();
        let unsure =
            (local_from != 0 && local_from != u64::MAX).then(|| self.ordinal(local_from - 1));
        let (kept, gone): (Vec<u64>, Vec<u64>) = chunks.into_iter().partition(|chunk| {
            let ordinal = self.ordinal(chunk * self.chunk);
            // Kept unless its part is not there: a part that cannot be looked
            // at keeps its record, for a failure to read is no absence.
            Some(ordinal) != unsure
                && self
                    .dir
                    .join(ordinal.to_string())
                    .try_exists()
                    .unwrap_or(true)
        });
        for chunk in &kept {
            self.mark(*chunk);
        }
        if !gone.is_empty() {
            tracing::warn!(layer = self.name, chunks = ?gone, "chunks recorded kept on this worker's disk are not there, or lie in the last segment of the log before this copy began, which its writer may have written on since; they are read from the pool again");
            let temporary = self.dir.join("have.new");
            let records: Vec<u8> = kept.iter().flat_map(|chunk| encode_have(*chunk)).collect();
            fs::write(&temporary, records)
                .and_then(|()| fs::rename(&temporary, &path))
                .map_err(io(format!("writing {}", path.display())))?;
        }
        Ok(())
    }

    fn mark(&self, chunk: u64) {
        let have = self.have.read().unwrap_or_else(PoisonError::into_inner);
        if let Some(word) = have.get((chunk / 64) as usize) {
            word.fetch_or(1 << (chunk % 64), Ordering::Release);
        }
    }

    fn has(&self, chunk: u64) -> bool {
        let have = self.have.read().unwrap_or_else(PoisonError::into_inner);
        have.get((chunk / 64) as usize)
            .is_some_and(|word| word.load(Ordering::Acquire) & (1 << (chunk % 64)) != 0)
    }

    fn has_any(&self, chunks: std::ops::Range<u64>) -> bool {
        chunks.into_iter().any(|chunk| self.has(chunk))
    }

    /// The parts of the log in the layer's dir, by their ordinals; a dir or
    /// an entry that cannot be read is the failure it is.
    fn ordinal_files(&self) -> Result<Vec<u32>, StoreError> {
        let entries = fs::read_dir(&self.dir)
            .and_then(|entries| entries.collect::<Result<Vec<_>, _>>())
            .map_err(io(format!("reading the parts in {}", self.dir.display())))?;
        Ok(entries
            .iter()
            .filter_map(|entry| entry.file_name().to_str()?.parse::<u32>().ok())
            .collect())
    }

    fn chunks_of(&self, ordinal: u32) -> std::ops::Range<u64> {
        let from = u64::from(ordinal) * self.segment;
        from / self.chunk..(from + self.segment).div_ceil(self.chunk)
    }

    fn below_local(&self, ordinal: u32) -> bool {
        (u64::from(ordinal) + 1).saturating_mul(self.segment) <= self.local_from()
    }

    /// Removes the files of segments that lie wholly below `local_from` and
    /// keep no fetched chunk, and the files a drop set aside: what a drop
    /// that stopped before deleting left.
    fn remove_strays(&self) {
        if let Ok(entries) = fs::read_dir(&self.dir) {
            for entry in entries.filter_map(Result::ok) {
                let aside = entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.ends_with(DROPPING));
                if aside && let Err(error) = fs::remove_file(entry.path()) {
                    tracing::warn!(path = %entry.path().display(), %error, "a file a drop set aside was not removed");
                }
                // Set aside a week ago or more (the rename set its ctime).
                let past = entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.ends_with(PAST_THE_END));
                let old = || {
                    use std::os::unix::fs::MetadataExt;
                    entry.metadata().is_ok_and(|found| {
                        let set = std::time::UNIX_EPOCH
                            + Duration::from_secs(u64::try_from(found.ctime()).unwrap_or(0));
                        set.elapsed().is_ok_and(|since| since >= KEPT_ASIDE)
                    })
                };
                if past && old() {
                    match fs::remove_file(entry.path()) {
                        Ok(()) => {
                            tracing::info!(path = %entry.path().display(), "a part set aside past the log's end a week ago is removed")
                        }
                        Err(error) => {
                            tracing::warn!(path = %entry.path().display(), %error, "a part set aside past the log's end was not removed")
                        }
                    }
                }
            }
        }
        // A dir that cannot be read removes nothing.
        for ordinal in self.ordinal_files().unwrap_or_default() {
            if self.below_local(ordinal) && !self.has_any(self.chunks_of(ordinal)) {
                let path = self.dir.join(ordinal.to_string());
                if let Err(error) = fs::remove_file(&path) {
                    tracing::warn!(path = %path.display(), %error, "a file a drop left was not removed");
                }
            }
        }
    }

    /// Lets go of every local copy of what is in the pool below `to`, a
    /// segment boundary no higher than what is pushed: `local_from` rises to
    /// it, and every fetched chunk is forgotten. The new record is on the disk
    /// and the files below `to` are set aside before this answers, so a chunk
    /// fetched after it is kept in a file of its own; it answers the files
    /// set aside, which the caller deletes. Chunks still waiting to be kept
    /// are let go of, not kept: it waits only for those a keeper has in hand.
    pub fn drop_below(&self, to: u64) -> Result<Vec<PathBuf>, StoreError> {
        // Set until the drop ends: a fetch that ends while it forgets what
        // was kept and sets the files aside is handed to its reader and not
        // kept, so nothing is recorded kept in a file set aside.
        self.dropping.store(true, Ordering::Release);
        let _dropping = std::mem::DropGuard::new(&self.dropping, |dropping| {
            dropping.store(false, Ordering::Release);
        });
        self.writer.handle.queue.withdraw(self);
        self.fetches_ended();
        let from = self.local_from();
        let local_from = if from == u64::MAX { from } else { from.max(to) };
        if local_from != from {
            self.save_state(
                &LayerState {
                    layer: self.name.clone(),
                    segment: self.segment,
                    chunk: self.chunk,
                    local_from,
                    follows: self.follows.clone(),
                },
                Record::Synced,
            )?;
        }
        {
            let mut have_file = self.have_file.lock().map_err(|_| StoreError::Stopped)?;
            *have_file = None;
            let path = self.dir.join("have");
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(io(format!("removing {}", path.display()))(error)),
            }
        }
        {
            let mut have = self.have.write().map_err(|_| StoreError::Stopped)?;
            let pooled = local_from.min(u64::MAX - self.chunk).div_ceil(self.chunk);
            let words = if local_from == u64::MAX {
                have.len() as u64
            } else {
                pooled.div_ceil(64)
            };
            have.clear();
            have.extend((0..words).map(|_| AtomicU64::new(0)));
        }
        self.local_from.store(local_from, Ordering::Release);
        // A part whose sync failed, now below the copy's own log, is read
        // from the pool: nothing of the copy speaks for it any more.
        if local_from != u64::MAX {
            let own = self.ordinal(local_from);
            self.failed_parts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .retain(|ordinal| *ordinal >= own);
            if let Err(error) = self.keep_failed() {
                tracing::warn!(layer = %self.name, %error, "the record of the parts that failed a sync was not written again after the copy let go of them: it names more than it needs to");
            }
        }
        #[cfg(test)]
        tests::between_forgetting_and_setting_aside();
        let doomed: Vec<u32> = self
            .ordinal_files()?
            .into_iter()
            .filter(|ordinal| self.below_local(*ordinal))
            .collect();
        let mut files = self.files.write().map_err(|_| StoreError::Stopped)?;
        let mut aside = Vec::with_capacity(doomed.len());
        for ordinal in doomed {
            files.remove(&ordinal);
            let path = self.dir.join(ordinal.to_string());
            let set_aside = self.dir.join(format!("{ordinal}{DROPPING}"));
            fs::rename(&path, &set_aside)
                .map_err(io(format!("setting {} aside", path.display())))?;
            aside.push(set_aside);
        }
        Ok(aside)
    }

    /// How many segments of the log the pool holds for this layer.
    pub fn places_held(&self) -> u64 {
        self.places.read().map_or(0, |places| places.len() as u64)
    }

    /// How many of the log's segments `first` to `last` have a place in the
    /// pool.
    pub fn placed_between(&self, first: u32, last: u32) -> u64 {
        self.places
            .read()
            .map_or(0, |places| places.range(first..=last).count() as u64)
    }

    /// Every segment of the log from `first` on with a place in the pool,
    /// and its place, gaps passed over.
    pub fn placed_from(&self, first: u32) -> Vec<(u32, PoolPlace)> {
        self.places
            .read()
            .map(|places| {
                places
                    .range(first..)
                    .map(|(ordinal, place)| (*ordinal, place.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Every place of the pool the log holds.
    pub fn places(&self) -> Vec<PoolPlace> {
        self.places
            .read()
            .map(|places| places.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Segment `ordinal` of the log is at `place`, and no other segment is:
    /// a place is one segment's at a time, so an ordinal still named for it
    /// from its life before (given back, then granted again) is forgotten,
    /// and never given back for the segment that holds the place now.
    pub fn set_place(&self, ordinal: u32, place: PoolPlace) {
        if let Ok(mut places) = self.places.write() {
            places.retain(|at, held| {
                *at == ordinal || held.name != place.name || held.at != place.at
            });
            places.insert(ordinal, place);
        }
    }

    pub fn place(&self, ordinal: u32) -> Option<PoolPlace> {
        self.places.read().ok()?.get(&ordinal).cloned()
    }

    /// Every segment of the log with a place in the pool, and its place:
    /// for a test.
    #[cfg(feature = "testing")]
    pub fn placed_at(&self) -> Vec<(u32, PoolPlace)> {
        self.places
            .read()
            .map(|places| {
                places
                    .iter()
                    .map(|(ordinal, place)| (*ordinal, place.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The segments of the log that have a place in the pool.
    pub fn placed(&self) -> Vec<u32> {
        self.places
            .read()
            .map(|places| places.keys().copied().collect())
            .unwrap_or_default()
    }

    /// Lets go of segment `ordinal` of the log: its local file is deleted and
    /// its place in the pool forgotten, and answered.
    pub fn give_back(&self, ordinal: u32) -> Result<Option<PoolPlace>, StoreError> {
        if let Ok(mut files) = self.files.write() {
            files.remove(&ordinal);
        }
        let path = self.dir.join(ordinal.to_string());
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(io(format!("removing {}", path.display()))(error)),
        }
        Ok(self
            .places
            .write()
            .ok()
            .and_then(|mut places| places.remove(&ordinal)))
    }

    /// Whether `len` bytes at `address` of the log's own part on this
    /// worker's disk lie wholly in its file: for reading the log back, which
    /// takes a part that ends early for the end of what was written there.
    /// Below `local_from` the log is read from the pool, which holds it whole.
    /// Only a part that opened and whose length was read can be short: a
    /// part that cannot be opened, or its length read, is the failure it is.
    pub(super) fn holds_locally(&self, address: u64, len: u64) -> Result<bool, StoreError> {
        // A read of no bytes asks nothing of any part.
        if len == 0 || address < self.local_from() {
            return Ok(true);
        }
        let within = address % self.segment;
        let ordinal = self.ordinal(address);
        let found = self.existing(ordinal)?.metadata().map_err(io(format!(
            "reading the length of {}",
            self.dir.join(ordinal.to_string()).display()
        )))?;
        Ok(within.saturating_add(len) <= found.len())
    }

    /// Sets the parts `past` aside in the layer's dir, under names no part
    /// has, and answers the names: kept for a person to look at, never read
    /// as parts again, and removed by a start a week after (`remove_strays`),
    /// by the room keeper first of all when the worker's disk is short
    /// ([`free_set_aside`]), or with the layer's dir.
    /// One that cannot be set aside fails the open: it is never cut away
    /// for that.
    pub(super) fn set_aside_past(&self, past: &[u32]) -> Result<Vec<PathBuf>, StoreError> {
        let mut aside = Vec::new();
        for ordinal in past {
            let path = self.dir.join(ordinal.to_string());
            // A name of its own each time, so that a second set-aside of
            // the same part keeps the first.
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |since| since.as_nanos());
            let to = self.dir.join(format!("{ordinal}.{nanos:x}{PAST_THE_END}"));
            fs::rename(&path, &to).map_err(io(format!(
                "setting {} aside past the log's end",
                path.display()
            )))?;
            aside.push(to);
        }
        Ok(aside)
    }

    /// The parts of the log's own copy past the segment `end` lies in that
    /// begin with a batch of the layer tagged `tag`: what a read back that
    /// stopped at a part ending early (a power loss's) leaves unread.
    pub(super) fn parts_with_batches_past(
        &self,
        end: u64,
        tag: u64,
    ) -> Result<Vec<u32>, StoreError> {
        let at = self.ordinal(end);
        Ok(self
            .ordinal_files()?
            .into_iter()
            .filter(|ordinal| *ordinal > at)
            // One that cannot be read is kept as well: nothing is cut away
            // for a failure to read it.
            .filter(|ordinal| {
                let address = u64::from(*ordinal) * self.segment + super::format::BLOCK_U64;
                let mut block = vec![0; super::format::BLOCK];
                match self.holds_locally(address, block.len() as u64) {
                    Ok(false) => false,
                    Err(_) => true,
                    Ok(true) => match self.read_local(address, &mut block) {
                        Err(_) => true,
                        Ok(()) => super::format::Descriptor::decode(&block)
                            .is_ok_and(|descriptor| descriptor.tag == tag),
                    },
                }
            })
            .collect())
    }

    /// Whether segment `ordinal` of the log is held: its part on this
    /// worker's disk, or below `local_from` its place in the pool. Only a
    /// part that is not there is absent; one that cannot be looked at is the
    /// failure it is, never an absence.
    pub fn has_ordinal(&self, ordinal: u32) -> Result<bool, StoreError> {
        let start = u64::from(ordinal) * self.segment;
        if start >= self.local_from() {
            let path = self.dir.join(ordinal.to_string());
            path.try_exists()
                .map_err(io(format!("looking for {}", path.display())))
        } else {
            Ok(self.place(ordinal).is_some())
        }
    }

    /// The local file of segment `ordinal` as it is, for a read: one that is
    /// not there is a failure, never an empty file.
    pub(super) fn existing(&self, ordinal: u32) -> Result<Arc<File>, StoreError> {
        if let Some(file) = self
            .files
            .read()
            .ok()
            .and_then(|files| files.get(&ordinal).cloned())
        {
            return Ok(file);
        }
        let mut files = self.files.write().map_err(|_| StoreError::Stopped)?;
        if let Some(file) = files.get(&ordinal) {
            return Ok(Arc::clone(file));
        }
        let path = self.dir.join(ordinal.to_string());
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(io(format!("opening {} to read it", path.display())))?;
        let file = Arc::new(file);
        files.insert(ordinal, Arc::clone(&file));
        Ok(file)
    }

    pub fn file(&self, ordinal: u32) -> Result<Arc<File>, StoreError> {
        if let Some(file) = self
            .files
            .read()
            .ok()
            .and_then(|files| files.get(&ordinal).cloned())
        {
            return Ok(file);
        }
        let mut files = self.files.write().map_err(|_| StoreError::Stopped)?;
        if let Some(file) = files.get(&ordinal) {
            return Ok(Arc::clone(file));
        }
        let path = self.dir.join(ordinal.to_string());
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(io(format!("opening {}", path.display())))?;
        if file
            .metadata()
            .map_err(io(format!("reading {}", path.display())))?
            .len()
            < self.segment
        {
            file.set_len(self.segment)
                .map_err(io(format!("sizing {}", path.display())))?;
            // Sized anew: every page of it is the part's from now on.
            crate::durable::wrote(&path, 0, self.segment);
            self.new_parts
                .lock()
                .map_err(|_| StoreError::Stopped)?
                .insert(ordinal);
        }
        let file = Arc::new(file);
        files.insert(ordinal, Arc::clone(&file));
        Ok(file)
    }

    pub fn write_local(&self, address: u64, data: &[u8]) -> Result<(), StoreError> {
        let ordinal = self.ordinal(address);
        self.file(ordinal)?
            .write_all_at(data, address % self.segment)
            .map_err(io(format!("writing layer {} locally", self.name)))?;
        crate::durable::wrote(
            &self.dir.join(ordinal.to_string()),
            address % self.segment,
            data.len() as u64,
        );
        Ok(())
    }

    pub fn sync(&self, ordinal: u32) -> Result<(), StoreError> {
        crate::durable::sync_begins(&self.dir.join(ordinal.to_string()));
        crate::durable::copy_waits(&self.dir.join(ordinal.to_string()));
        let synced = match crate::durable::sync_fails(&self.dir.join(ordinal.to_string())) {
            true => Err(io::Error::other("the disk failed to write the copy out")),
            false => self.file(ordinal)?.sync_data(),
        };
        if let Err(error) = synced {
            self.sync_failed.store(true, Ordering::Release);
            self.part_failed(ordinal);
            return Err(io(format!("syncing layer {} locally", self.name))(error));
        }
        // A part made in this process has its name in the layer's dir made
        // safe with its first sync: its bytes synced are no part of the log
        // after a power loss while its name is not. Once a part, at a sync
        // that is the engine's own (a filled segment's, a freeze's tail, a
        // stop's, a checkpoint's, a fetched chunk's): never a machine's.
        let new = self
            .new_parts
            .lock()
            .map_err(|_| StoreError::Stopped)?
            .contains(&ordinal);
        if new {
            if let Err(error) = sync_dir(&self.dir) {
                self.sync_failed.store(true, Ordering::Release);
                self.part_failed(ordinal);
                return Err(io(format!("syncing {}", self.dir.display()))(error));
            }
            self.new_parts
                .lock()
                .map_err(|_| StoreError::Stopped)?
                .remove(&ordinal);
        }
        crate::durable::synced(&self.dir.join(ordinal.to_string()));
        #[cfg(test)]
        tests::synced_segment(ordinal);
        Ok(())
    }

    /// Leaves nothing of the copy's log past `end`, where a live layer read
    /// back carries on: a disk can keep a later batch past one a power loss
    /// tore, which would read on after the new batches once they reach it.
    /// The segment `end` lies in is cut there, every later one removed, and
    /// all of it synced before anything is appended.
    pub fn cut_past(&self, end: u64) -> Result<(), StoreError> {
        let at = self.ordinal(end);
        // What the replay opened of them is let go of: a write to a file
        // removed here goes to a new one.
        self.files
            .write()
            .map_err(|_| StoreError::Stopped)?
            .retain(|ordinal, _| *ordinal < at);
        for ordinal in self.ordinal_files()? {
            let path = self.dir.join(ordinal.to_string());
            if ordinal > at {
                fs::remove_file(&path).map_err(io(format!("removing {}", path.display())))?;
            } else if ordinal == at {
                let within = end % self.segment;
                let file = OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .map_err(io(format!("opening {}", path.display())))?;
                file.set_len(within)
                    .and_then(|()| file.set_len(self.segment))
                    .and_then(|()| file.sync_all())
                    .map_err(io(format!("cutting {} at {within}", path.display())))?;
                crate::durable::wrote(&path, within, self.segment - within);
                crate::durable::synced(&path);
            }
        }
        fs::File::open(&self.dir)
            .and_then(|directory| directory.sync_all())
            .map_err(io(format!("syncing {}", self.dir.display())))
    }

    /// Notes part `ordinal`'s sync failed, said at warn with the part, and
    /// makes the note safe ([`FAILED`]). Where it cannot be made safe, the
    /// copy is not to be trusted past a start: said, for its layer to be
    /// served here no longer ([`Self::failed_unkept`]).
    fn part_failed(&self, ordinal: u32) {
        tracing::warn!(layer = %self.name, part = ordinal, path = %self.dir.join(ordinal.to_string()).display(), "a sync of this worker's copy of a layer failed (the disk answered an error): no checkpoint speaks for the part, and the copy lets go of its own log below what is pushed once the push has passed it");
        let added = self
            .failed_parts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(ordinal);
        if added && let Err(error) = self.keep_failed() {
            let why = format!(
                "part {} of this worker's copy of layer {} failed a sync, and the record of it could not be made safe ({error}): nothing of the copy can be trusted past a start",
                self.dir.join(ordinal.to_string()).display(),
                self.name
            );
            tracing::error!(layer = %self.name, part = ordinal, %error, "the record of a part that failed a sync could not be made safe: the layer is served here no longer");
            let _ = self.failed_unkept.set(why);
        }
    }

    /// Why the record of this copy's failed parts could not be made safe;
    /// none while it could.
    pub(super) fn failed_unkept(&self) -> Option<&str> {
        self.failed_unkept.get().map(String::as_str)
    }

    /// Makes the record of the failed parts safe as they are now, as the
    /// layer's own record is made safe: written aside, synced, put in place,
    /// the dir synced. None left removes it.
    fn keep_failed(&self) -> Result<(), StoreError> {
        // One writer of the record at a time (a sync's failure and a let-go
        // of the copy below the push may come at once): each writes the set
        // as it stands once it holds the lock, so the last one written is
        // the newest, and no two share `failed.new`.
        let _keeping = self
            .keeping_failed
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let parts: Vec<u32> = self
            .failed_parts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .copied()
            .collect();
        let path = self.dir.join(FAILED);
        let sync_dir = || {
            fs::File::open(&self.dir)
                .and_then(|directory| directory.sync_all())
                .map_err(io(format!("syncing {}", self.dir.display())))
        };
        if parts.is_empty() {
            match fs::remove_file(&path) {
                Ok(()) => {
                    crate::durable::removed(&path);
                    sync_dir()?;
                    crate::durable::dir_synced(&self.dir);
                    return Ok(());
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(io(format!("removing {}", path.display()))(error)),
            }
        }
        if crate::durable::record_fails(&self.dir) {
            return Err(io(format!("writing {}", path.display()))(io::Error::other(
                "the write of the record failed",
            )));
        }
        let mut record = Vec::with_capacity(12 + 4 * parts.len());
        record.extend_from_slice(FAILED_MAGIC);
        record.extend_from_slice(&u32::try_from(parts.len()).unwrap_or(u32::MAX).to_le_bytes());
        for part in &parts {
            record.extend_from_slice(&part.to_le_bytes());
        }
        let sum = crc32c::crc32c(&record);
        record.extend_from_slice(&sum.to_le_bytes());
        let temporary = self.dir.join("failed.new");
        let mut file =
            fs::File::create(&temporary).map_err(io(format!("writing {}", temporary.display())))?;
        std::io::Write::write_all(&mut file, &record)
            .map_err(io(format!("writing {}", temporary.display())))?;
        file.sync_all()
            .map_err(io(format!("syncing {}", temporary.display())))?;
        drop(file);
        fs::rename(&temporary, &path).map_err(io(format!("renaming {}", path.display())))?;
        crate::durable::synced(&path);
        sync_dir()?;
        crate::durable::dir_synced(&self.dir);
        Ok(())
    }

    /// Reads back the record of the parts whose sync failed, at an open that
    /// keeps the copy: those parts are trusted no more than in the process
    /// that saw them fail. One that does not read whole fails the open, as a
    /// record of the layer's that does not read fails it.
    fn load_failed(&self) -> Result<(), StoreError> {
        let path = self.dir.join(FAILED);
        let Some(record) =
            read_unless_gone(&path).map_err(io(format!("reading {}", path.display())))?
        else {
            return Ok(());
        };
        let unread = || {
            io(format!("reading {}", path.display()))(io::Error::new(
                io::ErrorKind::InvalidData,
                "the record of the parts that failed a sync does not read whole",
            ))
        };
        let body_len = record.len().checked_sub(4).ok_or_else(unread)?;
        let (body, sum) = record.split_at(body_len);
        if body.len() < 8 || &body[..4] != FAILED_MAGIC || crc32c::crc32c(body).to_le_bytes() != sum
        {
            return Err(unread());
        }
        let count = u32::from_le_bytes(body[4..8].try_into().map_err(|_| unread())?) as usize;
        let parts: Vec<u32> = body[8..]
            .as_chunks::<4>()
            .0
            .iter()
            .map(|part| u32::from_le_bytes(*part))
            .collect();
        if parts.len() != count || body.len() != 8 + 4 * count {
            return Err(unread());
        }
        if !parts.is_empty() {
            tracing::warn!(layer = %self.name, parts = ?parts, "parts of this worker's copy failed a sync before this start: they are trusted no more than after a power loss, and no checkpoint speaks for them until the push has passed them");
            self.sync_failed.store(true, Ordering::Release);
        }
        self.failed_parts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(parts);
        Ok(())
    }

    /// The parts of the copy's own log whose sync failed.
    pub(super) fn failed_parts(&self) -> Vec<u32> {
        let own = self.ordinal(self.local_from().min(u64::MAX - 1));
        self.failed_parts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .copied()
            .filter(|ordinal| *ordinal >= own)
            .collect()
    }

    /// Whether a sync of this copy ever failed in this process, or before
    /// this start in a part it still names.
    pub fn sync_failed(&self) -> bool {
        self.sync_failed.load(Ordering::Acquire)
    }

    /// Reads what this copy wrote of the layer's own log, from local_from
    /// on, from the pool from now on: a layer whole in the pool whose copy
    /// failed to sync. What it fetches is kept as any fetched chunk is.
    pub fn distrust_own_log(&self, end: u64) {
        {
            let mut have = self.have.write().unwrap_or_else(PoisonError::into_inner);
            let words = end.div_ceil(self.chunk).div_ceil(64) as usize;
            while have.len() < words {
                have.push(AtomicU64::new(0));
            }
        }
        self.local_from.store(u64::MAX, Ordering::Release);
    }

    /// Turns the copy under `root` of whole layer `name`, which an older
    /// build left without recording it safe, into one that keeps only what
    /// it made safe: the chunks of its own log wholly below `safe_below` (a
    /// checkpoint, which syncs what lies before it) are recorded kept, and
    /// the rest is read from the pool as any chunk not here. Answers whether
    /// it had a log of its own.
    pub fn keep_only_safe(
        root: &Path,
        name: &str,
        segment: u64,
        chunk: u64,
        safe_below: u64,
    ) -> Result<bool, StoreError> {
        let dir = root.join(escaped(name));
        let Some(state) = read_unless_gone(&dir.join("layer"))
            .map_err(io(format!("reading the record of {}", dir.display())))?
            .and_then(|record| LayerState::decode(&record).ok())
            .filter(|state| {
                state.layer == name && state.segment == segment && state.chunk == chunk
            })
        else {
            return Ok(false);
        };
        if state.local_from == u64::MAX {
            return Ok(false);
        }
        // The chunks fetched in the last segment before the copy began are
        // not kept, as an open with the copy's local_from would not keep
        // them: its writer may have written on there since.
        let unsure = (state.local_from != 0).then(|| (state.local_from - 1) / segment);
        let have = dir.join("have");
        let fetched: Vec<u64> = read_unless_gone(&have)
            .map_err(io(format!("reading {}", have.display())))?
            .unwrap_or_default()
            .as_chunks::<HAVE_BYTES>()
            .0
            .iter()
            .map_while(|record| decode_have(record))
            .filter(|kept| Some(kept * chunk / segment) != unsure)
            .collect();
        let first = state.local_from.div_ceil(chunk);
        let own = (first..safe_below / chunk).filter(|chunk_at| {
            dir.join((chunk_at * chunk / segment).to_string())
                .try_exists()
                .unwrap_or(true)
        });
        let records: Vec<u8> = fetched
            .into_iter()
            .chain(own)
            .flat_map(encode_have)
            .collect();
        let temporary = dir.join("have.new");
        fs::write(&temporary, records)
            .and_then(|()| fs::File::open(&temporary)?.sync_all())
            .and_then(|()| fs::rename(&temporary, &have))
            .map_err(io(format!("recording what {} kept", dir.display())))?;
        crate::durable::synced(&have);
        let state = LayerState {
            local_from: u64::MAX,
            ..state
        };
        keep_link(&dir, &state)?;
        let path = dir.join("layer");
        let temporary = dir.join("layer.new");
        fs::write(&temporary, state.encode())
            .and_then(|()| fs::File::open(&temporary)?.sync_all())
            .and_then(|()| fs::rename(&temporary, &path))
            .and_then(|()| fs::File::open(&dir)?.sync_all())
            .map_err(io(format!("writing {}", path.display())))?;
        crate::durable::synced(&path);
        Ok(true)
    }

    pub fn read_local(&self, address: u64, into: &mut [u8]) -> Result<(), StoreError> {
        self.existing(self.ordinal(address))?
            .read_exact_at(into, address % self.segment)
            .map_err(io(format!("reading layer {} locally", self.name)))
    }

    pub fn pooled_chunks(&self) -> u64 {
        self.have
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .len() as u64
            * 64
    }

    pub fn chunk_size(&self) -> u64 {
        self.chunk
    }

    /// The chunks of the segments the pool holds for this layer, below
    /// `local_from`, that are not on this worker's disk.
    pub(super) fn chunks_lacking(&self) -> Vec<u64> {
        let bound = self
            .local_from()
            .div_ceil(self.chunk)
            .min(self.pooled_chunks());
        self.placed()
            .into_iter()
            .flat_map(|ordinal| self.chunks_of(ordinal))
            .filter(|chunk| *chunk < bound && !self.has(*chunk))
            .collect()
    }

    /// Fetches `chunks` from the pool at once, each kept here as a read's
    /// is, and answers once every one of them has been kept or let go of.
    pub(super) fn fetch_chunks(self: &Arc<Self>, chunks: &[u64]) -> Result<(), StoreError> {
        for chunk in chunks {
            self.fetching(*chunk, 0, self.chunk)?;
        }
        let mut fetching = self.fetching.lock().map_err(|_| StoreError::Stopped)?;
        while chunks.iter().any(|chunk| fetching.contains_key(chunk)) {
            fetching = self
                .fetched
                .wait(fetching)
                .map_err(|_| StoreError::Stopped)?;
        }
        Ok(())
    }

    pub fn ordinal(&self, address: u64) -> u32 {
        u32::try_from(address / self.segment).unwrap_or(u32::MAX)
    }

    pub fn read(self: &Arc<Self>, address: u64, into: &mut [u8]) -> Result<(), StoreError> {
        self.read_counted(address, into, 0, &mut |_, _| {})
    }

    /// Reads `into` from `address`, what lies below `local_from` from what is
    /// kept here or fetched; a part of the copy's own log whose sync failed
    /// is read from the pool where the push has put it, below `pushed`.
    pub fn read_counted(
        self: &Arc<Self>,
        address: u64,
        into: &mut [u8],
        pushed: u64,
        came: &mut dyn FnMut(u64, Came),
    ) -> Result<(), StoreError> {
        let mut done = 0;
        while done < into.len() {
            let at = address + done as u64;
            let chunk = at / self.chunk;
            let step = ((chunk + 1) * self.chunk - at).min((into.len() - done) as u64) as usize;
            let part = &mut into[done..done + step];
            if at >= self.local_from() && self.failed_and_pushed(at, step as u64, pushed) {
                self.read_pooled(at, part)?;
            } else if at >= self.local_from() {
                self.read_local(at, part)?;
            } else if self.has(chunk) {
                self.read_local(at, part)?;
                came(chunk, Came::Here);
            } else {
                came(chunk, self.fetched(chunk, at - chunk * self.chunk, part)?);
            }
            done += step;
        }
        Ok(())
    }

    /// Reads `into` from `address` as a read does, except that what is not
    /// here is read from the pool and not kept on this worker's disk: for the
    /// cleaner, which reads segments that are about to be given back.
    /// A part whose sync failed is read from the pool below `pushed`, as a
    /// read's is.
    pub fn read_through(
        &self,
        address: u64,
        into: &mut [u8],
        pushed: u64,
    ) -> Result<(), StoreError> {
        let mut done = 0;
        while done < into.len() {
            let at = address + done as u64;
            let chunk = at / self.chunk;
            let step = ((chunk + 1) * self.chunk - at).min((into.len() - done) as u64) as usize;
            let part = &mut into[done..done + step];
            if (at >= self.local_from() && !self.failed_and_pushed(at, step as u64, pushed))
                || (at < self.local_from() && self.has(chunk))
            {
                self.read_local(at, part)?;
            } else {
                self.read_pooled(at, part)?;
            }
            done += step;
        }
        Ok(())
    }

    /// Whether `len` bytes from `at`, of the copy's own log, lie in a part
    /// whose sync failed and below `pushed`: the pool has them as the machine
    /// wrote them, and the copy's may be what the disk kept from before.
    fn failed_and_pushed(&self, at: u64, len: u64, pushed: u64) -> bool {
        at + len <= pushed
            && self.sync_failed()
            && self
                .failed_parts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(&self.ordinal(at))
    }

    /// Whether `len` bytes from `at`, of the copy's own log, lie in a part
    /// whose sync failed: what of them the pool has, and only that, can be
    /// trusted.
    pub(super) fn failed_in(&self, at: u64, len: u64) -> bool {
        if len == 0 || at < self.local_from() || !self.sync_failed() {
            return false;
        }
        let (first, last) = (self.ordinal(at), self.ordinal(at + len - 1));
        self.failed_parts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .range(first..=last)
            .next()
            .is_some()
    }

    /// Reads `into` from the pool's place of the log at `at`, kept nowhere.
    fn read_pooled(&self, at: u64, into: &mut [u8]) -> Result<(), StoreError> {
        let place = self
            .place(self.ordinal(at))
            .ok_or(StoreError::NoSegment(at))?;
        read_whole_blocks(&place, at % self.segment, into)?;
        Ok(())
    }

    fn fetched(
        self: &Arc<Self>,
        chunk: u64,
        within: u64,
        into: &mut [u8],
    ) -> Result<Came, StoreError> {
        let asked = Instant::now();
        let Some((fetch, started)) = self.fetching(chunk, within, into.len() as u64)? else {
            self.read_local(chunk * self.chunk + within, into)?;
            return Ok(Came::Here);
        };
        let came = match started {
            true => Came::Fetched(asked.elapsed()),
            false => Came::Joined,
        };
        if let Some(whole) = fetch.whole.get() {
            whole.copy(within, into);
            return Ok(came);
        }
        let first = (within / GRAIN) as usize;
        let last = ((within + into.len() as u64 - 1) / GRAIN) as usize;
        let mut state = fetch.state.lock().map_err(|_| StoreError::Stopped)?;
        loop {
            let mut ready = true;
            for piece in &state.pieces[first..=last] {
                match piece {
                    PieceState::Here => {}
                    PieceState::Waiting => ready = false,
                    PieceState::Failed(failure) => return Err(failure.clone().into()),
                }
            }
            if ready {
                match fetch.whole.get() {
                    Some(whole) => whole.copy(within, into),
                    None => copy_parts(
                        state
                            .parts
                            .iter()
                            .filter_map(|(from, data)| Some((*from, data.as_deref()?))),
                        within,
                        into,
                    ),
                }
                return Ok(came);
            }
            state = fetch.arrived.wait(state).map_err(|_| StoreError::Stopped)?;
        }
    }

    fn fetching(
        self: &Arc<Self>,
        chunk: u64,
        within: u64,
        len: u64,
    ) -> Result<Option<(Arc<Fetch>, bool)>, StoreError> {
        {
            let fetching = self.fetching.lock().map_err(|_| StoreError::Stopped)?;
            if let Some(fetch) = fetching.get(&chunk) {
                return Ok(Some((Arc::clone(fetch), false)));
            }
            if self.has(chunk) {
                return Ok(None);
            }
        }
        let address = chunk * self.chunk;
        let ordinal = self.ordinal(address);
        let place = self.place(ordinal).ok_or(StoreError::NoSegment(address))?;
        let grains = self.chunk.div_ceil(GRAIN) as usize;
        let commands = commands(self.chunk, within, len);
        let mut parts: Vec<(u64, Option<Vec<u8>>)> =
            commands.iter().map(|(from, _)| (*from, None)).collect();
        parts.sort_by_key(|(from, _)| *from);
        let fetch = Arc::new(Fetch {
            chunk,
            started: Instant::now(),
            recorded: std::sync::atomic::AtomicBool::new(false),
            state: Mutex::new(FetchState {
                parts,
                pieces: vec![PieceState::Waiting; grains],
            }),
            arrived: Condvar::new(),
            whole: std::sync::OnceLock::new(),
        });
        let mut fetching = self.fetching.lock().map_err(|_| StoreError::Stopped)?;
        if let Some(raced) = fetching.get(&chunk) {
            return Ok(Some((Arc::clone(raced), false)));
        }
        if self.has(chunk) {
            return Ok(None);
        }
        fetching.insert(chunk, Arc::clone(&fetch));
        drop(fetching);
        let start = place.at + address % self.segment;
        for (from, to) in commands {
            let store = Arc::clone(self);
            let fetch_then = Arc::clone(&fetch);
            place.pool.read_into_then(
                start + from,
                BUFFERS.take((to - from) as usize),
                Box::new(move |read| store.arrived(&fetch_then, from, to, read)),
            );
        }
        Ok(Some((fetch, true)))
    }

    /// Takes what the pool answered for the chunk's bytes `from..to`: each
    /// grain of it here, or each failed, so that every reader waiting on any
    /// of them is answered.
    fn arrived(
        self: &Arc<Self>,
        fetch: &Arc<Fetch>,
        from: u64,
        to: u64,
        read: Result<Vec<u8>, PoolFailure>,
    ) {
        let Ok(mut state) = fetch.state.lock() else {
            return;
        };
        let first = (from / GRAIN) as usize;
        let mut fetched = None;
        let whole = match read {
            Ok(mut data) => {
                data.truncate((self.chunk - from) as usize);
                let len = data.len();
                if let Some((_, part)) = state.parts.iter_mut().find(|(at, _)| *at == from) {
                    *part = Some(data);
                }
                let last = (from + len as u64).div_ceil(GRAIN) as usize;
                for grain in &mut state.pieces[first..last] {
                    *grain = PieceState::Here;
                }
                let done = state
                    .pieces
                    .iter()
                    .all(|piece| matches!(piece, PieceState::Here));
                if done
                    && !fetch
                        .recorded
                        .swap(true, std::sync::atomic::Ordering::AcqRel)
                {
                    fetched = Some(crate::metered::Moved::Bytes(self.chunk));
                    let parts = std::mem::take(&mut state.parts)
                        .into_iter()
                        .filter_map(|(from, data)| Some((from, data?)))
                        .collect();
                    let _ = fetch.whole.set(Whole(parts));
                }
                done
            }
            Err(failure) => {
                tracing::warn!(layer = self.name, chunk = fetch.chunk, %failure, "a piece of a chunk did not come");
                if !fetch
                    .recorded
                    .swap(true, std::sync::atomic::Ordering::AcqRel)
                {
                    fetched = Some(crate::metered::Moved::Failed);
                }
                let last = to.div_ceil(GRAIN) as usize;
                for grain in &mut state.pieces[first..last] {
                    *grain = PieceState::Failed(failure.clone());
                }
                self.fetch_ended(fetch);
                false
            }
        };
        drop(state);
        if let Some(fetched) = fetched {
            crate::metered::fetched(fetched, fetch.started);
        }
        fetch.arrived.notify_all();
        if whole {
            let stored = Stored {
                store: Arc::clone(self),
                fetch: Arc::clone(fetch),
            };
            if self.dropping.load(Ordering::Acquire)
                || self.closed.load(Ordering::Acquire)
                || self.writer.offer(stored).is_err()
            {
                self.fetch_ended(fetch);
            }
        }
    }

    /// Keeps a fetched chunk here; answers whether it was kept.
    #[cfg(test)]
    fn keep(&self, fetch: &Fetch) -> bool {
        self.keep_batch(&[fetch]).first().copied().unwrap_or(false)
    }

    /// Keeps fetched chunks here: each written through the page cache, every
    /// segment written synced once, and only then each chunk recorded in
    /// `have`, so a crash never leaves a chunk recorded whose bytes are not on
    /// the disk. Answers which were kept; every one's fetch has ended.
    fn keep_batch(&self, fetches: &[&Fetch]) -> Vec<bool> {
        #[cfg(feature = "testing")]
        if let Some(wait) = keeps_slowly_here(&self.dir) {
            std::thread::sleep(wait);
        }
        if self.closed.load(Ordering::Acquire) {
            for fetch in fetches {
                self.fetch_ended(fetch);
            }
            return vec![false; fetches.len()];
        }
        let written: Vec<Option<u32>> = fetches
            .iter()
            .map(|fetch| {
                self.write_chunk(fetch)
                    .map_err(|error| tracing::warn!(layer = self.name, chunk = fetch.chunk, %error, "a fetched chunk was not kept"))
                    .ok()
            })
            .collect();
        let ordinals: std::collections::BTreeSet<u32> = written.iter().flatten().copied().collect();
        let synced: std::collections::BTreeSet<u32> = ordinals
            .into_iter()
            .filter(|ordinal| {
                self.sync(*ordinal)
                    .map_err(|error| tracing::warn!(layer = self.name, ordinal, %error, "fetched chunks were not kept: their segment did not sync"))
                    .is_ok()
            })
            .collect();
        let kept = fetches
            .iter()
            .zip(&written)
            .map(|(fetch, written)| {
                written.is_some_and(|ordinal| synced.contains(&ordinal))
                    && self
                        .record(fetch.chunk)
                        .map_err(|error| tracing::warn!(layer = self.name, chunk = fetch.chunk, %error, "a fetched chunk was not recorded kept"))
                        .is_ok()
            })
            .collect();
        for fetch in fetches {
            self.fetch_ended(fetch);
        }
        kept
    }

    /// Ends `fetch`: its chunk is no longer being fetched, unless a later
    /// fetch of it has begun since, which stays until it ends itself.
    pub(super) fn fetch_ended(&self, fetch: &Fetch) {
        if let Ok(mut fetching) = self.fetching.lock()
            && fetching
                .get(&fetch.chunk)
                .is_some_and(|current| std::ptr::eq(Arc::as_ptr(current), fetch))
        {
            fetching.remove(&fetch.chunk);
        }
        self.fetched.notify_all();
    }

    /// Waits until no chunk of this store is being fetched or waits to be
    /// kept: a keeper has written and recorded each one, or let it go.
    ///
    /// `drop_below` is safe only because its caller holds the layer's
    /// `readers` lock across it, so no read starts a fetch while it waits and
    /// after: a caller without that lock would let a keeper write a chunk into
    /// a file the drop has set aside, and record it kept.
    /// Closes the store for good to anything fetched, and waits until what
    /// was fetched before is kept or let go: from then on nothing of it is
    /// written in its dir, for an open that will not be, whose dir is
    /// removed and may hold this worker's own copy again after.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.fetches_ended();
    }

    pub fn fetches_ended(&self) {
        let Ok(mut fetching) = self.fetching.lock() else {
            return;
        };
        while !fetching.is_empty() {
            fetching = match self.fetched.wait(fetching) {
                Ok(fetching) => fetching,
                Err(_) => return,
            };
        }
    }

    /// Writes a fetched chunk to its segment's file, not synced; answers the
    /// segment.
    fn write_chunk(&self, fetch: &Fetch) -> Result<u32, StoreError> {
        let address = fetch.chunk * self.chunk;
        let whole = fetch.whole.get().ok_or(StoreError::Stopped)?;
        for (from, data) in &whole.0 {
            self.write_local(address + from, data)?;
        }
        Ok(self.ordinal(address))
    }

    /// Records a chunk kept, once its bytes are synced.
    fn record(&self, chunk: u64) -> Result<(), StoreError> {
        let mut have = self.have_file.lock().map_err(|_| StoreError::Stopped)?;
        if have.is_none() {
            let path = self.dir.join("have");
            *have = Some(
                OpenOptions::new()
                    .append(true)
                    .create(true)
                    .open(&path)
                    .map_err(io(format!("opening {}", path.display())))?,
            );
        }
        if let Some(file) = have.as_mut() {
            file.write_all(&encode_have(chunk))
                .map_err(io(format!("recording chunk {chunk} of {}", self.name)))?;
        }
        #[cfg(test)]
        tests::recorded(chunk);
        self.mark(chunk);
        Ok(())
    }

    pub fn segment_size(&self) -> u64 {
        self.segment
    }
}

/// Reads `into` from `within` of `place`'s segment as the pool takes reads:
/// whole blocks of it, at most a piece at a time. A run of the log lies at
/// any sector its writes made it, so the blocks around it are read and the
/// run copied out of them.
fn read_whole_blocks(place: &PoolPlace, within: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
    let block = u64::from(place.pool.block()).max(1);
    let len = into.len() as u64;
    let from = within / block * block;
    let to = (within + len).next_multiple_of(block);
    // Whole blocks in each read too, where a block is larger than a piece.
    let step = (PIECE / block).max(1) * block;
    let mut blocks = vec![0; usize::try_from(to - from).unwrap_or(usize::MAX)];
    for (index, piece) in blocks
        .chunks_mut(usize::try_from(step).unwrap_or(usize::MAX))
        .enumerate()
    {
        place
            .pool
            .read(place.at + from + index as u64 * step, piece)?;
    }
    let skip = usize::try_from(within - from).unwrap_or(usize::MAX);
    into.copy_from_slice(&blocks[skip..skip + into.len()]);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The link a record is about to be written without is made safe in
    /// its own file first: the file synced, and then its dir, so that a
    /// power loss never keeps the record without the link and loses the
    /// file. While that dir's sync fails, the link is not taken as kept,
    /// and the record is not written.
    #[cfg(feature = "testing")]
    #[test]
    fn a_link_is_kept_only_once_its_file_is_safe_in_its_dir() {
        let root = tempfile::tempdir().expect("a temporary directory");
        crate::durable::watch(root.path());
        let dir = root.path().join(escaped("v-1"));
        fs::create_dir_all(&dir).expect("a layer's dir");
        let state = LayerState {
            layer: String::from("v-1"),
            segment: 1 << 22,
            chunk: 1 << 16,
            local_from: u64::MAX,
            follows: Some(String::from("v-0")),
        };
        crate::durable::fail_syncs(&dir, true);
        assert!(
            keep_link(&dir, &state).is_err(),
            "not kept while its dir cannot be synced"
        );
        crate::durable::fail_syncs(&dir, false);
        keep_link(&dir, &state).expect("kept once its dir syncs");
        assert_eq!(
            link_of(&dir).expect("read"),
            Some((String::from("v-0"), String::from("v-1")))
        );
    }

    /// A link already in its file, beside a record that carries it too (a
    /// later build's): the file and its dir are made safe before the record
    /// without it replaces that one, though nothing is written to the file.
    /// While the dir's sync fails, it is not taken as kept. Beside a record
    /// without the link, as this build writes it, nothing more is asked.
    #[cfg(feature = "testing")]
    #[test]
    fn a_link_already_in_its_file_is_made_safe_before_a_record_that_carries_it_goes() {
        let root = tempfile::tempdir().expect("a temporary directory");
        crate::durable::watch(root.path());
        let dir = root.path().join(escaped("v-1"));
        fs::create_dir_all(&dir).expect("a layer's dir");
        let state = LayerState {
            layer: String::from("v-1"),
            segment: 1 << 22,
            chunk: 1 << 16,
            local_from: u64::MAX,
            follows: Some(String::from("v-0")),
        };
        fs::write(dir.join(FOLLOWS), link_text("v-0", "v-1")).expect("the link, in place");
        fs::write(dir.join("layer"), state.encode()).expect("a record without the link");
        crate::durable::fail_syncs(&dir, true);
        keep_link(&dir, &state).expect("beside a record without the link: nothing to make safe");
        fs::write(dir.join("layer"), state.encode_with_link()).expect("a record with the link");
        assert!(
            keep_link(&dir, &state).is_err(),
            "not kept while its dir cannot be synced"
        );
        crate::durable::fail_syncs(&dir, false);
        keep_link(&dir, &state).expect("kept once its dir syncs");
    }

    /// A layer's `follows` file names the layer it follows and then the
    /// layer itself, the one whose dir it is in: a file whose second line is
    /// another name, or one cut short, is no link.
    #[test]
    fn a_link_names_its_own_layer_or_is_none() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let dir = root.path().join(escaped("v-1"));
        fs::create_dir_all(&dir).expect("a layer's dir");
        let of = |text: &str| {
            fs::write(dir.join(FOLLOWS), text).expect("a link");
            link_of(&dir).expect("read")
        };
        assert_eq!(
            of("v-0\nv-1\n"),
            Some((String::from("v-0"), String::from("v-1")))
        );
        assert_eq!(of("v-0\nv-"), None, "its own name cut short");
        assert_eq!(of("v-0\nv-2\n"), None, "another layer's name");
        assert_eq!(of("v-0\n"), None, "no name of its own");
    }

    /// A link removed by `remove_link` stays removed across a power loss:
    /// its dir is synced after the file goes. Removed without that sync,
    /// the power loss puts it back.
    #[cfg(feature = "testing")]
    #[test]
    fn a_link_removed_stays_removed_across_a_power_loss() {
        let root = tempfile::tempdir().expect("a temporary directory");
        crate::durable::watch(root.path());
        for synced in [true, false] {
            let dir = root.path().join(format!("v-{synced}"));
            fs::create_dir_all(&dir).expect("a layer's dir");
            let link = dir.join(FOLLOWS);
            fs::write(&link, "v-0\nv-1\n").expect("a link");
            fs::File::open(&link)
                .and_then(|file| file.sync_all())
                .expect("made safe");
            crate::durable::synced(&link);
            match synced {
                true => remove_link(&dir).expect("removed"),
                false => {
                    fs::remove_file(&link).expect("removed");
                    crate::durable::removed(&link);
                }
            }
        }
        crate::durable::PowerLoss::cut(root.path())
            .come_back()
            .expect("the disk comes back");
        assert!(
            !root.path().join("v-true").join(FOLLOWS).exists(),
            "a link remove_link removed stays removed"
        );
        assert!(
            root.path().join("v-false").join(FOLLOWS).exists(),
            "a removal its dir's sync never made safe is put back (the model's control)"
        );
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Event {
        Synced,
        Cached,
        SyncedSegment(u32),
        Recorded(u64),
    }

    thread_local! {
        static EVENTS: std::cell::RefCell<Vec<Event>> = const { std::cell::RefCell::new(Vec::new()) };
    }

    pub(super) fn synced() {
        EVENTS.with(|events| events.borrow_mut().push(Event::Synced));
    }

    pub(super) fn synced_segment(ordinal: u32) {
        EVENTS.with(|events| events.borrow_mut().push(Event::SyncedSegment(ordinal)));
    }

    pub(super) fn recorded(chunk: u64) {
        EVENTS.with(|events| events.borrow_mut().push(Event::Recorded(chunk)));
    }

    thread_local! {
        static BETWEEN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    }

    /// Runs, once, what a test set to run in a drop between its forgetting
    /// what was kept and its setting the files aside.
    pub(super) fn between_forgetting_and_setting_aside() {
        if let Some(hook) = BETWEEN.with(|between| between.borrow_mut().take()) {
            hook();
        }
    }

    /// A store closed by an open that will not be keeps nothing fetched in
    /// its dir from then on: a fetch waiting to be kept as it is closed, and
    /// one begun after, leave the dir as it was, which may hold this
    /// worker's own copy of the layer again by then.
    #[test]
    fn a_closed_store_keeps_nothing_it_fetched() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let bytes: Vec<u8> = (0..1u32 << 20).map(|at| (at % 251) as u8 + 1).collect();
        let (kept, _queue) = Keeping::new(u64::MAX);
        let (store, _pool) = pooled_store(root.path(), kept.clone(), &bytes);
        let dir = store.dir().to_path_buf();
        let before = files_in(&dir);
        let mut read = vec![0; 4096];
        store.read(0, &mut read).expect("a read from the pool");
        let waiting = kept
            .next(Duration::from_secs(5))
            .expect("the fetched chunk waits to be kept");
        let closing = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || store.close())
        };
        std::thread::sleep(Duration::from_millis(100));
        let _ = waiting.store.keep(&waiting.fetch);
        closing.join().expect("the close ends once the fetch has");
        store
            .read(store.chunk, &mut read)
            .expect("a read after the close, from the pool");
        if let Some(late) = kept.next(Duration::from_millis(300)) {
            let _ = late.store.keep(&late.fetch);
        }
        assert_eq!(
            files_in(&dir),
            before,
            "nothing kept in the dir after the close"
        );
    }

    fn files_in(dir: &Path) -> Vec<(String, u64)> {
        let mut files: Vec<(String, u64)> = fs::read_dir(dir)
            .map(|entries| {
                entries
                    .filter_map(Result::ok)
                    .map(|entry| {
                        let len = entry.metadata().map_or(0, |metadata| metadata.len());
                        (entry.file_name().to_string_lossy().into_owned(), len)
                    })
                    .collect()
            })
            .unwrap_or_default();
        files.sort();
        files
    }

    /// A chunk whose fetch begins while a drop forgets what was kept, and
    /// ends before it sets the files aside, is never recorded kept in a file
    /// set aside: the next read has the pool's bytes.
    #[test]
    fn a_chunk_fetched_while_a_drop_sets_its_files_aside_is_read_from_the_pool_after_it() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let bytes: Vec<u8> = (0..1u32 << 20).map(|at| (at % 251) as u8 + 1).collect();
        let (kept, _queue) = Keeping::new(u64::MAX);
        let (store, _pool) = pooled_store(root.path(), kept.clone(), &bytes);
        let mut read = vec![0; 4096];
        store.read(0, &mut read).expect("a read from the pool");
        let stored = kept
            .next(Duration::from_secs(5))
            .expect("the fetched chunk waits to be kept");
        assert!(stored.store.keep(&stored.fetch), "the first chunk is kept");
        let fetched = Arc::clone(&store);
        let keeping = kept.clone();
        BETWEEN.with(|between| {
            *between.borrow_mut() = Some(Box::new(move || {
                let chunk = 1;
                let _ = fetched.fetching(chunk, 0, fetched.chunk).expect("a fetch");
                if let Some(stored) = keeping.next(Duration::from_millis(500)) {
                    let _ = stored.store.keep(&stored.fetch);
                }
            }));
        });
        let doomed = store.drop_below(0).expect("the drop");
        for path in &doomed {
            fs::remove_file(path).expect("the files set aside are deleted");
        }
        let at = usize::try_from(store.chunk).expect("a chunk");
        let mut again = vec![0; 4096];
        store
            .read(store.chunk, &mut again)
            .expect("a read after the drop has the pool's bytes");
        assert_eq!(again, bytes[at..at + 4096]);
    }

    pub(super) fn cached() {
        EVENTS.with(|events| events.borrow_mut().push(Event::Cached));
    }

    fn events_of(work: impl FnOnce()) -> Vec<Event> {
        let before = EVENTS.with(|events| events.borrow().len());
        work();
        EVENTS.with(|events| events.borrow()[before..].to_vec())
    }

    fn syncs_of(work: impl FnOnce()) -> usize {
        events_of(work)
            .iter()
            .filter(|event| **event == Event::Synced)
            .count()
    }

    const RECORDED_SEGMENT: u64 = 1 << 20;
    const RECORDED_CHUNK: u64 = RECORDED_SEGMENT / 2;

    fn opened(root: &Path, name: &str, opening: Opening) -> Arc<LayerStore> {
        LayerStore::open(
            root,
            name,
            RECORDED_SEGMENT,
            RECORDED_CHUNK,
            opening,
            chunk_writer(Arc::default()).chunks,
        )
        .expect("the store opens")
        .expect("the store is there")
    }

    /// A live layer's record is synced, file and directory, as it always
    /// was; a whole layer's record opened from the pool is not.
    #[test]
    fn a_live_layers_record_is_synced_and_a_whole_layers_from_the_pool_is_not() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let pooled = Opening::Pooled {
            end: 2 * RECORDED_SEGMENT,
        };
        let mut live = None;
        let fresh =
            syncs_of(|| live = Some(opened(root.path(), "v-0", Opening::Fresh { local_from: 0 })));
        assert_eq!(fresh, 2, "a fresh layer's record and its directory");
        let live = live.expect("the live layer");
        live.write_local(4096, &[7; 4096]).expect("a local write");
        let dropped = syncs_of(|| {
            live.drop_below(RECORDED_SEGMENT)
                .expect("the drop is recorded");
        });
        assert_eq!(dropped, 2, "a drop's record and its directory");
        drop(live);
        let recovered = syncs_of(|| {
            assert_eq!(
                opened(root.path(), "v-0", Opening::Recover).local_from(),
                RECORDED_SEGMENT
            );
        });
        assert_eq!(recovered, 0, "a recovered layer's record is as it was");
        let again = syncs_of(|| {
            opened(root.path(), "v-0", Opening::Fresh { local_from: 0 });
        });
        assert_eq!(again, 2, "a fresh layer over an old directory");
        let whole = syncs_of(|| {
            opened(root.path(), "v-1", pooled);
        });
        assert_eq!(whole, 0, "a whole layer opened from the pool");
        let reopened = syncs_of(|| {
            opened(root.path(), "v-1", pooled);
        });
        assert_eq!(reopened, 0, "and opened again over its record");
    }

    /// A directory of an older use of the layer (another chunk size), with
    /// its chunks and `have`, is cleared by a whole layer's open, and the
    /// clearing is synced, through the directory's parent, before the new
    /// record is written: no crash leaves the new record beside the old
    /// `have`. A directory just made is not synced.
    #[test]
    fn a_whole_layers_open_syncs_the_clearing_of_an_older_use_before_its_record() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let pooled = Opening::Pooled {
            end: 2 * RECORDED_SEGMENT,
        };
        let dir = {
            let older = LayerStore::open(
                root.path(),
                "v-1",
                RECORDED_SEGMENT,
                RECORDED_CHUNK / 2,
                pooled,
                chunk_writer(Arc::default()).chunks,
            )
            .expect("the store opens")
            .expect("the store is there");
            fs::write(older.dir().join("0"), vec![7; RECORDED_CHUNK as usize])
                .expect("an older use's chunks");
            fs::write(
                older.dir().join("have"),
                [encode_have(0), encode_have(1)].concat(),
            )
            .expect("their record");
            older.dir().to_owned()
        };
        let mut store = None;
        let events = events_of(|| store = Some(opened(root.path(), "v-1", pooled)));
        assert_eq!(
            events,
            [Event::Synced, Event::Cached],
            "the clearing is synced before the record is written"
        );
        let store = store.expect("the store");
        assert!(!store.has(0) && !store.has(1), "no older chunk is had");
        let left: Vec<String> = fs::read_dir(&dir)
            .expect("the directory")
            .map(|entry| {
                entry
                    .expect("an entry")
                    .file_name()
                    .into_string()
                    .expect("a name")
            })
            .collect();
        assert_eq!(left, ["layer"], "the older use is cleared");
        let made = events_of(|| {
            opened(root.path(), "v-2", pooled);
        });
        assert_eq!(made, [Event::Cached], "a directory just made is not synced");
    }

    /// A whole layer's chunk recorded in `have` whose file a crash lost (its
    /// directory entry was not on the disk) is not had when the layer opens
    /// again, and the record forgets it; the chunk whose file is there is.
    #[test]
    fn a_whole_layers_chunk_whose_file_a_crash_lost_is_dropped_from_have() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let pooled = Opening::Pooled {
            end: 2 * RECORDED_SEGMENT,
        };
        let dir = {
            let store = opened(root.path(), "v-1", pooled);
            fs::write(store.dir().join("0"), vec![7; RECORDED_CHUNK as usize])
                .expect("a fetched chunk");
            fs::write(
                store.dir().join("have"),
                [encode_have(0), encode_have(2)].concat(),
            )
            .expect("two chunks recorded, the second in segment 1, whose file is lost");
            store.dir().to_owned()
        };
        let store = opened(root.path(), "v-1", pooled);
        assert!(store.has(0), "the chunk whose file is there is had");
        assert!(!store.has(2), "the chunk whose file is lost is not");
        let records = fs::read(dir.join("have")).expect("the have record");
        let left: Vec<u64> = records
            .as_chunks::<HAVE_BYTES>()
            .0
            .iter()
            .map_while(|record| decode_have(record))
            .collect();
        assert_eq!(left, vec![0], "the record forgets it");
    }

    fn garbage(seed: u64, len: usize) -> Vec<u8> {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect()
    }

    /// What a crash can leave of a whole layer's record written without a
    /// sync: none, empty, any prefix, the new bytes over an older record's or
    /// the older under the new (a record of one layer has one length), an
    /// older record whole, and garbage. Each is read as one of the records
    /// written whole, or as none.
    fn crash_states(new: &LayerState, older: &[LayerState]) -> Vec<Option<Vec<u8>>> {
        let bytes = new.encode();
        let mut states = vec![None, Some(Vec::new()), Some(bytes.clone())];
        states.extend((1..bytes.len()).map(|len| Some(bytes[..len].to_vec())));
        for old in older {
            let old = old.encode();
            assert_eq!(
                old.len(),
                bytes.len(),
                "one layer's records have one length"
            );
            states.push(Some(old.clone()));
            for at in 1..bytes.len() {
                states.push(Some([&bytes[..at], &old[at..]].concat()));
                states.push(Some([&old[..at], &bytes[at..]].concat()));
            }
        }
        for seed in 0..64 {
            states.push(Some(garbage(seed, seed as usize % (bytes.len() + 8))));
            states.push(Some(garbage(seed, bytes.len())));
        }
        states
    }

    /// No prefix of a record, and no mix of a record and an older one, is read
    /// as a record: the length it names counts the whole record, and the CRC
    /// covers every byte but its own. Garbage is refused as well.
    #[test]
    fn a_torn_or_mixed_record_never_decodes_as_a_record_it_is_not() {
        let new = LayerState {
            layer: "v-1".to_owned(),
            segment: RECORDED_SEGMENT,
            chunk: RECORDED_CHUNK,
            local_from: u64::MAX,
            follows: None,
        };
        let older = [
            LayerState {
                local_from: 0,
                ..new.clone()
            },
            LayerState {
                local_from: RECORDED_SEGMENT,
                ..new.clone()
            },
            LayerState {
                chunk: RECORDED_CHUNK / 2,
                ..new.clone()
            },
        ];
        for state in crash_states(&new, &older).into_iter().flatten() {
            if let Ok(decoded) = LayerState::decode(&state) {
                assert!(
                    state == new.encode() && decoded == new
                        || older
                            .iter()
                            .any(|old| state == old.encode() && decoded == *old),
                    "{state:?} decodes as {decoded:?}"
                );
            }
        }
        for seed in 0..100_000 {
            let bytes = garbage(seed, 39);
            assert!(LayerState::decode(&bytes).is_err(), "{bytes:?}");
        }
    }

    /// A whole layer's directory, with a chunk fetched and recorded kept,
    /// whose record a crash left in each state it can: the next open either
    /// reads the record, which is then true of the directory, and keeps the
    /// chunk, or reads none and clears the directory before it is used.
    #[test]
    fn a_whole_layers_record_left_by_a_crash_is_true_or_the_directory_is_cleared() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let pooled = Opening::Pooled {
            end: 2 * RECORDED_SEGMENT,
        };
        let new = LayerState {
            layer: "v-1".to_owned(),
            segment: RECORDED_SEGMENT,
            chunk: RECORDED_CHUNK,
            local_from: u64::MAX,
            follows: None,
        };
        let older = [
            LayerState {
                chunk: RECORDED_CHUNK / 2,
                ..new.clone()
            },
            LayerState {
                segment: 2 * RECORDED_SEGMENT,
                ..new.clone()
            },
        ];
        for state in crash_states(&new, &older) {
            let dir = {
                let store = opened(root.path(), "v-1", pooled);
                fs::write(store.dir().join("0"), vec![7; RECORDED_CHUNK as usize])
                    .expect("a fetched chunk");
                fs::write(store.dir().join("have"), encode_have(0)).expect("its record");
                store.dir().to_owned()
            };
            match &state {
                None => fs::remove_file(dir.join("layer")).expect("no record"),
                Some(bytes) => fs::write(dir.join("layer"), bytes).expect("a record"),
            }
            let store = opened(root.path(), "v-1", pooled);
            let read = state.as_deref().map(LayerState::decode);
            let mut left: Vec<String> = fs::read_dir(&dir)
                .expect("the directory")
                .map(|entry| {
                    entry
                        .expect("an entry")
                        .file_name()
                        .into_string()
                        .expect("a name")
                })
                .collect();
            left.sort();
            if read == Some(Ok(new.clone())) {
                assert!(store.has(0), "the chunk under a true record is kept");
                assert_eq!(left, ["0", "have", "layer"]);
            } else {
                assert!(!store.has(0), "{state:?}: no chunk is had");
                assert_eq!(left, ["layer"], "{state:?}: the directory is cleared");
            }
            assert_eq!(store.local_from(), u64::MAX);
            assert_eq!(
                LayerState::decode(&fs::read(dir.join("layer")).expect("the record")),
                Ok(new.clone()),
                "{state:?}: the record is the open's"
            );
            fs::remove_dir_all(&dir).expect("the next state starts clean");
        }
    }

    #[test]
    fn a_name_comes_back_from_its_escaped_file_name_and_nothing_else_does() {
        for name in ["v-0", "point_1", "disk.2026/a b", "é"] {
            assert_eq!(unescaped(&escaped(name)).as_deref(), Some(name));
        }
        for file in ["", "v.new", "%2", "%zz", "%2E", "%61"] {
            assert_eq!(unescaped(file), None, "{file}");
        }
    }

    #[test]
    fn a_chunk_is_fetched_once_with_the_asked_bytes_first_in_commands_of_at_most_one_mib() {
        for (within, len) in [
            (0, 4096),
            (9 << 20, 4096),
            (5 << 20, 3 << 20),
            ((16 << 20) - 4096, 4096),
            (0, 16 << 20),
        ] {
            let commands = commands(16 << 20, within, len);
            assert!(commands[0].0 <= within && within < commands[0].1);
            assert!(
                commands
                    .iter()
                    .all(|(from, to)| from < to && to - from <= PIECE)
            );
            let mut sorted = commands.clone();
            sorted.sort();
            let mut at = 0;
            for (from, to) in sorted {
                assert_eq!(from, at);
                at = to;
            }
            assert_eq!(at, 16 << 20);
        }
        assert_eq!(
            commands(16 << 20, 9 << 20, 4096)[0],
            (9 << 20, (9 << 20) + GRAIN)
        );
    }

    #[test]
    fn a_drop_that_stops_before_deleting_leaves_files_the_next_open_removes() {
        const SEGMENT: u64 = 1 << 20;
        let root = tempfile::tempdir().expect("a temporary directory");
        let open = |opening| {
            LayerStore::open(
                root.path(),
                "v-0",
                SEGMENT,
                SEGMENT / 2,
                opening,
                chunk_writer(Arc::default()).chunks,
            )
            .expect("the store opens")
            .expect("the store is there")
        };
        let store = open(Opening::Fresh { local_from: 0 });
        for ordinal in 0..3u64 {
            store
                .write_local(ordinal * SEGMENT + 4096, &[7; 4096])
                .expect("a local write");
        }
        let doomed = store.drop_below(2 * SEGMENT).expect("the drop is recorded");
        assert_eq!(doomed.len(), 2, "{doomed:?}");
        assert!(doomed.iter().all(|path| path.exists()));
        drop(store);

        let store = open(Opening::Recover);
        assert_eq!(
            store.local_from(),
            2 * SEGMENT,
            "the drop's record survives"
        );
        assert!(
            doomed.iter().all(|path| !path.exists()),
            "the files the drop left are removed when the store opens again"
        );
        assert!(
            store.dir().join("2").exists(),
            "what is above local_from stays"
        );
        let mut read = [0; 4096];
        store
            .read_local(2 * SEGMENT + 4096, &mut read)
            .expect("a local read");
        assert_eq!(read, [7; 4096]);
    }

    #[test]
    fn a_chunk_recorded_kept_whose_file_is_gone_is_forgotten_when_the_store_opens() {
        const SEGMENT: u64 = 1 << 20;
        let root = tempfile::tempdir().expect("a temporary directory");
        let open = |opening| {
            LayerStore::open(
                root.path(),
                "v-0",
                SEGMENT,
                SEGMENT / 2,
                opening,
                chunk_writer(Arc::default()).chunks,
            )
            .expect("the store opens")
            .expect("the store is there")
        };
        let store = open(Opening::Fresh { local_from: 0 });
        for ordinal in 0..3u64 {
            store
                .write_local(ordinal * SEGMENT, &[7; 4096])
                .expect("a local write");
        }
        let aside = store.drop_below(3 * SEGMENT).expect("the drop is recorded");
        assert!(
            (0..3).all(|ordinal| !store.dir().join(ordinal.to_string()).exists()),
            "the files below the drop are set aside before it answers"
        );
        store
            .write_local(SEGMENT, &[8; 4096])
            .expect("a chunk kept after the drop");
        let records: Vec<u8> = [0u64, 2, 3].into_iter().flat_map(encode_have).collect();
        fs::write(store.dir().join("have"), records).expect("a have record");
        for path in aside {
            fs::remove_file(path).expect("the files set aside are deleted");
        }
        drop(store);

        let store = open(Opening::Recover);
        assert!(!store.has(0), "a chunk whose file is gone is not had");
        assert!(
            store.has(2) && store.has(3),
            "a chunk whose file is there is"
        );
        let records = fs::read(store.dir().join("have")).expect("the have record");
        let left: Vec<u64> = records
            .as_chunks::<HAVE_BYTES>()
            .0
            .iter()
            .map_while(|record| decode_have(record))
            .collect();
        assert_eq!(left, vec![2, 3], "the record forgets it too");
    }

    fn pooled_store(
        root: &Path,
        writer: Keeping,
        bytes: &[u8],
    ) -> (Arc<LayerStore>, tempfile::TempDir) {
        pooled_store_of_blocks(root, writer, bytes, 512)
    }

    /// As [`pooled_store`], its pool's blocks `block` bytes long.
    fn pooled_store_of_blocks(
        root: &Path,
        writer: Keeping,
        bytes: &[u8],
        block: u32,
    ) -> (Arc<LayerStore>, tempfile::TempDir) {
        use super::super::cluster::{NodeName, PoolName, Segment, Use};
        use super::super::place::Pools;
        use super::super::pool::{FilePool, PoolIo};
        const SEGMENT: u64 = 1 << 20;
        let pooled = tempfile::tempdir().expect("a temporary directory");
        let pool: Arc<dyn PoolIo> = Arc::new(
            FilePool::create(&pooled.path().join("pool"), 4 * SEGMENT, block).expect("a file pool"),
        );
        pool.write(0, bytes)
            .expect("the pool takes the layer's bytes");
        let pools = Pools::new(
            NodeName::from("worker-0"),
            SEGMENT,
            HashMap::from([(PoolName::from("pool-a"), pool)]),
        )
        .expect("the pools");
        let place = pools
            .place(&Segment {
                on: PoolName::from("pool-a"),
                at: 0,
                usage: Use::Free,
            })
            .expect("a place");
        let store = LayerStore::open(
            root,
            "v-0",
            SEGMENT,
            SEGMENT / 4,
            Opening::Pooled { end: SEGMENT },
            writer,
        )
        .expect("the store opens")
        .expect("the store is there");
        store.set_place(0, place);
        (store, pooled)
    }

    /// The cleaner reads a run of the log wherever it lies: one at a sector
    /// that is not a whole block of the pool, one that crosses a chunk, and
    /// one longer than a piece, each read from the pool whole blocks at a
    /// time and copied out, never kept here.
    #[test]
    fn a_run_at_any_sector_is_read_through_from_a_pool_of_larger_blocks() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let bytes: Vec<u8> = (0..1u32 << 20).map(|at| (at % 251) as u8 + 1).collect();
        let (kept, _queue) = Keeping::new(u64::MAX);
        let (store, _pool) = pooled_store_of_blocks(root.path(), kept.clone(), &bytes, 4096);
        let chunk = usize::try_from(store.chunk).expect("a chunk");
        for (at, len) in [
            (512, 1024),
            (chunk - 512, 1024),
            (4096 + 1536, 16384),
            (512, (1 << 20) - 1024),
        ] {
            let mut read = vec![0; len];
            store
                .read_through(at as u64, &mut read, 0)
                .unwrap_or_else(|error| panic!("{len} bytes at {at} are read: {error}"));
            assert!(
                read == bytes[at..at + len],
                "{len} bytes at {at} read as the pool has them"
            );
        }
        assert!(
            kept.next(Duration::from_millis(100)).is_none(),
            "nothing read through is kept"
        );
    }

    #[test]
    fn a_drop_waits_for_a_fetched_chunk_being_kept_so_the_next_read_brings_it_from_the_pool_again()
    {
        let root = tempfile::tempdir().expect("a temporary directory");
        let bytes: Vec<u8> = (0..1u32 << 20).map(|at| (at % 251) as u8 + 1).collect();
        let (kept, _queue) = Keeping::new(u64::MAX);
        let (store, _pool) = pooled_store(root.path(), kept.clone(), &bytes);
        let mut read = vec![0; 4096];
        store.read(8192, &mut read).expect("a read from the pool");
        assert_eq!(
            read,
            bytes[8192..8192 + 4096],
            "the read has the pool's bytes"
        );
        let stored = kept
            .next(Duration::from_secs(5))
            .expect("the fetched chunk waits to be kept");

        let dropping = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || store.drop_below(0).expect("the drop"))
        };
        std::thread::sleep(Duration::from_millis(200));
        assert!(
            !dropping.is_finished(),
            "the drop waits for the chunk that is being kept"
        );
        let _ = stored.store.keep(&stored.fetch);
        let doomed = dropping
            .join()
            .expect("the drop ends once the chunk is kept");
        for path in &doomed {
            fs::remove_file(path).expect("the dropped file is deleted");
        }
        assert!(!doomed.is_empty(), "the kept chunk's file is dropped");

        let mut again = vec![0; 4096];
        store
            .read(8192, &mut again)
            .expect("a read after the drop goes to the pool");
        assert_eq!(
            again,
            bytes[8192..8192 + 4096],
            "the pool's bytes, never zeros"
        );
    }

    /// A file pool whose reads, once `armed`, are held until the test
    /// answers each of them.
    struct HeldReads {
        inner: super::super::pool::FilePool,
        armed: std::sync::atomic::AtomicBool,
        held: Mutex<Vec<(u64, usize, super::super::pool::ReadDone)>>,
    }

    impl super::super::pool::PoolIo for HeldReads {
        fn size(&self) -> u64 {
            self.inner.size()
        }
        fn block(&self) -> u32 {
            self.inner.block()
        }
        fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
            self.inner.read(at, into)
        }
        fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
            self.inner.write(at, data)
        }
        fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
            self.inner.write_zeroes(at, len)
        }
        fn flush(&self) -> Result<(), PoolFailure> {
            self.inner.flush()
        }
        fn read_then(&self, at: u64, len: usize, done: super::super::pool::ReadDone) {
            match self.armed.load(Ordering::SeqCst) {
                true => self.held.lock().expect("held").push((at, len, done)),
                false => self.inner.read_then(at, len, done),
            }
        }
        fn write_then(&self, at: u64, data: Arc<[u8]>, done: super::super::pool::WriteDone) {
            self.inner.write_then(at, data, done);
        }
    }

    impl HeldReads {
        fn holding(&self) -> usize {
            self.held.lock().expect("held").len()
        }

        /// Answers the held read that began at `at`: failed, or read.
        fn answer(&self, at: u64, fail: bool) {
            use super::super::pool::PoolIo as _;
            let taken = {
                let mut held = self.held.lock().expect("held");
                let index = held
                    .iter()
                    .position(|(from, _, _)| *from == at)
                    .expect("a read held there");
                held.remove(index)
            };
            let (at, len, done) = taken;
            match fail {
                true => done(Err(PoolFailure(
                    "a read the pool did not answer".to_owned(),
                ))),
                false => self.inner.read_then(at, len, done),
            }
        }
    }

    /// A chunk fetched in two commands, both failing, the second only once a
    /// later fetch of the chunk has begun: that later fetch stays the chunk's
    /// fetch until it ends itself, and a drop's wait for fetches waits for it.
    #[test]
    fn a_fetch_that_fails_twice_ends_itself_and_no_later_fetch_of_its_chunk() {
        use super::super::cluster::{NodeName, PoolName, Segment, Use};
        use super::super::place::Pools;
        use super::super::pool::{FilePool, PoolIo};
        const SEGMENT: u64 = 1 << 20;
        let root = tempfile::tempdir().expect("a temporary directory");
        let pooled = tempfile::tempdir().expect("a temporary directory");
        let bytes = layer_bytes();
        let held = Arc::new(HeldReads {
            inner: FilePool::create(&pooled.path().join("pool"), 4 * SEGMENT, 512)
                .expect("a file pool"),
            armed: std::sync::atomic::AtomicBool::new(false),
            held: Mutex::new(Vec::new()),
        });
        held.write(0, &bytes)
            .expect("the pool takes the layer's bytes");
        let pool: Arc<dyn PoolIo> = Arc::clone(&held) as Arc<dyn PoolIo>;
        let pools = Pools::new(
            NodeName::from("worker-0"),
            SEGMENT,
            HashMap::from([(PoolName::from("pool-a"), pool)]),
        )
        .expect("the pools");
        let place = pools
            .place(&Segment {
                on: PoolName::from("pool-a"),
                at: 0,
                usage: Use::Free,
            })
            .expect("a place");
        // Nothing waits to be kept: a fetch ends as its chunk is handed over.
        let (kept, _queue) = Keeping::new(0);
        let store = LayerStore::open(
            root.path(),
            "v-0",
            SEGMENT,
            SEGMENT / 4,
            Opening::Pooled { end: SEGMENT },
            kept,
        )
        .expect("the store opens")
        .expect("the store is there");
        store.set_place(0, place);
        held.armed.store(true, Ordering::SeqCst);
        let read = |at: u64| {
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                let mut into = vec![0; 4096];
                store.read(at, &mut into)
            })
        };
        let wait_holding = |count: usize| {
            let deadline = Instant::now() + Duration::from_secs(5);
            while held.holding() < count {
                assert!(Instant::now() < deadline, "{count} reads held");
                std::thread::sleep(Duration::from_millis(5));
            }
        };
        // The chunk of 256 KiB in two commands: the asked 64 KiB, then the rest.
        let first = read(0);
        wait_holding(2);
        held.answer(0, true);
        assert!(
            first.join().expect("a reader").is_err(),
            "the first read fails"
        );
        let later = read(0);
        wait_holding(3);
        // The first fetch's other command fails too, after the later began.
        held.answer(64 << 10, true);
        assert!(
            store.fetching.lock().expect("the fetches").contains_key(&0),
            "the later fetch is still the chunk's fetch"
        );
        let waiting = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || store.fetches_ended())
        };
        std::thread::sleep(Duration::from_millis(200));
        assert!(
            !waiting.is_finished(),
            "a wait for fetches waits for the later one"
        );
        held.armed.store(false, Ordering::SeqCst);
        while held.holding() > 0 {
            let at = held.held.lock().expect("held")[0].0;
            held.answer(at, false);
        }
        let read_later = later.join().expect("a reader");
        assert!(
            read_later.is_ok(),
            "the later read is answered: {read_later:?}"
        );
        waiting
            .join()
            .expect("the wait ends once the later fetch has");
    }

    fn layer_bytes() -> Vec<u8> {
        (0..1u32 << 20).map(|at| (at % 251) as u8 + 1).collect()
    }

    /// A batch of fetched chunks is written, its segment synced once, and only
    /// then is each chunk recorded in `have`: a crash at any point before leaves
    /// no recorded chunk whose bytes are not on the disk. Opened again, the
    /// store has them.
    #[test]
    fn a_chunk_is_recorded_kept_only_after_the_sync_that_covers_its_bytes() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let bytes = layer_bytes();
        let (kept, _queue) = Keeping::new(u64::MAX);
        let (store, pool) = pooled_store(root.path(), kept.clone(), &bytes);
        let mut read = vec![0; bytes.len()];
        store
            .read(0, &mut read)
            .expect("a read of the whole segment");
        assert_eq!(read, bytes, "the pool's bytes");
        let batch: Vec<Stored> = (0..4)
            .map(|_| {
                kept.next(Duration::from_secs(5))
                    .expect("a chunk waits to be kept")
            })
            .collect();
        let fetches: Vec<&Fetch> = batch.iter().map(|stored| &*stored.fetch).collect();
        let events = events_of(|| {
            assert_eq!(store.keep_batch(&fetches), [true; 4], "every chunk kept");
        });
        assert_eq!(
            events,
            [
                Event::SyncedSegment(0),
                Event::Recorded(batch[0].fetch.chunk),
                Event::Recorded(batch[1].fetch.chunk),
                Event::Recorded(batch[2].fetch.chunk),
                Event::Recorded(batch[3].fetch.chunk),
            ],
            "one sync of the segment, before any chunk is recorded"
        );
        drop(fetches);
        drop(batch);
        drop(store);
        let (again, _queue) = Keeping::new(u64::MAX);
        let reopened = LayerStore::open(
            root.path(),
            "v-0",
            1 << 20,
            (1 << 20) / 4,
            Opening::Pooled { end: 1 << 20 },
            again,
        )
        .expect("the store opens")
        .expect("the store is there");
        assert!(
            (0..4).all(|chunk| reopened.has(chunk)),
            "the kept chunks are known again"
        );
        let mut local = vec![0; bytes.len()];
        reopened.read_local(0, &mut local).expect("a local read");
        assert_eq!(local, bytes, "the kept bytes are the pool's");
        drop(pool);
    }

    /// Past the bound on the memory waiting to be kept, a fetched chunk is
    /// handed to its reader and not kept: the read has its bytes, the chunk is
    /// not recorded, and it is counted as unkept.
    #[test]
    fn past_the_bound_a_fetched_chunk_is_handed_to_its_reader_and_not_kept() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let bytes = layer_bytes();
        let chunk = (1u64 << 20) / 4;
        let (kept, _queue) = Keeping::new(chunk);
        let (store, _pool) = pooled_store(root.path(), kept.clone(), &bytes);
        let settled = |want: (u64, u64, u64)| {
            let deadline = Instant::now() + Duration::from_secs(5);
            while kept.held() != want && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            kept.held()
        };
        let mut read = vec![0; 4096];
        store.read(0, &mut read).expect("the first chunk");
        assert_eq!(
            settled((chunk, chunk, 0)),
            (chunk, chunk, 0),
            "the first waits to be kept"
        );
        store.read(chunk, &mut read).expect("the second chunk");
        assert_eq!(
            read,
            bytes[chunk as usize..chunk as usize + 4096],
            "the pool's bytes"
        );
        assert_eq!(
            settled((chunk, chunk, chunk)),
            (chunk, chunk, chunk),
            "the second went unkept"
        );
        assert!(!store.has(1), "the unkept chunk is not recorded");
        // Counted unkept as it is offered, the fetch ends just after: what is
        // waited for is the ending itself.
        let deadline = Instant::now() + Duration::from_secs(5);
        let fetching = || store.fetching.lock().expect("the fetches").contains_key(&1);
        while fetching() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !fetching(),
            "its fetch has ended, so a read of it again fetches it again"
        );
    }

    /// A chunk that has come whole is read with no lock the keeper takes:
    /// a reader is never held back by the disk.
    #[test]
    fn a_whole_chunk_is_read_while_its_fetch_is_held() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let bytes = layer_bytes();
        let (kept, _queue) = Keeping::new(u64::MAX);
        let (store, _pool) = pooled_store(root.path(), kept.clone(), &bytes);
        let mut read = vec![0; 4096];
        store.read(0, &mut read).expect("a read from the pool");
        let stored = kept
            .next(Duration::from_secs(5))
            .expect("the chunk waits to be kept");
        let held = stored.fetch.state.lock().expect("the fetch's state");
        let reading = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                let mut again = vec![0; 4096];
                store
                    .read(8192, &mut again)
                    .expect("a read of the chunk here");
                again
            })
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while !reading.is_finished() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            reading.is_finished(),
            "the read did not wait for the held fetch"
        );
        drop(held);
        assert_eq!(reading.join().expect("the read"), bytes[8192..8192 + 4096]);
    }

    /// A read of a fetched chunk takes its bytes from each part that covers
    /// them, across the parts' edges.
    #[test]
    fn a_read_across_parts_takes_each_parts_bytes() {
        let parts: Vec<(u64, Vec<u8>)> =
            vec![(0, vec![1; 10]), (10, vec![2; 5]), (15, vec![3; 20])];
        let mut into = [0; 12];
        copy_parts(
            parts.iter().map(|(from, data)| (*from, &data[..])),
            8,
            &mut into,
        );
        assert_eq!(into, [1, 1, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3]);
        let mut inside = [0; 3];
        copy_parts(
            parts.iter().map(|(from, data)| (*from, &data[..])),
            16,
            &mut inside,
        );
        assert_eq!(inside, [3; 3]);
    }

    /// A drop does not wait for chunks still waiting to be kept: it takes
    /// them out, they are not kept, and a read after it fetches them again.
    #[test]
    fn a_drop_takes_out_the_chunks_waiting_to_be_kept_and_does_not_wait_for_them() {
        let root = tempfile::tempdir().expect("a temporary directory");
        let bytes = layer_bytes();
        let (kept, _queue) = Keeping::new(u64::MAX);
        let (store, _pool) = pooled_store(root.path(), kept.clone(), &bytes);
        let mut read = vec![0; bytes.len()];
        store.read(0, &mut read).expect("a read of every chunk");
        let deadline = Instant::now() + Duration::from_secs(5);
        while kept.held().0 < bytes.len() as u64 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            kept.held().0,
            bytes.len() as u64,
            "every chunk waits, and no keeper takes it"
        );
        let dropping = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || store.drop_below(0).expect("the drop"))
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while !dropping.is_finished() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            dropping.is_finished(),
            "the drop did not wait for the queue"
        );
        for path in dropping.join().expect("the drop") {
            let _ = fs::remove_file(path);
        }
        assert_eq!(kept.held().0, 0, "nothing waits to be kept");
        assert!(
            kept.next(Duration::from_millis(50)).is_none(),
            "the queue is empty"
        );
        assert!(
            (0..4).all(|chunk| !store.has(chunk)),
            "none of them was kept"
        );
        let mut again = vec![0; 4096];
        store.read(8192, &mut again).expect("a read after the drop");
        assert_eq!(again, bytes[8192..8192 + 4096], "the pool's bytes again");
    }

    /// A buffer used again, full of an earlier chunk's bytes, taken for a
    /// smaller read and for a larger one: each answers the pool's bytes and
    /// none of the old.
    #[test]
    fn a_buffer_used_again_answers_only_the_pools_bytes() {
        use super::super::pool::{FilePool, PoolIo};
        let pooled = tempfile::tempdir().expect("a temporary directory");
        let pool =
            FilePool::create(&pooled.path().join("pool"), 4 * PIECE, 512).expect("a file pool");
        let bytes: Vec<u8> = (0..2 * PIECE).map(|at| (at % 251) as u8 + 1).collect();
        pool.write(0, &bytes).expect("the pool takes the bytes");
        let old = |len: usize| {
            let mut buffer = Vec::with_capacity(PIECE as usize);
            buffer.resize(len, 0xee);
            buffer
        };
        let buffers = Buffers {
            free: Mutex::new(vec![old(PIECE as usize), old(4096)]),
        };
        let read = |at: u64, len: usize| {
            let buffer = buffers.take(len);
            assert_eq!(buffer.capacity(), PIECE as usize, "a buffer of the list");
            let (send, receive) = std::sync::mpsc::channel();
            pool.read_into_then(
                at,
                buffer,
                Box::new(move |read| send.send(read).expect("answered")),
            );
            receive
                .recv_timeout(Duration::from_secs(5))
                .expect("the read is answered")
                .expect("the read")
        };
        let larger = read(4096, 65536);
        assert_eq!(
            larger,
            bytes[4096..4096 + 65536],
            "taken from a buffer of 4 KiB"
        );
        let smaller = read(PIECE, 8192);
        assert_eq!(
            smaller,
            bytes[PIECE as usize..PIECE as usize + 8192],
            "taken from a whole piece's"
        );
        buffers.give(larger);
        buffers.give(Vec::with_capacity(2 * PIECE as usize));
        buffers.give(Vec::with_capacity(4096));
        assert_eq!(
            buffers.free.lock().expect("the list").len(),
            1,
            "only a buffer of a piece, exactly, is kept"
        );
    }

    #[test]
    fn a_read_of_a_local_file_that_is_not_there_fails_and_gives_no_zeros() {
        const SEGMENT: u64 = 1 << 20;
        let root = tempfile::tempdir().expect("a temporary directory");
        let store = LayerStore::open(
            root.path(),
            "v-0",
            SEGMENT,
            SEGMENT / 2,
            Opening::Fresh { local_from: 0 },
            chunk_writer(Arc::default()).chunks,
        )
        .expect("the store opens")
        .expect("the store is there");
        let mut read = [0xaa; 4096];
        assert!(
            store.read_local(SEGMENT + 4096, &mut read).is_err(),
            "reading a segment that has no local file fails"
        );
        assert!(!store.dir().join("1").exists(), "a read makes no file");
    }

    /// A copy whose record cannot be read is not cleared by an open from
    /// the pool: the open fails and the copy is as it was.
    #[test]
    fn a_copy_whose_record_cannot_be_read_is_not_cleared() {
        use std::os::unix::fs::PermissionsExt as _;
        let root = tempfile::tempdir().expect("a temporary dir");
        let store = opened(root.path(), "v-0", Opening::Fresh { local_from: 0 });
        store.write_local(0, &[7; 4096]).expect("a write");
        store.sync(0).expect("a sync");
        let dir = store.dir().to_path_buf();
        drop(store);
        let record = dir.join("layer");
        fs::set_permissions(&record, fs::Permissions::from_mode(0o000)).expect("a mode");
        if fs::read(&record).is_ok() {
            return;
        }
        let opening = LayerStore::open(
            root.path(),
            "v-0",
            RECORDED_SEGMENT,
            RECORDED_CHUNK,
            Opening::Pooled {
                end: RECORDED_SEGMENT,
            },
            chunk_writer(Arc::default()).chunks,
        );
        assert!(
            opening.is_err(),
            "the open fails while the record cannot be read"
        );
        assert!(dir.join("0").exists(), "the copy's part is kept");
        fs::set_permissions(&record, fs::Permissions::from_mode(0o644)).expect("a mode");
        assert_eq!(
            opened(root.path(), "v-0", Opening::Recover).local_from(),
            0,
            "and opens again as it was"
        );
    }
}

#[cfg(test)]
#[path = "store_bench.rs"]
mod bench;
