use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use virtax_pool::Queues;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the pool failed: {0}")]
pub struct PoolFailure(pub String);

/// What a pool did with a segment given back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LetGo {
    /// Let go of: the cluster may be told.
    Done,
    /// Not yet: a write of it is still on its way, and could land after
    /// another worker writes there. It is kept, and given back later.
    NotYet,
}

pub type ReadDone = Box<dyn FnOnce(Result<Vec<u8>, PoolFailure>) + Send>;
pub type WriteDone = Box<dyn FnOnce(Result<(), PoolFailure>) + Send>;

pub trait PoolIo: Send + Sync {
    fn size(&self) -> u64;
    /// Asks the volume for its size again, as when it was made larger while in
    /// use; the size only grows.
    fn refresh(&self) -> Result<u64, PoolFailure> {
        Ok(self.size())
    }
    fn block(&self) -> u32;
    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure>;
    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure>;
    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure>;
    fn flush(&self) -> Result<(), PoolFailure>;

    /// How many bytes of writes a save keeps on their way to the pool: 16
    /// MiB, a disk's, unless the pool is one a write takes longer to reach.
    /// A save flushes every this many bytes, or every 64 MiB if that is more.
    fn writes_in_flight(&self) -> u64 {
        16 << 20
    }

    /// Whether a place given back reads as nothing at once (a bucket deletes
    /// it), where the others keep its bytes until it is written again: a
    /// follower that finds such a place granted again and empty waits for it
    /// to be written, where on the others it reads again from the checkpoint.
    fn reads_given_back_empty(&self) -> bool {
        false
    }

    /// What a bucket pool volume asked of its store, for the storage
    /// server's metrics; none for any other pool.
    fn bucket_counts(&self) -> Option<virtax_bucket::BucketCounts> {
        None
    }

    /// Lets go of what the pool keeps of `[at, at + len)` apart from its
    /// bytes in place (a copy of a tail), as the layer it holds is written
    /// by another worker from now on. Nothing, for a pool that keeps nothing.
    fn forget(&self, _at: u64, _len: u64) {}

    /// Takes `[at, at + len)`, a segment just granted to this worker for a
    /// layer of any kind, as holding nothing anyone reads: a pool that would
    /// read a place before it writes part of it (a bucket) need not, and
    /// lets go of what it still holds of the place's life before. Never for
    /// a place this worker continues, taken over or opened again. Nothing for
    /// the others.
    fn fresh(&self, _at: u64, _len: u64) {}

    /// Takes the parts of `[at, at + len)` a pool keeps as whole units (a
    /// bucket's pieces) lying wholly within it as holding nothing of this
    /// layer's life: past a released layer's end, taken back by the worker
    /// it came from. A unit with writes the pool has not put yet is kept.
    /// Nothing, for a pool that keeps nothing apart from the bytes in place,
    /// nor for a bucket whose store does not append.
    fn unwritten(&self, _at: u64, _len: u64) {}

    /// Takes `[at, at + len)`, a segment this worker holds, as one whose
    /// objects are of `shape` for the place's life here: a log's grow, a
    /// checkpoint slot's is written whole again in place, a map's, memory's
    /// or state's is written whole once. A pool whose store appends (a
    /// bucket) tells its store so. Nothing for the others.
    fn shaped(&self, _at: u64, _len: u64, _shape: virtax_bucket::Shape) {}

    /// The least time apart a layer's checkpoints should be, where the
    /// pool's store holds each object's name to a count of writings in a
    /// window and a checkpoint slot is written again in place each time
    /// (a zonal bucket of Google Cloud Storage): a checkpoint due sooner is
    /// taken at the first look after. None for the others.
    fn checkpoints_apart(&self) -> Option<std::time::Duration> {
        None
    }

    /// Lets go of the segment `[at, at + len)`, given back to the cluster:
    /// done before the cluster is told, so that nothing of it is let go of
    /// once another worker may write there. Nothing, for a pool that keeps
    /// nothing apart from the bytes in place.
    fn give_back(&self, _at: u64, _len: u64) -> Result<LetGo, PoolFailure> {
        Ok(LetGo::Done)
    }

    /// The life the segment holding `at` has in this pool now: a pool that
    /// keeps anything of a place apart from its bytes (a bucket) begins a
    /// new one at each [`PoolIo::fresh`] and [`PoolIo::new_life`]. 0 for the
    /// others.
    fn life(&self, _at: u64) -> u64 {
        0
    }

    /// Begins a new life of `[at, at + len)` here, found as another layer's
    /// place: a give-back made in a life before lets go of nothing of it.
    fn new_life(&self, _at: u64, _len: u64) {}

    /// As [`PoolIo::give_back`], for a give-back made in `life`: None, with
    /// nothing let go of, when the segment has begun another life since.
    fn give_back_in(&self, at: u64, len: u64, life: u64) -> Result<Option<LetGo>, PoolFailure> {
        let _ = life;
        self.give_back(at, len).map(Some)
    }

    /// Whether the pool lets go of a given-back segment's bytes when told
    /// ([`PoolIo::delete`]): a bucket, whose objects are paid for until
    /// deleted. The others keep their bytes in place, and are never told.
    fn deletes_given_back(&self) -> bool {
        false
    }

    /// Takes `holds` as who says whether this worker still holds a place
    /// the pool's store refused a write of (a bucket's conditional put).
    /// Nothing, for a pool that refuses no write.
    fn held_by(&self, _holds: virtax_bucket::Holds) {}

    /// Lets go of the writes into `[at, at + len)` this pool holds and has
    /// not made safe, where a save failed: none of them is written there by
    /// a later flush. Nothing, for a pool that writes in place.
    fn let_go_unwritten(&self, _at: u64, _len: u64) {}

    /// Notes `[at, at + len)` as written in the pool by this worker's
    /// pushes that were answered: a pool that keeps what it knows of its
    /// objects apart from their bytes (a bucket) takes the pieces holding
    /// it as written, though it keeps nothing of them now. Nothing, for the
    /// others.
    fn written(&self, _at: u64, _len: u64) {}

    /// How long bytes this pool reads as never written are read again
    /// where they must be there: a pool whose store may answer that an
    /// object is not there a while (a bucket) waits its patience. None for
    /// the others, which read their bytes in place.
    fn patience(&self) -> Option<std::time::Duration> {
        None
    }

    /// Lets go of the bytes of `[at, at + len)`, a segment this worker gave
    /// back that no worker reads any more: not at all (false) when it has
    /// been written to here since. Nothing, for a pool that keeps its bytes
    /// in place. It may wait on the pool for long: never on the engine's
    /// thread.
    fn delete(&self, _at: u64, _len: u64, _freed: Option<&str>) -> Result<bool, PoolFailure> {
        Ok(false)
    }
    /// Notes `[at, at + len)` as made the place of `owner` here.
    fn owned_by(&self, _at: u64, _len: u64, _owner: &str) {}
    fn read_then(&self, at: u64, len: usize, done: ReadDone);
    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone);

    /// Reads `into.len()` bytes at `at` into `into` and hands it back filled.
    fn read_into_then(&self, at: u64, into: Vec<u8>, done: ReadDone) {
        self.read_then(at, into.len(), done);
    }

    /// Writes `data` at `at`, holding a share of it only until the write is done.
    fn write_bytes_then(&self, at: u64, data: Bytes, done: WriteDone) {
        self.write_then(at, Arc::from(&data[..]), done);
    }
}

enum Command {
    Read {
        at: u64,
        into: Vec<u8>,
        done: ReadDone,
    },
    Write {
        at: u64,
        data: Bytes,
        done: WriteDone,
    },
}

struct FileShared {
    file: File,
    size: AtomicU64,
    block: u32,
    delay: AtomicU64,
    broken: AtomicBool,
    commands: AtomicU64,
    read_bytes: AtomicU64,
    written_bytes: AtomicU64,
}

impl FileShared {
    fn check(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        let block = u64::from(self.block);
        if !at.is_multiple_of(block) || !len.is_multiple_of(block) {
            return Err(PoolFailure(format!(
                "{len} bytes at {at} are not whole blocks of {block}"
            )));
        }
        let size = self.size.load(Ordering::Acquire);
        match at.checked_add(len) {
            Some(end) if end <= size => Ok(()),
            _ => Err(PoolFailure(format!(
                "{len} bytes at {at} go past the end of the volume ({size})"
            ))),
        }
    }

    fn count(&self) -> Result<(), PoolFailure> {
        self.commands.fetch_add(1, Ordering::Relaxed);
        if self.broken.load(Ordering::Relaxed) {
            return Err(PoolFailure("the file pool is broken on purpose".to_owned()));
        }
        let nanos = self.delay.load(Ordering::Relaxed);
        if nanos > 0 {
            thread::sleep(Duration::from_nanos(nanos));
        }
        Ok(())
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.check(at, into.len() as u64)?;
        self.count()?;
        self.read_bytes
            .fetch_add(into.len() as u64, Ordering::Relaxed);
        self.file
            .read_exact_at(into, at)
            .map_err(|error| PoolFailure(error.to_string()))
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.check(at, data.len() as u64)?;
        self.count()?;
        self.written_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        self.file
            .write_all_at(data, at)
            .map_err(|error| PoolFailure(error.to_string()))
    }
}

pub struct FilePool {
    shared: Arc<FileShared>,
    queue: Arc<Waiting>,
}

/// The commands given to a file pool and not yet carried out, taken by its
/// threads waited ones first, as a pool volume's backlog is.
#[derive(Default)]
struct Waiting {
    commands: Mutex<(Queues<Command>, bool)>,
    more: Condvar,
}

impl Waiting {
    fn take(&self) -> Option<Command> {
        let mut held = self.commands.lock().ok()?;
        loop {
            if let Some((_, command)) = held.0.pop() {
                return Some(command);
            }
            if held.1 {
                return None;
            }
            held = self.more.wait(held).ok()?;
        }
    }
}

impl Drop for FilePool {
    fn drop(&mut self) {
        if let Ok(mut held) = self.queue.commands.lock() {
            held.1 = true;
        }
        self.queue.more.notify_all();
    }
}

impl FilePool {
    pub fn create(path: &Path, size: u64, block: u32) -> std::io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        if file.metadata()?.len() < size {
            file.set_len(size)?;
        }
        Ok(Self::with(file, size, block, 8))
    }

    /// The file at `path` as it is, opened for reading only: nothing is
    /// made, sized or written.
    pub fn open_to_read(path: &Path, block: u32) -> std::io::Result<Self> {
        let file = File::open(path)?;
        let size = file.metadata()?.len();
        Ok(Self::with(file, size, block, 8))
    }

    pub fn set_delay(&self, delay: Duration) {
        let nanos = u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX);
        self.shared.delay.store(nanos, Ordering::Relaxed);
    }

    fn with(file: File, size: u64, block: u32, threads: usize) -> Self {
        let shared = Arc::new(FileShared {
            file,
            size: AtomicU64::new(size),
            block,
            delay: AtomicU64::new(0),
            broken: AtomicBool::new(false),
            commands: AtomicU64::new(0),
            read_bytes: AtomicU64::new(0),
            written_bytes: AtomicU64::new(0),
        });
        let queue = Arc::new(Waiting::default());
        for _ in 0..threads {
            let queue = Arc::clone(&queue);
            let weak = Arc::downgrade(&shared);
            thread::spawn(move || {
                loop {
                    let Some(command) = queue.take() else { return };
                    let Some(shared) = weak.upgrade() else { return };
                    match command {
                        Command::Read { at, mut into, done } => {
                            done(shared.read(at, &mut into).map(|()| into))
                        }
                        Command::Write { at, data, done } => {
                            let written = shared.write(at, &data);
                            drop(data);
                            done(written);
                        }
                    }
                }
            });
        }
        Self { shared, queue }
    }

    pub fn set_broken(&self, broken: bool) {
        self.shared.broken.store(broken, Ordering::Relaxed);
    }

    pub fn commands(&self) -> u64 {
        self.shared.commands.load(Ordering::Relaxed)
    }

    pub fn read_bytes(&self) -> u64 {
        self.shared.read_bytes.load(Ordering::Relaxed)
    }

    pub fn written_bytes(&self) -> u64 {
        self.shared.written_bytes.load(Ordering::Relaxed)
    }

    fn send(&self, command: Command) {
        let sent = match self.queue.commands.lock() {
            Ok(mut held) if !held.1 => {
                held.0.push_back(virtax_pool::class(), command);
                self.queue.more.notify_one();
                Ok(())
            }
            Ok(_) | Err(_) => Err(command),
        };
        if let Err(command) = sent {
            let failure = PoolFailure("the file pool has stopped".to_owned());
            match command {
                Command::Read { done, .. } => done(Err(failure)),
                Command::Write { done, .. } => done(Err(failure)),
            }
        }
    }
}

impl PoolIo for FilePool {
    fn size(&self) -> u64 {
        self.shared.size.load(Ordering::Acquire)
    }

    fn refresh(&self) -> Result<u64, PoolFailure> {
        let length = self
            .shared
            .file
            .metadata()
            .map_err(|error| PoolFailure(error.to_string()))?
            .len();
        let was = self.shared.size.fetch_max(length, Ordering::AcqRel);
        if length < was {
            tracing::error!(
                size = was,
                said = length,
                "the pool volume's file is smaller than it was; the larger size is kept"
            );
        }
        Ok(was.max(length))
    }

    fn block(&self) -> u32 {
        self.shared.block
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.shared.read(at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.shared.write(at, data)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        let zeros = vec![0; usize::try_from(len.min(1 << 20)).unwrap_or(1 << 20)];
        let mut done = 0;
        while done < len {
            let step = (len - done).min(zeros.len() as u64);
            self.shared.write(at + done, &zeros[..step as usize])?;
            done += step;
        }
        Ok(())
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        self.shared.count()?;
        self.shared
            .file
            .sync_data()
            .map_err(|error| PoolFailure(error.to_string()))
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.send(Command::Read {
            at,
            into: vec![0; len],
            done,
        });
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        self.send(Command::Write {
            at,
            data: Bytes::from_owner(data),
            done,
        });
    }

    fn read_into_then(&self, at: u64, into: Vec<u8>, done: ReadDone) {
        self.send(Command::Read { at, into, done });
    }

    fn write_bytes_then(&self, at: u64, data: Bytes, done: WriteDone) {
        self.send(Command::Write { at, data, done });
    }
}

fn failure(error: virtax_pool::PoolError) -> PoolFailure {
    PoolFailure(error.to_string())
}

impl PoolIo for virtax_pool::PoolVolume {
    fn size(&self) -> u64 {
        virtax_pool::PoolVolume::size(self)
    }

    fn refresh(&self) -> Result<u64, PoolFailure> {
        virtax_pool::PoolVolume::refresh(self).map_err(failure)
    }

    fn block(&self) -> u32 {
        virtax_pool::PoolVolume::block(self)
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        virtax_pool::PoolVolume::read(self, at, into).map_err(failure)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        virtax_pool::PoolVolume::write(self, at, data).map_err(failure)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        virtax_pool::PoolVolume::write_zeroes(self, at, len).map_err(failure)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        virtax_pool::PoolVolume::flush(self).map_err(failure)
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        virtax_pool::PoolVolume::read_then(self, at, len, move |read| done(read.map_err(failure)));
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        virtax_pool::PoolVolume::write_then(self, at, data, move |written| {
            done(written.map_err(failure))
        });
    }

    fn read_into_then(&self, at: u64, into: Vec<u8>, done: ReadDone) {
        virtax_pool::PoolVolume::read_into_then(self, at, into, move |read| {
            done(read.map_err(failure))
        });
    }

    fn write_bytes_then(&self, at: u64, data: Bytes, done: WriteDone) {
        virtax_pool::PoolVolume::write_bytes_then(self, at, data, move |written| {
            done(written.map_err(failure))
        });
    }
}

fn bucket_failure(error: virtax_bucket::BucketError) -> PoolFailure {
    PoolFailure(error.0)
}

/// A pool volume in a bucket: its own writes are merged into whole pieces
/// and put as the engine flushes; see [`virtax_bucket`].
impl PoolIo for virtax_bucket::BucketPool {
    fn size(&self) -> u64 {
        virtax_bucket::BucketPool::size(self)
    }

    fn block(&self) -> u32 {
        virtax_bucket::BucketPool::block(self)
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        virtax_bucket::BucketPool::read(self, at, into).map_err(bucket_failure)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        virtax_bucket::BucketPool::write(self, at, data).map_err(bucket_failure)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        virtax_bucket::BucketPool::write_zeroes(self, at, len).map_err(bucket_failure)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        virtax_bucket::BucketPool::flush(self).map_err(bucket_failure)
    }

    fn give_back(&self, at: u64, len: u64) -> Result<LetGo, PoolFailure> {
        match virtax_bucket::BucketPool::give_back(self, at, len).map_err(bucket_failure)? {
            true => Ok(LetGo::Done),
            false => Ok(LetGo::NotYet),
        }
    }

    fn life(&self, at: u64) -> u64 {
        virtax_bucket::BucketPool::life(self, at)
    }

    fn new_life(&self, at: u64, len: u64) {
        virtax_bucket::BucketPool::new_life(self, at, len);
    }

    fn give_back_in(&self, at: u64, len: u64, life: u64) -> Result<Option<LetGo>, PoolFailure> {
        Ok(
            match virtax_bucket::BucketPool::give_back_in(self, at, len, life)
                .map_err(bucket_failure)?
            {
                Some(true) => Some(LetGo::Done),
                Some(false) => Some(LetGo::NotYet),
                None => None,
            },
        )
    }

    fn held_by(&self, holds: virtax_bucket::Holds) {
        virtax_bucket::BucketPool::held_by(self, holds);
    }

    fn let_go_unwritten(&self, at: u64, len: u64) {
        virtax_bucket::BucketPool::let_go_unwritten(self, at, len);
    }

    fn written(&self, at: u64, len: u64) {
        virtax_bucket::BucketPool::written(self, at, len);
    }

    fn patience(&self) -> Option<std::time::Duration> {
        Some(virtax_bucket::BucketPool::patience(self))
    }

    fn forget(&self, at: u64, len: u64) {
        virtax_bucket::BucketPool::forget(self, at, len);
    }

    fn deletes_given_back(&self) -> bool {
        true
    }

    fn bucket_counts(&self) -> Option<virtax_bucket::BucketCounts> {
        Some(virtax_bucket::BucketPool::counts(self))
    }

    fn delete(&self, at: u64, len: u64, freed: Option<&str>) -> Result<bool, PoolFailure> {
        virtax_bucket::BucketPool::delete(self, at, len, freed).map_err(bucket_failure)
    }

    fn owned_by(&self, at: u64, len: u64, owner: &str) {
        virtax_bucket::BucketPool::owned_by(self, at, len, owner);
    }

    fn reads_given_back_empty(&self) -> bool {
        false
    }

    fn writes_in_flight(&self) -> u64 {
        virtax_bucket::BucketPool::writes_in_flight(self)
    }

    fn fresh(&self, at: u64, len: u64) {
        virtax_bucket::BucketPool::fresh(self, at, len);
    }

    fn unwritten(&self, at: u64, len: u64) {
        virtax_bucket::BucketPool::unwritten(self, at, len);
    }

    fn checkpoints_apart(&self) -> Option<std::time::Duration> {
        virtax_bucket::BucketPool::checkpoints_apart(self)
    }

    fn shaped(&self, at: u64, len: u64, shape: virtax_bucket::Shape) {
        virtax_bucket::BucketPool::shaped(self, at, len, shape);
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        virtax_bucket::BucketPool::read_then(
            self,
            at,
            len,
            Box::new(move |read| done(read.map_err(bucket_failure))),
        );
    }

    fn read_into_then(&self, at: u64, into: Vec<u8>, done: ReadDone) {
        virtax_bucket::BucketPool::read_into_then(
            self,
            at,
            into,
            Box::new(move |read| done(read.map_err(bucket_failure))),
        );
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        virtax_bucket::BucketPool::write_then(
            self,
            at,
            &data,
            Box::new(move |written| done(written.map_err(bucket_failure))),
        );
    }

    fn write_bytes_then(&self, at: u64, data: Bytes, done: WriteDone) {
        virtax_bucket::BucketPool::write_then(
            self,
            at,
            &data,
            Box::new(move |written| done(written.map_err(bucket_failure))),
        );
    }
}
