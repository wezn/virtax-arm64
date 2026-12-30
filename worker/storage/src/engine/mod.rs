mod cluster;
mod copies;
mod disk;
#[allow(clippy::module_inception)]
mod engine;
mod extents;
mod format;
#[cfg(feature = "testing")]
pub use format::{BLOCK, SegmentHeader, SegmentKind};
mod import;
mod layer;
mod memory;
mod pieces;
mod pin;
mod place;
mod pool;
mod room;
pub mod serving;
mod shared;
mod state;
mod store;
mod usage;

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

pub use cluster::{
    AnyLayer, Asking, Chain, Cluster, DiskUsage, LayerName, LiveLeft, LocalLayer, MemoryLayerName,
    NoSuchDiskLayer, NoSuchLayer, NoSuchPoint, NoSuchVolume, NodeName, PointId, PoolFull, PoolName,
    SeenFile, Segment, Told, Use, Volume, VolumeName,
};
pub use disk::{Chunks, Disk};
#[cfg(feature = "testing")]
pub use engine::given_up_lingers;
#[cfg(feature = "testing")]
pub use engine::lose_untold;
#[cfg(feature = "testing")]
pub use engine::removals_fail_under;
#[cfg(feature = "testing")]
pub use engine::warm_paused;
pub use engine::{
    DropFor, Engine, Followed, InUse, Marks, Refused, Released, STOP_WAITS_MOST, Tail, holding,
};
pub use import::Imported;
#[cfg(feature = "testing")]
pub use import::look_for_data_fails;
pub use layer::NewestCheckpoint;
#[cfg(feature = "testing")]
pub use layer::Twice;
#[cfg(feature = "testing")]
pub use layer::hold_whole_under;
#[cfg(feature = "testing")]
pub use layer::set_aside_cleaning_for;
pub use layer::{KEPT_FOR_FOLLOWER_MOST, LOG_BOUND_PERCENT, LogStats};
pub use place::{Readability, readability};
pub use pool::{FilePool, LetGo, PoolFailure, PoolIo, ReadDone, WriteDone};
pub use room::RoomKept;
#[cfg(feature = "testing")]
pub use store::keeps_slowly;
#[cfg(feature = "testing")]
pub use store::link_into_record;
pub use virtax_host_module::Pages;

pub const CHUNK: u64 = 16 << 20;
pub const SEGMENT: u64 = 64 << 20;
/// The pieces a storage server holds to bring memory in and save it out: at
/// most this many of [`format::PIECE`] bytes, whatever runs.
pub const PIECES: usize = 256;
pub const SECTOR: u64 = 512;

pub struct EngineConfig {
    pub node: NodeName,
    pub local: PathBuf,
    pub pools: HashMap<PoolName, Arc<dyn PoolIo>>,
    pub chunk: u64,
    pub segment: u64,
    pub cluster: Arc<dyn Cluster>,
    /// How many pieces of memory the engine may hold to move memory in and
    /// out at once; [`PIECES`] on a worker.
    pub pieces: usize,
}

/// A lock of this storage server that a panic left poisoned: what it holds
/// may be half changed, and is not answered from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the {0} of this storage server were left half changed by a panic")]
pub struct Poisoned(pub &'static str);

#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error(transparent)]
    NoSuchVolume(#[from] NoSuchVolume),
    #[error(transparent)]
    NoSuchLayer(#[from] NoSuchLayer),
    #[error(transparent)]
    NoSuchPoint(#[from] NoSuchPoint),
    #[error(transparent)]
    PoolFull(#[from] PoolFull),
    #[error("the worker did not answer: {0}")]
    Unanswered(String),
    #[error("volume {0} is not warm here")]
    NotWarm(VolumeName),
    #[error("volume {volume} is open on {on}, not here")]
    OpenElsewhere { volume: VolumeName, on: NodeName },
    #[error("volume {0} has no live layer")]
    NoLiveLayer(VolumeName),
    #[error("{0} is not whole in the pool")]
    NotWhole(AnyLayer),
    #[error(
        "layer {layer} is whole in the pool, its map written by {by}, but the volume's record has it live: it waits for {by} to tell it frozen"
    )]
    FrozenInPool { layer: LayerName, by: String },
    #[error(
        "the live layer {layer} of volume {volume} is not in this worker's local store, which is new to its storage server: it is not served here"
    )]
    Behind {
        volume: VolumeName,
        layer: LayerName,
    },
    /// A live layer whose log does not read back whole: what the pool or
    /// this worker's push marker holds goes on past where it read back to.
    /// It is not opened, and nothing of it is written over.
    #[error(
        "the log of live layer {layer} does not read back whole: it reads back to {end}, but {why}; it is not served here, and nothing of it is written over"
    )]
    LogNotWhole {
        layer: LayerName,
        end: u64,
        why: String,
    },
    #[error("no pool volume {0} is given to this worker")]
    NoSuchPool(PoolName),
    #[error("{0}")]
    Invalid(String),
    /// What the worker's disk holds of a layer could not be read: the disk
    /// waits until it reads, and is tried again. Said in the worker's log
    /// once, as it is found, not at each try.
    #[error("{0}")]
    Unread(String),
    #[error("volume {0} is not released: its live layer takes writes here and is not given up")]
    TakesWrites(VolumeName),
    #[error("{0} in the pool is not readable: {1}")]
    Corrupt(AnyLayer, String),
    /// What the pool holds of a layer claims a length no stream can have:
    /// the layer is said not readable by whoever knows its name.
    #[error("{0}")]
    Damaged(String),
    /// A live layer whose map reaches segments of its log that no place the
    /// cluster names for it holds: refused at its open, and answered so once
    /// asking again for a while has not named them.
    #[error(
        "live layer {layer}'s map reaches segments {segments:?} of its log, which no place the cluster names for it holds"
    )]
    Unplaced {
        layer: LayerName,
        segments: Vec<u32>,
    },
    #[error(transparent)]
    Pool(#[from] PoolFailure),
    #[error("{what}: {source}")]
    Io {
        what: String,
        #[source]
        source: io::Error,
    },
    #[error("the engine has stopped")]
    Stopped,
}

impl<E> From<Asking<E>> for EngineError
where
    EngineError: From<E>,
{
    fn from(asking: Asking<E>) -> Self {
        match asking {
            Asking::No(no) => no.into(),
            Asking::Unanswered(why) => EngineError::Unanswered(why),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DiskError {
    #[error("{len} bytes at {at} are not whole sectors of 512")]
    Unaligned { at: u64, len: u64 },
    #[error("{len} bytes at {at} go past the end of the disk ({size})")]
    OutOfRange { at: u64, len: u64, size: u64 },
    #[error("volume {0} has no live layer and cannot be written")]
    ReadOnly(VolumeName),
    #[error("{what}: {source}")]
    Io {
        what: String,
        #[source]
        source: io::Error,
    },
    #[error(transparent)]
    Pool(#[from] PoolFailure),
    #[error("{0}")]
    Corrupt(String),
    #[error("volume {0} was given up here while a write waited for its live layer")]
    GivenUp(VolumeName),
    #[error(
        "the session a write of volume {0} was asked in ended while it waited, and it is not written"
    )]
    Ended(VolumeName),
}

pub trait PageSource {
    fn pages(&self) -> Vec<Pages>;
    fn read(&self, from: u64, into: &mut [u8]) -> io::Result<()>;
}

pub trait PageSink: Sync {
    fn write(&self, from: u64, data: &[u8]) -> io::Result<()>;
    fn finish(&self) -> io::Result<()>;
}

/// For a test: what the newest checkpoint of layer `layer`, in its dir
/// `dir` on this worker's disk, says of the log: where it reaches, the next
/// batch's sequence, and every segment of the log its map names. None
/// without one.
#[cfg(feature = "testing")]
pub fn newest_checkpoint_names(
    dir: &std::path::Path,
    layer: &str,
    segment: u64,
) -> Result<Option<(u64, u64, Vec<u32>)>, EngineError> {
    let newest = layer::newest_checkpoint(
        Some(dir),
        &std::collections::BTreeMap::new(),
        segment,
        format::tag(layer),
    )?;
    Ok(newest.map(|checkpoint| {
        (
            checkpoint.at,
            checkpoint.seq,
            layer::referenced(&checkpoint.extents, segment)
                .into_iter()
                .collect(),
        )
    }))
}
