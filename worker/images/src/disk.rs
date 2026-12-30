use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

use virtax_storage::config::{PoolSource, Target};
use virtax_storage::engine::{
    self, AnyLayer, Asking, Engine, EngineConfig, EngineError, FilePool, LayerName,
    MemoryLayerName, NoSuchLayer, NoSuchPoint, NoSuchVolume, NodeName, PointId, PoolFull, PoolIo,
    PoolName, Segment, Told, VolumeName,
};
use virtax_storage::vhost::Room;

use crate::{
    Credentials, EmptyError, FinishError, ImageDigest, ImageError, ImageName, ImageSays, Public,
    Reach, Sink, UrlError, convert_at_most, empty, finish, from_url,
};

#[derive(Clone, PartialEq, Eq)]
pub enum Source {
    Empty {
        size: u64,
    },
    Image {
        image: ImageName,
        digest: ImageDigest,
        credentials: Option<Credentials>,
        size: u64,
        /// The architecture of the machine the disk is for, whose variant of
        /// the image it holds.
        architecture: crate::Architecture,
    },
    Url {
        url: String,
    },
}

/// How many times its size a disk's image may unpack to in all: every byte
/// of its layers read, decompressed and held to their diff ids, written or
/// not (what lies past a tar's end, files whited out after). Past it the
/// disk fails, saying so: a layer that unpacks for ever holds no worker's
/// image making.
pub const UNPACKED_MOST_TIMES: u64 = 16;

/// The least size of a disk made from an image. While a disk's size is still
/// being found from its image (it is 0), its layers unpack to at most
/// [`UNPACKED_MOST_TIMES`] this.
pub const LEAST_IMAGE_DISK: u64 = 10 << 30;

/// The most the layers of an image may unpack to for a disk of `size`, or
/// of `least` while its size is still being found.
fn unpacked_most(size: u64, least: u64) -> u64 {
    match size {
        0 => least,
        size => size,
    }
    .saturating_mul(UNPACKED_MOST_TIMES)
}

/// A URL said without its query, which may carry a secret.
impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty { size } => f.debug_struct("Empty").field("size", size).finish(),
            Self::Image {
                image,
                digest,
                credentials,
                size,
                architecture,
            } => f
                .debug_struct("Image")
                .field("image", image)
                .field("digest", digest)
                .field("credentials", credentials)
                .field("size", size)
                .field("architecture", architecture)
                .finish(),
            Self::Url { url } => f
                .debug_struct("Url")
                .field("url", &crate::shown_url(url))
                .finish(),
        }
    }
}

pub type Pools = HashMap<PoolName, Arc<dyn PoolIo>>;

/// Where a layer is made: the node that holds the segments it is granted, the
/// pool volumes those segments are on, and a directory on a local file system
/// for the file e2fsprogs works on and for the engine's own copy of the layer.
/// Nothing is left in `scratch` afterwards.
pub struct Making<'a> {
    pub node: NodeName,
    pub pools: &'a Pools,
    pub scratch: &'a Path,
    pub public: &'a Public,
    /// The room of the file system `scratch` is on: what is written there
    /// stops before it would leave less free than the worker keeps for
    /// itself ([`virtax_storage::vhost::reserve`]).
    pub room: &'a dyn Room,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Granted {
    pub on: PoolName,
    pub at: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NotGranted {
    #[error("the pool has no free segment")]
    PoolFull,
    #[error("the cluster did not answer: {0}")]
    Unanswered(String),
}

/// What the worker does in the cluster while a layer is made. A segment that is
/// refused is asked for again until it is granted.
pub trait ClusterHooks: Send + Sync {
    /// A segment of the pool for `layer`, held by the making node until the
    /// layer is whole.
    fn grant(&self, layer: &LayerName) -> Result<Granted, NotGranted>;
    /// Every segment `layer` was granted is written and sealed: the layer is a
    /// frozen layer, whole in the pool.
    fn whole(&self, layer: &LayerName);
    /// Whether the layer is still wanted: once it is not, the make ends at
    /// its next step, writing nothing more.
    fn wanted(&self) -> bool {
        true
    }

    /// Why the layer waits, or that it no longer does: a registry or a
    /// server that answered what may change is asked again, and meanwhile
    /// the disk says what it answered.
    fn waiting(&self, _why: Option<&str>) {}

    /// Every segment the record has at `on:at`, held or sealed, with the
    /// making node's grants still on their way: what a put refused there asks,
    /// before what an earlier life left there is written over.
    ///
    /// # Errors
    ///
    /// Why it could not be known.
    fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Made {
    pub layer: LayerName,
    pub says: Option<ImageSays>,
    pub size: u64,
    pub data: u64,
    /// Whether every thread of the make ended: no write of it waits for a
    /// block pool's answer. A bucket's put the make gave up on may still
    /// land after, and that is harmless: it carries its condition (on the
    /// object's tag, or that there is none) and the writing's own header, so
    /// once another holder has written the place it is refused, and if it
    /// lands first, that holder's first write finds a life before it.
    pub settled: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum MakeError {
    #[error(transparent)]
    Image(#[from] ImageError),
    #[error(transparent)]
    Url(#[from] UrlError),
    #[error(transparent)]
    Empty(#[from] EmptyError),
    #[error(transparent)]
    Finish(#[from] FinishError),
    #[error("the scratch directory: {0}")]
    Scratch(#[source] io::Error),
    #[error("the layer was not written into the pool")]
    Engine(#[from] EngineError),
    /// The layer is no longer wanted: the make ended. Whether every write
    /// of it ended (`settled`), or one may still reach the pool.
    #[error("the layer is no longer wanted: its make ended")]
    NotWanted { settled: bool },
    /// The make failed with a write of its layer that may still reach the
    /// pool.
    #[error("{0} (a write of the layer may still reach the pool)")]
    Unsettled(Box<MakeError>),
}

/// What the name of each make's directory in scratch begins with.
pub const SCRATCH_PREFIX: &str = "virtax-layer-";

const SECTOR: u64 = 512;
const FILE_BLOCK: u32 = 4096;

/// Writes what `source` holds as the frozen layer `layer`, whole in the pool
/// once this returns. A disk from an image or an empty disk is a finished ext4
/// file system of its size; a disk from a URL is as large as what it serves,
/// up to a whole sector.
pub fn make(
    source: &Source,
    layer: &LayerName,
    making: &Making<'_>,
    hooks: Arc<dyn ClusterHooks>,
) -> Result<Made, MakeError> {
    let started = std::time::Instant::now();
    let scratch = tempfile::Builder::new()
        .prefix(SCRATCH_PREFIX)
        .tempdir_in(making.scratch)
        .map_err(MakeError::Scratch)?;
    let path = scratch.path().join("disk");
    if !hooks.wanted() {
        return Err(MakeError::NotWanted { settled: true });
    }
    let (says, size) = written_while_wanted(source, making, &path, hooks.as_ref())?;
    if !hooks.wanted() {
        return Err(MakeError::NotWanted { settled: true });
    }
    let cluster = Arc::new(Hooked {
        layer: layer.clone(),
        node: making.node.clone(),
        hooks: Arc::clone(&hooks),
    });
    let _made_here = MadeHere::begin(layer);
    // The pools are this program's, shared by every make at once: the holder
    // put on them answers for every layer being made on this node, so that a
    // make's put refused while another make goes on is answered as its own.
    // It is put before the engine, which puts none of its own.
    for (name, pool) in making.pools {
        let (cluster, node, name) = (Arc::clone(&cluster), making.node.clone(), name.clone());
        pool.held_by(Arc::new(move |at| {
            engine::holding(
                cluster.as_ref(),
                &node,
                &name,
                at,
                &|layer| matches!(layer, AnyLayer::Disk(made) if MadeHere::is(made)),
            )
        }));
    }
    let engine = Arc::new(Engine::new_over_held_pools(EngineConfig {
        node: making.node.clone(),
        local: scratch.path().join("engine"),
        pools: making.pools.clone(),
        chunk: engine::CHUNK,
        segment: engine::SEGMENT,
        cluster: Arc::clone(&cluster) as Arc<dyn engine::Cluster>,
        pieces: engine::PIECES,
    })?);
    let watching = ended_when_not_wanted(&engine, &hooks);
    let imported = engine.import(layer, &path);
    let watched = watching.done();
    let settled = engine.stop() && watched;
    drop(engine);
    if !hooks.wanted() {
        return Err(MakeError::NotWanted { settled });
    }
    let imported = match imported {
        Ok(imported) => imported,
        Err(error) if !settled => return Err(MakeError::Unsettled(Box::new(error.into()))),
        Err(error) => return Err(error.into()),
    };
    hooks.whole(layer);
    tracing::info!(%layer, size, data = imported.data, took = ?started.elapsed(), "a disk's layer was made");
    Ok(Made {
        layer: layer.clone(),
        says,
        size,
        data: imported.data,
        settled,
    })
}

/// Stops `engine` as soon as the layer is no longer wanted, until it is told
/// the make is done: its asks for segments and its writes then end.
fn ended_when_not_wanted(engine: &Arc<Engine>, hooks: &Arc<dyn ClusterHooks>) -> Watching {
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (engine, hooks, ending) = (Arc::clone(engine), Arc::clone(hooks), Arc::clone(&done));
    let thread = std::thread::Builder::new()
        .name(String::from("make-watch"))
        .spawn(move || {
            while !ending.load(std::sync::atomic::Ordering::Acquire) {
                if !hooks.wanted() {
                    tracing::info!("the layer being made is no longer wanted: its make ends");
                    return engine.stop();
                }
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            true
        })
        .ok();
    Watching { done, thread }
}

struct Watching {
    done: Arc<std::sync::atomic::AtomicBool>,
    thread: Option<std::thread::JoinHandle<bool>>,
}

impl Watching {
    /// Ends the watch; whether, if it stopped the engine, every thread of it
    /// ended then (the stop after it waits again for any it left, and says
    /// so of them too).
    fn done(self) -> bool {
        self.done.store(true, std::sync::atomic::Ordering::Release);
        self.thread
            .is_none_or(|thread| thread.join().unwrap_or(false))
    }
}

/// The first pause before a registry or a server that answered what may
/// change is asked again, and the longest it grows to.
#[cfg(not(test))]
const FIRST_PAUSE: std::time::Duration = std::time::Duration::from_secs(1);
#[cfg(test)]
const FIRST_PAUSE: std::time::Duration = std::time::Duration::from_millis(50);
const LONGEST_PAUSE: std::time::Duration = std::time::Duration::from_secs(60);

/// Whether `error` may go another way when what failed is asked again.
fn passing(error: &MakeError) -> bool {
    matches!(
        error,
        MakeError::Image(ImageError::Busy { .. }) | MakeError::Url(UrlError::Busy { .. })
    ) || short(error).is_some()
}

/// The room the scratch file system was short of, when that stopped `error`'s
/// write.
fn short(error: &MakeError) -> Option<&Short> {
    let (MakeError::Image(ImageError::Sink(error))
    | MakeError::Url(UrlError::Sink(error))
    | MakeError::Empty(EmptyError::Sink(error))
    | MakeError::Scratch(error)) = error
    else {
        return None;
    };
    error.get_ref()?.downcast_ref::<Short>()
}

/// Why a make that waits waits, as its disk says it: a registry's or a
/// server's answer, or the room of the worker's own disk.
fn why_waiting(error: &MakeError, node: &NodeName) -> String {
    match short(error) {
        Some(short) => format!(
            "its disk waits for room on the worker {node}'s own disk, which has {} free, under the {} it keeps for itself",
            in_gib(short.free),
            in_gib(short.keep),
        ),
        None => error.to_string(),
    }
}

fn in_gib(bytes: u64) -> String {
    const GIB: u64 = 1 << 30;
    match bytes % GIB {
        0 => format!("{} GiB", bytes / GIB),
        rest => format!("{}.{} GiB", bytes / GIB, rest * 10 / GIB),
    }
}

/// The scratch file system had `free`, under the `keep` the worker keeps
/// for itself, when a write would have grown what is written there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the worker's own disk has {free} bytes free, under the {keep} it keeps for itself")]
pub struct Short {
    pub free: u64,
    pub keep: u64,
}

/// How far a scratch file may grow after a look at its file system's room
/// before the next look: other writers share the file system.
const LOOK_EVERY: u64 = 64 << 20;

/// A scratch file that stops growing before its file system would have less
/// free than the worker keeps for itself, keeping room for it twice: once
/// here and once in the engine's local log as the make imports it. What an
/// image or a URL holds is not bounded by its disk's size, which follows
/// from it.
struct Kept<'a> {
    file: File,
    room: &'a dyn Room,
    /// How far the file reaches.
    reached: u64,
    /// How far it may reach before the room is looked at again.
    may_reach: u64,
}

impl<'a> Kept<'a> {
    fn new(file: File, room: &'a dyn Room) -> Self {
        Self {
            file,
            room,
            reached: 0,
            may_reach: 0,
        }
    }
}

impl Sink for Kept<'_> {
    fn write_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let end = offset.saturating_add(bytes.len() as u64);
        if end > self.may_reach {
            let free = self.room.free()?;
            let keep = virtax_storage::vhost::reserve(free.total);
            // What is written here is written once more, all of it, as the
            // engine imports it to its local log on the same file system:
            // the room needed is what the file grows by now and the whole of
            // it again, since what it holds already is out of `free`.
            let grows = end.saturating_sub(self.reached).saturating_add(end);
            let spare = free.free.saturating_sub(keep);
            if spare < grows {
                return Err(io::Error::new(
                    io::ErrorKind::StorageFull,
                    Short {
                        free: free.free,
                        keep,
                    },
                ));
            }
            self.may_reach = end + ((spare - grows) / 2).min(LOOK_EVERY);
        }
        self.file.write_all_at(bytes, offset)?;
        self.reached = self.reached.max(end);
        Ok(())
    }
}

/// What [`write`] makes of `source`, asked again, with a pause that grows,
/// while the registry or the server answers what may change and the layer is
/// still wanted; meanwhile `hooks` is told what it answered.
fn written_while_wanted(
    source: &Source,
    making: &Making<'_>,
    path: &Path,
    hooks: &dyn ClusterHooks,
) -> Result<(Option<ImageSays>, u64), MakeError> {
    let mut pause = FIRST_PAUSE;
    let mut waited = false;
    let (mut times, mut since) = (0, None);
    loop {
        match write(source, making, path, LEAST_IMAGE_DISK) {
            Err(error) if passing(&error) => {
                times += 1;
                let since = *since.get_or_insert_with(std::time::SystemTime::now);
                let why = format!(
                    "{}; {}",
                    why_waiting(&error, &making.node),
                    crate::asked_again(times, since, pause)
                );
                tracing::warn!(%why, "what a disk is made of is not served now: it is asked again");
                hooks.waiting(Some(&why));
                waited = true;
                match std::fs::remove_file(path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(MakeError::Scratch(error)),
                }
                let until = std::time::Instant::now() + pause;
                while std::time::Instant::now() < until {
                    if !hooks.wanted() {
                        hooks.waiting(None);
                        return Err(MakeError::NotWanted { settled: true });
                    }
                    std::thread::sleep(pause.min(std::time::Duration::from_millis(100)));
                }
                pause = (pause * 2).min(LONGEST_PAUSE);
            }
            written => {
                if waited {
                    hooks.waiting(None);
                }
                return written;
            }
        }
    }
}

/// Writes the disk `source` makes at `path`; a disk still being sized from
/// its image unpacks as one of `least`.
pub(crate) fn write(
    source: &Source,
    making: &Making<'_>,
    path: &Path,
    least: u64,
) -> Result<(Option<ImageSays>, u64), MakeError> {
    let public = making.public;
    let file = File::create_new(path).map_err(MakeError::Scratch)?;
    let mut kept = Kept::new(file, making.room);
    match source {
        Source::Empty { size } => {
            empty(&mut kept)?;
            drop(kept);
            finish(path, *size)?;
            Ok((None, length(path)?))
        }
        Source::Image {
            image,
            digest,
            credentials,
            size,
            architecture,
        } => {
            let reach = Reach::Public(public.clone());
            let converted = convert_at_most(
                image,
                digest,
                credentials.as_ref(),
                &reach,
                *architecture,
                path.parent().unwrap_or(path),
                unpacked_most(*size, least),
                &mut kept,
            )?;
            drop(kept);
            finish(path, *size)?;
            Ok((Some(converted.says), length(path)?))
        }
        Source::Url { url } => {
            let started = std::time::Instant::now();
            let mut timed = Timed(&mut kept, std::time::Duration::ZERO);
            let bytes = from_url(url, public, &mut timed)?;
            let fetching_ms = started.elapsed().saturating_sub(timed.1).as_millis();
            let writing_ms = timed.1.as_millis();
            tracing::info!(
                bytes,
                fetching_ms,
                writing_ms,
                "a disk's bytes were fetched from its URL"
            );
            let size = bytes.next_multiple_of(SECTOR);
            kept.file.set_len(size).map_err(MakeError::Scratch)?;
            Ok((None, size))
        }
    }
}

struct Timed<'a, 'b>(&'a mut Kept<'b>, std::time::Duration);

impl Sink for Timed<'_, '_> {
    fn write_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let started = std::time::Instant::now();
        let written = self.0.write_at(offset, bytes);
        self.1 += started.elapsed();
        written
    }
}

fn length(path: &Path) -> Result<u64, MakeError> {
    Ok(std::fs::metadata(path).map_err(MakeError::Scratch)?.len())
}

/// The layers being made on this node now, by every make at once, each with
/// how many makes of it go on: a layer made twice at once stays here until
/// both end.
static MADE_HERE: std::sync::Mutex<std::collections::BTreeMap<LayerName, usize>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// A layer marked as being made here while its make goes on.
pub(crate) struct MadeHere(LayerName);

impl MadeHere {
    pub(crate) fn begin(layer: &LayerName) -> Self {
        MADE_HERE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(layer.clone())
            .and_modify(|makes| *makes += 1)
            .or_insert(1);
        Self(layer.clone())
    }

    fn is(layer: &LayerName) -> bool {
        MADE_HERE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(layer)
    }
}

impl Drop for MadeHere {
    fn drop(&mut self) {
        let mut made = MADE_HERE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(makes) = made.get_mut(&self.0) {
            *makes -= 1;
            if *makes == 0 {
                made.remove(&self.0);
            }
        }
    }
}

struct Hooked {
    layer: LayerName,
    node: NodeName,
    hooks: Arc<dyn ClusterHooks>,
}

fn unasked<E>(what: &str) -> Asking<E> {
    Asking::Unanswered(format!("making a layer asks for no {what}"))
}

impl engine::Cluster for Hooked {
    fn volume(
        &self,
        _volume: &VolumeName,
    ) -> Result<(engine::Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        Err(unasked("volume"))
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        let AnyLayer::Disk(name) = &layer else {
            return Err(unasked("memory"));
        };
        if *name != self.layer {
            return Err(unasked("other layer"));
        }
        match self.hooks.grant(name) {
            Ok(granted) => Ok(Segment {
                on: granted.on,
                at: granted.at,
                usage: engine::Use::Held {
                    by: self.node.clone(),
                    layer,
                },
            }),
            Err(NotGranted::PoolFull) => Err(Asking::No(PoolFull)),
            Err(NotGranted::Unanswered(why)) => Err(Asking::Unanswered(why)),
        }
    }

    fn layer(&self, _layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        Err(unasked("memory"))
    }

    fn state(&self, _point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        Err(unasked("point's state"))
    }

    fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
        self.hooks.place(on, at)
    }

    fn tell(&self, told: Told) {
        tracing::trace!(?told, "the engine told while making a layer");
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PoolsError {
    #[error("cannot open the pool volume {name} in the file {}", path.display())]
    File {
        name: String,
        path: std::path::PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("cannot reach the pool volume {name}: {reason}")]
    Namespace { name: String, reason: String },
    #[error("cannot use the bucket of the pool volume {name}: {reason}")]
    Bucket { name: String, reason: String },
}

/// Opens the pool volumes the way the storage server's configuration names
/// them; a file stands in for a pool volume and is made as large as it says.
/// Each pool volume is connected on a thread of its own, all at once; the
/// first that fails, in name order, is the error.
pub fn open_pools(pools: &BTreeMap<String, PoolSource>) -> Result<Pools, PoolsError> {
    std::thread::scope(|scope| {
        let opening: Vec<_> = pools
            .iter()
            .map(|(name, source)| (name, scope.spawn(move || open_pool(name, source))))
            .collect();
        opening
            .into_iter()
            .map(|(name, opening)| {
                let opened = opening
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
                Ok((PoolName::from(name.as_str()), opened))
            })
            .collect()
    })
}

fn open_pool(name: &str, source: &PoolSource) -> Result<Arc<dyn PoolIo>, PoolsError> {
    let started = std::time::Instant::now();
    let opened: Arc<dyn PoolIo> = match source {
        PoolSource::File { path, size } => {
            Arc::new(FilePool::create(path, *size, FILE_BLOCK).map_err(|source| {
                PoolsError::File {
                    name: name.to_owned(),
                    path: path.clone(),
                    source,
                }
            })?)
        }
        PoolSource::Bucket(source) => Arc::new(
            virtax_bucket::open(source, virtax_storage::engine::SEGMENT).map_err(|reason| {
                PoolsError::Bucket {
                    name: name.to_owned(),
                    reason,
                }
            })?,
        ),
        PoolSource::Gcs(source) => Arc::new(
            virtax_bucket::open_gcs(source, virtax_storage::engine::SEGMENT).map_err(|reason| {
                PoolsError::Bucket {
                    name: name.to_owned(),
                    reason,
                }
            })?,
        ),
        PoolSource::Namespace { target, nguid } => Arc::new(
            virtax_pool::PoolVolume::connect(&namespace(target, nguid.0)).map_err(|error| {
                PoolsError::Namespace {
                    name: name.to_owned(),
                    reason: error.to_string(),
                }
            })?,
        ),
    };
    tracing::info!(pool = %name, size = opened.size(), took_ms = started.elapsed().as_millis(), "pool volume opened");
    Ok(opened)
}

fn namespace(target: &Target, nguid: [u8; 16]) -> virtax_pool::Config {
    virtax_pool::Config {
        target: virtax_pool::Target {
            paths: target.paths.clone(),
            subsystem: target.subsystem.clone(),
            host_nqn: target.host_nqn.clone(),
            host_id: target.host_id.0,
        },
        nguid,
        connections: target.connections,
        timeout: target.timeout,
    }
}

#[cfg(test)]
mod made_here_tests {
    use super::*;

    #[test]
    fn a_layer_two_makes_make_here_is_made_here_until_both_have_ended() {
        let layer = LayerName::from("made-twice");
        let first = MadeHere::begin(&layer);
        let second = MadeHere::begin(&layer);
        drop(first);
        assert!(MadeHere::is(&layer), "the second make goes on");
        drop(second);
        assert!(!MadeHere::is(&layer));
    }
}
