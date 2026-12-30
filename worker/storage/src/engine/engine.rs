use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

use super::cluster::{
    AnyLayer, Asking, LayerName, LiveLeft, LocalLayer, MemoryLayerName, PointId, PoolName, Segment,
    Told, Use, VolumeName,
};
use super::disk::{Chain, Disk};
use super::extents::ExtentMap;
use super::format::{
    BLOCK, BLOCK_U64, LayerState, MapHeader, PinnedOpen, Pushed, decode_extents, tag,
};
use super::layer::{
    KEPT_FOR_FOLLOWER, Layer, Log, LogStats, Phase, Replay, keep_clean, newest_checkpoint, push,
    referenced,
};
use super::place::{Found, PoolPlace, Stream};
use super::shared::Shared;
use super::store::{LayerStore, Opening, StoreError, escaped, unescaped};
use super::{EngineConfig, EngineError};

#[path = "follow.rs"]
mod follow;
#[path = "let_go.rs"]
mod let_go;

pub use follow::{Followed, Released, Tail};

type Slot = Arc<Mutex<Option<Arc<Disk>>>>;

const CHUNKS_EVERY: Duration = Duration::from_secs(10);
/// What a warm read of a frozen layer from the pool before opening it, with
/// the engine's leave to hold it until the layer is opened.
struct Read {
    found: Found,
    map: Option<MapRead>,
    _ahead: Ahead,
}

/// A frozen layer's map as read from the pool: its head, and its body when
/// the head is the layer's.
/// The file in a pinned disk layer's dir that keeps what its open reads
/// from the pool (see [`Engine::keep_pinned_open`]). It carries the store's
/// format version: a change of that format drops every pin record, which
/// is then read again from the pool and kept anew.
pub(super) const PIN_RECORD: &str = "pinned";

struct MapRead {
    head: Result<Vec<u8>, EngineError>,
    body: Option<Result<Vec<u8>, EngineError>>,
}

/// The largest map body a warm reads ahead of opening its layer: a larger
/// one is read as its layer is opened, so that a layer read ahead holds at
/// most this.
const AHEAD_BODY: u64 = 1 << 20;

/// How many frozen layers this engine reads ahead of opening them, across
/// every warm at once. A layer read ahead has at most its segment headers,
/// then its map, in flight in the pool's queues, and holds at most
/// [`AHEAD_BODY`]: 16 keeps the read-ahead to a quarter of a controller's
/// 2 queues of depth 32 for layers of one segment, so running machines'
/// reads keep most of them, and to about 16 MiB of maps for the engine. A
/// warm that finds none free reads its layers at their turns, as one did
/// before reading ahead.
const READ_AHEAD: usize = 16;

/// The engine's leave to read layers ahead of opening them: how many are
/// held now, the most held at once, and how many were ever given.
#[derive(Debug)]
struct ReadingAhead {
    held: Mutex<Held>,
    limit: std::sync::atomic::AtomicUsize,
}

#[derive(Debug, Default)]
struct Held {
    now: usize,
    most: usize,
    given: usize,
}

impl ReadingAhead {
    fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            held: Mutex::new(Held::default()),
            limit: std::sync::atomic::AtomicUsize::new(limit),
        })
    }

    /// As many of `wanted` leaves as are free, never waiting.
    fn take(self: &Arc<Self>, wanted: usize) -> Vec<Ahead> {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let limit = self.limit.load(std::sync::atomic::Ordering::Relaxed);
        let given = wanted.min(limit.saturating_sub(held.now));
        held.now += given;
        held.most = held.most.max(held.now);
        held.given += given;
        (0..given).map(|_| Ahead(Arc::clone(self))).collect()
    }
}

/// One layer's leave to be read ahead, given back when it is let go.
#[derive(Debug)]
struct Ahead(Arc<ReadingAhead>);

impl Drop for Ahead {
    fn drop(&mut self) {
        let mut held = self.0.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.now -= 1;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InUse {
    Served,
    Pinned,
    Pushed,
    Saved,
    Brought,
    /// Its dir on this worker's disk cannot be read: nothing of it is
    /// removed until it reads.
    Unread,
}

impl fmt::Display for InUse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            InUse::Served => "served here",
            InUse::Pinned => "pinned here",
            InUse::Pushed => "being pushed to the pool",
            InUse::Unread => "not read: its dir on this worker's disk cannot be read",
            InUse::Saved => "being saved to the pool",
            InUse::Brought => "being brought from the pool",
        })
    }
}

/// What a Drop is for, which decides a volume this server does not serve:
/// a removal of its machine lets it go, anything else leaves it refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropFor {
    Stop,
    Removal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    pub layer: LocalLayer,
    pub by: InUse,
}

/// A held live layer and its places that hold no header of it.
type HeldStrays = (LayerName, Vec<(PoolName, u64)>);

/// A volume as the worker answered for it: its record and the segments the
/// cluster has for it.
type Answered = (super::cluster::Volume, Vec<Segment>);

pub struct Engine {
    pub(super) shared: Arc<Shared>,
    volumes: Arc<Mutex<HashMap<VolumeName, Slot>>>,
    /// Each volume's let-gos (a drop, a give-up, a removed volume's let-go):
    /// how many ended, and how many are under way. A warm that opens the
    /// volume opens nothing if one is under way or one ended since it
    /// began: it would else open, after the let-go, a volume the let-go
    /// found not open and told let go.
    letting_go: Mutex<HashMap<VolumeName, (u64, u32)>>,
    layers: Mutex<HashMap<LayerName, Arc<Layer>>>,
    followers: Mutex<HashMap<VolumeName, Arc<follow::Follower>>>,
    doors: Mutex<HashMap<LayerName, Arc<Mutex<()>>>>,
    pushing: Mutex<Vec<Arc<Layer>>>,
    /// The worker's room as last answered: free, kept, the band then, and
    /// when.
    last_room: Mutex<Option<(u64, u64, u64, Instant)>>,
    /// What the last look at the worker's room gave a live layer that does
    /// not write: whether the pool is short, and how many segments with no
    /// place it may begin. None while the worker does not say its room.
    last_look: Mutex<Option<(bool, u64)>>,
    /// The places granted to a held live layer that hold no header of it, by
    /// volume: given back once it is resumed, as the worker it came from may
    /// still write them until then.
    held_strays: Mutex<HashMap<VolumeName, HeldStrays>>,
    pub(super) forgetting: RwLock<()>,
    /// How many times `forgetting` was held for writing: an open that asked
    /// the worker for its volume before it took the lock for reading asks
    /// again when this moved meanwhile.
    forgot: std::sync::atomic::AtomicU64,
    /// Every work under way on each memory layer here, oldest first: a
    /// layer is worked on until the last of them ends.
    pub(super) memory_work: Mutex<HashMap<MemoryLayerName, Vec<InUse>>>,
    /// How many keeps of each point's state are under way here.
    pub(super) keeping: Mutex<BTreeMap<PointId, usize>>,
    /// What the seen files were packed as lately, for the next keep on them.
    pub(super) seen_packed: super::state::SeenPacked,
    /// The assets seen here, by name, found to hold what their names say
    /// (or made here from the pool) in this engine's life; and one door a
    /// name, so that one assets file is made from the pool at a time.
    pub(super) seen_here: super::state::SeenHere,
    /// The keeps of points' states ordered and not ended yet, each counted:
    /// told kept with those under way, as a keep waiting its turn may still
    /// write the state.
    keeps_ordered: Mutex<BTreeMap<PointId, usize>>,
    /// The layers this engine imports now, before they are its layers.
    pub(super) importing: Mutex<BTreeSet<LayerName>>,
    pub(super) saves: Mutex<HashMap<MemoryLayerName, Arc<super::memory::OneSave>>>,
    pub(super) tight: Arc<std::sync::atomic::AtomicBool>,
    pub(super) wanted: Arc<(Mutex<u64>, std::sync::Condvar)>,
    pub(super) kept_room: Arc<super::room::KeptRoom>,
    /// The leave to read frozen layers ahead of opening them, shared by every
    /// warm of this engine.
    reading_ahead: Arc<ReadingAhead>,
    /// The layers pinned here.
    pub(super) pins: Arc<super::pin::Pins>,
    /// The pins' copies found at start that no pin has claimed yet.
    pub(super) copies: super::copies::Copies,
    /// [`ASKED_AGAIN_MOST`], but for a test.
    asked_again_most: Mutex<Duration>,
}

impl From<StoreError> for EngineError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Pool(failure) => EngineError::Pool(failure),
            StoreError::Io { what, source } => EngineError::Io { what, source },
            StoreError::Stopped => EngineError::Stopped,
            other => EngineError::Invalid(other.to_string()),
        }
    }
}

/// Whose holder an engine's pools have: who says whether this worker still
/// holds a place a put of it was refused at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holder {
    /// The engine's own, by what it writes.
    Own,
    /// Its caller's, put before it and left as it is.
    Callers,
}

impl Engine {
    /// How many pieces of memory exist now, and the most that were ever out at
    /// once: neither goes past the pieces the engine was given.
    pub fn pieces(&self) -> (usize, usize) {
        self.shared.pieces.counts()
    }

    /// An engine over `config`'s pools, which puts on each its own holder:
    /// who says whether this worker still holds a place a put of it was
    /// refused at, by what this engine writes.
    pub fn new(config: EngineConfig) -> Result<Arc<Engine>, EngineError> {
        Self::made(config, Holder::Own)
    }

    /// An engine over pools whose holder is its caller's: shared by other
    /// writers on this node, they keep the holder they have, which answers
    /// for this engine's writes with theirs. No holder of this engine's
    /// alone is ever put on them, not even for a moment.
    pub fn new_over_held_pools(config: EngineConfig) -> Result<Arc<Engine>, EngineError> {
        Self::made(config, Holder::Callers)
    }

    fn made(config: EngineConfig, holder: Holder) -> Result<Arc<Engine>, EngineError> {
        let EngineConfig {
            node,
            local,
            pools,
            chunk,
            segment,
            cluster,
            pieces,
        } = config;
        let valid = chunk >= BLOCK_U64
            && chunk.is_multiple_of(BLOCK_U64)
            && segment >= 4 * BLOCK_U64
            && segment.is_multiple_of(chunk);
        if !valid {
            return Err(EngineError::Invalid(format!(
                "chunks of {chunk} bytes in segments of {segment}: a chunk is a multiple of 4096 that divides a segment"
            )));
        }
        let layers_root = local.join("layers");
        let memory_root = local.join("memory");
        for dir in [&layers_root, &memory_root] {
            fs::create_dir_all(dir).map_err(|source| EngineError::Io {
                what: format!("creating {}", dir.display()),
                source,
            })?;
        }
        let pools = super::place::Pools::new(node, segment, pools)?;
        let tight = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = super::store::chunk_writer(Arc::clone(&tight));
        let volumes: Arc<Mutex<HashMap<VolumeName, Slot>>> = Arc::default();
        let engine = Arc::new(Engine {
            shared: Arc::new(Shared::new(
                layers_root,
                memory_root,
                pools,
                cluster,
                chunk,
                writer,
                super::pieces::Pieces::new(pieces.max(3), super::format::PIECE as usize),
            )),
            volumes: Arc::clone(&volumes),
            layers: Mutex::new(HashMap::new()),
            followers: Mutex::new(HashMap::new()),
            letting_go: Mutex::new(HashMap::new()),
            doors: Mutex::new(HashMap::new()),
            pushing: Mutex::new(Vec::new()),
            last_room: Mutex::new(None),
            last_look: Mutex::new(None),
            held_strays: Mutex::default(),
            forgetting: RwLock::new(()),
            forgot: std::sync::atomic::AtomicU64::new(0),
            memory_work: Mutex::new(HashMap::new()),
            keeping: Mutex::new(BTreeMap::new()),
            seen_packed: super::state::SeenPacked::default(),
            seen_here: super::state::SeenHere::default(),
            keeps_ordered: Mutex::default(),
            importing: Mutex::new(BTreeSet::new()),
            saves: Mutex::new(HashMap::new()),
            tight,
            wanted: Arc::new((Mutex::new(0), std::sync::Condvar::new())),
            kept_room: Arc::default(),
            reading_ahead: ReadingAhead::new(READ_AHEAD),
            pins: Arc::default(),
            copies: super::copies::Copies::default(),
            asked_again_most: Mutex::new(ASKED_AGAIN_MOST),
        });
        for (name, pool) in engine.shared.pools.each().filter(|_| holder == Holder::Own) {
            let (engine, name) = (Arc::downgrade(&engine), name.clone());
            pool.held_by(Arc::new(move |at| match engine.upgrade() {
                Some(engine) => holding(
                    engine.shared.cluster.as_ref(),
                    &engine.shared.pools.node,
                    &name,
                    at,
                    &|layer| engine.writes(layer),
                ),
                None => virtax_bucket::Holding::Unknown(String::from("the engine has stopped")),
            }));
        }
        // A layer that can go on here no more refuses the volumes it serves,
        // for good on this store, and tells the worker why.
        let lost = Arc::downgrade(&engine);
        let _ = engine.shared.lost_hook.set(Arc::new(move |layer, why| {
            if let Some(engine) = lost.upgrade() {
                engine.served_no_longer(layer, why);
            }
        }));
        let shared = Arc::clone(&engine.shared);
        engine
            .shared
            .spawn("virtax-chunks-log".to_owned(), move || {
                while !shared.pause(CHUNKS_EVERY) {
                    let disks: Vec<Arc<Disk>> = volumes
                        .lock()
                        .map(|volumes| volumes.values().cloned().collect::<Vec<Slot>>())
                        .unwrap_or_default()
                        .iter()
                        .filter_map(|slot| slot.try_lock().ok()?.clone())
                        .collect();
                    for disk in disks {
                        disk.chunk_lines(true);
                    }
                }
            });
        engine.clear_dropped();
        if let Err(error) = engine.put_back_held() {
            tracing::error!(%error, "the storage server does not start: a copy of a layer held aside by an open a crash cut short cannot be put back, and what follows which here is not known without it");
            let _ = engine.stop();
            return Err(error);
        }
        // Once every copy an open held aside is back: a follower among them
        // keeps its link. A dir that cannot be read is held as unread, and
        // the start goes on; only a root that cannot be listed fails it.
        if let Err(error) = engine.shared.followers.read(&engine.shared.layers_root) {
            tracing::error!(%error, "the storage server does not start: the layers' dir on this worker's disk cannot be listed");
            let _ = engine.stop();
            return Err(error);
        }
        Engine::keep_room(&engine);
        engine.find_copies();
        Engine::keep_pins(&engine);
        let weak = Arc::downgrade(&engine);
        engine
            .shared
            .spawn("virtax-room".to_owned(), move || watch_room(&weak));
        let weak = Arc::downgrade(&engine);
        engine
            .shared
            .spawn("virtax-filled".to_owned(), move || sync_filled(&weak));
        Ok(engine)
    }

    /// Looks at the worker's room for live layers, and says the pool short
    /// to every live layer here while it is within a band over what the
    /// worker keeps for what is new: what the layers' tails still need, and
    /// a segment each. Grants go on until the reserve itself, so the tails
    /// that exist are placed by ordinary grants while the guest's writes wait
    /// to run ahead (Layer::wait_for_room). It is said no longer once the
    /// room passes the band by half as much again, and at least two
    /// segments: a pool that hovers at the line does not flap. A worker that
    /// does not say its room leaves it unsaid, as before.
    fn look_at_room(&self) {
        let layers: Vec<Arc<Layer>> = self
            .pushing
            .lock()
            .map(|pushing| pushing.clone())
            .unwrap_or_default();
        // With no live layer here the room is not looked at, and the last
        // look is no longer the room's: a layer opened later is not seeded
        // from a look of any age (a short spell long over), but starts as on
        // a first look.
        if layers.is_empty() {
            if let Ok(mut look) = self.last_look.lock() {
                *look = None;
            }
            return;
        }
        let Some((free, kept)) = self.shared.cluster.room() else {
            if let Ok(mut look) = self.last_look.lock() {
                *look = None;
            }
            for layer in &layers {
                layer
                    .pool_short
                    .store(false, std::sync::atomic::Ordering::Release);
                layer
                    .may_begin
                    .store(u64::MAX, std::sync::atomic::Ordering::Release);
            }
            return;
        };
        // The layers that write: they began a segment since the last look,
        // have a tail with no place, or a write waits for room. Only they
        // count in the band, a segment each beside their tails, and share
        // the room above it: a hot disk among many idle ones is not held to
        // a share of all of them, and idle disks do not make the pool short.
        let mut band = 0u64;
        let (mut writing, mut idle) = (0u64, 0u64);
        let mut writes: Vec<(&Arc<Layer>, bool)> = Vec::new();
        // Looked at without waiting for a layer's log: a writer that holds it
        // as fast as it can would else keep the look out, and its layer begin
        // more than the pool has room for, so that what gives room back (a
        // checkpoint the push can reach) would have no place.
        for layer in layers.iter().filter(|layer| layer.is_live_seen()) {
            let begun = layer
                .begun_since_look
                .swap(0, std::sync::atomic::Ordering::AcqRel);
            let tail = layer.unplaced_tail_seen();
            let writes_now = begun > 0 || tail > 0 || layer.wants_room();
            match writes_now {
                // What a writing layer needs to give room back, its two
                // checkpoint slots' places, is kept for it before its log's
                // new segments.
                true => {
                    band += tail + 1 + layer.checkpoint_places_lacking();
                    writing += 1;
                }
                false => {
                    band += tail;
                    idle += 1;
                }
            }
            writes.push((layer, writes_now));
        }
        let was = layers
            .iter()
            .any(|layer| layer.pool_short.load(std::sync::atomic::Ordering::Acquire));
        if let Ok(mut seen) = self.last_room.lock() {
            *seen = Some((free, kept, band, Instant::now()));
        }
        let short = match was {
            false => free <= kept + band,
            true => free <= kept + band + (band / 2).max(2),
        };
        if short != was {
            tracing::info!(
                free,
                kept,
                band,
                short,
                "the worker's room for live layers is within the band over what it keeps, or no longer"
            );
        }
        // Until the next look each live layer may begin its share of the
        // room above the band in new segments: the band holds between looks.
        // An idle layer may begin one, when the room has one for each, so
        // that a write after a quiet while does not wait for a look.
        let room = free.saturating_sub(kept + band);
        let idle_share = u64::from(room > writing + idle);
        if let Ok(mut look) = self.last_look.lock() {
            *look = Some((short, idle_share));
        }
        // With any room above the band each writer may begin at least one:
        // what that takes past the room is at most a segment a writer, which
        // the band keeps for each. With none, the pool is short, and a
        // waiting write's room is asked for as it frees.
        let writer_share = match room.saturating_sub(idle * idle_share) {
            0 => 0,
            left => (left / writing.max(1)).max(1),
        };
        for (layer, writes_now) in &writes {
            let share = match writes_now {
                true => writer_share,
                false => idle_share,
            };
            let before = layer
                .may_begin
                .swap(share, std::sync::atomic::Ordering::AcqRel);
            if before == 0 && share > 0 {
                layer.wake();
            }
        }
        for layer in &layers {
            let before = layer
                .pool_short
                .swap(short, std::sync::atomic::Ordering::AcqRel);
            if short != before {
                layer.trace(|| format!("the pool is short: {short}"));
            }
            if short && !before {
                layer
                    .short_spells
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            }
            // A write waiting for room is looked at again once the pool is
            // no longer short, not every look.
            if was && !short {
                layer.wake();
            }
        }
    }

    fn slot(&self, volume: &VolumeName) -> Result<Slot, EngineError> {
        let mut volumes = self.volumes.lock().map_err(|_| EngineError::Stopped)?;
        Ok(Arc::clone(volumes.entry(volume.clone()).or_default()))
    }

    /// Removes `volume`'s slot if it holds no disk and no one but the map has
    /// it: one a warm or a take-over made and did not open, which would else
    /// stay in the map for good. Under the map's lock, where every slot is
    /// handed out: a slot someone holds (a warm or take-over of the volume
    /// under way) is left, so that no disk is ever opened into a slot the
    /// map no longer has.
    pub(super) fn forget_empty_slot(&self, volume: &VolumeName) {
        let Ok(mut volumes) = self.volumes.lock() else {
            return;
        };
        let empty = volumes.get(volume).is_some_and(|slot| {
            Arc::strong_count(slot) == 1 && slot.try_lock().is_ok_and(|disk| disk.is_none())
        });
        if empty {
            volumes.remove(volume);
        }
    }

    /// Every volume the map has a slot for, a disk in it or not, for a test.
    #[cfg(feature = "testing")]
    pub fn volume_slots(&self) -> Vec<VolumeName> {
        let mut slots: Vec<VolumeName> = self
            .volumes
            .lock()
            .map(|volumes| volumes.keys().cloned().collect())
            .unwrap_or_default();
        slots.sort();
        slots
    }

    /// The warm volumes whose machine's writes have waited at least `long`
    /// for the live layer's log to come within its bound in the pool.
    pub fn waiting_volumes(&self, long: Duration) -> Vec<VolumeName> {
        let names: Vec<VolumeName> = self
            .volumes
            .lock()
            .map(|volumes| volumes.keys().cloned().collect())
            .unwrap_or_default();
        let mut waiting: Vec<VolumeName> = names
            .into_iter()
            .filter(|volume| {
                self.disk(volume)
                    .and_then(|disk| disk.chain().live.clone())
                    .is_some_and(|live| live.waiting_for(long))
            })
            .collect();
        waiting.sort();
        waiting
    }

    /// The volumes warm here, in order; none answered from a poisoned lock.
    pub fn warm_volumes(&self) -> Result<Vec<VolumeName>, crate::engine::Poisoned> {
        // A slot made for a warm or a take-over that did not open holds no
        // disk: the volume is not warm here. The slots are taken under the
        // map's lock and looked into after it is let go: a slot's own lock is
        // held for a whole open, and the map's must not wait on it, as every
        // other volume's warm, drop and take-over asks the map. A slot whose
        // open is under way is waited for: it says what it is once that open
        // ends (a slot that holds a disk is also locked a moment by each
        // look at it, so a slot not free at once is no proof it is empty).
        let slots: Vec<(VolumeName, Slot)> = self
            .volumes
            .lock()
            .map_err(|_| crate::engine::Poisoned("warm volumes"))?
            .iter()
            .map(|(volume, slot)| (volume.clone(), Arc::clone(slot)))
            .collect();
        let mut warm: Vec<VolumeName> = slots
            .into_iter()
            .filter(|(_, slot)| slot.lock().ok().is_some_and(|disk| disk.is_some()))
            .map(|(volume, _)| volume)
            .collect();
        warm.sort();
        Ok(warm)
    }

    /// Takes `identity` as the local store's: from then on a live layer
    /// it refused, or one open here that is not in a new store, whatever the
    /// pool has of it, is not served.
    pub fn keep_identity(&self, identity: Arc<crate::identity::Identity>) {
        let _ = self.shared.identity.set(identity);
    }

    /// A worker ordered the store named `id` known, with the volumes the
    /// record has open on it: while the store is new, each that is not open
    /// here and whose live layer is not in the store is not
    /// served from then on. Answers whether `id` is this store's, which is
    /// then no longer new.
    pub fn known_store(&self, id: &str, volumes: &[VolumeName]) -> Result<bool, EngineError> {
        let Some(identity) = self.shared.identity.get() else {
            return Ok(false);
        };
        if identity.id() != id {
            return Ok(false);
        }
        if identity.fresh() {
            for volume in volumes {
                self.refuse_if_not_held(identity, volume)?;
            }
        }
        identity.known(id).map_err(|source| EngineError::Io {
            what: String::from("keeping the store's identity"),
            source,
        })
    }

    fn refuse_if_not_held(
        &self,
        identity: &crate::identity::Identity,
        volume: &VolumeName,
    ) -> Result<(), EngineError> {
        if self.disk(volume).is_some() {
            return Ok(());
        }
        let (record, segments) = match self.shared.cluster.volume(volume) {
            Ok(found) => found,
            Err(Asking::No(_)) => return Ok(()),
            Err(Asking::Unanswered(why)) => return Err(EngineError::Unanswered(why)),
        };
        self.refuse_unless_held(identity, volume, &record, &segments)
            .map(drop)
    }

    /// The live layer of `volume` a store new to this server does not serve:
    /// the record has it open here, not left by another worker, with no local
    /// record of it and no map of it in the pool. None when the store is not
    /// new or the layer is refused already.
    fn not_served_here(
        &self,
        identity: &crate::identity::Identity,
        record: &super::cluster::Volume,
        segments: &[Segment],
    ) -> Result<Option<LayerName>, EngineError> {
        let Some(live) = record.chain.live.clone() else {
            return Ok(None);
        };
        let open_here = record.open.as_ref() == Some(&self.shared.pools.node);
        if !identity.fresh()
            || !open_here
            || record.left.is_some()
            || identity.is_behind(&live)
            || LayerStore::exists(&self.shared.layers_root, live.as_str())?
        {
            return Ok(None);
        }
        let any = AnyLayer::Disk(live.clone());
        if !self.shared.find(&any, segments)?.map_writers.is_empty() {
            return Ok(None);
        }
        Ok(Some(live))
    }

    /// Refuses `volume`, not warm here, from then on, when the store is new
    /// to this server and does not serve its live layer (see
    /// [`Self::not_served_here`]); tells the worker so. Answers the live layer
    /// refused.
    fn refuse_unless_held(
        &self,
        identity: &crate::identity::Identity,
        volume: &VolumeName,
        record: &super::cluster::Volume,
        segments: &[Segment],
    ) -> Result<Option<LayerName>, EngineError> {
        let Some(live) = self.not_served_here(identity, record, segments)? else {
            return Ok(None);
        };
        tracing::error!(%volume, layer = %live, store = identity.id(), "a live layer the volume's record has open on this worker is not in this store, which is new to this server: what the pool has of it may lack its newest writes, so it is not served here");
        identity
            .refuse(volume, &live)
            .map_err(|source| EngineError::Io {
                what: String::from("keeping the store's identity"),
                source,
            })?;
        self.shared.tell(Told::Behind {
            volume: volume.clone(),
            live: live.clone(),
            why: None,
        });
        Ok(Some(live))
    }

    /// Layer `layer` can go on here no more, for `why` (see
    /// [`Shared::lost`]): each volume served here whose chain has it is
    /// refused on this store from now on, as one whose store lost its newest
    /// writes is, and the worker is told why. Its disk refuses every read and
    /// write already (the layer says it is lost); it is carried on from what
    /// the pool has wherever it is opened next.
    fn served_no_longer(self: &Arc<Self>, layer: &LayerName, why: &str) {
        #[cfg(feature = "testing")]
        if self
            .shared
            .losses_untold
            .load(std::sync::atomic::Ordering::SeqCst)
            || lost_untold(layer)
        {
            return;
        }
        let slots: Vec<(VolumeName, Slot)> = self
            .volumes
            .lock()
            .map(|volumes| {
                volumes
                    .iter()
                    .map(|(volume, slot)| (volume.clone(), Arc::clone(slot)))
                    .collect()
            })
            .unwrap_or_default();
        let held: Vec<(VolumeName, Slot)> = slots
            .into_iter()
            .filter(|(volume, slot)| !self.refuse_if_it_holds(volume, slot, layer, why))
            .collect();
        if held.is_empty() {
            return;
        }
        // A slot held meanwhile (a warm, a drop or a take-over of its volume
        // under way) is looked at again until it is let go: blocking on it
        // here could wait on a push of the very layer that is lost.
        let (engine, layer, why) = (Arc::downgrade(self), layer.clone(), why.to_owned());
        let shared = Arc::clone(&self.shared);
        self.shared.spawn(format!("virtax-lost-{layer}"), move || {
            let mut held = held;
            while !held.is_empty() && !shared.pause(Duration::from_millis(50)) {
                let Some(engine) = engine.upgrade() else {
                    return;
                };
                held.retain(|(volume, slot)| {
                    !engine.refuse_if_it_holds(volume, slot, &layer, &why)
                });
            }
        });
    }

    /// Refuses `volume` here and tells the worker why, if its chain has
    /// `layer`. Whether it is done with: false only while its slot is held.
    fn refuse_if_it_holds(
        &self,
        volume: &VolumeName,
        slot: &Slot,
        layer: &LayerName,
        why: &str,
    ) -> bool {
        let Ok(held) = slot.try_lock() else {
            return false;
        };
        let Some(disk) = held.clone() else {
            return true;
        };
        drop(held);
        let chain = disk.chain();
        if !chain
            .live
            .iter()
            .chain(chain.frozen.iter())
            .any(|held| held.name == *layer)
        {
            return true;
        }
        let Some(live) = chain.live.as_ref().map(|live| live.name.clone()) else {
            return true;
        };
        self.say_served_no_longer(volume, &live, layer, why);
        true
    }

    /// Refuses `volume`, whose layer `layer` can go on here no more, on this
    /// store from now on, as one whose store lost its newest writes is, and
    /// tells the worker why: saying it again is harmless.
    fn say_served_no_longer(
        &self,
        volume: &VolumeName,
        live: &LayerName,
        layer: &LayerName,
        why: &str,
    ) {
        tracing::error!(%volume, %layer, %why, "a volume is served here no longer: a layer of it can go on here no more");
        if let Some(identity) = self.shared.identity.get()
            && let Err(error) = identity.refuse(volume, live)
        {
            tracing::error!(%volume, layer = %live, %error, "the store's identity did not keep the volume refused: it is refused while this server runs");
        }
        self.shared.tell(Told::Behind {
            volume: volume.clone(),
            live: live.clone(),
            why: Some(why.to_owned()),
        });
    }

    /// The layer the writes of `volume`, warm here, go to.
    pub fn live_of(&self, volume: &VolumeName) -> Option<LayerName> {
        self.disk(volume)?
            .chain()
            .live
            .as_ref()
            .map(|live| live.name.clone())
    }

    /// Keeps `volume`'s log from `from` on, not given back, for a worker
    /// that follows it for a move and has read its live layer `live` up to
    /// there; whether `live` is still the volume's live layer here, which
    /// is when it is kept.
    pub fn keep_log(&self, volume: &VolumeName, live: &LayerName, from: u64) -> bool {
        self.keep_log_for(volume, live, from, KEPT_FOR_FOLLOWER)
    }

    /// As [`Engine::keep_log`], kept `kept` from now rather than
    /// [`KEPT_FOR_FOLLOWER`].
    #[doc(hidden)]
    pub fn keep_log_for(
        &self,
        volume: &VolumeName,
        live: &LayerName,
        from: u64,
        kept: Duration,
    ) -> bool {
        let Some(disk) = self.disk(volume) else {
            return false;
        };
        let chain = disk.chain();
        let Some(layer) = chain.live.as_ref().filter(|layer| layer.name == *live) else {
            return false;
        };
        layer.keep_for_follower(from, Instant::now() + kept);
        true
    }

    /// Marks a let-go of `volume` under way until the answer is dropped,
    /// then ended.
    pub(super) fn letting_go_of<'a>(&'a self, volume: &'a VolumeName) -> LettingGo<'a> {
        self.letting_go
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(volume.clone())
            .or_default()
            .1 += 1;
        LettingGo {
            engine: self,
            volume,
            ended: std::cell::Cell::new(false),
        }
    }

    /// How many let-gos of `volume` ended so far.
    fn let_gos_ended(&self, volume: &VolumeName) -> u64 {
        self.letting_go
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(volume)
            .map_or(0, |(ended, _)| *ended)
    }

    /// Whether a let-go of `volume` is under way, or one ended since `ended`
    /// were counted.
    fn let_go_overtook(&self, volume: &VolumeName, ended: u64) -> bool {
        self.letting_go
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(volume)
            .is_some_and(|(now, under_way)| *under_way > 0 || *now != ended)
    }

    pub fn disk(&self, volume: &VolumeName) -> Option<Arc<Disk>> {
        let slot = self.volumes.lock().ok()?.get(volume).cloned()?;
        slot.lock().ok()?.clone()
    }

    pub fn warm(&self, volume: &VolumeName) -> Result<Arc<Disk>, EngineError> {
        self.warm_as(volume, false, true)
    }

    /// Warms `volume` for a machine on its way here that has not run here: a
    /// live layer this opens is held released until [`Engine::resume`], as
    /// one taken over is, and nothing of it is given back. A volume warm here
    /// already is answered as it is.
    pub fn warm_until_resumed(&self, volume: &VolumeName) -> Result<Arc<Disk>, EngineError> {
        self.warm_as(volume, true, true)
    }

    /// `overtaken`: whether a let-go under way or ended since it began keeps
    /// it from opening the volume; false only for a let-go's own warm.
    fn warm_as(
        &self,
        volume: &VolumeName,
        until_resumed: bool,
        overtaken: bool,
    ) -> Result<Arc<Disk>, EngineError> {
        let warmed = self.asking_again(volume, ASKED_AGAIN_MOST, |last, frozen_again| {
            self.warm_as_once(volume, until_resumed, last, frozen_again, overtaken)
        });
        if warmed.is_err() {
            self.forget_empty_slot(volume);
        }
        warmed
    }

    /// Opens with `open`, tried again, the volume asked again each time, while
    /// it is refused for segments with no place (a view behind names them
    /// once it catches up), for at most `most` (shortened for a test): said
    /// at info when it opens after a wait, and refused for good after it,
    /// naming them.
    pub(super) fn asking_again<T>(
        &self,
        volume: &VolumeName,
        most: Duration,
        mut open: impl FnMut(bool, bool) -> Result<T, EngineError>,
    ) -> Result<T, EngineError> {
        let most = most.min(
            *self
                .asked_again_most
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        // A log read back short is read again for as long as the slowest of
        // the pools may answer an object it has as not there (a bucket's
        // patience): only then is the refusal for good.
        let not_whole_most = self
            .shared
            .pools
            .each()
            .filter_map(|(_, pool)| pool.patience())
            .fold(most, Duration::max);
        let started = Instant::now();
        let mut frozen_again = true;
        let mut lacked: Option<(LayerName, Vec<u32>)> = None;
        loop {
            // On the last try a frozen layer that lacks a place opens warned,
            // as it always did; a live one is refused.
            let last = started.elapsed() >= most;
            // A frozen layer read from the pool short of what this worker
            // pushed is asked again for as long as the pools' patience lasts
            // (`frozen_again`), and once more after it with no asking again,
            // so that it is read short then, never refused for good.
            let again = frozen_again && started.elapsed() < not_whole_most;
            match open(last, again) {
                Err(EngineError::Unplaced { layer, segments }) if !last => {
                    if lacked.is_none() {
                        tracing::warn!(%volume, %layer, ?segments, "a live layer's map reaches segments of its log that no place in the worker's answer holds: the volume is asked again");
                    }
                    lacked = Some((layer, segments));
                    if self.shared.pause(ASKED_AGAIN_EVERY) {
                        return Err(EngineError::Stopped);
                    }
                }
                Err(EngineError::Unplaced { layer, segments }) => {
                    tracing::error!(%volume, %layer, ?segments, waited = ?started.elapsed(), "a live layer's map reaches segments of its log that no place the cluster names for it holds, asked again: it is refused, not opened");
                    return Err(EngineError::Unplaced { layer, segments });
                }
                // A log read back short of what its push marker or the pool
                // says: the volume is asked again and the log read again (a
                // view of the record behind, a read the pool answered absent
                // once), and only one that still reads back short at the
                // last try is refused, told the worker once.
                Err(EngineError::LogNotWhole { .. })
                    if again && started.elapsed() >= not_whole_most =>
                {
                    // Past the deadline: one more try, a frozen read taken
                    // short; a live refusal is refused again on it.
                    frozen_again = false;
                }
                Err(EngineError::LogNotWhole { .. }) if started.elapsed() < not_whole_most => {
                    if self.shared.pause(ASKED_AGAIN_EVERY) {
                        return Err(EngineError::Stopped);
                    }
                }
                Err(EngineError::LogNotWhole { layer, end, why }) => {
                    self.shared.tell(Told::Behind {
                        volume: volume.clone(),
                        live: layer.clone(),
                        why: Some(format!(
                            "the log of its live layer does not read back whole: it reads back to {end}, but {why}"
                        )),
                    });
                    return Err(EngineError::LogNotWhole { layer, end, why });
                }
                Ok(opened) => {
                    if let Some((layer, segments)) = lacked {
                        tracing::info!(%volume, %layer, ?segments, waited = ?started.elapsed(), "a layer's segments the worker's answer had no place for are named in a later one: the volume is opened");
                    }
                    return Ok(opened);
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Whether this worker holds `pool:at` by the record, as a refused put
    /// of it asks, for a test.
    /// How many places given back with a write still on its way are kept
    /// back from the pool, for a test.
    #[cfg(feature = "testing")]
    pub fn kept_back(&self) -> usize {
        self.shared.kept_back()
    }

    #[cfg(feature = "testing")]
    pub fn holds_place(&self, pool: &PoolName, at: u64) -> virtax_bucket::Holding {
        holding(
            self.shared.cluster.as_ref(),
            &self.shared.pools.node,
            pool,
            at,
            &|layer| self.writes(layer),
        )
    }

    /// Whether this engine writes `layer` now: a disk layer it imports, or
    /// one of its layers not whole yet (a live layer, the next live layer of
    /// a freeze before the chain names it, a layer carried on at a
    /// take-over, a frozen layer still pushing); a layer of memory it saves;
    /// a point's state it keeps.
    pub fn writes(&self, layer: &AnyLayer) -> bool {
        match layer {
            AnyLayer::Disk(name) => {
                self.importing
                    .lock()
                    .is_ok_and(|importing| importing.contains(name))
                    || self.layers.lock().is_ok_and(|layers| {
                        layers
                            .get(name)
                            .is_some_and(|layer| layer.phase() != super::layer::Phase::Whole)
                    })
            }
            AnyLayer::Memory(name) => self
                .memory_work
                .lock()
                .is_ok_and(|work| work.contains_key(name)),
            AnyLayer::State(point) => self
                .keeping
                .lock()
                .is_ok_and(|keeping| keeping.contains_key(point)),
        }
    }

    /// How long an open refused for segments with no place is tried again,
    /// for a test.
    #[cfg(feature = "testing")]
    pub fn asking_again_at_most(&self, most: Duration) {
        *self
            .asked_again_most
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = most;
    }

    /// `last`, the last try of [`Engine::asking_again`]: a frozen layer that
    /// lacks a place its map reaches is opened warned; before it, the open
    /// is refused for it and tried again.
    fn warm_as_once(
        &self,
        volume: &VolumeName,
        until_resumed: bool,
        last: bool,
        frozen_again: bool,
        overtaken: bool,
    ) -> Result<Arc<Disk>, EngineError> {
        if self.shared.is_stopped() {
            return Err(EngineError::Stopped);
        }
        {
            let _opening = self.forgetting.read().map_err(|_| EngineError::Stopped)?;
            let slot = self.slot(volume)?;
            let slot = slot.lock().map_err(|_| EngineError::Stopped)?;
            if let Some(disk) = slot.as_ref() {
                return Ok(Arc::clone(disk));
            }
        }
        let started = Instant::now();
        let ended = self.let_gos_ended(volume);
        let ((record, segments), opening) = self.volume_then_opening(volume)?;
        #[cfg(feature = "testing")]
        warm_paused::reached(volume.as_str());
        let slot = self.slot(volume)?;
        let mut slot = slot.lock().map_err(|_| EngineError::Stopped)?;
        if let Some(disk) = slot.as_ref() {
            return Ok(Arc::clone(disk));
        }
        // A let-go of the volume under way, or one ended since this warm
        // began, overtook it: the let-go found it not open here and told it
        // let go, so nothing of it is opened after.
        if overtaken && self.let_go_overtook(volume, ended) {
            tracing::info!(%volume, "a let-go of the volume overtook its warm: nothing of it is opened");
            return Err(EngineError::NoSuchVolume(super::cluster::NoSuchVolume {
                volume: volume.clone(),
            }));
        }
        if let Some(on) = &record.open
            && *on != self.shared.pools.node
        {
            return Err(EngineError::OpenElsewhere {
                volume: volume.clone(),
                on: on.clone(),
            });
        }
        let mut chain = record.chain.clone();
        // No layer of the disk is opened while its dir here cannot be read.
        for layer in chain.frozen.iter().chain(chain.live.iter()) {
            self.refuse_unread(volume, layer)?;
        }
        // A freeze this storage server made that the cluster never heard of:
        // the disk goes on in the layer the freeze made, which holds every
        // write since, told frozen again as the record would have it.
        let followed = match (&record.open, &record.chain.live) {
            (Some(on), Some(live)) if *on == self.shared.pools.node && record.left.is_none() => {
                let followed = self.made_by_freezes_here(live, &chain)?;
                // Only of a layer this worker wrote last: one another worker
                // took over and wrote since is followed by nothing of this
                // worker's. The pool is read for it only when a link is here.
                match followed.is_empty() || self.wrote_live_here(&record.chain, &segments)? {
                    true => followed,
                    false => Vec::new(),
                }
            }
            _ => Vec::new(),
        };
        for next in &followed {
            let top = chain.live.take();
            tracing::warn!(%volume, frozen = ?top, live = %next, "this storage server froze the volume's live layer and the cluster did not hear of it: the disk goes on in the layer the freeze made, told frozen again");
            self.shared.tell(Told::Frozen {
                volume: volume.clone(),
                live: next.clone(),
                top: top.clone(),
            });
            chain.frozen.extend(top);
            chain.live = Some(next.clone());
        }
        // A live layer made here and now is new by construction: nothing of
        // it was ever in a store this server had, and a store new to it does
        // not refuse it.
        let mut made_here = false;
        if let Some(live) = &record.chain.live
            && followed.is_empty()
            && self.froze_here(live, &segments)?
        {
            made_here = true;
            let fresh = fresh_live(volume);
            tracing::warn!(%volume, layer = %live, %fresh, "this worker froze the volume's live layer and the cluster did not hear of it; it is told again");
            self.shared.tell(Told::Frozen {
                volume: volume.clone(),
                live: fresh.clone(),
                top: Some(live.clone()),
            });
            chain.frozen.push(live.clone());
            chain.live = Some(fresh);
        }
        // A disk this storage server had open goes on at the layer it was
        // writing when it stopped. A capture, or a copy, accepted while it
        // was away froze that layer in the record and named the next: each
        // such step is taken here only as it is ordered, while the machine is
        // held still, so what was written up to its hold is in the layer it
        // freezes, and no layer the record names is left unmade.
        let opened_here_before = record.open.as_ref() == Some(&self.shared.pools.node)
            && record.left.is_none()
            && !made_here;
        if opened_here_before && let Some(at) = self.was_writing(&chain, &segments)? {
            let named: Vec<LayerName> = chain.frozen[at + 1..]
                .iter()
                .chain(chain.live.iter())
                .cloned()
                .collect();
            let writing = chain.frozen[at].clone();
            tracing::warn!(%volume, layer = %writing, steps = ?named, "this storage server was writing a layer the cluster's record has frozen since: it goes on with it, and takes each step the record names as it is ordered");
            chain.frozen.truncate(at);
            chain.live = Some(writing);
        }
        let mut frozen = Vec::with_capacity(chain.frozen.len());
        for together in chain.frozen.chunks(READ_AHEAD) {
            let mut read = self.read_ahead_of_opening(together, &segments);
            for name in together {
                frozen.push(self.frozen_layer(name, &segments, read.remove(name), frozen_again)?);
            }
        }
        if !last {
            refuse_frozen_unplaced(&frozen)?;
        }
        let live = match &chain.live {
            Some(name) => Some(self.live_layer(
                volume,
                name,
                record.left.as_ref(),
                &segments,
                until_resumed,
                record.open.as_ref() == Some(&self.shared.pools.node)
                    && record.left.is_none()
                    && !made_here,
            )?),
            None => None,
        };
        let extents: usize = frozen
            .iter()
            .chain(live.iter())
            .map(|layer| layer.extents())
            .sum();
        let disk = Arc::new(Disk::new(
            volume.clone(),
            record.size,
            Chain::new(live, frozen),
        ));
        tracing::info!(
            %volume,
            layers = disk.layers().len(),
            extents,
            took = ?started.elapsed(),
            "a volume is warm"
        );
        *slot = Some(Arc::clone(&disk));
        drop(slot);
        drop(opening);
        self.unfollow(volume);
        Ok(disk)
    }

    /// The segments of layer `name`'s log, open here, whose cleaning failed
    /// and that are left for later now, and how often one was said: for a
    /// test.
    #[cfg(feature = "testing")]
    pub fn cleaning_set_aside(&self, name: &LayerName) -> (BTreeSet<u32>, u64) {
        self.known(name)
            .map(|layer| layer.cleaning_set_aside())
            .unwrap_or_default()
    }

    /// The places in the pool of the log of layer `name`, open here, by
    /// ordinal: for a test.
    #[cfg(feature = "testing")]
    pub fn log_places(&self, name: &LayerName) -> Vec<(u32, PoolName, u64)> {
        self.known(name)
            .map(|layer| {
                layer
                    .store
                    .placed_at()
                    .into_iter()
                    .map(|(ordinal, place)| (ordinal, place.name, place.at))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Layer `name`, open here, as it was opened: its log's places by
    /// ordinal, its whole places and its map, said: for a test that opens a
    /// layer two ways and compares them.
    #[cfg(feature = "testing")]
    pub fn opened_as(&self, name: &LayerName) -> Option<String> {
        let layer = self.known(name)?;
        Some(format!(
            "log {:?} whole {:?} map {:?}",
            self.log_places(name),
            layer.whole_places(),
            layer.map_extents()
        ))
    }

    /// Whether disk layer `name` keeps what its pin read of its open: for a
    /// test.
    #[cfg(feature = "testing")]
    pub fn keeps_pinned_open(&self, name: &LayerName) -> bool {
        self.pin_record_path(name).exists()
    }

    /// What the log of `name` holds, while this engine has the layer.
    pub fn log_stats(&self, name: &LayerName) -> Option<LogStats> {
        self.known(name).map(|layer| layer.stats())
    }

    pub(super) fn known(&self, name: &LayerName) -> Option<Arc<Layer>> {
        self.layers.lock().ok()?.get(name).cloned()
    }

    fn remember(&self, layer: &Arc<Layer>) {
        if let Ok(mut layers) = self.layers.lock() {
            layers.insert(layer.name.clone(), Arc::clone(layer));
        }
        // A frozen layer opened whole here that holds nothing is said so,
        // for the record to take it out of its chains (rules 10).
        if layer.phase() == Phase::Whole && layer.holds_nothing() {
            self.shared.say_empty(&layer.name);
        }
        // A layer opened here may already be whole in the pool, or pushed
        // in part, with its local copy here: the room keeper may let it go.
        self.shared.may_drop();
    }

    /// A live layer opened between two looks at the worker's room starts
    /// from what the last look gave one that does not write, rather than
    /// with no bound until the next look. Looks held for a test leave it as
    /// one whose look is late.
    fn seed_from_the_last_look(&self, layer: &Arc<Layer>) {
        if layer.phase() != Phase::Live
            || self
                .shared
                .looks_held
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return;
        }
        let Some((short, share)) = self.last_look.lock().ok().and_then(|look| *look) else {
            return;
        };
        layer
            .may_begin
            .store(share, std::sync::atomic::Ordering::Release);
        layer
            .pool_short
            .store(short, std::sync::atomic::Ordering::Release);
        if short {
            layer
                .short_spells
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
        layer.trace(|| {
            format!("opened between looks: the pool is short: {short}, may begin {share}")
        });
    }

    fn start_pushing(&self, layer: &Arc<Layer>) {
        // Opened for writing: what lies past what its push has pushed is
        // no one's, said before the push begins.
        layer.unwritten_past_pushed();
        layer.owe_what_it_would_give_back();
        let before = self
            .pushing
            .lock()
            .map(|pushing| pushing.clone())
            .unwrap_or_default();
        let whole: Vec<*const Layer> = before
            .iter()
            .filter(|held| held.phase() == Phase::Whole)
            .map(Arc::as_ptr)
            .collect();
        self.seed_from_the_last_look(layer);
        if let Ok(mut pushing) = self.pushing.lock() {
            pushing.retain(|held| !whole.contains(&Arc::as_ptr(held)));
            pushing.push(Arc::clone(layer));
        }
        if !whole.is_empty() {
            self.shared.may_drop();
        }
        let shared = Arc::clone(&self.shared);
        let pushed = Arc::clone(layer);
        layer.push_began();
        let started = self
            .shared
            .spawn(format!("virtax-push-{}", layer.name), move || {
                virtax_pool::in_background(|| push(&shared, &pushed));
            });
        if !started {
            layer.push_never_began();
        }
        if layer.phase() == Phase::Live {
            let shared = Arc::clone(&self.shared);
            let cleaned = Arc::clone(layer);
            self.shared
                .spawn(format!("virtax-clean-{}", layer.name), move || {
                    keep_clean(&shared, &cleaned)
                });
        }
    }

    fn holds_all(&self, found: &Found) -> bool {
        found.held_elsewhere == 0 && found.sealed == 0
    }

    /// Whether this worker's local copy of layer `name` may be read as the
    /// layer: its record names the layer, and no segment of the layer's log
    /// in the pool was written by another node at or after where this copy
    /// began to be its own (`local_from`). A copy left from before another
    /// worker wrote the layer is never read; the layer is read from the pool.
    /// For a live layer, also nothing of the log in the pool from there on
    /// lies past this copy's last segment.
    fn local_store_fits(
        &self,
        name: &LayerName,
        found: &Found,
        live: bool,
        head: Option<&MapHeader>,
    ) -> Result<(), Unfit> {
        let dir = self.shared.layers_root.join(escaped(name.as_str()));
        // Only a record that is not there, or that was read and does not
        // name this layer, makes the copy another's: one that cannot be read
        // fails the open, and nothing of the copy is touched.
        let unread = |what: &str, path: &std::path::Path, source: std::io::Error| {
            Unfit::Unread(EngineError::Io {
                what: format!("reading {what} {}", path.display()),
                source,
            })
        };
        let record_path = dir.join("layer");
        let record = match fs::read(&record_path) {
            Ok(record) => Some(record),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(unread("the record", &record_path, error)),
        };
        let Some(state) = record
            .and_then(|record| LayerState::decode(&record).ok())
            .filter(|state| state.layer == name.as_str() && state.segment == self.shared.segment)
        else {
            return Err(Unfit::Copy(
                "its record does not name this layer".to_owned(),
            ));
        };
        let own_from = match state.local_from {
            u64::MAX => u64::MAX,
            from => from / self.shared.segment,
        };
        let here = self.shared.pools.node.as_str();
        if let Some((ordinal, writer)) = found
            .log_writers
            .iter()
            .find(|(ordinal, writer)| writer.as_str() != here && u64::from(**ordinal) >= own_from)
        {
            return Err(Unfit::Copy(format!(
                "{writer} wrote segment {ordinal} of its log, at or after where this copy began to be this worker's own ({})",
                state.local_from
            )));
        }
        if !live {
            // What the copy wrote of the layer's own log is read without a
            // checksum: only as it was made safe before the layer was told
            // whole.
            let safe_path = dir.join(super::layer::SAFE);
            let safe = match fs::read(&safe_path) {
                Ok(record) => {
                    Pushed::decode(&record).is_ok_and(|marker| marker.tag == tag(name.as_str()))
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
                Err(error) => return Err(unread("the record made safe", &safe_path, error)),
            };
            if state.local_from == u64::MAX || safe {
                return Ok(());
            }
            // A copy of this build that was never recorded safe (a power
            // loss before, or a sync that failed) is not read at all.
            if super::layer::recorded_frozen_at(&dir, name.as_str())
                .map_err(Unfit::Unread)?
                .is_some()
            {
                return Err(Unfit::Copy(format!(
                    "its copy of the layer's own log, from {}, was not recorded made safe before the layer was told whole",
                    state.local_from
                )));
            }
            // A copy an older build left is replayed, its batches' checksums
            // read, from its newest checkpoint (which synced what lies before
            // it): read whole to the end and the next batch the layer's map
            // names, it is synced and recorded safe.
            let newest = newest_checkpoint(
                Some(&dir),
                &found.checkpoint,
                self.shared.segment,
                tag(name.as_str()),
            )
            .map_err(|failure| Unfit::Unread(super::layer::checkpoints_unread(name, failure)))?;
            if let Some(head) = head {
                match self.verify_older_copy(name, found, newest.as_ref(), head) {
                    Ok(true) => {
                        tracing::info!(layer = %name, end = head.log_end, "this worker's copy of a whole layer, which an older build left without recording it safe, reads back whole: it is synced and recorded safe");
                        return Ok(());
                    }
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(layer = %name, %error, "this worker's copy of a whole layer, which an older build left, could not be read back");
                    }
                }
            }
            // One that does not read back whole keeps what the checkpoint
            // made safe; the rest is read from the pool, as a chunk not here,
            // when it is read.
            let safe_below = newest.map_or(0, |checkpoint| checkpoint.at);
            return match LayerStore::keep_only_safe(
                &self.shared.layers_root,
                name.as_str(),
                self.shared.segment,
                self.shared.chunk,
                safe_below,
            ) {
                Ok(_) => {
                    tracing::info!(layer = %name, local_from = state.local_from, safe_below, "this worker's copy of a whole layer, which an older build left without recording it safe, keeps what a checkpoint made safe; the rest is read from the pool");
                    Ok(())
                }
                // A failure to rewrite its records is no unfit copy: the
                // open fails, and the copy is left as it is.
                Err(error) => Err(Unfit::Unread(EngineError::Invalid(format!(
                    "its copy, which an older build left without recording it safe, could not be made to keep only what was made safe: {error}"
                )))),
            };
        }
        let entries = fs::read_dir(&dir)
            .and_then(|entries| entries.collect::<Result<Vec<_>, _>>())
            .map_err(|error| unread("the parts of", &dir, error))?;
        let last_local = entries
            .iter()
            .filter_map(|entry| entry.file_name().to_str()?.parse::<u64>().ok())
            .max();
        match found
            .log
            .keys()
            .map(|ordinal| u64::from(*ordinal))
            .filter(|ordinal| *ordinal >= own_from)
            .find(|ordinal| last_local.is_none_or(|last| *ordinal > last))
        {
            Some(ordinal) => Err(Unfit::Copy(format!(
                "the pool has segment {ordinal} of its log, past this copy's last ({last_local:?})"
            ))),
            None => Ok(()),
        }
    }

    /// Moves this worker's copy of live layer `name`, which may not be read
    /// as the layer, out of the way while the layer is read from the pool;
    /// none when this worker has no copy.
    fn hold(&self, name: &LayerName) -> Result<Option<std::path::PathBuf>, EngineError> {
        let dir = self.shared.layers_root.join(escaped(name.as_str()));
        let here = dir.try_exists().map_err(|source| EngineError::Io {
            what: format!("looking for {}", dir.display()),
            source,
        })?;
        if !here {
            return Ok(None);
        }
        let holding = self.shared.layers_root.join(HELD);
        let held = holding.join(escaped(name.as_str()));
        fs::create_dir_all(&holding)
            .and_then(|()| fs::rename(&dir, &held))
            .map_err(|source| EngineError::Io {
                what: format!("holding {} aside", dir.display()),
                source,
            })?;
        Ok(Some(held))
    }

    /// Puts this worker's copy of `name` back where it was, as no layer was
    /// opened in its place. Back in the root, its link is added, or, if it
    /// cannot be read (nor settled with what was opened live while it could
    /// not), the dir is held as unread, as any dir's at the start.
    fn put_held_back(&self, name: &LayerName, held: &Path) -> Result<(), EngineError> {
        let dir = self.shared.layers_root.join(escaped(name.as_str()));
        // What an open made there and could not remove (something wrote into
        // it as it was removed) is moved out of the way first, to be deleted
        // later: the copy is never left held for want of its place.
        if dir.try_exists().unwrap_or(true) {
            let aside = self.shared.layers_root.join(super::room::DROPPED);
            static LEFT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            // Named apart from any earlier program's leftovers too, which a
            // start that could not delete them leaves under the same dir.
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |since| since.as_nanos());
            let away = aside.join(format!(
                "left-{}-{nanos:x}-{}",
                LEFT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                escaped(name.as_str())
            ));
            match fs::create_dir_all(&aside).and_then(|()| fs::rename(&dir, &away)) {
                Ok(()) => {
                    tracing::warn!(layer = %name, left = %away.display(), "what a refused open of a layer made here could not be removed: it is moved out of the way, to be deleted, and this worker's copy is put back");
                    super::room::deleted(&[away]);
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(source) => {
                    return Err(EngineError::Io {
                        what: format!("moving {} out of the way", dir.display()),
                        source,
                    });
                }
            }
        }
        fs::rename(held, &dir).map_err(|source| EngineError::Io {
            what: format!("putting {} back", dir.display()),
            source,
        })?;
        self.shared
            .followers
            .add_dir_or_hold(&self.shared.layers_root, &dir);
        Ok(())
    }

    /// Puts `held`, this worker's copy of `name`, back after an open that
    /// will not be: what the open made there is removed (`removed`) or, when
    /// that failed, moved out of the way by the putting back. Only a copy not
    /// put back is the failure; a removal that failed is said, not answered.
    fn back_after_an_open(
        &self,
        name: &LayerName,
        removed: Result<(), EngineError>,
        held: &Path,
    ) -> Result<(), EngineError> {
        if let Err(error) = &removed {
            tracing::warn!(layer = %name, %error, "what an open made of a layer was not all removed");
        }
        self.put_held_back(name, held)
    }

    /// Whether a copy of `name` is held aside by an open that did not finish
    /// (only an open whose last step failed, and whose putting back failed
    /// too, leaves one while this engine runs): it is put back only as the
    /// storage server starts, so nothing of the layer is opened or made here
    /// meanwhile, or the start would put the older copy over it.
    fn held_aside(&self, name: &LayerName) -> Result<bool, EngineError> {
        let held = self
            .shared
            .layers_root
            .join(HELD)
            .join(escaped(name.as_str()));
        held.try_exists().map_err(|source| EngineError::Io {
            what: format!("looking for {}", held.display()),
            source,
        })
    }

    /// Puts back, as this engine starts, every copy an open that a crash cut
    /// short left held aside, in place of whatever that open made from the
    /// pool: only an open holds a copy aside, and it puts it back or deletes
    /// it before it ends, so nothing else can have been made in its place.
    /// One that cannot be put back (or listed) fails the start: its link
    /// moved with it, so what follows which here would not be known.
    fn put_back_held(&self) -> Result<(), EngineError> {
        let holding = self.shared.layers_root.join(HELD);
        let listing = |source| EngineError::Io {
            what: format!("listing {}", holding.display()),
            source,
        };
        let entries = match fs::read_dir(&holding) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(source) => return Err(listing(source)),
        };
        for entry in entries {
            let entry = entry.map_err(listing)?;
            let file = entry.file_name();
            let Some(name) = file.to_str().and_then(unescaped).map(LayerName::from) else {
                continue;
            };
            remove_dir(&self.shared.layers_root.join(&file), &name)?;
            tracing::warn!(layer = %name, "this worker's copy of a layer, held aside by an open a crash cut short, is put back");
            self.put_held_back(&name, &entry.path())?;
        }
        Ok(())
    }

    /// Deletes this worker's copy of `name` once the layer is opened from
    /// the pool in its place.
    fn drop_held(
        &self,
        name: &LayerName,
        held: std::path::PathBuf,
        why: Option<String>,
    ) -> Result<(), EngineError> {
        static DROPPED_HELD: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let aside = self.shared.layers_root.join(super::room::DROPPED);
        let away = aside.join(format!(
            "held-{}-{}",
            DROPPED_HELD.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            escaped(name.as_str())
        ));
        tracing::warn!(layer = %name, why, "this worker's copy of a layer is set aside, and the layer is read from the pool");
        match fs::create_dir_all(&aside).and_then(|()| fs::rename(&held, &away)) {
            Ok(()) => {
                super::room::deleted(&[away]);
                Ok(())
            }
            Err(error) => {
                tracing::warn!(layer = %name, %error, "this worker's copy of a layer cannot be set aside to be deleted; it is deleted where it is");
                fs::remove_file(held.join("layer"))
                    .or_else(|error| match error.kind() {
                        std::io::ErrorKind::NotFound => Ok(()),
                        _ => Err(error),
                    })
                    .and_then(|()| fs::remove_dir_all(&held))
                    .map_err(|source| EngineError::Io {
                        what: format!("deleting {}", held.display()),
                        source,
                    })
            }
        }
    }

    /// Refuses to open live layer `name` of `volume` here while a copy of it
    /// is held aside by an open that did not finish (it is put back only as
    /// the storage server starts), or while its dir cannot be read (see
    /// [`Self::refuse_unread`]).
    pub(super) fn refuse_while_held(
        &self,
        volume: &VolumeName,
        name: &LayerName,
    ) -> Result<(), EngineError> {
        if self.held_aside(name)? {
            tracing::error!(%volume, layer = %name, "this worker's copy of a live layer is held aside by an open that did not finish; the layer is not opened here until the storage server starts again");
            return Err(EngineError::Invalid(format!(
                "this worker's copy of live layer {name} of volume {volume} is held aside by an open that did not finish; it is opened here again once the storage server has started again"
            )));
        }
        self.refuse_unread(volume, name)
    }

    /// Refuses to open layer `name` of `volume` here while its dir on this
    /// worker's disk cannot be read: nothing of it is guessed, made or
    /// written in its place. Read again first.
    pub(super) fn refuse_unread(
        &self,
        volume: &VolumeName,
        name: &LayerName,
    ) -> Result<(), EngineError> {
        let root = &self.shared.layers_root;
        let dir = LayerStore::dir_of(root, name.as_str());
        if self.shared.followers.unread_why(&dir).is_none() {
            return Ok(());
        }
        self.shared.followers.read_unread_again(root);
        match self.shared.followers.unread_why(&dir) {
            None => Ok(()),
            Some(why) => Err(EngineError::Unread(format!(
                "layer {name} of volume {volume} on this worker's disk cannot be read ({why}): the disk is not opened here until it reads; it is tried again at each open, and nothing in it is touched"
            ))),
        }
    }

    /// Sets aside this worker's copy of `name` when it may not be read as the
    /// layer, so that the layer is opened from the pool.
    fn set_aside_unless_fits(
        &self,
        name: &LayerName,
        found: &Found,
        live: bool,
        head: Option<&MapHeader>,
    ) -> Result<bool, EngineError> {
        if !LayerStore::exists(&self.shared.layers_root, name.as_str())? {
            return Ok(false);
        }
        match self.local_store_fits(name, found, live, head) {
            Ok(()) => Ok(true),
            Err(Unfit::Copy(why)) => self.set_aside(name, &why).map(|()| false),
            Err(Unfit::Unread(failure)) => Err(failure),
        }
    }

    /// Replays this worker's copy of whole layer `name`, which an older
    /// build left without recording it safe, from its `newest` checkpoint,
    /// every batch's checksum read: when it reads back to the end and the
    /// next batch the layer's map `head` names, it is synced and recorded
    /// safe. Whether it was.
    fn verify_older_copy(
        &self,
        name: &LayerName,
        found: &Found,
        newest: Option<&super::layer::Checkpoint>,
        head: &MapHeader,
    ) -> Result<bool, EngineError> {
        let segment = self.shared.segment;
        self.shared.refuse_unread_store(name.as_str())?;
        let store = LayerStore::open(
            &self.shared.layers_root,
            name.as_str(),
            segment,
            self.shared.chunk,
            Opening::Recover,
            self.shared.writer()?,
        )?
        .ok_or(EngineError::Stopped)?;
        for (ordinal, place) in &found.log {
            store.set_place(*ordinal, place.clone());
        }
        let mut reading = Replay::starting(tag(name.as_str()), segment, newest);
        let read = reading.through_end(&store);
        let whole = read.is_ok() && reading.at == head.log_end && reading.seq == head.next_seq;
        let synced = whole
            && (store.ordinal(store.local_from())..=store.ordinal(head.log_end.saturating_sub(1)))
                .filter(|ordinal| store.has_ordinal(*ordinal).unwrap_or(true))
                .all(|ordinal| store.sync(ordinal).is_ok())
            && !store.sync_failed();
        let dir = store.dir().to_path_buf();
        store.fetches_ended();
        drop(store);
        if synced {
            super::layer::record_in(&dir, super::layer::SAFE, tag(name.as_str()), head.log_end)
                .map_err(|source| EngineError::Io {
                    what: format!("recording layer {name}'s copy safe"),
                    source,
                })?;
        }
        Ok(synced)
    }

    /// Moves this worker's copy of `name` away, to be deleted, as it may not
    /// be read as the layer, which is read from the pool instead.
    fn set_aside(&self, name: &LayerName, why: &str) -> Result<(), EngineError> {
        let dir = self.shared.layers_root.join(escaped(name.as_str()));
        let aside = self.shared.layers_root.join(super::room::DROPPED);
        static ASIDE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let away = aside.join(format!(
            "aside-{}-{}",
            ASIDE.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            escaped(name.as_str())
        ));
        tracing::warn!(layer = %name, why, "this worker's copy of a layer is set aside, and the layer is read from the pool");
        fs::create_dir_all(&aside)
            .and_then(|()| fs::rename(&dir, &away))
            .map_err(|source| EngineError::Io {
                what: format!("setting aside {}", dir.display()),
                source,
            })?;
        super::room::deleted(&[away]);
        Ok(())
    }

    /// Runs `open` for layer `name` while no other opening of that layer
    /// runs here: two volumes over the same layer warmed at once open it
    /// once, the second finding it known, and never write its local copy at
    /// the same time.
    fn opening<T>(&self, name: &LayerName, open: impl FnOnce() -> T) -> T {
        let door = {
            let mut doors = self.doors.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(doors.entry(name.clone()).or_default())
        };
        let opened = {
            let _open = door.lock().unwrap_or_else(PoisonError::into_inner);
            open()
        };
        let mut doors = self.doors.lock().unwrap_or_else(PoisonError::into_inner);
        if Arc::strong_count(&door) == 2 {
            doors.remove(name);
        }
        opened
    }

    /// What the pool holds of each of `names` that this engine has not open,
    /// read together, for as many of them as the engine gives leave to (the
    /// rest are read at their turns): the warm then opens `names` one after
    /// another as before, each from what was read for it, so that a long
    /// chain waits for the pool about once a chunk, not once a layer. Only
    /// reads are made here; what each layer's opening tells and keeps happens
    /// there, in the chain's order. Each layer read holds its leave until it
    /// is opened, or dropped unopened.
    fn read_ahead_of_opening(
        &self,
        names: &[LayerName],
        segments: &[Segment],
    ) -> HashMap<LayerName, Result<Read, EngineError>> {
        let unknown: Vec<&LayerName> = names
            .iter()
            .filter(|name| self.known(name).is_none())
            .collect();
        let leaves = self.reading_ahead.take(unknown.len());
        let mut read = HashMap::with_capacity(leaves.len());
        std::thread::scope(|scope| {
            let reading: Vec<_> = unknown
                .iter()
                .zip(leaves)
                .map(|(name, ahead)| {
                    let any = AnyLayer::Disk((*name).clone());
                    let reading = scope.spawn(move || {
                        let found = self.shared.find_all(&any, segments)?;
                        let map = (!found.map.is_empty())
                            .then(|| self.read_map(name, &found, AHEAD_BODY));
                        Ok((found, map))
                    });
                    (name, ahead, reading)
                })
                .collect();
            for (name, ahead, reading) in reading {
                if let Ok(found) = reading.join() {
                    read.insert(
                        (*name).clone(),
                        found.map(|(found, map)| Read {
                            found,
                            map,
                            _ahead: ahead,
                        }),
                    );
                }
            }
        });
        read
    }

    /// Sets how many frozen layers this engine reads ahead of opening them
    /// (0: each at its turn), for the tests that compare a warm both ways.
    #[cfg(feature = "testing")]
    pub fn read_ahead_at_most(&self, layers: usize) {
        self.reading_ahead
            .limit
            .store(layers, std::sync::atomic::Ordering::Relaxed);
    }

    /// The most frozen layers this engine has held read ahead at once, and
    /// how many leaves to read one ahead it has given in all.
    #[cfg(feature = "testing")]
    pub fn read_ahead_held_most_and_given(&self) -> (usize, usize) {
        let held = self
            .reading_ahead
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        (held.most, held.given)
    }

    /// The layers this engine has open, by name.
    #[cfg(feature = "testing")]
    pub fn known_layers(&self) -> Vec<LayerName> {
        let mut names: Vec<LayerName> = self
            .layers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .cloned()
            .collect();
        names.sort();
        names
    }

    /// Leaves a checkpoint slot of `volume`'s live layer with a second place
    /// for its first segment, as a released build's take-over could, the
    /// way `twice` says.
    #[cfg(feature = "testing")]
    pub fn checkpoint_slot_twice(
        &self,
        volume: &VolumeName,
        twice: super::layer::Twice,
    ) -> Result<(super::layer::PlaceAt, super::layer::PlaceAt), EngineError> {
        let live = self
            .disk(volume)
            .and_then(|disk| disk.chain().live.clone())
            .ok_or_else(|| EngineError::NoLiveLayer(volume.clone()))?;
        super::layer::checkpoint_slot_twice(&self.shared, &live, twice)
    }

    /// Gives back the places of the checkpoint slot `volume`'s live layer
    /// writes next, as a layer of the build before had none there until it
    /// first wrote that slot: how many.
    #[cfg(feature = "testing")]
    pub fn give_back_next_checkpoint_slot(&self, volume: &VolumeName) -> usize {
        let Some(live) = self.disk(volume).and_then(|disk| disk.chain().live.clone()) else {
            return 0;
        };
        super::layer::give_back_next_checkpoint_slot(&self.shared, &live)
    }

    /// Lets go of the bytes of `segments`, given back by this worker and read
    /// by no worker any more, in the pools that do; see [`Pools::delete`].
    /// Waits on the pools: never on the engine's thread.
    pub fn delete_given_back(&self, segments: &[(PoolName, u64, Option<AnyLayer>)]) {
        // A place, given back or freed of a layer, is deleted only while
        // the record names no one at it: granted since (to another writer of
        // this worker, by a program that started again, or around a
        // give-back told late), it is someone's again, and the delete would
        // take its new writing. Asked of each segment just before its own
        // delete. The worker holds a place from its queueing until its delete
        // is told ended, and is told what is still being deleted at every new
        // conversation; this is the belt.
        let unclaimed = |on: &PoolName, at: u64, freed: Option<&AnyLayer>| match self
            .shared
            .cluster
            .place(on, at)
        {
            Ok(held) if held.iter().all(|segment| segment.usage == Use::Free) => true,
            Ok(held) => {
                tracing::info!(%on, at, ?freed, usage = ?held.first().map(|segment| &segment.usage), "a place to delete is someone's again: not deleted");
                false
            }
            Err(why) => {
                tracing::warn!(%on, at, ?freed, %why, "whether a place to delete is someone's again is not known: not deleted, its bytes stay until written again");
                false
            }
        };
        self.shared.pools.delete(segments, &unclaimed);
    }

    /// The size of the pool's segments, in bytes.
    pub fn segment_size(&self) -> u64 {
        self.shared.segment
    }

    /// The worker's room as last answered: free, kept, the band then, and
    /// how long ago.
    pub fn last_room(&self) -> Option<(u64, u64, u64, Duration)> {
        self.last_room
            .lock()
            .ok()
            .and_then(|seen| *seen)
            .map(|(free, kept, band, at)| (free, kept, band, at.elapsed()))
    }

    /// Runs `hook` between an order's first look at the store's marks and
    /// its second, for a test that has a KnownStore come between them.
    #[cfg(feature = "testing")]
    pub fn between_store_reads(
        &self,
        hook: impl Fn(&crate::identity::Identity) + Send + Sync + 'static,
    ) {
        *self
            .shared
            .between_store_reads
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(hook));
    }

    /// Says room came back to this worker from outside a layer, as a
    /// give-back told does: for a test.
    #[cfg(feature = "testing")]
    pub fn room_comes_back(&self) {
        self.shared.room_came_back();
    }

    /// Waits as a push that failed for want of room does, ended early when
    /// room comes back: whether the engine stopped, and whether room came
    /// back. For a test.
    #[cfg(feature = "testing")]
    pub fn pause_for_room(&self, since: u64, wait: Duration) -> (bool, bool) {
        self.shared.pause_for_room(since, wait)
    }

    /// How many times room came back so far, to give a pause for room:
    /// for a test.
    #[cfg(feature = "testing")]
    pub fn rooms_back(&self) -> u64 {
        self.shared.rooms_back()
    }

    /// How many times a pause for room woke so far: for a test.
    #[cfg(feature = "testing")]
    pub fn room_pause_wakes(&self) -> u64 {
        self.shared.room_pause_wakes()
    }

    /// The last decisions about room of layer `name`, open here.
    #[cfg(feature = "testing")]
    pub fn traced(&self, name: &LayerName) -> Vec<String> {
        self.known(name)
            .map(|layer| layer.traced())
            .unwrap_or_default()
    }

    /// Holds, for a test, the looks at the worker's room that tell live
    /// layers the pool is short; or lets them go on. Held, every live layer
    /// may begin what it begins, as one whose look is late: the share a look
    /// gave before would else run out, and a write wait for a look that does
    /// not come.
    #[cfg(feature = "testing")]
    pub fn hold_looks(&self, held: bool) {
        self.shared
            .looks_held
            .store(held, std::sync::atomic::Ordering::Release);
        if held {
            // A look already under way ends within this.
            std::thread::sleep(ROOM_EVERY * 2);
            for layer in self.open_layers() {
                layer
                    .may_begin
                    .store(u64::MAX, std::sync::atomic::Ordering::Release);
            }
        }
    }

    /// Lets the cleaner of layer `name` take `steps` more copy steps and then
    /// hold between two, until this is called again; with none, it never
    /// holds.
    #[cfg(feature = "testing")]
    pub fn hold_copy_steps_after(&self, name: &LayerName, steps: Option<usize>) {
        if let Some(layer) = self.known(name) {
            *layer
                .steps_before_held
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = steps;
        }
    }

    /// Holds every live layer's giving back of the segments of its log, or
    /// lets it go on, for a test that has a give-back come at a moment of
    /// its choosing.
    #[cfg(feature = "testing")]
    pub fn hold_give_back(&self, held: bool) {
        self.shared
            .give_back_held
            .store(held, std::sync::atomic::Ordering::Release);
    }

    /// Holds, for a test, the asks of the guest's writes that wait for room
    /// at a short pool; or lets them go on, each layer woken to ask at once.
    #[cfg(feature = "testing")]
    pub fn hold_room_asks(&self, held: bool) {
        self.shared
            .room_asks_held
            .store(held, std::sync::atomic::Ordering::Release);
        if !held {
            for layer in self.open_layers() {
                layer.room_back();
            }
        }
    }

    /// Holds `volume`'s slot for `long`, from a thread of its own, as a warm,
    /// a drop or a take-over of it under way holds it: for a test.
    #[cfg(feature = "testing")]
    pub fn hold_slot_for(&self, volume: &VolumeName, long: Duration) {
        let Some(slot) = self
            .volumes
            .lock()
            .ok()
            .and_then(|volumes| volumes.get(volume).cloned())
        else {
            return;
        };
        let (taken, held) = std::sync::mpsc::channel();
        self.shared.spawn("virtax-slot-held".to_owned(), move || {
            let _held = slot.lock();
            let _ = taken.send(());
            std::thread::sleep(long);
        });
        let _ = held.recv();
    }

    /// Tells nothing of a layer lost here while `untold`, for a test of
    /// what else says it.
    /// Loses layer `name` here, as a push does that finds it can go on no
    /// more: the volumes serving it refused and told so.
    #[cfg(feature = "testing")]
    pub fn lose_layer(&self, name: &LayerName, why: &str) -> bool {
        match self.known(name) {
            Some(layer) => {
                let _ = super::layer::lose(&self.shared, &layer, why.to_owned());
                true
            }
            None => false,
        }
    }

    #[cfg(feature = "testing")]
    pub fn leave_losses_untold(&self, untold: bool) {
        self.shared
            .losses_untold
            .store(untold, std::sync::atomic::Ordering::SeqCst);
    }

    /// Holds, while `held`, every copy of the newest checkpoint into the
    /// other slot, as a refused or failed write of it leaves it: for a test
    /// of what the older slot's replay then finds.
    #[cfg(feature = "testing")]
    pub fn hold_copies(&self, held: bool) {
        self.shared
            .copies_held
            .store(held, std::sync::atomic::Ordering::Release);
    }

    /// Holds every checkpoint's own turn while `held`, for a test that runs
    /// one when it chooses with [`Engine::checkpoint_turn`].
    #[cfg(feature = "testing")]
    pub fn hold_checkpoints(&self, held: bool) {
        self.shared
            .checkpoints_held
            .store(held, std::sync::atomic::Ordering::Release);
    }

    /// Runs one checkpoint's turn of `volume`'s live layer, at what its log
    /// has pushed, held or not; false when the volume has no live layer here.
    #[cfg(feature = "testing")]
    pub fn checkpoint_turn(&self, volume: &VolumeName) -> bool {
        let Some(live) = self.disk(volume).and_then(|disk| disk.chain().live.clone()) else {
            return false;
        };
        super::layer::checkpoint_turn_at_pushed(&self.shared, &live);
        true
    }

    /// Runs one give-back turn of `volume`'s live layer, for a test that has
    /// what its checkpoints free given back at a moment of its choosing;
    /// false when the volume has no live layer here.
    #[cfg(feature = "testing")]
    pub fn give_back_turn(&self, volume: &VolumeName) -> bool {
        let Some(live) = self.disk(volume).and_then(|disk| disk.chain().live.clone()) else {
            return false;
        };
        super::layer::give_back_turn(&self.shared, &live);
        true
    }

    /// Holds every live layer's cleaning, or lets it go on, for a test that
    /// builds a log over its bound while the pool has room.
    #[cfg(feature = "testing")]
    pub fn hold_cleaning(&self, held: bool) {
        self.shared
            .cleaning_held
            .store(held, std::sync::atomic::Ordering::Release);
    }

    /// Frozen layer `name`, open here from `segments`, the places the
    /// cluster has for it.
    pub(super) fn open_frozen(
        &self,
        name: &LayerName,
        segments: &[Segment],
    ) -> Result<Arc<Layer>, EngineError> {
        self.frozen_layer(name, segments, None, false)
    }

    /// Learns, for a layer already open here whole that lacks places its
    /// map reaches, those places from `segments`, the places the cluster
    /// has: the headers of the layer's places its store does not have are
    /// read, and each lacking segment set where its header says it is.
    pub(super) fn learn_places(
        &self,
        layer: &Arc<Layer>,
        segments: &[Segment],
    ) -> Result<(), EngineError> {
        let lacking = layer.reached_unplaced();
        if lacking.is_empty() {
            return Ok(());
        }
        let any = AnyLayer::Disk(layer.name.clone());
        let held: BTreeSet<(PoolName, u64)> = layer
            .store
            .places()
            .into_iter()
            .map(|place| (place.name, place.at))
            .collect();
        let new: Vec<Segment> = segments
            .iter()
            .filter(|segment| segment.layer() == Some(&any))
            .filter(|segment| !held.contains(&(segment.on.clone(), segment.at)))
            .cloned()
            .collect();
        if new.is_empty() {
            return Ok(());
        }
        // As the layer's first open: a place sealed for it that holds
        // another layer is passed over, and refused only while a segment its
        // map reaches has no place.
        let found = self.shared.find_all(&any, &new)?;
        for (ordinal, place) in &found.log {
            if lacking.contains(ordinal) {
                layer.store.set_place(*ordinal, place.clone());
            }
        }
        let still = layer.reached_unplaced();
        if !found.overwritten.is_empty() {
            if !still.is_empty() {
                tracing::error!(layer = %layer.name, overwritten = ?found.overwritten, lacking = ?still, "a place sealed for the layer holds another layer, and the layer's map needs segments it does not find");
                found.refuse_overwritten(&any)?;
            }
            tracing::error!(layer = %layer.name, overwritten = ?found.overwritten, "places sealed for the layer hold another layer; the layer's map reaches none of them, so they are passed over");
        }
        if still.is_empty() {
            tracing::info!(layer = %layer.name, segments = ?lacking, "a frozen layer open here learns the places of segments it lacked");
        }
        Ok(())
    }

    /// `ask_again`: before a warm's last try, a read from the pool short of
    /// what this worker pushed is refused and asked again (LogNotWhole), the
    /// copy put back as it was; at the last try, or outside a warm, it is
    /// read short.
    fn frozen_layer(
        &self,
        name: &LayerName,
        segments: &[Segment],
        read: Option<Result<Read, EngineError>>,
        ask_again: bool,
    ) -> Result<Arc<Layer>, EngineError> {
        self.opening(name, || {
            self.frozen_layer_once(name, segments, read, ask_again)
        })
    }

    fn frozen_layer_once(
        &self,
        name: &LayerName,
        segments: &[Segment],
        read: Option<Result<Read, EngineError>>,
        ask_again: bool,
    ) -> Result<Arc<Layer>, EngineError> {
        if let Some(layer) = self.known(name) {
            if layer.phase() == Phase::Live {
                return Err(EngineError::Invalid(format!(
                    "layer {name} is frozen in the volume's chain but still takes writes on this worker"
                )));
            }
            if layer.phase() == Phase::Whole {
                self.learn_places(&layer, segments)?;
                self.tell_whole_unless_agreed(&layer, segments);
            }
            return Ok(layer);
        }
        if self.held_aside(name)? {
            tracing::error!(layer = %name, "this worker's copy of a frozen layer is held aside by an open that did not finish; the layer is not opened here until the storage server starts again");
            return Err(EngineError::Invalid(format!(
                "this worker's copy of frozen layer {name} is held aside by an open that did not finish; it is opened here again once the storage server has started again"
            )));
        }
        let any = AnyLayer::Disk(name.clone());
        if read.is_none()
            && let Some(layer) = self.open_as_pinned(name, segments)
        {
            return Ok(layer);
        }
        // The leave a layer read ahead holds goes back once it is opened.
        let (found, map, _ahead) = match read {
            Some(read) => {
                let Read { found, map, _ahead } = read?;
                (found, map, Some(_ahead))
            }
            None => (self.shared.find_all(&any, segments)?, None, None),
        };
        self.give_back_strays(name, &found);
        let end = found
            .log
            .keys()
            .next_back()
            .map_or(0, |last| (u64::from(*last) + 1) * self.shared.segment);
        if !found.map.is_empty()
            && let Some(layer) = self.whole_layer(
                name,
                &found,
                end,
                map.unwrap_or_else(|| self.read_map(name, &found, u64::MAX)),
            )?
        {
            self.remember(&layer);
            self.tell_whole_unless_agreed(&layer, segments);
            return Ok(layer);
        }
        found.refuse_overwritten(&any)?;
        let mine = self.holds_all(&found);
        // Read before the copy may be set aside: where the freeze recorded
        // the layer ends, which the layer must reach to be told whole.
        let frozen_at = super::layer::recorded_frozen_at(
            &self.shared.layers_root.join(escaped(name.as_str())),
            name.as_str(),
        )?;
        let layer = if self.set_aside_unless_fits(name, &found, true, None)? {
            match self.recovered(name, &found, Phase::Sealed)? {
                Recovered::Opened(layer) => layer,
                // The copy is held, not set aside, until the pool's read is
                // taken: put back where the read fails, and where the read
                // ends short of what this worker pushed, its parts past that
                // end are kept to be looked at (they may be the only bytes of
                // that tail) before it goes.
                Recovered::PoolGoesOn(why) => {
                    let held = self.hold(name)?;
                    let pushed = held.as_deref().and_then(|held| pushed_through(held, name));
                    match self.replayed(name, &found, end, Phase::Sealed, pushed) {
                        Ok(layer) => {
                            if let Some(held) = held {
                                let (_, reached) = layer.pushed_and_end();
                                if let Some(through) = pushed.filter(|through| reached < *through)
                                    && ask_again
                                {
                                    // Short of what this worker pushed: asked
                                    // again while the pool's patience lasts (a
                                    // store may hide what it has a while), the
                                    // copy put back as it was meanwhile.
                                    layer.store.close();
                                    let removed = remove_layer_dir(&layer);
                                    self.back_after_an_open(name, removed, &held)?;
                                    return Err(EngineError::LogNotWhole {
                                        layer: name.clone(),
                                        end: reached,
                                        why: format!(
                                            "this worker pushed it through {through}, and the pool reads back to {reached}"
                                        ),
                                    });
                                }
                                if let Some(through) = pushed.filter(|through| reached < *through) {
                                    // Kept safe, or the held copy is put back and the open
                                    // fails: it is never let go of before what is kept
                                    // of it is safe.
                                    let kept = match super::store::keep_past(
                                        &held,
                                        layer.store.dir(),
                                        layer.store.ordinal(reached),
                                    ) {
                                        Ok(kept) => kept,
                                        Err(error) => {
                                            tracing::error!(layer = %name, %error, "the parts of this worker's copy of a frozen layer past where the pool's read ended could not be kept safe: the copy is put back as it was, and the layer is not opened");
                                            layer.store.close();
                                            // The copy is put back whether the
                                            // removal went or not: never left held.
                                            let removed = remove_layer_dir(&layer);
                                            self.back_after_an_open(name, removed, &held)?;
                                            return Err(error.into());
                                        }
                                    };
                                    tracing::error!(layer = %name, reached, through, kept = ?kept, "a frozen layer read from the pool reads back short of what this worker pushed of it: the parts of this worker's copy from where the read ended are kept under these names, to be looked at, removed a week from now or when the worker's disk is short of room");
                                }
                                self.drop_held(name, held, Some(why))?;
                            }
                            layer
                        }
                        Err(error) => {
                            if let Some(held) = held {
                                // Put back whether the removal went or not.
                                let removed = remove_dir(
                                    &self.shared.layers_root.join(escaped(name.as_str())),
                                    name,
                                );
                                self.back_after_an_open(name, removed, &held)?;
                            }
                            return Err(error);
                        }
                    }
                }
            }
        } else if mine && !found.log.is_empty() {
            self.replayed(name, &found, end, Phase::Sealed, None)?
        } else {
            return Err(EngineError::NotWhole(any));
        };
        let (_, reached) = layer.pushed_and_end();
        if let Some(frozen_at) = frozen_at
            && reached < frozen_at
        {
            tracing::error!(layer = %name, reached, frozen_at, "a frozen layer reaches less than where its freeze recorded it ends: it is never told whole");
            layer.short_of_frozen();
        }
        self.remember(&layer);
        self.start_pushing(&layer);
        Ok(layer)
    }

    /// Opens disk layer `name`, pinned here and not known here yet, from what
    /// its pin kept of its open ([`PIN_RECORD`]): nothing is read from the
    /// pool. Only while it is pinned, and only if the cluster's answer,
    /// `segments`, names every place the record keeps sealed for this layer:
    /// a whole layer's sealed places are no one else's until they are given
    /// back, which the answer would show; a view behind would not, so it is
    /// also used only for a layer whole here, every chunk kept and every
    /// segment its map reaches placed: one that reads nothing from the pool.
    /// Otherwise, or if the record does not decode, names another layer or
    /// sizes, or does not open whole, it is removed and the layer is opened
    /// from the pool as if it never was: none, and nothing of it is used.
    fn open_as_pinned(&self, name: &LayerName, segments: &[Segment]) -> Option<Arc<Layer>> {
        if !self.is_pinned(name) {
            return None;
        }
        let path = self.pin_record_path(name);
        let record = fs::read(&path).ok()?;
        let why = match self.pinned_found(name, &record, segments) {
            Ok((found, map)) => {
                let end = found
                    .log
                    .keys()
                    .next_back()
                    .map_or(0, |last| (u64::from(*last) + 1) * self.shared.segment);
                // Only a layer whole here, its chunks all kept: a chunk read
                // from a recorded place whose header was not read could be
                // another layer's, were this worker's view behind. Nothing is
                // set aside on the record's account.
                // A copy that cannot be looked for is taken as there: it is
                // checked, never cleared for a failure to find it.
                let fits = match LayerStore::exists(&self.shared.layers_root, name.as_str())
                    .unwrap_or(true)
                {
                    true => self.local_store_fits(
                        name,
                        &found,
                        false,
                        map.head
                            .as_ref()
                            .ok()
                            .and_then(|head| MapHeader::decode(head).ok())
                            .as_ref(),
                    ),
                    false => Err(Unfit::Copy("this worker keeps no copy of it".to_owned())),
                };
                let fits = match fits {
                    Err(Unfit::Unread(_)) => return None,
                    Err(Unfit::Copy(why)) => Err(why),
                    Ok(()) => Ok(()),
                };
                match fits.map(|()| self.whole_layer(name, &found, end, map)) {
                    Err(why) => why,
                    Ok(Ok(Some(layer)))
                        if layer.store.chunks_lacking().is_empty()
                            && layer.reached_unplaced().is_empty() =>
                    {
                        tracing::info!(layer = %name, "a pinned layer is opened from what its pin kept: nothing is read from the pool");
                        self.remember(&layer);
                        self.tell_whole_unless_agreed(&layer, segments);
                        return Some(layer);
                    }
                    Ok(Ok(Some(_))) => {
                        "this worker's copy lacks chunks of it, which would be read from the pool"
                            .to_owned()
                    }
                    Ok(Ok(None)) => "it does not open whole".to_owned(),
                    Ok(Err(error)) => error.to_string(),
                }
            }
            Err(why) => why,
        };
        tracing::info!(layer = %name, why, "what a pin kept of its layer's open is not used: the layer is opened from the pool");
        let _ = fs::remove_file(&path);
        None
    }

    /// What `record` keeps of pinned layer `name`'s open, as a find in the
    /// pool would have found it, checked against the cluster's `segments`.
    fn pinned_found(
        &self,
        name: &LayerName,
        record: &[u8],
        segments: &[Segment],
    ) -> Result<(Found, MapRead), String> {
        let kept = PinnedOpen::decode(record).map_err(|error| error.to_string())?;
        if kept.layer != name.as_str()
            || kept.segment != self.shared.segment
            || kept.chunk != self.shared.chunk
        {
            return Err("it names another layer, or other sizes".to_owned());
        }
        let any = AnyLayer::Disk(name.clone());
        let place = |(ordinal, pool, at): &(u32, String, u64)| {
            let sealed = segments.iter().find(|segment| {
                segment.on.as_str() == pool
                    && segment.at == *at
                    && matches!(&segment.usage, Use::Sealed { layer } if *layer == any)
            });
            match sealed {
                Some(segment) => self
                    .shared
                    .pools
                    .place(segment)
                    .map(|place| (*ordinal, place))
                    .map_err(|error| error.to_string()),
                None => Err(format!(
                    "its place {pool}:{at} is not sealed for it in the cluster's answer"
                )),
            }
        };
        let mut found = Found::default();
        for (kept, into) in [
            (&kept.log, &mut found.log),
            (&kept.map, &mut found.map),
            (&kept.checkpoint, &mut found.checkpoint),
        ] {
            for entry in kept {
                let (ordinal, place) = place(entry)?;
                found.read.insert((place.name.clone(), place.at));
                into.insert(ordinal, place);
            }
        }
        found.log_writers = kept.log_writers.into_iter().collect();
        let map = MapRead {
            head: Ok(kept.head),
            body: Some(Ok(kept.body)),
        };
        Ok((found, map))
    }

    /// Keeps, for disk layer `name`, pinned and whole here as `layer`, what
    /// its open reads from the pool ([`PIN_RECORD`]), once: read again from
    /// the pool now, as an open would read it. Nothing is kept for a layer
    /// with a place sealed for it that holds another, or one granted that
    /// holds no header of it: such a layer is opened from the pool.
    pub(super) fn keep_pinned_open(&self, name: &LayerName, layer: &Layer) {
        let path = self.pin_record_path(name);
        if path.exists() || layer.phase() != Phase::Whole {
            return;
        }
        let Ok(segments) = self.shared.cluster.disk_layer(name) else {
            return;
        };
        let any = AnyLayer::Disk(name.clone());
        let found = match self.shared.find_all(&any, &segments) {
            Ok(found) if found.overwritten.is_empty() && found.strays.is_empty() => found,
            Ok(_) | Err(_) => return,
        };
        let MapRead {
            head: Ok(head),
            body: Some(Ok(body)),
        } = self.read_map(name, &found, u64::MAX)
        else {
            return;
        };
        let places = |places: &BTreeMap<u32, PoolPlace>| {
            places
                .iter()
                .map(|(ordinal, place)| (*ordinal, place.name.to_string(), place.at))
                .collect()
        };
        let kept = PinnedOpen {
            layer: name.to_string(),
            segment: self.shared.segment,
            chunk: self.shared.chunk,
            log: places(&found.log),
            map: places(&found.map),
            checkpoint: places(&found.checkpoint),
            log_writers: found
                .log_writers
                .iter()
                .map(|(ordinal, writer)| (*ordinal, writer.clone()))
                .collect(),
            head,
            body,
        };
        let temporary = path.with_extension("new");
        let written = fs::write(&temporary, kept.encode())
            .and_then(|()| fs::File::open(&temporary).and_then(|file| file.sync_all()))
            .and_then(|()| fs::rename(&temporary, &path))
            .inspect(|()| crate::durable::synced(&path));
        match written {
            // Unpinned meanwhile: what was kept goes, as an unpin removes it.
            Ok(()) if !self.is_pinned(name) => {
                let _ = fs::remove_file(&path);
            }
            Ok(()) => {
                tracing::info!(layer = %name, "a pinned layer keeps what its open reads from the pool")
            }
            Err(error) => {
                let _ = fs::remove_file(&temporary);
                tracing::warn!(layer = %name, %error, "what a pinned layer's open reads was not kept");
            }
        }
    }

    pub(super) fn pin_record_path(&self, name: &LayerName) -> std::path::PathBuf {
        self.shared
            .layers_root
            .join(escaped(name.as_str()))
            .join(PIN_RECORD)
    }

    /// Tells that `layer`, whole in the pool, is whole when this storage
    /// server has not told it since it started and the cluster still has
    /// places held for it: its whole was told before and never agreed (the
    /// worker told stopped first), and nothing else lets go of those places.
    fn tell_whole_unless_agreed(&self, layer: &Layer, segments: &[Segment]) {
        let name = &layer.name;
        if self.shared.told_whole(name) {
            return;
        }
        let any = AnyLayer::Disk(name.clone());
        let held: Vec<(&PoolName, u64)> = segments
            .iter()
            .filter(|segment| matches!(&segment.usage, Use::Held { layer, .. } if *layer == any))
            .map(|segment| (&segment.on, segment.at))
            .collect();
        if held.is_empty() {
            return;
        }
        tracing::warn!(layer = %name, ?held, "a layer whole in the pool still has places held for it: it is told whole again");
        self.shared.tell(Told::Whole {
            layer: any,
            of: layer.whole_places(),
        });
    }

    /// Tells again that each of `layers` that is whole here is whole, when
    /// the cluster still holds places of it for this worker: its whole was
    /// told once and never agreed (refused, or lost by the cluster), and
    /// once `volume` is let go no other worker would seal it, so it would be
    /// readable here only. Told before the volume is told dropped, so the
    /// cluster agrees it first.
    pub(super) fn whole_again_before_letting_go(&self, volume: &VolumeName, layers: &[Arc<Layer>]) {
        let Ok((_, segments)) = self.shared.cluster.volume(volume) else {
            return;
        };
        let here = &self.shared.pools.node;
        for layer in layers.iter().filter(|layer| layer.phase() == Phase::Whole) {
            let any = AnyLayer::Disk(layer.name.clone());
            let held_here = segments.iter().any(|segment| {
                matches!(&segment.usage, Use::Held { by, layer: held } if by == here && *held == any)
            });
            if held_here {
                tracing::warn!(%volume, layer = %layer.name, "a layer this worker made whole still has places held for it as the volume is let go: it is told whole again");
                self.shared.tell(Told::Whole {
                    layer: any,
                    of: layer.whole_places(),
                });
            }
        }
    }

    /// Gives back the places the cluster holds by this worker for layer
    /// `name` that hold no header of it: grants whose header was never
    /// written, before a crash or because the write failed. Were they kept,
    /// sealing the layer would seal them for it, and a reader would find a
    /// place sealed for the layer that holds another.
    /// Gives back the strays kept when `volume`'s live layer was opened held,
    /// now that it is resumed here.
    pub(super) fn give_back_held_strays(&self, volume: &VolumeName) {
        let kept = self
            .held_strays
            .lock()
            .ok()
            .and_then(|mut held| held.remove(volume));
        if let Some((layer, segments)) = kept {
            tracing::warn!(%volume, %layer, places = ?segments, "places granted to a held layer hold no header of it; it is resumed here, so they are given back");
            self.shared.tell(Told::GivenBack {
                layer: AnyLayer::Disk(layer),
                segments,
            });
        }
    }

    /// Forgets the strays kept for `volume`'s held live layer: it is given up
    /// here, and they are the next writer's.
    pub(super) fn forget_held_strays_of(&self, volume: &VolumeName) {
        if let Ok(mut held) = self.held_strays.lock() {
            held.remove(volume);
        }
    }

    fn give_back_strays(&self, name: &LayerName, found: &Found) {
        if found.strays.is_empty() {
            return;
        }
        tracing::warn!(layer = %name, places = ?found.strays, "places granted to the layer hold no header of it; they are given back");
        self.shared.tell(Told::GivenBack {
            layer: AnyLayer::Disk(name.clone()),
            segments: found.strays.clone(),
        });
    }

    /// Gives back the places granted to a memory or state layer that its
    /// writing, now done, did not use.
    pub(super) fn give_back_unused(&self, layer: &AnyLayer, places: &[PoolPlace]) {
        if places.is_empty() {
            return;
        }
        let segments: Vec<(PoolName, u64)> = places
            .iter()
            .map(|place| (place.name.clone(), place.at))
            .collect();
        tracing::warn!(%layer, places = ?segments, "places granted to the layer that it did not use are given back");
        self.shared.tell(Told::GivenBack {
            layer: layer.clone(),
            segments,
        });
    }

    /// Gives back, once a memory or state layer is written and before it is
    /// told whole, the places `unused` and every other place the cluster
    /// (`asked`, asked again now) holds by this worker for the layer that
    /// `written` does not have: a grant agreed whose answer never came here,
    /// as when the worker was started again between the two. Nothing else
    /// asks for this layer and its writing is done, so none of them is
    /// written; so its whole seals only the layer's own places, never one
    /// that holds another layer's old header.
    pub(super) fn give_back_unwritten(
        &self,
        layer: &AnyLayer,
        asked: Option<Vec<Segment>>,
        written: &BTreeMap<u32, PoolPlace>,
        unused: &[PoolPlace],
    ) {
        self.give_back_unused(layer, unused);
        let Some(asked) = asked else {
            return;
        };
        let node = &self.shared.pools.node;
        let beyond: Vec<(PoolName, u64)> = asked
            .into_iter()
            .filter(|segment| {
                matches!(&segment.usage, Use::Held { by, layer: of } if by == node && of == layer)
            })
            .map(|segment| (segment.on, segment.at))
            .filter(|(on, at)| {
                !written
                    .values()
                    .chain(unused)
                    .any(|place| place.name == *on && place.at == *at)
            })
            .collect();
        if beyond.is_empty() {
            return;
        }
        tracing::warn!(%layer, places = ?beyond, "places the cluster holds by this worker for the layer that its writing never had (a grant whose answer was lost) are given back before it is whole");
        self.shared.tell(Told::GivenBack {
            layer: layer.clone(),
            segments: beyond,
        });
    }

    /// The map of a frozen layer as the pool holds it in `found`: its head,
    /// and, when the head is the layer's and its body is at most `body_at_most`
    /// bytes, its body (a larger one is read when the layer is opened).
    fn read_map(&self, name: &LayerName, found: &Found, body_at_most: u64) -> MapRead {
        let layout = Stream {
            segment: self.shared.segment,
        };
        let mut head = vec![0; BLOCK];
        if let Err(error) = layout.read(&found.map, 0, &mut head) {
            return MapRead {
                head: Err(error),
                body: None,
            };
        }
        let held = layout.held(&found.map);
        let body = match MapHeader::decode(&head) {
            Ok(header) if header.tag == tag(name.as_str()) => header
                .body_within(held)
                .filter(|len| u64::try_from(*len).is_ok_and(|len| len <= body_at_most))
                .map(|len| {
                    let mut body = vec![0; len];
                    layout.read(&found.map, BLOCK_U64, &mut body).map(|()| body)
                }),
            Ok(_) | Err(_) => None,
        };
        MapRead {
            head: Ok(head),
            body,
        }
    }

    fn whole_layer(
        &self,
        name: &LayerName,
        found: &Found,
        end: u64,
        map: MapRead,
    ) -> Result<Option<Arc<Layer>>, EngineError> {
        let head = map.head?;
        let header = match MapHeader::decode(&head) {
            Ok(header) if header.tag == tag(name.as_str()) => header,
            Ok(_) | Err(_) => {
                tracing::info!(layer = %name, "a frozen layer's map is not whole in the pool");
                return Ok(None);
            }
        };
        if header.body_bytes().is_none() {
            return Err(EngineError::Corrupt(
                AnyLayer::Disk(name.clone()),
                format!(
                    "its map claims {} extents, more than any map holds",
                    header.extents
                ),
            ));
        }
        let readable = match map.body {
            Some(read) => read,
            None => {
                let layout = Stream {
                    segment: self.shared.segment,
                };
                let Some(len) = header.body_within(layout.held(&found.map)) else {
                    tracing::info!(layer = %name, extents = header.extents, "a frozen layer's map claims more than its places in the pool hold: it is not whole there");
                    return Ok(None);
                };
                let mut body = vec![0; len];
                layout.read(&found.map, BLOCK_U64, &mut body).map(|()| body)
            }
        };
        let extents = match readable.map(|body| decode_extents(&header, &body)) {
            Ok(Ok(extents)) => extents,
            Ok(Err(error)) => {
                tracing::info!(layer = %name, %error, "a frozen layer's map is not whole in the pool");
                return Ok(None);
            }
            Err(EngineError::Invalid(why)) => {
                tracing::info!(layer = %name, why, "a frozen layer's map is not whole in the pool");
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        if !found.overwritten.is_empty() {
            let missing: Vec<u32> = referenced(&extents, self.shared.segment)
                .into_iter()
                .filter(|ordinal| !found.log.contains_key(ordinal))
                .collect();
            if !missing.is_empty() {
                tracing::error!(layer = %name, overwritten = ?found.overwritten, ?missing, "a place sealed for the layer holds another layer, and the layer's map needs segments it does not find");
                found.refuse_overwritten(&AnyLayer::Disk(name.clone()))?;
            }
            tracing::error!(layer = %name, overwritten = ?found.overwritten, "places sealed for the layer hold another layer; the layer's map reaches none of them, so they are passed over");
        }
        self.set_aside_unless_fits(name, found, false, Some(&header))?;
        self.shared.refuse_unread_store(name.as_str())?;
        let store = LayerStore::open(
            &self.shared.layers_root,
            name.as_str(),
            self.shared.segment,
            self.shared.chunk,
            Opening::Pooled { end },
            self.shared.writer()?,
        )?
        .ok_or(EngineError::Stopped)?;
        for (ordinal, place) in &found.log {
            store.set_place(*ordinal, place.clone());
        }
        let log = Log {
            end: header.log_end,
            seq: header.next_seq,
            phase: Phase::Whole,
            ends: BTreeMap::new(),
            dirty: BTreeMap::new(),
            pushed: header.log_end,
            failure: None,
            dropped: false,
            released: false,
            held: false,
            quiet: false,
        };
        let layer = Layer::new(name.clone(), store, ExtentMap::from_extents(&extents), log);
        layer.set_map_places(found.map.clone());
        let unfound = referenced(&extents, self.shared.segment)
            .into_iter()
            .filter(|ordinal| !found.log.contains_key(ordinal))
            .count();
        match unfound {
            0 => layer.found_whole_at(found_places(found)),
            unfound => tracing::warn!(
                layer = %name,
                unfound,
                "segments of the log a whole layer's map reaches are not among the places the cluster names for it (a view behind, or a damaged layer): its whole names no place"
            ),
        }
        Ok(Some(layer))
    }

    /// The layer opened from this worker's copy of it, or, where the pool
    /// has more of its log than the copy, why it is read from the pool: the
    /// copy is left where it is, for the caller to hold or set aside.
    fn recovered(
        &self,
        name: &LayerName,
        found: &Found,
        phase: Phase,
    ) -> Result<Recovered, EngineError> {
        self.shared.refuse_unread_store(name.as_str())?;
        let store = LayerStore::open(
            &self.shared.layers_root,
            name.as_str(),
            self.shared.segment,
            self.shared.chunk,
            Opening::Recover,
            self.shared.writer()?,
        )?
        .ok_or(EngineError::Stopped)?;
        for (ordinal, place) in &found.log {
            store.set_place(*ordinal, place.clone());
        }
        let layer_tag = tag(name.as_str());
        let newest = newest_checkpoint(
            Some(store.dir()),
            &found.checkpoint,
            self.shared.segment,
            layer_tag,
        )
        .map_err(|failure| ended(&store, super::layer::checkpoints_unread(name, failure)))?;
        let mut reading = Replay::starting(layer_tag, self.shared.segment, newest.as_ref());
        reading
            .through_end(&store)
            .map_err(|failure| ended(&store, failure))?;
        // The copy is read back only as far as it was made safe, which its
        // batches' checksums tell. Where the pool has the batch that comes
        // next, it has every batch before it too (the push goes in order),
        // and more of the layer than the copy: as after a power loss here.
        // The layer is then read from the pool in the copy's place.
        if reading
            .goes_on_in(&follow::Pooled::new(&found.log, self.shared.segment, None))
            .map_err(|failure| ended(&store, failure))?
        {
            let at = reading.at;
            drop(reading);
            store.fetches_ended();
            drop(store);
            return Ok(Recovered::PoolGoesOn(format!(
                "the pool has more of its log than this copy, which ends at {at}"
            )));
        }
        let ended_short = reading.ended_short;
        let replayed = reading.replayed();
        // Before any part of the copy is set aside or cut: a refusal writes
        // over nothing of it.
        // The pool does not go on past this copy (above), so a push marker
        // past where it read back to is a log the pool had and lacks now.
        if let Some(through) = pushed_through(store.dir(), name)
            && through > replayed.end
        {
            let why = format!(
                "this worker pushed it through {through}, and the pool does not go on past it"
            );
            match phase {
                Phase::Live => {
                    tracing::error!(layer = %name, end = replayed.end, %why, "the log of a live layer does not read back whole: it is not opened, and nothing of it is written over");
                    store.fetches_ended();
                    return Err(EngineError::LogNotWhole {
                        layer: name.clone(),
                        end: replayed.end,
                        why,
                    });
                }
                Phase::Sealing | Phase::Sealed | Phase::Whole => {
                    tracing::error!(layer = %name, end = replayed.end, %why, "the log of a frozen layer does not read back whole: it is read as far as it reads back");
                }
            }
        }
        let pooled = match store.local_from() {
            0 => BLOCK_U64,
            from => from + BLOCK_U64,
        };
        let mut ends = replayed.ends;
        let mut end = replayed.end;
        if let Some(own) = store.local_from().checked_sub(1).filter(|_| end < pooled) {
            ends.insert(store.ordinal(own), end);
            end = pooled;
        }
        let segment = self.shared.segment;
        // A part that ended early in the middle of the copy (a power loss
        // took its end) stops the read back there; parts after it that hold
        // batches are not read, and are cut away below with all past the end.
        // What the pool had of them was read from it above.
        if phase == Phase::Live {
            let past = store
                .parts_with_batches_past(end, layer_tag)
                .map_err(|failure| ended(&store, failure))?;
            if !past.is_empty() {
                let aside = store
                    .set_aside_past(&past)
                    .map_err(|failure| ended(&store, failure))?;
                match ended_short {
                    true => {
                        tracing::error!(layer = %name, end, parts = ?past, aside = ?aside, "the read back of this layer's log on this worker's disk stopped at a part that ends early, and parts after it begin with batches of this layer, or cannot be read: the disk goes on from where that part ends. Those parts may hold writes made after it that the pool has not (lost to the disk, as a power loss may take them), or be left from an older life of the layer; they are not read, and are kept aside under these names to be looked at, removed a week from now or when the worker's disk is short of room")
                    }
                    false => {
                        tracing::warn!(layer = %name, end, parts = ?past, aside = ?aside, "parts of this layer's log on this worker's disk past where its read back ended begin with batches of this layer, or cannot be read: a batch torn by a power loss, or parts of an older life of the layer. They are not read, and are kept aside under these names to be looked at, removed a week from now or when the worker's disk is short of room")
                    }
                }
            }
        }
        // Where the copy's log ends, nothing past it is left to be read on
        // into once the layer carries on.
        if phase == Phase::Live {
            store
                .cut_past(end)
                .map_err(|failure| ended(&store, failure))?;
        }
        if phase == Phase::Live && end % segment > BLOCK_U64 {
            let last = store.ordinal(end - 1);
            ends.insert(last, end);
            end = (u64::from(last) + 1) * segment + BLOCK_U64;
        }
        let pushed = fs::read(store.dir().join("pushed"))
            .ok()
            .and_then(|record| Pushed::decode(&record).ok())
            .filter(|marker| marker.tag == layer_tag)
            .map_or(pooled, |marker| marker.through.max(pooled))
            .max(replayed.from)
            .min(end);
        tracing::info!(layer = %name, end, batches = replayed.seq, from = replayed.from, pushed, "a layer's log was read back from this worker's disk");
        // What the copy holds may not be on its disk yet (read back from the
        // kernel's cache after a crash of the program alone): it is synced
        // with the rest before the layer is told whole or frozen.
        let dirty = match store.local_from() {
            u64::MAX => BTreeMap::new(),
            from => (store.ordinal(from)..=store.ordinal(end.saturating_sub(1)))
                .filter(|ordinal| store.has_ordinal(*ordinal).unwrap_or(true))
                .map(|ordinal| (ordinal, replayed.seq))
                .collect(),
        };
        let log = Log {
            end,
            seq: replayed.seq,
            phase,
            ends,
            dirty,
            pushed,
            failure: None,
            dropped: false,
            released: false,
            held: false,
            quiet: false,
        };
        let from = replayed.from;
        let layer = Layer::new(name.clone(), store, replayed.map, log);
        if let Err(refused) = refuse_unplaced(name, &layer) {
            layer.store.fetches_ended();
            return Err(refused);
        }
        layer.set_map_places(found.map.clone());
        layer.set_checkpoints(&found.checkpoint, newest.as_ref(), from);
        Ok(Recovered::Opened(layer))
    }

    fn replayed(
        &self,
        name: &LayerName,
        found: &Found,
        end: u64,
        phase: Phase,
        pushed_through: Option<u64>,
    ) -> Result<Arc<Layer>, EngineError> {
        self.shared.refuse_unread_store(name.as_str())?;
        let store = LayerStore::open(
            &self.shared.layers_root,
            name.as_str(),
            self.shared.segment,
            self.shared.chunk,
            Opening::Replaying { local_from: end },
            self.shared.writer()?,
        )?
        .ok_or(EngineError::Stopped)?;
        for (ordinal, place) in &found.log {
            store.set_place(*ordinal, place.clone());
        }
        let newest = newest_checkpoint(
            None,
            &found.checkpoint,
            self.shared.segment,
            tag(name.as_str()),
        )
        .map_err(|failure| super::layer::checkpoints_unread(name, failure))?
        .filter(|checkpoint| checkpoint.at <= end + BLOCK_U64);
        let (replayed, later) = match super::layer::replay_seeing_past(
            &store,
            tag(name.as_str()),
            newest.as_ref(),
            found.log.keys().copied(),
        ) {
            Ok(replayed) => replayed,
            Err(error) => {
                store.close();
                return Err(error.into());
            }
        };
        let lost = match (pushed_through, later) {
            (Some(through), _) if through > replayed.end => {
                Some(format!("this worker pushed it through {through}"))
            }
            (_, Some((ordinal, seq))) => Some(format!(
                "segment {ordinal} in the pool begins with its batch {seq}, past batch {} it would read next",
                replayed.seq
            )),
            _ => None,
        };
        if let Some(why) = lost {
            match phase {
                Phase::Live => {
                    tracing::error!(layer = %name, end = replayed.end, %why, "the log of a live layer does not read back whole from the pool: it is not opened, and nothing of it is written over");
                    store.close();
                    // The dir this open made holds nothing of the layer's own,
                    // only what it fetched from the pool: it goes, so that a
                    // later open reads the pool again and never takes it for
                    // this worker's copy.
                    let made = store.dir().to_path_buf();
                    drop(store);
                    remove_dir(&made, name)?;
                    return Err(EngineError::LogNotWhole {
                        layer: name.clone(),
                        end: replayed.end,
                        why,
                    });
                }
                Phase::Sealing | Phase::Sealed | Phase::Whole => {
                    tracing::error!(layer = %name, end = replayed.end, %why, "the log of a frozen layer does not read back whole from the pool: it is read as far as it reads back");
                }
            }
        }
        tracing::info!(layer = %name, end = replayed.end, batches = replayed.seq, from = replayed.from, "a layer's log was read back from the pool");
        let from = replayed.from;
        let mut ends = replayed.ends;
        let (log_end, pushed) = match phase {
            Phase::Live if end > 0 => {
                let last = u32::try_from(end / self.shared.segment - 1).unwrap_or(u32::MAX);
                ends.insert(last, replayed.end.min(end));
                (end + BLOCK_U64, end + BLOCK_U64)
            }
            Phase::Live | Phase::Sealing | Phase::Sealed | Phase::Whole => {
                (replayed.end, replayed.end)
            }
        };
        let log = Log {
            end: log_end,
            seq: replayed.seq,
            phase,
            ends,
            dirty: BTreeMap::new(),
            pushed,
            failure: None,
            dropped: false,
            released: false,
            held: false,
            quiet: false,
        };
        let layer = Layer::new(name.clone(), store, replayed.map, log);
        // A layer refused here is never opened: what its replay fetched is
        // kept or let go first, so that nothing writes in its dir once the
        // caller removes it.
        if let Err(refused) = refuse_unplaced(name, &layer) {
            layer.store.close();
            return Err(refused);
        }
        layer.set_map_places(found.map.clone());
        layer.set_checkpoints(&found.checkpoint, newest.as_ref(), from);
        if let Err(failed) = layer.store.taken() {
            layer.store.close();
            return Err(failed.into());
        }
        Ok(layer)
    }

    /// The live layer `name` of `volume`, opened here only when it has every
    /// batch the worker that had it `left` at a switch: a layer that has
    /// fewer is neither kept nor pushed nor cleaned here, so that nothing of
    /// it is written before the volume is opened.
    /// `open_here` when the volume's record has it open on this worker
    /// already, as it has once a machine of it ran here, and no switch left
    /// its live layer here (that case `short_of_left` judges).
    fn live_layer(
        &self,
        volume: &VolumeName,
        name: &LayerName,
        left: Option<&LiveLeft>,
        segments: &[Segment],
        until_resumed: bool,
        open_here: bool,
    ) -> Result<Arc<Layer>, EngineError> {
        self.opening(name, || {
            self.live_layer_once(volume, name, left, segments, until_resumed, open_here)
        })
    }

    fn live_layer_once(
        &self,
        volume: &VolumeName,
        name: &LayerName,
        left: Option<&LiveLeft>,
        segments: &[Segment],
        until_resumed: bool,
        open_here: bool,
    ) -> Result<Arc<Layer>, EngineError> {
        if let Some(layer) = self.known(name) {
            short_of_left(volume, &layer, left)?;
            if until_resumed && !layer.is_released() {
                layer.hold_released();
            }
            return Ok(layer);
        }
        self.refuse_while_held(volume, name)?;
        // Opened live here, the layer is written again from now: a layer a
        // freeze of an older life of it made follows nothing any more.
        // Forgotten before anything of it is opened, the layer to open live
        // being decided by now: a link that cannot be read fails the open
        // with nothing opened, to be read again at the next.
        self.shared
            .followers
            .forget(&self.shared.layers_root, name)?;
        let identity = self.shared.identity.get();
        if identity.is_some_and(|identity| identity.is_behind(name)) {
            return Err(EngineError::Behind {
                volume: volume.clone(),
                layer: name.clone(),
            });
        }
        let any = AnyLayer::Disk(name.clone());
        let (found, settled) = self.shared.find_writing(&any, segments)?;
        say_settled(name, &settled);
        if let Some(by) = found.map_writers.values().next() {
            tracing::error!(layer = %name, by, "a layer the volume's record has live is whole in the pool; it is not opened");
            return Err(EngineError::FrozenInPool {
                layer: name.clone(),
                by: by.clone(),
            });
        }
        let end = found
            .log
            .keys()
            .next_back()
            .map_or(0, |last| (u64::from(*last) + 1) * self.shared.segment);
        let recorded = LayerStore::exists(&self.shared.layers_root, name.as_str())?;
        if let Some(identity) = identity {
            self.shared.between_store_reads(identity);
        }
        if let Some(identity) = identity
            && identity.fresh()
            && open_here
            && !recorded
        {
            tracing::error!(%volume, layer = %name, store = identity.id(), "a live layer the volume's record has open on this worker is not in this store, which is new to this server: what the pool has of it may lack its newest writes, so it is not served here");
            identity
                .refuse(volume, name)
                .map_err(|source| EngineError::Io {
                    what: String::from("keeping the store's identity"),
                    source,
                })?;
            self.shared.tell(Told::Behind {
                volume: volume.clone(),
                live: name.clone(),
                why: None,
            });
            return Err(EngineError::Behind {
                volume: volume.clone(),
                layer: name.clone(),
            });
        }
        // A KnownStore since the first look marks the layer before the store
        // is no longer new: read again, past the pool's answer.
        if identity.is_some_and(|identity| identity.is_behind(name)) {
            return Err(EngineError::Behind {
                volume: volume.clone(),
                layer: name.clone(),
            });
        }
        let fits = match recorded {
            true => match self.local_store_fits(name, &found, true, None) {
                Ok(()) => Ok(()),
                Err(Unfit::Copy(why)) => Err(why),
                Err(Unfit::Unread(failure)) => return Err(failure),
            },
            false => Err("it has no record".to_owned()),
        };
        // A copy that fits is read first. Where the pool has more of the
        // log than it, it is held as an unfit one is, and put back if the
        // pool's read is refused: it may hold the only mark of how far the
        // log was pushed.
        let (fits, recovered) = match fits {
            Ok(()) => match self.recovered(name, &found, Phase::Live) {
                Ok(Recovered::Opened(layer)) => (Ok(()), Some(Ok(layer))),
                Ok(Recovered::PoolGoesOn(why)) => (Err(why), None),
                Err(error) => (Ok(()), Some(Err(error))),
            },
            Err(why) => (Err(why), None),
        };
        let held = match &fits {
            Ok(()) => None,
            Err(_) => self.hold(name)?,
        };
        let pushed = held.as_deref().and_then(|held| pushed_through(held, name));
        let opened = match recovered {
            Some(opened) => opened,
            None if !found.log.is_empty() => self.replayed(name, &found, end, Phase::Live, pushed),
            None => {
                if open_here && !segments.iter().any(|segment| segment.layer() == Some(&any)) {
                    tracing::warn!(%volume, layer = %name, "a live layer the volume's record has open on this worker is opened with nothing in it: this worker holds no record of it and the cluster names no place of it; if it held anything, that is lost");
                }
                self.fresh(name)
            }
        };
        let refused = match &opened {
            Ok(layer) => short_of_left(volume, layer, left).err(),
            Err(_) => None,
        };
        let opened_from_pool = fits.is_err();
        match (&opened, &refused, held) {
            (Ok(_), None, Some(held)) => self.drop_held(name, held, fits.err())?,
            // The copy set aside is put back whether or not the removal of
            // what the open made succeeded, and the removal's failure is said
            // before the putting back's.
            (Ok(layer), Some(_), held) if opened_from_pool => {
                layer.store.close();
                let removed = remove_layer_dir(layer);
                match held {
                    Some(held) => self.back_after_an_open(name, removed, &held)?,
                    None => removed?,
                }
            }
            (Err(_), _, Some(held)) => {
                let removed =
                    remove_dir(&self.shared.layers_root.join(escaped(name.as_str())), name);
                self.back_after_an_open(name, removed, &held)?;
            }
            _ => {}
        }
        let layer = opened?;
        if let Some(refused) = refused {
            return Err(refused);
        }
        match until_resumed {
            true => {
                layer.hold_released();
                if !found.strays.is_empty()
                    && let Ok(mut held) = self.held_strays.lock()
                {
                    held.insert(volume.clone(), (name.clone(), found.strays.clone()));
                }
            }
            false => self.give_back_strays(name, &found),
        }
        self.remember(&layer);
        self.start_pushing(&layer);
        Ok(layer)
    }

    /// Whether layer `missing` of `record`'s chain was named and never made
    /// by any storage server: the volume is open here, not left; neither it
    /// nor any layer the chain names after it has anything here or any place
    /// in the pool, granted, held or sealed. While the volume was open here
    /// only this server could have begun one, and it would have made it here
    /// for good (its dir is synced before its freeze is told). A layer that
    /// is only not whole yet (a push under way, one another worker still
    /// makes, a place granted whose header is not written) has a place, and
    /// is not this.
    fn never_made(
        &self,
        record: &super::cluster::Volume,
        segments: &[Segment],
        missing: &LayerName,
    ) -> bool {
        if record.open.as_ref() != Some(&self.shared.pools.node) || record.left.is_some() {
            return false;
        }
        let chain: Vec<&LayerName> = record
            .chain
            .frozen
            .iter()
            .chain(record.chain.live.iter())
            .collect();
        let Some(at) = chain.iter().position(|layer| *layer == missing) else {
            return false;
        };
        let root = &self.shared.layers_root;
        chain[at..].iter().all(|layer| {
            let any = AnyLayer::Disk((*layer).clone());
            // One that cannot be looked for is taken as made: never let go of
            // as never made for a failure to find it.
            !LayerStore::exists(root, layer.as_str()).unwrap_or(true)
                && !segments.iter().any(|segment| segment.layer() == Some(&any))
        })
    }

    /// Lets `volume` go as it is, its chain naming `missing`, a layer no
    /// storage server made (see [`Self::never_made`]): the layer below it
    /// that this server wrote, if it has one (a log of its own here, or
    /// places the pool holds for it by this worker), is made whole from what
    /// it wrote, in its copy or in the pool; the layers below that are not
    /// read; and the volume is told dropped.
    fn drop_as_it_is(
        &self,
        volume: &VolumeName,
        record: &super::cluster::Volume,
        segments: &[Segment],
        missing: &LayerName,
        letting: &LettingGo<'_>,
    ) -> Result<(), EngineError> {
        let root = &self.shared.layers_root;
        let here = &self.shared.pools.node;
        let below = record
            .chain
            .frozen
            .iter()
            .take_while(|layer| *layer != missing);
        let mut own = None;
        for layer in below.collect::<Vec<_>>().into_iter().rev() {
            let any = AnyLayer::Disk(layer.clone());
            let held_here = segments.iter().any(|segment| {
                matches!(&segment.usage, Use::Held { by, layer: held } if by == here && *held == any)
            });
            let written_here = matches!(
                LayerStore::own_log_from(root, layer.as_str())?,
                Some(Some(_))
            );
            let anything = LayerStore::exists(root, layer.as_str())?
                || segments.iter().any(|segment| segment.layer() == Some(&any));
            if held_here || written_here {
                own = Some(layer.clone());
                break;
            }
            if anything {
                break;
            }
        }
        tracing::warn!(%volume, layer = %missing, own = ?own, "a volume whose chain names a layer no storage server made is let go as it is: what this server wrote of it is made whole, and the layer nobody made is not asked for; the disk opens nowhere until that layer is recorded empty: `virtax-control layers --not-whole` lists it, and `virtax-control empty` records it whole once no worker holds the disk");
        if let Some(own) = own {
            let layer = self.frozen_layer(&own, segments, None, false)?;
            self.give_up_unused(&[layer])?;
        }
        self.tell_dropped(volume, letting)?;
        self.shared.may_drop();
        Ok(())
    }

    /// Which of `chain`'s frozen layers this storage server was writing as
    /// the volume's live layer when it stopped, when the record has frozen it
    /// since: the last layer of the chain that this worker keeps a log of
    /// its own of, if that one is a frozen layer of the record, was never
    /// frozen here (no `frozen` record: this server never told Frozen of
    /// it), is not whole in the pool, and every segment of its log from where
    /// this worker began writing it was written here. A layer after it was
    /// only named: nothing was ever written to it. Only this worker's own
    /// disk says which, and the pool is asked only of a layer it wrote.
    fn was_writing(
        &self,
        chain: &super::cluster::Chain,
        segments: &[Segment],
    ) -> Result<Option<usize>, EngineError> {
        let root = &self.shared.layers_root;
        if let Some(live) = &chain.live
            && LayerStore::exists(root, live.as_str())?
        {
            return Ok(None);
        }
        for (at, name) in chain.frozen.iter().enumerate().rev() {
            let from = match LayerStore::own_log_from(root, name.as_str())? {
                None => continue,
                Some(None) => return Ok(None),
                Some(Some(from)) => from,
            };
            let dir = LayerStore::dir_of(root, name.as_str());
            if super::layer::recorded_frozen_at(&dir, name.as_str())?.is_some() {
                return Ok(None);
            }
            let any = AnyLayer::Disk(name.clone());
            let found = self.shared.find_all(&any, segments)?;
            // What lies before `from` is a take-over's source's; from there on
            // a segment written by another worker means this copy is not the
            // last of the layer (one that came back after a give-up, as a
            // removal a power loss undid).
            let here = self.shared.pools.node.as_str();
            let first = u32::try_from(from / self.shared.segment).unwrap_or(u32::MAX);
            let ours = found
                .log_writers
                .range(first..)
                .all(|(_, by)| by.as_str() == here);
            return Ok((found.map.is_empty() && ours).then_some(at));
        }
        Ok(None)
    }

    /// Whether this worker's disk has `chain`'s live layer as the one that
    /// wrote it last: a log of its own, and every segment of the log from
    /// where its own began written by this worker.
    fn wrote_live_here(
        &self,
        chain: &super::cluster::Chain,
        segments: &[Segment],
    ) -> Result<bool, EngineError> {
        let Some(live) = &chain.live else {
            return Ok(false);
        };
        let Some(Some(from)) = LayerStore::own_log_from(&self.shared.layers_root, live.as_str())?
        else {
            return Ok(false);
        };
        let found = self
            .shared
            .find_all(&AnyLayer::Disk(live.clone()), segments)?;
        let here = self.shared.pools.node.as_str();
        let first = u32::try_from(from / self.shared.segment).unwrap_or(u32::MAX);
        Ok(found
            .log_writers
            .range(first..)
            .all(|(_, by)| by.as_str() == here))
    }

    /// The layers a freeze here made of `live`, each of the one before, in
    /// order, that the record does not name yet. Refused when two layers
    /// here say they follow one: which a freeze made is not known.
    fn made_by_freezes_here(
        &self,
        live: &LayerName,
        chain: &super::cluster::Chain,
    ) -> Result<Vec<LayerName>, EngineError> {
        let root = &self.shared.layers_root;
        let mut followed: Vec<LayerName> = Vec::new();
        let mut at = live.clone();
        loop {
            // The dirs that could not be read are read again before the
            // table is asked: a link one of them holds now is in it.
            self.shared.followers.read_unread_again(root);
            let next = match self.shared.followers.followed_by(&at)?.as_slice() {
                // "Nothing follows it" only while every link here is known:
                // a layer a freeze here made of it may be in a dir that
                // cannot be read.
                [] => match self.shared.followers.all_known() {
                    Ok(()) => break,
                    Err((dir, why)) => {
                        return Err(EngineError::Unread(format!(
                            "{} on this worker's disk cannot be read ({why}): it may hold the layer a freeze here made of layer {at}, which the cluster did not hear of, so no disk this worker had open with layer {at} is opened again here until it reads; it is tried again at each open, and nothing in it is touched",
                            dir.display()
                        )));
                    }
                },
                [next] => next.clone(),
                [first, second, ..] => {
                    tracing::error!(layer = %at, %first, %second, "two layers on this worker's disk say they follow one layer: which a freeze here made is not known, and the disk is not opened");
                    return Err(EngineError::Invalid(format!(
                        "layers {first} and {second} on this worker's disk both say they follow layer {at}: which a freeze here made is not known, so the disk is not opened"
                    )));
                }
            };
            if next == *live
                || chain.frozen.contains(&next)
                || followed.contains(&next)
                || !LayerStore::exists(root, next.as_str())?
            {
                break;
            }
            followed.push(next.clone());
            at = next;
        }
        Ok(followed)
    }

    /// Whether layer `name`, which the volume's record has live, is whole in
    /// the pool from a map this worker wrote: this worker froze it, and the
    /// cluster did not hear so.
    fn froze_here(&self, name: &LayerName, segments: &[Segment]) -> Result<bool, EngineError> {
        // Only who wrote its map is read: a checkpoint slot with two places
        // is its writer's to settle as it opens the layer, not refused here.
        let any = AnyLayer::Disk(name.clone());
        let found = self.shared.find_all(&any, segments)?;
        found.refuse_overwritten(&any)?;
        let here = self.shared.pools.node.as_str();
        Ok(!found.map_writers.is_empty()
            && found.map_writers.values().all(|by| by.as_str() == here))
    }

    pub(super) fn fresh_layer(&self, name: &LayerName) -> Result<Arc<Layer>, EngineError> {
        let layer = self.fresh(name)?;
        layer.began_here();
        Ok(layer)
    }

    pub(super) fn keep(&self, layer: &Arc<Layer>) {
        self.remember(layer);
    }

    fn fresh(&self, name: &LayerName) -> Result<Arc<Layer>, EngineError> {
        self.shared.refuse_unread_store(name.as_str())?;
        let store = LayerStore::open(
            &self.shared.layers_root,
            name.as_str(),
            self.shared.segment,
            self.shared.chunk,
            Opening::Fresh { local_from: 0 },
            self.shared.writer()?,
        )?
        .ok_or(EngineError::Stopped)?;
        Ok(Self::new_live(name, store))
    }

    /// As [`Engine::fresh`], for the new live layer a freeze makes of
    /// `follows`, its link in its dir.
    fn fresh_following(
        &self,
        name: &LayerName,
        follows: &LayerName,
    ) -> Result<Arc<Layer>, EngineError> {
        self.shared.refuse_unread_store(name.as_str())?;
        let store = LayerStore::open_following(
            &self.shared.layers_root,
            name.as_str(),
            self.shared.segment,
            self.shared.chunk,
            self.shared.writer()?,
            follows.as_str(),
        )?
        .ok_or(EngineError::Stopped)?;
        Ok(Self::new_live(name, store))
    }

    fn new_live(name: &LayerName, store: Arc<LayerStore>) -> Arc<Layer> {
        let log = Log {
            end: BLOCK_U64,
            seq: 0,
            phase: Phase::Live,
            ends: BTreeMap::new(),
            dirty: BTreeMap::new(),
            pushed: BLOCK_U64,
            failure: None,
            dropped: false,
            released: false,
            held: false,
            quiet: false,
        };
        Layer::new(name.clone(), store, ExtentMap::default(), log)
    }

    /// Takes `layers` out of `volume`'s chain here, as the record has: each
    /// a frozen layer, whole in the pool and holding nothing, so that no read
    /// of the volume changes. A layer the chain does not name (taken out
    /// already, or never in it) is taken as done, so that an order given
    /// again after a restart is answered the same. Refused, with nothing
    /// changed, when one the chain names is its live layer, is not whole yet
    /// or holds anything. A follow whose frozen layers name one is let go of,
    /// to be made again from the record at the next follow, and a pinned
    /// copy of one is let go of (unpinned), as nothing of it is to keep.
    /// Answers the layers taken out now.
    pub fn unchain(
        &self,
        volume: &VolumeName,
        layers: &[LayerName],
    ) -> Result<Vec<LayerName>, EngineError> {
        let mut out = Vec::new();
        // A pinned copy of a named layer is let go of too, once it is known
        // to hold nothing where it is open here.
        let pinned: Vec<LayerName> = layers
            .iter()
            .filter(|layer| self.is_pinned(layer))
            .cloned()
            .collect();
        // One not open here (after a restart, its pin kept on this disk) is
        // opened as its pin opens it, to be known; one that does not open
        // is not known to hold nothing, and the unchain is refused, its pin
        // kept: the worker names here every layer its view's chains do not.
        for name in &pinned {
            let layer = match self.known(name) {
                Some(layer) => layer,
                None => self.open_pinned(name).map_err(|why| {
                    EngineError::Invalid(format!(
                        "pinned layer {name} does not open here ({why}): it is not known to hold nothing, so it stays pinned and volume {volume}'s chain is left as it is"
                    ))
                })?,
            };
            if layer.phase() != Phase::Whole || !layer.holds_nothing() {
                return Err(EngineError::Invalid(format!(
                    "pinned layer {name} is not whole and empty here ({:?}, {} extents): it stays pinned and volume {volume}'s chain is left as it is",
                    layer.phase(),
                    layer.extents()
                )));
            }
        }
        if let Some(disk) = self.disk(volume) {
            let chain = disk.chain();
            if let Some(live) = &chain.live
                && layers.contains(&live.name)
            {
                return Err(EngineError::Invalid(format!(
                    "layer {} is volume {volume}'s live layer: it is not taken out of its chain",
                    live.name
                )));
            }
            for layer in chain
                .frozen
                .iter()
                .filter(|layer| layers.contains(&layer.name))
            {
                if layer.phase() != Phase::Whole || !layer.holds_nothing() {
                    return Err(EngineError::Invalid(format!(
                        "layer {} of volume {volume} is not whole and empty here ({:?}, {} extents): it is not taken out of its chain",
                        layer.name,
                        layer.phase(),
                        layer.extents()
                    )));
                }
                out.push(layer.name.clone());
            }
            if !out.is_empty() {
                let frozen: Vec<Arc<Layer>> = chain
                    .frozen
                    .iter()
                    .filter(|layer| !layers.contains(&layer.name))
                    .cloned()
                    .collect();
                disk.replace(Chain::new(chain.live.clone(), frozen));
                tracing::info!(%volume, layers = ?out, "empty frozen layers are taken out of a volume's chain, as the record has");
            }
        }
        if self.unfollow_chain(volume, layers) {
            tracing::info!(%volume, ?layers, "a follow naming layers the record took out of the volume's chain is let go of, to be made again from the record");
        }
        if !pinned.is_empty() {
            tracing::info!(%volume, layers = ?pinned, "pinned copies of empty layers the record took out of the volume's chain are let go of");
            self.unpin(&pinned.into_iter().map(AnyLayer::Disk).collect::<Vec<_>>());
        }
        Ok(out)
    }

    /// Freezes `volume`'s live layer into `live` as [`Engine::freeze`] does,
    /// but only if it was written since it was made (said by its own log,
    /// so the same after a restart of this program or on the worker the
    /// volume has just moved to). Else nothing is frozen: the live layer goes
    /// on as it is, told so, and a capture or a hibernation names the
    /// volume's layers as they are; for a volume with no frozen layer, none.
    /// A live layer frozen into `live` already is told frozen again.
    pub fn freeze_if_written(
        &self,
        volume: &VolumeName,
        live: LayerName,
    ) -> Result<(), EngineError> {
        let disk = self
            .disk(volume)
            .ok_or_else(|| EngineError::NotWarm(volume.clone()))?;
        let chain = disk.chain();
        let Some(old) = chain.live.clone() else {
            return Err(EngineError::NoLiveLayer(volume.clone()));
        };
        if old.is_released() || old.name == live || old.written() {
            return self.freeze(volume, live);
        }
        tracing::info!(%volume, live = %old.name, "a volume's live layer was not written since it was made: it is not frozen, and goes on as it is");
        self.shared.tell(Told::Unwritten {
            volume: volume.clone(),
            live: old.name.clone(),
            top: chain.frozen.last().map(|layer| layer.name.clone()),
        });
        Ok(())
    }

    pub fn freeze(&self, volume: &VolumeName, live: LayerName) -> Result<(), EngineError> {
        let _opening = self.forgetting.read().map_err(|_| EngineError::Stopped)?;
        let disk = self
            .disk(volume)
            .ok_or_else(|| EngineError::NotWarm(volume.clone()))?;
        let chain = disk.chain();
        let Some(old) = chain.live.clone() else {
            return Err(EngineError::NoLiveLayer(volume.clone()));
        };
        if old.is_released() {
            return Err(EngineError::Invalid(format!(
                "the live layer {} of volume {volume} is let go for a switch: it is taken back or given up, never frozen",
                old.name
            )));
        }
        if old.name == live {
            self.shared.tell(Told::Frozen {
                volume: volume.clone(),
                live,
                top: chain.frozen.last().map(|layer| layer.name.clone()),
            });
            return Ok(());
        }
        if self.known(&live).is_some() || chain.frozen.iter().any(|layer| layer.name == live) {
            return Err(EngineError::Invalid(format!(
                "layer {live} is already a layer on this worker and cannot be a new live layer"
            )));
        }
        // Which layer the new one follows, on its own disk, so that a restart
        // goes on in it whatever the cluster heard of this freeze: written in
        // its dir before its record, whose syncs make the file's place safe.
        let fresh = match self.fresh_following(&live, &old.name) {
            Ok(fresh) => fresh,
            Err(error) => {
                // Its link goes first: a dir that is left never says it
                // follows the layer.
                let dir = LayerStore::dir_of(&self.shared.layers_root, live.as_str());
                if let Err(left) = super::store::remove_link(&dir) {
                    tracing::error!(layer = %live, %left, "the link of the new live layer of a freeze that could not make it was not removed");
                }
                crate::durable::dir_removed(&dir);
                if let Err(left) = remove_dir(&dir, &live) {
                    tracing::warn!(layer = %live, %left, "the new live layer of a freeze that could not make it was not removed from this worker's disk");
                }
                return Err(error);
            }
        };
        fresh.began_here();
        super::layer::follows(&self.shared.followers, &fresh, &old.name);
        let started = Instant::now();
        // Sealed first: the guest's writes wait while where the layer ends
        // is made safe, before anything of the freeze is told.
        let end = old.seal();
        let (pushed, _) = old.pushed_and_end();
        // With the push at the end already, the pool holds it: nothing more
        // is made safe on the hold, and the record of where the layer ends
        // is written after the freeze is told.
        let behind = pushed < end;
        let attempt = super::layer::freeze_begun(&old);
        if let Err(why) = match behind {
            true => self.make_end_safe(&old, end, attempt),
            false => Ok(()),
        } {
            // A record a slow disk writes after the refusal is taken away
            // once it is written: off the hold.
            let refused = Arc::clone(&old);
            self.shared
                .spawn(format!("virtax-unfrozen-{}", old.name), move || {
                    super::layer::not_frozen(&refused, attempt);
                });
            old.unseal();
            // Its record of what it follows goes first: a dir that is left
            // never says it follows the layer.
            match super::store::remove_link(fresh.store.dir()) {
                Ok(()) => self.shared.followers.remove(&old.name, &fresh.name),
                Err(error) => {
                    tracing::error!(layer = %fresh.name, %error, "the record of what the new live layer of a refused freeze follows was not removed");
                }
            }
            crate::durable::dir_removed(fresh.store.dir());
            if let Err(error) = remove_layer_dir(&fresh) {
                tracing::warn!(layer = %fresh.name, %error, "the new live layer of a refused freeze was not removed from this worker's disk");
            }
            tracing::error!(%volume, layer = %old.name, end, pushed, why, "a freeze is refused: where the live layer ends was made safe neither on this worker's disk nor in the pool; the layer takes writes on");
            return Err(EngineError::Invalid(format!(
                "the freeze of volume {volume} is refused: where its live layer {} ends was made safe neither on this worker's disk nor in the pool ({why}); it takes writes on",
                old.name
            )));
        }
        let mut frozen = chain.frozen.clone();
        frozen.push(Arc::clone(&old));
        disk.replace(Chain::new(Some(Arc::clone(&fresh)), frozen));
        let took = started.elapsed();
        self.remember(&fresh);
        self.start_pushing(&fresh);
        tracing::info!(%volume, frozen = %old.name, live = %live, end, pushed, ?took, "a volume's live layer is frozen");
        self.shared.tell(Told::Frozen {
            volume: volume.clone(),
            live,
            top: Some(old.name.clone()),
        });
        old.sealed();
        // The copy is synced from now, alongside the push of what is left of
        // the log: its Whole does not wait for it, and its record of being
        // safe follows the last sync (see `made_safe_behind`).
        {
            let syncing = Arc::clone(&old);
            let linked = Arc::clone(&fresh);
            self.shared
                .spawn(format!("virtax-sync-{}", old.name), move || {
                    // The new layer's link first: its push waits for it.
                    crate::durable::start_waits(&linked.store.dir().join(super::layer::FOLLOWS));
                    // A link whose sync fails is tried again by its push,
                    // which waits for it.
                    let _ = linked.make_follows_safe();
                    // Off the hold: the record still says the copy is this
                    // build's, which the next open holds to `safe`.
                    if !behind
                        && let Err(error) = super::layer::frozen_at(&syncing, end, attempt)
                    {
                        tracing::warn!(layer = %syncing.name, %error, "where a frozen layer ends was not recorded on this worker's disk; the pool holds it");
                    }
                    // The frozen layer's own link before its log: a layer frozen
                    // soon after a freeze made it may not have its link safe
                    // yet, and its log on the disk without it would be found
                    // by nothing.
                    // The copy is made safe behind its Whole (see
                    // `made_safe_behind`); what the pool did not have of it
                    // was made safe on the hold (see `make_end_safe`).
                });
        }
        Ok(())
    }

    /// Makes where sealed layer `old` ends, `end`, safe before its freeze
    /// is told, so that a power loss never leaves it told whole short of it
    /// (one that took what the push had not reached leaves it never whole):
    /// recorded on this worker's disk, waited for at most FREEZE_RECORD_WAITS,
    /// or else in the pool, the push waited for at most FREEZE_PUSH_WAITS.
    /// Why neither was done, if not. The freeze is the machine's hold, so
    /// both waits are bounded: a hung disk refuses the freeze.
    fn make_end_safe(&self, old: &Arc<Layer>, end: u64, attempt: u64) -> Result<(), String> {
        let (done, recorded) = std::sync::mpsc::channel();
        let recording = Arc::clone(old);
        // What the pool does not have yet of the layer is made safe in the
        // copy before its end is recorded: a power loss then leaves a copy
        // that reaches the end recorded, and the layer still becomes whole.
        // The layer's own link first, as for anything of it. The live log's
        // filled segments are synced as they fill and written back as they
        // are written, so this is at most the segment the log ends in.
        let from = old.store.ordinal(old.pushed_and_end().0);
        let spawned = self
            .shared
            .spawn(format!("virtax-end-{}", old.name), move || {
                let made = match recording.make_follows_safe() {
                    false => Err("the record of the layer it follows was not made safe".to_owned()),
                    true => recording
                        .sync_from(from)
                        .map_err(|error| format!("its unpushed tail was not synced: {error}"))
                        .and_then(|()| {
                            super::layer::frozen_at(&recording, end, attempt)
                                .map_err(|error| error.to_string())
                        }),
                };
                let _ = done.send(made);
            });
        let why = match spawned {
            false => "its record could not be begun".to_owned(),
            true => match recorded.recv_timeout(FREEZE_RECORD_WAITS) {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(error)) => error,
                Err(_) => format!(
                    "its record was not on the disk within {} s",
                    FREEZE_RECORD_WAITS.as_secs()
                ),
            },
        };
        tracing::warn!(layer = %old.name, end, why, "where a frozen layer ends was not recorded on this worker's disk; the freeze waits for the pool to have it");
        match old.wait_pushed(end, FREEZE_PUSH_WAITS) {
            true => Ok(()),
            false => Err(format!(
                "{why}, and the pool did not have it within {} s",
                FREEZE_PUSH_WAITS.as_secs()
            )),
        }
    }

    /// Freezes `volume`'s live layer, written or not, for as long as the
    /// cluster's record has it among the volume's frozen layers, into the
    /// layer that follows it there: a capture or a hibernation agreed while
    /// this worker was behind or its program was down froze it in the record
    /// and not here. Each layer frozen so is made whole in the pool, empty as
    /// it may be, before the volume is let go; given up as it is, the record
    /// would name a frozen layer that is nowhere whole, and the volume could
    /// never be opened again. The record is asked again at every turn, since
    /// a capture can be agreed while a freeze is under way (a machine whose
    /// command ended is let go here before its stop is reported).
    ///
    /// What is left is the instant between the last answer and the give-up
    /// itself, which nothing on this worker can close: a freeze agreed in it
    /// leaves an empty frozen layer, with no place in the pool, that is not
    /// whole. `virtax-control layers --not-whole` lists it, and `virtax-control
    /// empty` records it whole once the volume's Dropped has cleared what
    /// this worker held of it.
    fn freeze_as_recorded(&self, volume: &VolumeName) -> Result<(), EngineError> {
        loop {
            let record = match self.shared.cluster.volume(volume) {
                Ok((record, _)) => record,
                Err(Asking::No(_)) => return Ok(()),
                Err(Asking::Unanswered(why)) => return Err(EngineError::Unanswered(why)),
            };
            let Some(live) = self.disk(volume).and_then(|disk| disk.chain().live.clone()) else {
                return Ok(());
            };
            let Some(at) = record
                .chain
                .frozen
                .iter()
                .position(|frozen| *frozen == live.name)
            else {
                return Ok(());
            };
            let Some(next) = record
                .chain
                .frozen
                .get(at + 1)
                .or(record.chain.live.as_ref())
                .cloned()
            else {
                return Ok(());
            };
            tracing::warn!(%volume, frozen = %live.name, live = %next, written = live.written(), "the cluster's record has frozen the volume's live layer and this worker had not: it is frozen here and made whole before the volume is let go");
            self.freeze(volume, next)?;
        }
    }

    pub fn grow(&self, volume: &VolumeName, size: u64) -> Result<bool, EngineError> {
        let Some(disk) = self.disk(volume) else {
            return Ok(false);
        };
        match disk.grow(size) {
            Ok(from) if from < size => {
                tracing::info!(%volume, from, to = size, "the volume grew");
                Ok(true)
            }
            Ok(_) => Ok(false),
            Err(from) => Err(EngineError::Invalid(format!(
                "volume {volume} is {from} bytes and does not shrink to {size}"
            ))),
        }
    }

    /// Drops `volume` for a stop of its machine: see [`Self::drop_volume_for`].
    pub fn drop_volume(&self, volume: &VolumeName) -> Result<(), EngineError> {
        self.drop_volume_for(volume, DropFor::Stop)
    }

    /// Freezes what `volume` holds whole into the pool and lets it go. A
    /// volume this server does not serve, its live layer not in its store,
    /// is let go without opening it for a removal of its machine, and
    /// refused for anything else, whether KnownStore refused it before or
    /// it would refuse it now: the worker keeps such a disk held.
    pub fn drop_volume_for(
        &self,
        volume: &VolumeName,
        dropping: DropFor,
    ) -> Result<(), EngineError> {
        let letting = self.letting_go_of(volume);
        let started = Instant::now();
        // Not open here: a slot left by a warm or a take-over that did not
        // open goes with the drop (a warm below makes its own again).
        if self.disk(volume).is_none() {
            self.forget_empty_slot(volume);
        }
        if self.disk(volume).is_none() && self.is_followed(volume) {
            tracing::info!(%volume, "a volume this worker only follows is let go as it is: it is not opened here and nothing of it is frozen here; its follow is left to the worker");
            self.tell_dropped(volume, &letting)?;
            return Ok(());
        }
        if self.disk(volume).is_none() {
            let (record, segments) = match self.shared.cluster.volume(volume) {
                Ok(found) => found,
                Err(Asking::No(_)) => {
                    self.tell_dropped(volume, &letting)?;
                    return Ok(());
                }
                Err(Asking::Unanswered(why)) => return Err(EngineError::Unanswered(why)),
            };
            // A layer a freeze here made of it, which the cluster did not hear
            // of, holds writes: the disk is opened and let go as it is below.
            if let Some(live) = &record.chain.live
                && (record.open.as_ref() != Some(&self.shared.pools.node)
                    || self.made_by_freezes_here(live, &record.chain)?.is_empty())
                && self.froze_here(live, &segments)?
            {
                let fresh = fresh_live(volume);
                tracing::warn!(%volume, layer = %live, %fresh, "this worker froze the volume's live layer and the cluster did not hear of it; it is told again");
                self.shared.tell(Told::Frozen {
                    volume: volume.clone(),
                    live: fresh,
                    top: Some(live.clone()),
                });
                self.tell_dropped(volume, &letting)?;
                return Ok(());
            }
            if let Some(identity) = self.shared.identity.get() {
                let marked = || {
                    record
                        .chain
                        .live
                        .clone()
                        .filter(|live| identity.is_behind(live))
                };
                let not_served = match marked() {
                    Some(live) => Some(live),
                    None => {
                        self.shared.between_store_reads(identity);
                        let refused = match dropping {
                            DropFor::Stop => {
                                self.refuse_unless_held(identity, volume, &record, &segments)?
                            }
                            DropFor::Removal => {
                                self.not_served_here(identity, &record, &segments)?
                            }
                        };
                        // A KnownStore between the two looks marks the layer
                        // before the store is no longer new: read again.
                        refused.or_else(marked)
                    }
                };
                match (dropping, not_served) {
                    (DropFor::Removal, Some(live)) => {
                        tracing::info!(%volume, layer = %live, "a volume not served here, its live layer not in this store, is dropped without opening it: its machine is removed");
                        self.tell_dropped(volume, &letting)?;
                        return Ok(());
                    }
                    (DropFor::Stop, Some(live)) => {
                        tracing::warn!(%volume, layer = %live, "a Drop not for a removal of a volume not served here is refused: the disk stays held on this worker until its machine is removed");
                        self.shared.tell(Told::Behind {
                            volume: volume.clone(),
                            live: live.clone(),
                            why: None,
                        });
                        return Err(EngineError::Behind {
                            volume: volume.clone(),
                            layer: live,
                        });
                    }
                    (_, None) => {}
                }
            }
            let open_here = record.open.as_ref() == Some(&self.shared.pools.node);
            let left_here = record
                .chain
                .frozen
                .iter()
                .chain(&record.chain.live)
                .any(|layer| {
                    LayerStore::exists(&self.shared.layers_root, layer.as_str()).unwrap_or(true)
                });
            if !open_here || !left_here {
                if left_here {
                    tracing::info!(%volume, open = ?record.open, "a volume that is not open here is let go without opening it again");
                }
                self.tell_dropped(volume, &letting)?;
                return Ok(());
            }
            // The let-go's own warm: its mark is not an overtaking.
            match self.warm_as(volume, false, false) {
                Ok(_) => {}
                // A layer the record named that no storage server ever made
                // keeps the disk from opening: it is let go as it is, with
                // what this server wrote of it made whole, and the layer
                // nobody made is not asked for (an operator may record it
                // empty). Anything else that keeps it from opening is refused
                // as before.
                Err(EngineError::NotWhole(AnyLayer::Disk(missing)))
                    if self.never_made(&record, &segments, &missing) =>
                {
                    return self.drop_as_it_is(volume, &record, &segments, &missing, &letting);
                }
                Err(error) => return Err(error),
            }
        }
        // A layer lost here (a part of its copy failed a sync and no longer
        // reads as written, or the note of such parts could not be made
        // safe) can be made whole nowhere: at its machine's removal the copy
        // is given up as it is, as what the pool lacks of it was lost with
        // it. Whatever the drop is for, it is answered as refused, the volume
        // behind, so that the worker lets the disk go only once the record
        // marks it lost; for anything but a removal the volume stays here.
        if let Some((live, lost, why)) = self.disk(volume).and_then(|disk| {
            let chain = disk.chain();
            let live = chain.live.as_ref()?.name.clone();
            chain.top_down().find_map(|layer| {
                layer
                    .lost()
                    .map(|why| (live.clone(), layer.name.clone(), why.to_owned()))
            })
        }) {
            // Said by the drop itself, whatever it is for: a loss found while
            // this drop held the volume's slot is told by nothing else once
            // the slot is gone.
            self.say_served_no_longer(volume, &live, &lost, &why);
            if dropping == DropFor::Removal {
                tracing::warn!(%volume, layer = %lost, %why, "a volume with a layer lost here is dropped for its machine's removal: its copy is given up as it is, never frozen, and the drop is refused until the record marks the disk lost");
                self.give_up_here(volume)?;
            }
            return Err(EngineError::Behind {
                volume: volume.clone(),
                layer: live,
            });
        }
        if self
            .disk(volume)
            .and_then(|disk| disk.chain().live.clone())
            .is_some_and(|live| live.is_released())
        {
            tracing::warn!(%volume, "a volume let go for a switch is dropped: its live layer is given up as it is, never frozen, as another worker may write it now");
            // Its give-up is a let-go of its own, told by it.
            letting.end();
            return self.give_up_volume(volume);
        }
        self.freeze_as_recorded(volume)?;
        if let Some(disk) = self.disk(volume)
            && let Some(live) = disk.chain().live.clone()
            && live.written()
        {
            self.freeze(volume, fresh_live(volume))?;
        }
        self.freeze_as_recorded(volume)?;
        let slot = self
            .volumes
            .lock()
            .map_err(|_| EngineError::Stopped)?
            .remove(volume);
        let disk = slot.and_then(|slot| slot.lock().ok()?.take());
        if let Some(disk) = disk {
            disk.log_chunks();
            let chain = disk.chain();
            let layers: Vec<Arc<Layer>> = chain
                .live
                .iter()
                .chain(chain.frozen.iter().rev())
                .cloned()
                .collect();
            self.give_up_unused(&layers)?;
            self.whole_again_before_letting_go(volume, &layers);
        }
        tracing::info!(%volume, took_ms = started.elapsed().as_millis(), "a volume is dropped from this worker");
        self.tell_dropped(volume, &letting)?;
        // Its layers are no longer used here: their directories may go.
        self.shared.may_drop();
        Ok(())
    }

    /// Waits until no segment of `layers` given back is kept for a put
    /// still on its way (see `Shared::keep_for_later`), handing each back to
    /// the cluster as its put lands, every 20 ms until `until`; past it,
    /// fails, and the caller tells nothing. A volume told dropped or let go
    /// has its places let go of by the cluster: a place whose put, or whose
    /// give-back's delete, could still land would be let go of under it,
    /// and granted to another holder that put or delete could then write
    /// over. So they are told only after this.
    pub(super) fn kept_handed_back(
        &self,
        volume: &VolumeName,
        layers: &[AnyLayer],
        until: Instant,
    ) -> Result<(), EngineError> {
        match self.shared.kept_handed_back(layers, until) {
            Ok(()) => Ok(()),
            // Stopped: nothing is told, and the wait does not hold the stop.
            Err(super::shared::KeptWait::Stopped) => Err(EngineError::Stopped),
            Err(super::shared::KeptWait::Late) => Err(EngineError::Invalid(format!(
                "volume {volume}: a segment of its layers given back is still kept for a put on its way; it is not told let go of"
            ))),
        }
    }

    /// Tells `volume` dropped once none of its layers' give-backs is kept
    /// for a put still on its way (see [`Self::kept_handed_back`]), within
    /// the shared bound: its layers are those of its record, the places the
    /// cluster lets go of.
    fn tell_dropped(
        &self,
        volume: &VolumeName,
        letting: &LettingGo<'_>,
    ) -> Result<(), EngineError> {
        letting.end();
        let layers: Vec<AnyLayer> = match self.shared.cluster.volume(volume) {
            Ok((record, _)) => record
                .chain
                .frozen
                .iter()
                .chain(&record.chain.live)
                .cloned()
                .map(AnyLayer::Disk)
                .collect(),
            Err(Asking::No(_)) => Vec::new(),
            Err(Asking::Unanswered(why)) => return Err(EngineError::Unanswered(why)),
        };
        let within = Duration::from_millis(
            self.shared
                .kept_waits_most_ms
                .load(std::sync::atomic::Ordering::Acquire),
        );
        self.kept_handed_back(volume, &layers, Instant::now() + within)?;
        self.shared.tell(Told::Dropped(volume.clone()));
        Ok(())
    }

    /// Hands back, for a test, what was kept for a put and has landed since,
    /// as a tell does: whether anything was.
    #[cfg(feature = "testing")]
    pub fn give_back_kept(&self) -> bool {
        self.shared.give_back_later()
    }

    /// Shortens, for a test, how long a drop waits for its layers' kept
    /// give-backs (see [`Self::tell_dropped`]).
    #[cfg(feature = "testing")]
    pub fn kept_waits_most(&self, within: Duration) {
        self.shared.kept_waits_most_ms.store(
            within.as_millis() as u64,
            std::sync::atomic::Ordering::Release,
        );
    }

    pub(super) fn forgetting(&self) -> std::sync::RwLockWriteGuard<'_, ()> {
        let forgetting = self
            .forgetting
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.forgot
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        forgetting
    }

    /// Asks the worker for `volume`, and then takes the opening lock for
    /// reading. The question can wait long, as long as a just-started
    /// worker's view takes to catch up, so no lock of the engine is held
    /// across it: a forget or a drop waiting for the lock meanwhile would
    /// hold up every order queued behind it, the report the view waits for
    /// among them. A forget, give-up or drop that took the lock between the
    /// answer and the lock may have removed from this worker a layer the
    /// answer names: the volume is then asked for again.
    pub(super) fn volume_then_opening(
        &self,
        volume: &VolumeName,
    ) -> Result<(Answered, std::sync::RwLockReadGuard<'_, ()>), EngineError> {
        loop {
            let seen = self.forgot.load(std::sync::atomic::Ordering::SeqCst);
            let answer = self.shared.cluster.volume(volume)?;
            let opening = self.forgetting.read().map_err(|_| EngineError::Stopped)?;
            if self.forgot.load(std::sync::atomic::Ordering::SeqCst) == seen {
                return Ok((answer, opening));
            }
            drop(opening);
            tracing::info!(%volume, "layers were forgotten here while the volume was asked for: it is asked for again");
        }
    }

    pub(super) fn open_layers(&self) -> Vec<Arc<Layer>> {
        let mut open: Vec<Arc<Layer>> = self
            .layers
            .lock()
            .map(|layers| layers.values().cloned().collect())
            .unwrap_or_default();
        if let Ok(pushing) = self.pushing.lock() {
            open.extend(pushing.iter().cloned());
        }
        open.sort_by(|a, b| a.name.cmp(&b.name));
        open.dedup_by(|a, b| a.name == b.name);
        open
    }

    pub(super) fn layers_in_use(&self) -> BTreeSet<LayerName> {
        let slots: Vec<Slot> = self
            .volumes
            .lock()
            .map(|volumes| volumes.values().cloned().collect())
            .unwrap_or_default();
        let mut used: BTreeSet<LayerName> = slots
            .iter()
            .filter_map(|slot| slot.lock().ok()?.clone())
            .flat_map(|disk| {
                let chain = disk.chain();
                chain
                    .live
                    .iter()
                    .chain(&chain.frozen)
                    .map(|layer| layer.name.clone())
                    .collect::<Vec<_>>()
            })
            .collect();
        used.extend(self.followed_layers());
        used.extend(self.pins.pinned());
        used
    }

    /// Gives up each of `layers` that no volume here uses, once it is in the
    /// pool. Which are used is decided, and they are given up, with the
    /// engine's opening lock held for writing: no warm or follow opens a
    /// layer meanwhile, so none finds a layer of its own half removed from
    /// this worker's disk, or keeps one given up from under it.
    fn give_up_unused(&self, layers: &[Arc<Layer>]) -> Result<(), EngineError> {
        for layer in layers {
            self.settle_to_give_up(layer)?;
        }
        let given_up = {
            let _closing = self.forgetting();
            let used = self.layers_in_use();
            let mut given_up = Vec::new();
            for layer in layers {
                if !used.contains(&layer.name) {
                    given_up.push((Arc::clone(layer), self.give_up(layer)?));
                }
            }
            given_up
        };
        // With the opening lock let go: no warm or follow of any volume
        // here waits for a push of a layer given up to end.
        let until = Instant::now() + STOP_WAITS_MOST;
        for (layer, aside) in given_up {
            gone_from_here(&layer, aside, until);
        }
        Ok(())
    }

    fn settle_to_give_up(&self, layer: &Arc<Layer>) -> Result<(), EngineError> {
        let started = Instant::now();
        // A lost layer is made whole nowhere: nothing of it is waited for.
        while layer.lost().is_none() && !layer.settled(Instant::now() + Duration::from_secs(1)) {
            if self.shared.is_stopped() {
                return Err(EngineError::Stopped);
            }
            if started.elapsed() > Duration::from_secs(10)
                && let Some(failure) = layer.failure()
            {
                tracing::warn!(layer = %layer.name, %failure, "a dropped volume's layer is not in the pool yet");
            }
        }
        Ok(())
    }

    /// Gives `layer` up here, the opening lock held: its dir set aside (or
    /// removed where it is), answered, to be deleted once its pushes end.
    fn give_up(&self, layer: &Arc<Layer>) -> Result<Option<std::path::PathBuf>, EngineError> {
        let started = Instant::now();
        self.settle_to_give_up(layer)?;
        layer.dropped();
        layer.store.fetches_ended();
        if let Ok(mut layers) = self.layers.lock() {
            layers.remove(&layer.name);
        }
        if let Ok(mut pushing) = self.pushing.lock() {
            pushing.retain(|held| !Arc::ptr_eq(held, layer));
        }
        let aside = self.set_dir_aside(layer);
        if aside.is_none() {
            remove_layer_dir(layer)?;
        }
        tracing::info!(layer = %layer.name, took = ?started.elapsed(), "a layer is in the pool and given up here");
        Ok(aside)
    }

    /// Every layer this worker keeps or is putting into the pool. The saves
    /// and keeps under way are read before what is on this worker's disk, so
    /// a layer whose first place was asked for before the call is among them.
    pub fn in_hand(&self) -> Result<Vec<AnyLayer>, EngineError> {
        self.tell_in_hand(|layers| layers)
    }

    /// Hands [`Engine::in_hand`] to `tell` while no save or keep can begin,
    /// so that a layer missing from it asks for its first place only after
    /// `tell` has returned.
    /// A keep of `point`'s state is ordered: until [`Self::keep_ended`], the
    /// state is told kept here.
    pub fn keep_ordered(&self, point: &PointId) {
        *self
            .keeps_ordered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(point.clone())
            .or_default() += 1;
    }

    /// A keep of `point`'s state ordered before has ended, kept or failed.
    pub fn keep_ended(&self, point: &PointId) {
        let mut ordered = self
            .keeps_ordered
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(count) = ordered.get_mut(point) {
            *count -= 1;
            if *count == 0 {
                ordered.remove(point);
            }
        }
    }

    pub fn tell_in_hand<T>(&self, tell: impl FnOnce(Vec<AnyLayer>) -> T) -> Result<T, EngineError> {
        let work = self.memory_work.lock().map_err(|_| EngineError::Stopped)?;
        let keeping = self.keeping.lock().map_err(|_| EngineError::Stopped)?;
        let mut layers: Vec<AnyLayer> = work.keys().cloned().map(AnyLayer::Memory).collect();
        layers.extend(keeping.keys().cloned().map(AnyLayer::State));
        layers.extend(
            self.keeps_ordered
                .lock()
                .map_err(|_| EngineError::Stopped)?
                .keys()
                .cloned()
                .map(AnyLayer::State),
        );
        layers.extend(self.local_layers()?.into_iter().map(AnyLayer::from));
        let mut seen = HashSet::new();
        layers.retain(|layer| seen.insert(layer.clone()));
        Ok(tell(layers))
    }

    pub fn local_layers(&self) -> Result<Vec<LocalLayer>, EngineError> {
        let mut local: Vec<LocalLayer> = kept_names(&self.shared.layers_root)?
            .into_iter()
            .map(|name| LocalLayer::Disk(LayerName::from(name)))
            .collect();
        let mut memory: Vec<String> = kept_names(&self.shared.memory_root)?;
        memory.dedup();
        local.extend(
            memory
                .into_iter()
                .filter_map(|name| MemoryLayerName::try_from(name).ok())
                .map(LocalLayer::Memory),
        );
        Ok(local)
    }

    pub fn forget(&self, layers: &[LocalLayer]) -> Result<Vec<Refused>, EngineError> {
        let forgetting = self.forgetting();
        let mut gone = Vec::new();
        let served = self.layers_in_use();
        let pushed: BTreeSet<LayerName> = self.left_to_push().into_iter().collect();
        let mut refused = Vec::new();
        for layer in layers {
            let by = match layer {
                LocalLayer::Disk(name) if self.is_pinned(name) => Some(InUse::Pinned),
                LocalLayer::Disk(name) if served.contains(name) => Some(InUse::Served),
                LocalLayer::Disk(name) if pushed.contains(name) => Some(InUse::Pushed),
                LocalLayer::Disk(name)
                    if self.shared.refuse_unread_store(name.as_str()).is_err() =>
                {
                    Some(InUse::Unread)
                }
                LocalLayer::Disk(name) => {
                    gone.extend(self.forget_disk(name)?);
                    None
                }
                LocalLayer::Memory(name) => self.forget_memory(name)?,
            };
            match by {
                Some(by) => {
                    tracing::info!(%layer, %by, "a layer the cluster has forgotten is still in use here");
                    refused.push(Refused {
                        layer: layer.clone(),
                        by,
                    });
                }
                None => {
                    tracing::info!(%layer, "a layer the cluster has forgotten is forgotten here")
                }
            }
        }
        // With the opening lock let go: no warm or follow of any volume
        // here waits for a push of a layer forgotten to end.
        drop(forgetting);
        let until = Instant::now() + STOP_WAITS_MOST;
        for (layer, aside) in gone {
            gone_from_here(&layer, aside, until);
        }
        Ok(refused)
    }

    /// Forgets layer `name` here, the opening lock held: a layer open here
    /// is answered with its dir set aside (or removed where it is), to be
    /// deleted once its pushes end, with the lock let go.
    fn forget_disk(&self, name: &LayerName) -> Result<Option<GivenUp>, EngineError> {
        let known = self
            .layers
            .lock()
            .map_err(|_| EngineError::Stopped)?
            .remove(name);
        let Some(layer) = known else {
            remove_dir(&self.shared.layers_root.join(escaped(name.as_str())), name)?;
            return Ok(None);
        };
        layer.dropped();
        layer.store.fetches_ended();
        if let Ok(mut pushing) = self.pushing.lock() {
            pushing.retain(|held| !Arc::ptr_eq(held, &layer));
        }
        let aside = self.set_dir_aside(&layer);
        if aside.is_none() {
            remove_layer_dir(&layer)?;
        }
        Ok(Some((layer, aside)))
    }

    pub fn write_out(&self) {
        let layers: Vec<Arc<Layer>> = self
            .layers
            .lock()
            .map(|layers| layers.values().cloned().collect())
            .unwrap_or_default();
        for layer in layers {
            // What a layer follows is safe before anything of it is: its log
            // written out here would else be on the disk with a link a power
            // loss tears, and nothing to find it.
            if !layer.make_follows_safe() {
                tracing::warn!(layer = %layer.name, "a layer was not written out to this worker's disk: the record of the layer it follows was not made safe");
                continue;
            }
            if let Err(error) = layer.sync() {
                tracing::warn!(layer = %layer.name, %error, "a layer was not written out to this worker's disk");
            }
        }
    }

    /// How many bytes of packed assets this engine keeps for the points
    /// taken on them, and the most it keeps on this host.
    pub fn packed_assets(&self) -> (u64, u64) {
        (self.seen_packed.held(), self.seen_packed.most())
    }

    /// How many times a copy of assets seen here was read whole for its
    /// hash: for a test.
    #[cfg(feature = "testing")]
    pub fn assets_hashed(&self) -> u64 {
        self.seen_here.hashed()
    }

    pub fn left_to_push(&self) -> Vec<LayerName> {
        self.pushing
            .lock()
            .map(|pushing| {
                pushing
                    .iter()
                    .filter(|layer| !layer.in_the_pool())
                    .map(|layer| layer.name.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn is_tight(&self) -> bool {
        self.tight.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Where every layer's log ends now: what a stop told now is to push.
    pub fn mark(&self) -> Marks {
        let pushing = self
            .pushing
            .lock()
            .map(|pushing| pushing.clone())
            .unwrap_or_default();
        Marks(
            pushing
                .into_iter()
                .map(|layer| {
                    let (_, end) = layer.pushed_and_end();
                    (layer, end)
                })
                .collect(),
        )
    }

    /// Every layer marked past its log's end, so that only a layer dropped
    /// since settles: for tests of what a dropped layer does to a stop.
    #[cfg(feature = "testing")]
    pub fn mark_past_the_end(&self) -> Marks {
        Marks(
            self.mark()
                .0
                .into_iter()
                .map(|(layer, _)| (layer, u64::MAX))
                .collect(),
        )
    }

    /// Waits at most `timeout` for every layer marked to be in the pool as
    /// far as its mark; what was written since is not waited for. Answers
    /// whether it is.
    pub fn settle_to(&self, marks: &Marks, timeout: Duration) -> bool {
        let until = Instant::now() + timeout;
        marks
            .0
            .iter()
            .all(|(layer, mark)| layer.settled_to(*mark, until))
    }

    /// As [`Self::push_then_stop`], pushing only as far as `marks`, then
    /// writing out what was written since, on this worker's disk.
    pub fn push_to_then_stop(&self, marks: &Marks, deadline: Duration) -> bool {
        let started = Instant::now();
        let pushed = self.settle_to(marks, deadline);
        self.write_out();
        match pushed {
            true => {
                tracing::info!(took = ?started.elapsed(), "what was written when the stop was told is in the pool; the engine stops")
            }
            false => tracing::warn!(
                ?deadline,
                "the engine stops with what was written when the stop was told not all in the pool; it is on this worker's disk and is pushed when opened here again"
            ),
        }
        // A thread left running is said by `Shared::join`, by name.
        let _ = self.stop();
        pushed
    }

    pub fn settle(&self, timeout: Duration) -> bool {
        let until = Instant::now() + timeout;
        let pushing = self
            .pushing
            .lock()
            .map(|pushing| pushing.clone())
            .unwrap_or_default();
        pushing.iter().all(|layer| layer.settled(until))
    }

    /// Stops once everything written is in the pool, or `deadline` has
    /// passed; answers whether everything is in the pool. What is not stays
    /// on this worker's disk and is pushed when the layer is opened again.
    pub fn push_then_stop(&self, deadline: Duration) -> bool {
        let started = Instant::now();
        let pushed = self.settle(deadline);
        match pushed {
            true => {
                tracing::info!(took = ?started.elapsed(), "everything written is in the pool; the engine stops")
            }
            false => {
                let unpushed: Vec<(LayerName, u64)> = self
                    .pushing
                    .lock()
                    .map(|pushing| {
                        pushing
                            .iter()
                            .map(|layer| (layer.name.clone(), layer.unpushed()))
                            .filter(|(_, unpushed)| *unpushed > 0)
                            .collect()
                    })
                    .unwrap_or_default();
                tracing::warn!(
                    ?deadline,
                    ?unpushed,
                    "the engine stops with layers not yet in the pool; they are pushed when opened here again"
                );
            }
        }
        // A thread left running is said by `Shared::join`, by name.
        let _ = self.stop();
        pushed
    }

    /// Stops the engine: see [`Self::stop_within`], with [`STOP_WAITS_MOST`].
    /// Stops the engine; whether every thread of it ended (see
    /// [`Engine::stop_within`]).
    #[must_use = "a thread left running may still write to the pool"]
    pub fn stop(&self) -> bool {
        self.stop_within(STOP_WAITS_MOST)
    }

    /// Stops the engine, waiting at most `within` for its threads: one held
    /// in a pool write that never answers is left to end with the program.
    /// Whether every thread ended: nothing of the engine still writes.
    #[must_use = "a thread left running may still write to the pool"]
    pub fn stop_within(&self, within: Duration) -> bool {
        let until = Instant::now() + within;
        self.shared.halt();
        self.pins.wake();
        let pushing = self
            .pushing
            .lock()
            .map(|pushing| pushing.clone())
            .unwrap_or_default();
        for layer in &pushing {
            layer.wake();
        }
        // The chunks fetched from the pool are kept by keepers of their own,
        // not the engine's threads: they take no more, and what they took is
        // written and recorded (or let go) before the stop says that nothing
        // of the engine still writes.
        let kept = self
            .shared
            .writer()
            .map_or(true, |writer| writer.stop_within(until));
        let joined = self
            .shared
            .join(until.saturating_duration_since(Instant::now()));
        kept && joined
    }
}

/// How long a stop waits for the engine's threads after it halts them:
/// within the storage server's own stop (systemd's `TimeoutStopSec`), so a
/// pool that stops answering costs a stop this much and no more.
/// Where each layer's log ended when a stop was told.
pub struct Marks(Vec<(Arc<Layer>, u64)>);

pub const STOP_WAITS_MOST: Duration = Duration::from_secs(10);

/// How long a freeze waits for where its layer ends to be recorded on this
/// worker's disk, and then for the pool to have it: the machine is held
/// meanwhile.
const FREEZE_RECORD_WAITS: Duration = Duration::from_secs(5);
const FREEZE_PUSH_WAITS: Duration = Duration::from_secs(5);

const WRITING: &str = ".new";
/// Refuses, before the last try, a chain whose first frozen layer that is
/// whole in the pool lacks a place its map reaches: a view behind names it
/// once it catches up, and a frozen layer's places were all agreed before
/// its freeze.
pub(super) fn refuse_frozen_unplaced(frozen: &[Arc<Layer>]) -> Result<(), EngineError> {
    for layer in frozen {
        if layer.phase() == Phase::Whole {
            refuse_unplaced(&layer.name, layer)?;
        }
    }
    Ok(())
}

/// Refuses a layer, opened from the pool, whose map reaches segments of its
/// log that no place the cluster names for it holds, naming them: its open
/// is tried again for a while ([`Engine::asking_again`]), and not left for a
/// guest's read to find them gone.
pub(super) fn refuse_unplaced(name: &LayerName, layer: &Layer) -> Result<(), EngineError> {
    let lost = layer.reached_unplaced();
    if lost.is_empty() {
        return Ok(());
    }
    Err(EngineError::Unplaced {
        layer: name.clone(),
        segments: lost,
    })
}

/// How long an open refused for segments with no place is tried again, the
/// volume asked again each time: a view behind names them once it catches
/// up; a layer that lost them is refused after it.
const ASKED_AGAIN_MOST: Duration = Duration::from_secs(30);
/// As [`ASKED_AGAIN_MOST`], for a take-over: well under what the worker
/// waits for a moved machine's disks (10 s), so that a take-over never opens
/// after the worker stopped waiting for it.
pub(super) const TAKEN_OVER_ASKED_AGAIN_MOST: Duration = Duration::from_secs(5);
/// How long between two tries of such an open.
const ASKED_AGAIN_EVERY: Duration = Duration::from_secs(1);

/// Where a copy of a live layer that may not be read as the layer waits while
/// the layer is read from the pool, until the layer is opened in its place.
const HELD: &str = "%held";

fn kept_names(root: &Path) -> Result<Vec<String>, EngineError> {
    let entries = fs::read_dir(root).map_err(|source| EngineError::Io {
        what: format!("listing {}", root.display()),
        source,
    })?;
    let mut names: Vec<String> = entries
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let file = entry.file_name().into_string().ok()?;
            unescaped(file.strip_suffix(WRITING).unwrap_or(&file))
        })
        .collect();
    names.sort();
    Ok(names)
}

/// For a test: the dirs under which a removal of a layer's dir fails, as one
/// that something writes into while it is removed fails.
#[cfg(feature = "testing")]
static REMOVALS_FAIL: Mutex<Vec<std::path::PathBuf>> = Mutex::new(Vec::new());

/// Makes, while `failing`, every removal of a layer's dir under `root` (a
/// test's own) fail as one that something wrote into meanwhile.
#[cfg(feature = "testing")]
pub fn removals_fail_under(root: &Path, failing: bool) {
    let mut roots = REMOVALS_FAIL.lock().unwrap_or_else(PoisonError::into_inner);
    roots.retain(|kept| kept != root);
    if failing {
        roots.push(root.to_path_buf());
    }
}

fn remove_dir(dir: &Path, name: &LayerName) -> Result<(), EngineError> {
    #[cfg(feature = "testing")]
    if REMOVALS_FAIL
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .any(|root| dir.starts_with(root))
    {
        return Err(EngineError::Io {
            what: format!("removing layer {name} from this worker's disk"),
            source: std::io::Error::from(std::io::ErrorKind::DirectoryNotEmpty),
        });
    }
    match fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(EngineError::Io {
            what: format!("removing layer {name} from this worker's disk"),
            source,
        }),
    }
}

/// Refuses live layer `layer` of `volume` when it has fewer batches than the
/// worker that had it `left` at a switch.
fn short_of_left(
    volume: &VolumeName,
    layer: &Layer,
    left: Option<&LiveLeft>,
) -> Result<(), EngineError> {
    let Some(left) = left.filter(|left| left.layer == layer.name) else {
        return Ok(());
    };
    let read = layer.next_seq();
    if read >= left.sequence {
        return Ok(());
    }
    tracing::error!(%volume, layer = %left.layer, read, left = left.sequence, end = left.end, "the pool has less of a live layer than the worker that had it left at a switch; the volume is not opened");
    Err(EngineError::Invalid(format!(
        "the pool has live layer {} of volume {volume} up to batch {read}, and the worker that had it left it at batch {} (at {})",
        left.layer, left.sequence, left.end
    )))
}

/// Why this worker's copy of a layer is not read: it is not the layer's as
/// the pool has it (`Copy`, set aside), or the pool could not be read to
/// tell (`Unread`, a refusal that keeps the copy for a later try).
enum Unfit {
    Copy(String),
    Unread(EngineError),
}

fn fresh_live(volume: &VolumeName) -> LayerName {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    LayerName::from(format!("{volume}.{nanos:x}"))
}

/// What an open of a layer from this worker's copy came to.
enum Recovered {
    Opened(Arc<Layer>),
    /// The pool has more of the log than the copy, which is not read.
    PoolGoesOn(String),
}

/// How far this worker's push of layer `name` reached, by the marker in
/// its dir `dir`: none without one of that layer's.
fn pushed_through(dir: &std::path::Path, name: &LayerName) -> Option<u64> {
    fs::read(dir.join("pushed"))
        .ok()
        .and_then(|record| Pushed::decode(&record).ok())
        .filter(|marker| marker.tag == tag(name.as_str()))
        .map(|marker| marker.through)
}

/// A layer given up here, the opening lock held, and its dir set aside (none
/// where it was removed where it is): what is left once the lock is let go.
type GivenUp = (Arc<Layer>, Option<std::path::PathBuf>);

/// What is left of `layer`, given up here, once the opening lock is let
/// go: its pushes waited for (see [`pushes_end`]), then its dir set aside
/// deleted.
fn gone_from_here(layer: &Layer, aside: Option<std::path::PathBuf>, until: Instant) {
    pushes_end(layer, until);
    if let Some(aside) = aside {
        super::room::deleted(&[aside]);
    }
}

/// For a test: the layers a push loses at its next look, as one whose
/// failed parts' note could not be made safe, and that nothing but a drop
/// then tells lost.
#[cfg(feature = "testing")]
static LOST_UNTOLD: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// Has layer `name` lost by its push at its next look, and told lost by
/// nothing but a drop, while `losing`; for a test.
#[cfg(feature = "testing")]
pub fn lose_untold(name: &str, losing: bool) {
    let mut lost = LOST_UNTOLD.lock().unwrap_or_else(PoisonError::into_inner);
    match losing {
        true => lost.insert(name.to_owned()),
        false => lost.remove(name),
    };
}

/// Whether layer `name` is one [`lose_untold`] names.
#[cfg(feature = "testing")]
pub(super) fn lost_untold(name: &LayerName) -> bool {
    LOST_UNTOLD
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(name.as_str())
}

/// For a test: the layers, by the start of their names, whose pushes count
/// as not ended this long once given up here, as a push that does not end
/// would hold them.
#[cfg(feature = "testing")]
static GIVEN_UP_LINGERS: Mutex<Option<(String, Duration)>> = Mutex::new(None);

/// Has what is left of each layer whose name begins with `prefix`, given up
/// here, wait `lingers` first, as a push that does not end would hold it,
/// for a test; None for none.
#[cfg(feature = "testing")]
pub fn given_up_lingers(lingering: Option<(&str, Duration)>) {
    *GIVEN_UP_LINGERS
        .lock()
        .unwrap_or_else(PoisonError::into_inner) =
        lingering.map(|(prefix, lingers)| (prefix.to_owned(), lingers));
}

/// Waits, a layer being given up here (dropped), until its push threads
/// have returned, at most until `until`, one deadline for every layer a
/// drop gives up ([`STOP_WAITS_MOST`] from its start): its dir is removed
/// only once nothing of it runs on it. A push held past that, in a pool
/// write that does not answer, has nothing left to write here and is said.
fn pushes_end(layer: &Layer, until: Instant) {
    #[cfg(feature = "testing")]
    let lingers_until = GIVEN_UP_LINGERS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .filter(|(prefix, _)| layer.name.as_str().starts_with(prefix.as_str()))
        .map(|(_, lingers)| Instant::now() + *lingers);
    #[cfg(not(feature = "testing"))]
    let lingers_until: Option<Instant> = None;
    while !layer.pushes_ended() || lingers_until.is_some_and(|lingers| Instant::now() < lingers) {
        if Instant::now() >= until {
            tracing::warn!(layer = %layer.name, "a push of a layer given up here has not ended within the drop's wait; its dir is removed beside it");
            return;
        }
        layer.wait_changed(Duration::from_millis(20));
    }
}

/// What `failure` refuses an open with, once every fetch of `store`, which
/// the open made and does not take, has ended: nothing then writes in its
/// dir when the open is tried again or the dir is removed.
fn ended(store: &LayerStore, failure: impl Into<EngineError>) -> EngineError {
    store.fetches_ended();
    failure.into()
}

fn remove_layer_dir(layer: &Layer) -> Result<(), EngineError> {
    let mut tries = 0;
    loop {
        match fs::remove_dir_all(layer.store.dir()) {
            Ok(()) => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::DirectoryNotEmpty && tries < 100 => {
                tries += 1;
                layer.store.fetches_ended();
            }
            Err(source) => {
                return Err(EngineError::Io {
                    what: format!("removing layer {} from this worker's disk", layer.name),
                    source,
                });
            }
        }
    }
}

/// A let-go of a volume under way, counted ended when dropped.
pub(super) struct LettingGo<'a> {
    engine: &'a Engine,
    volume: &'a VolumeName,
    ended: std::cell::Cell<bool>,
}

impl LettingGo<'_> {
    /// Counts the let-go ended, once: just before the worker is told, so
    /// that a warm it begins on hearing it is not taken as overtaken, while
    /// one begun during the let-go sees the count of those ended moved.
    pub(super) fn end(&self) {
        if self.ended.replace(true) {
            return;
        }
        let mut letting = self
            .engine
            .letting_go
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let entry = letting.entry(self.volume.clone()).or_default();
        entry.0 += 1;
        entry.1 = entry.1.saturating_sub(1);
    }
}

impl Drop for LettingGo<'_> {
    fn drop(&mut self) {
        self.end();
    }
}

/// For a test: a warm of a volume named here waits, once it has read the
/// volume's record and before it takes the volume's slot, until let go on.
#[cfg(feature = "testing")]
pub mod warm_paused {
    use std::sync::{Arc, Condvar, Mutex, PoisonError};

    /// `reached` once the warm waits; `go` to let it go on.
    #[derive(Default)]
    pub struct Pause {
        state: Mutex<(bool, bool)>,
        changed: Condvar,
    }

    impl Pause {
        /// Waits until the warm has reached the pause.
        pub fn reached(&self) {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            while !state.0 {
                state = self
                    .changed
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        }

        pub fn go(&self) {
            self.state.lock().unwrap_or_else(PoisonError::into_inner).1 = true;
            self.changed.notify_all();
        }
    }

    static PAUSES: Mutex<Vec<(String, Arc<Pause>)>> = Mutex::new(Vec::new());

    /// The next warm of `volume` pauses before it takes the volume's slot.
    pub fn before_its_slot(volume: &str) -> Arc<Pause> {
        let pause = Arc::new(Pause::default());
        PAUSES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((volume.to_owned(), Arc::clone(&pause)));
        pause
    }

    pub(super) fn reached(volume: &str) {
        let pause = {
            let mut pauses = PAUSES.lock().unwrap_or_else(PoisonError::into_inner);
            let at = pauses.iter().position(|(paused, _)| paused == volume);
            at.map(|at| pauses.remove(at).1)
        };
        if let Some(pause) = pause {
            {
                let mut state = pause.state.lock().unwrap_or_else(PoisonError::into_inner);
                state.0 = true;
                pause.changed.notify_all();
                while !state.1 {
                    state = pause
                        .changed
                        .wait(state)
                        .unwrap_or_else(PoisonError::into_inner);
                }
            }
        }
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        // After a stop, what it left is joined if it has ended and never
        // waited for again: that stop's wait was the one it is owed. A
        // thread left running is said by `Shared::join`, by name.
        let within = if self.shared.is_stopped() {
            Duration::ZERO
        } else {
            STOP_WAITS_MOST
        };
        let _ = self.stop_within(within);
    }
}

/// Every place a whole disk layer was found to be made of: each place the
/// cluster has for it whose header is the layer's, log, map and checkpoint.
fn found_places(found: &Found) -> Vec<(PoolName, u64)> {
    let mut places: Vec<(PoolName, u64)> = found
        .log
        .values()
        .chain(found.map.values())
        .chain(found.checkpoint.values())
        .map(|place| (place.name.clone(), place.at))
        .collect();
    places.sort();
    places.dedup();
    places
}

/// Looks at the worker's room every ROOM_EVERY for as long as the engine
/// runs.
/// Begins, every FILLED_EVERY, the writeback of what the layers here wrote
/// since, and syncs the log segments they filled: so that a freeze finds at
/// most the segment a log ends in to sync, and little of it dirty.
fn sync_filled(engine: &std::sync::Weak<Engine>) {
    const FILLED_EVERY: Duration = Duration::from_millis(5);
    loop {
        let Some(running) = engine.upgrade() else {
            return;
        };
        if running.shared.is_stopped() {
            return;
        }
        let layers: Vec<Arc<Layer>> = running
            .pushing
            .lock()
            .map(|pushing| pushing.clone())
            .unwrap_or_default();
        let shared = Arc::clone(&running.shared);
        drop(running);
        for layer in layers {
            layer.write_back();
            layer.sync_filled();
        }
        if shared.pause(FILLED_EVERY) {
            return;
        }
    }
}

fn watch_room(engine: &std::sync::Weak<Engine>) {
    let mut swept = Instant::now();
    loop {
        let Some(running) = engine.upgrade() else {
            return;
        };
        if running.shared.is_stopped() {
            return;
        }
        if !running
            .shared
            .looks_held
            .load(std::sync::atomic::Ordering::Acquire)
        {
            running.look_at_room();
        }
        if swept.elapsed() >= super::layer::SWEEP_UNREAD {
            swept = Instant::now();
            running
                .shared
                .followers
                .read_unread_again(&running.shared.layers_root);
        }
        let shared = Arc::clone(&running.shared);
        drop(running);
        if shared.pause(ROOM_EVERY) {
            return;
        }
    }
}

/// How often the worker's room for live layers is looked at.
const ROOM_EVERY: Duration = Duration::from_millis(50);

/// Says, once, each checkpoint slot of live layer `name` its writer settled
/// as it opened or took it over: the places the slot held for one of its
/// segments, and the one it took.
pub(super) fn say_settled(name: &LayerName, settled: &[super::layer::Settled]) {
    for slot in settled {
        tracing::warn!(
            layer = %name,
            slot = slot.slot,
            places = ?slot.places,
            took = ?slot.took,
            seq = ?slot.seq,
            "a checkpoint slot of the layer held two places for one of its segments, as a released build could leave it: the layer is opened from the one that reads whole with the higher sequence, and the others are given back once it is"
        );
    }
}

/// Whether the writer asking holds `pool:at`, as the record says by the
/// place itself: held by `node` for a layer the writer writes now (`writes`:
/// a volume's live layer or a frozen one still being finished, a
/// checkpoint, a layer of memory, a point's state, an image's layer being
/// made), it does, and what is there is written over. Held by `node` for a
/// layer the writer does not write now (one the cluster freed under it and
/// granted again here, to another writer): not known, so nothing is
/// written over and the put fails as one the store did not answer, nothing
/// fenced. Held by another node, or sealed: it does not, and is fenced. No
/// one's in the record, or not asked: not known.
pub fn holding(
    cluster: &dyn super::Cluster,
    node: &super::NodeName,
    pool: &PoolName,
    at: u64,
    writes: &dyn Fn(&AnyLayer) -> bool,
) -> virtax_bucket::Holding {
    use virtax_bucket::Holding;
    let segments = match cluster.place(pool, at) {
        Ok(segments) => segments,
        Err(why) => return Holding::Unknown(why),
    };
    let found: Vec<&Segment> = segments
        .iter()
        .filter(|segment| segment.on == *pool && segment.at == at)
        .filter(|segment| segment.usage != Use::Free)
        .collect();
    let here = |segment: &&&Segment| matches!(&segment.usage, Use::Held { by, .. } if by == node);
    if found
        .iter()
        .filter(here)
        .any(|segment| segment.layer().is_some_and(writes))
    {
        return Holding::Holds;
    }
    if let Some(segment) = found.iter().find(here) {
        let layer = segment.layer().map(ToString::to_string).unwrap_or_default();
        return Holding::Unknown(format!(
            "{pool}:{at} is held by this worker for {layer}, which this writer does not write now: nothing is written over"
        ));
    }
    match found.first() {
        Some(segment) => {
            tracing::warn!(%pool, at, usage = ?segment.usage, "a put was refused at a place the record says this worker no longer holds");
            Holding::Lost
        }
        None => Holding::Unknown(format!(
            "the record has no layer at {pool}:{at}, nor has this worker a grant of it on its way"
        )),
    }
}
