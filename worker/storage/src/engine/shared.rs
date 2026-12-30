use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::EngineError;
use super::cluster::PoolName;
use super::cluster::{AnyLayer, Asking, Cluster, PoolFull, Segment, Told};
use super::format::SegmentKind;
use super::pieces::Pieces;
use super::place::{Found, PoolPlace, Pools};
use super::pool::LetGo;
use super::store::ChunkWriter;

/// How long a drop waits for its layers' give-backs kept for a put still on
/// its way to be handed back before it tells the volume dropped.
pub const KEPT_WAITS_MOST: Duration = Duration::from_secs(30);

/// A place of a pool: its pool, and where.
type Place = (PoolName, u64);

/// Which of a layer's segments a place was: its kind, and its ordinal.
type Which = (SegmentKind, u32);

/// A segment given back while a write of it was on its way, kept to be let
/// go of in its pool and told given back once it has landed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Kept {
    layer: AnyLayer,
    segment: (PoolName, u64),
    /// The place's life in its pool when it was given back: a give-back of
    /// it lets go of nothing of a life after.
    life: u64,
    /// Which of the layer's segments it was, where the give-back said: the
    /// same layer finding the place again as another of its segments finds
    /// it in another life.
    was: Option<Which>,
}

/// Why a wait for kept give-backs ended with some still kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KeptWait {
    Stopped,
    Late,
}

pub struct Shared {
    /// How many times room came back to this worker from outside a layer
    /// (a layer's give-back told, a kept give-back let go once its put
    /// landed): a push that waits to ask again goes on at once.
    room_back: AtomicU64,
    /// Told as room comes back or the engine halts: a pause for room sleeps
    /// on it, woken by nothing else but its time.
    room_woken: (Mutex<()>, std::sync::Condvar),
    /// How many times a pause for room woke, for a test that counts them.
    room_pause_wakes: AtomicU64,
    /// The layers whose asks for room for a waiting write were refused,
    /// each woken once as room comes back (see [`Shared::room_came_back`]).
    waiting_for_room: Mutex<Vec<std::sync::Weak<super::layer::Layer>>>,
    pub layers_root: PathBuf,
    /// Which layers here follow which, read once at the start (see
    /// [`super::Engine::new`]).
    pub followers: super::layer::Followers,
    pub memory_root: PathBuf,
    pub pools: Pools,
    /// Segments given back while a write of them was on its way: given back
    /// once their pool has let go of them.
    /// Segments given back while a write of them was on their way: whose,
    /// which, and the life of the place they were given back in.
    given_back_later: Mutex<Vec<Kept>>,
    /// How long a drop waits for its layers' kept give-backs (see
    /// `Engine::kept_handed_back`), in milliseconds.
    pub kept_waits_most_ms: AtomicU64,
    pub cluster: Arc<dyn Cluster>,
    pub segment: u64,
    pub chunk: u64,
    pub writer: Mutex<super::store::Keeping>,
    pub pieces: Pieces,
    stopped: AtomicBool,
    threads: Mutex<Vec<JoinHandle<()>>>,
    /// Held by a stop for as long as it waits for the threads: a second
    /// stop at once waits its turn, and finds what the first left.
    joining: Mutex<()>,
    whole: Mutex<std::collections::BTreeSet<super::cluster::LayerName>>,
    /// Frozen disk layers said to hold nothing while this program runs.
    empty_said: Mutex<std::collections::BTreeSet<super::cluster::LayerName>>,
    droppable: Droppable,
    /// Whether no live layer is cleaned, for a test that builds a log over
    /// its bound.
    pub cleaning_held: AtomicBool,
    /// No checkpoint's turn runs on its own while set: a test runs one when
    /// it chooses (`Engine::checkpoint_turn`).
    pub checkpoints_held: AtomicBool,
    /// Set by a test: the newest checkpoint is not copied into the other
    /// slot, as when that write is refused or fails, so the older slot stays
    /// a checkpoint behind.
    #[cfg(feature = "testing")]
    pub copies_held: AtomicBool,
    /// Set by a test: the worker's room is not looked at, so no live layer
    /// learns from a look that the pool is short.
    pub looks_held: AtomicBool,
    /// Set by a test: no live layer gives back segments of its log.
    pub give_back_held: AtomicBool,
    /// Set by a test: a guest's write that waits for room does not ask the
    /// pool for it, so what comes back goes to the push.
    pub room_asks_held: AtomicBool,
    /// The identity of the local store, once the server has it: an engine
    /// made without one refuses nothing for its store.
    pub identity: std::sync::OnceLock<Arc<crate::identity::Identity>>,
    /// Told when a layer here can go on no more ([`Shared::lost`]): the
    /// engine refuses the volumes it serves it in and says why.
    pub lost_hook: std::sync::OnceLock<LostHook>,
    /// Set by a test: a layer lost here is told by nothing but a drop.
    #[cfg(feature = "testing")]
    pub losses_untold: AtomicBool,
    /// What runs between an order's first look at the store's marks and its
    /// second, for a test that has a KnownStore come between them.
    #[cfg(feature = "testing")]
    pub between_store_reads: Mutex<Option<StoreReadsHook>>,
}

/// What [`Shared::lost`] tells: the layer, and why it can go on no more.
pub type LostHook = Arc<dyn Fn(&super::cluster::LayerName, &str) + Send + Sync>;

#[cfg(feature = "testing")]
pub type StoreReadsHook = Arc<dyn Fn(&crate::identity::Identity) + Send + Sync>;

/// Counts the moments a local copy may have become droppable (something
/// pushed, made whole, let go, or a fetched chunk kept), for the room keeper
/// to wait on: made by the chunk writer, which starts before `Shared`.
pub type Droppable = Arc<(Mutex<u64>, std::sync::Condvar)>;

/// Says on `droppable` that a local copy may have become droppable.
pub fn said_droppable(droppable: &Droppable) {
    let (count, changed) = &**droppable;
    *count
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) += 1;
    changed.notify_all();
}

impl Shared {
    /// Refuses to open the store of layer `name` while its dir on this
    /// worker's disk cannot be read: an open may clear or write the dir,
    /// and nothing is cleared or written that could not be read.
    pub fn refuse_unread_store(&self, name: &str) -> Result<(), super::EngineError> {
        let dir = super::store::LayerStore::dir_of(&self.layers_root, name);
        if self.followers.unread_why(&dir).is_none() {
            return Ok(());
        }
        self.followers.read_unread_again(&self.layers_root);
        match self.followers.unread_why(&dir) {
            None => Ok(()),
            Some(why) => Err(super::EngineError::Unread(format!(
                "layer {name} on this worker's disk cannot be read ({why}): it is not opened here until it reads, and nothing in it is touched"
            ))),
        }
    }

    pub fn new(
        layers_root: PathBuf,
        memory_root: PathBuf,
        pools: Pools,
        cluster: Arc<dyn Cluster>,
        chunk: u64,
        writer: ChunkWriter,
        pieces: Pieces,
    ) -> Self {
        Self {
            room_back: AtomicU64::new(0),
            room_woken: (Mutex::new(()), std::sync::Condvar::new()),
            room_pause_wakes: AtomicU64::new(0),
            waiting_for_room: Mutex::new(Vec::new()),
            followers: super::layer::Followers::default(),
            layers_root,
            memory_root,
            segment: pools.segment,
            pools,
            cluster,
            chunk,
            writer: Mutex::new(writer.chunks),
            pieces,
            stopped: AtomicBool::new(false),
            threads: Mutex::new(Vec::new()),
            joining: Mutex::new(()),
            whole: Mutex::new(std::collections::BTreeSet::new()),
            empty_said: Mutex::new(std::collections::BTreeSet::new()),
            cleaning_held: AtomicBool::new(false),
            checkpoints_held: AtomicBool::new(false),
            #[cfg(feature = "testing")]
            copies_held: AtomicBool::new(false),
            looks_held: AtomicBool::new(false),
            give_back_held: AtomicBool::new(false),
            room_asks_held: AtomicBool::new(false),
            droppable: writer.droppable,
            identity: std::sync::OnceLock::new(),
            lost_hook: std::sync::OnceLock::new(),
            #[cfg(feature = "testing")]
            losses_untold: AtomicBool::new(false),
            given_back_later: Mutex::new(Vec::new()),
            kept_waits_most_ms: AtomicU64::new(KEPT_WAITS_MOST.as_millis() as u64),
            #[cfg(feature = "testing")]
            between_store_reads: Mutex::new(None),
        }
    }

    /// Runs the test's hook, if any, between an order's two looks at the
    /// store's marks.
    /// Says that layer `layer` can go on here no more, for `why`: the volumes
    /// it serves are served here no longer, and the worker is told why.
    pub(super) fn lost(&self, layer: &super::cluster::LayerName, why: &str) {
        if let Some(hook) = self.lost_hook.get() {
            hook(layer, why);
        }
    }

    pub fn between_store_reads(&self, identity: &crate::identity::Identity) {
        #[cfg(feature = "testing")]
        {
            let hook = self
                .between_store_reads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            if let Some(hook) = hook {
                hook(identity);
            }
        }
        #[cfg(not(feature = "testing"))]
        let _ = identity;
    }

    pub fn writer(&self) -> Result<super::store::Keeping, EngineError> {
        self.writer
            .lock()
            .map(|writer| writer.clone())
            .map_err(|_| EngineError::Stopped)
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Starts `work` on a thread of its own: whether it started.
    pub fn spawn(&self, name: String, work: impl FnOnce() + Send + 'static) -> bool {
        match thread::Builder::new().name(name).spawn(work) {
            Ok(handle) => {
                if let Ok(mut threads) = self.threads.lock() {
                    threads.retain(|thread| !thread.is_finished());
                    threads.push(handle);
                }
                true
            }
            Err(error) => {
                tracing::error!(%error, "an engine thread did not start");
                false
            }
        }
    }

    pub fn halt(&self) {
        self.stopped.store(true, Ordering::Release);
        let _held = self
            .droppable
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.droppable.1.notify_all();
        self.wake_room_pauses();
    }

    /// Waits for the engine's threads to end, each for what is left of
    /// `within`: a thread still working after that, one held in a pool
    /// write that never answers, is left to end with the program, and named.
    /// What it had not pushed is on this worker's disk. Whether every thread
    /// ended: none is left writing to the pool.
    #[must_use = "a thread left running may still write to the pool"]
    pub fn join(&self, within: Duration) -> bool {
        let _joining = self
            .joining
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let threads = self
            .threads
            .lock()
            .map(|mut threads| std::mem::take(&mut *threads))
            .unwrap_or_default();
        let until = std::time::Instant::now() + within;
        // An engine let go of on one of its own threads (the last to hold it
        // was that thread) does not wait for that thread: it ends as it
        // returns.
        let current = thread::current().id();
        let mut left = Vec::new();
        // What is not joined now stays to be joined by a later stop, which
        // never says it ended while it works on.
        let mut unjoined = Vec::new();
        for thread in threads {
            if thread.thread().id() == current {
                continue;
            }
            while !thread.is_finished() && std::time::Instant::now() < until {
                thread::sleep(Duration::from_millis(10));
            }
            if !thread.is_finished() {
                left.push(thread.thread().name().unwrap_or("unnamed").to_owned());
                unjoined.push(thread);
                continue;
            }
            if thread.join().is_err() {
                tracing::error!("an engine thread panicked");
            }
        }
        if let Ok(mut threads) = self.threads.lock() {
            threads.extend(unjoined);
        }
        if !left.is_empty() {
            tracing::warn!(
                threads = ?left,
                ?within,
                "the engine stops with threads still working, held in the pool's answers: they end with the program; what they had not pushed is on this worker's disk and is pushed when the layer is opened again"
            );
        }
        left.is_empty()
    }

    pub fn tell(&self, told: Told) {
        if let Told::Whole {
            layer: AnyLayer::Disk(layer),
            ..
        } = &told
        {
            if let Ok(mut whole) = self.whole.lock() {
                whole.insert(layer.clone());
            }
            // Told whole, a closed layer's directory may be let go of.
            self.may_drop();
        }
        if let Told::Dropped(volume) = &told
            && let Some(identity) = self.identity.get()
            && let Err(error) = identity.dropped(volume)
        {
            tracing::error!(%volume, %error, "the store's identity cannot be written: the volume stays refused here until it is dropped again");
        }
        // A stopped engine tells the cluster nothing: nor does it let go of
        // a segment in its pool, which the cluster still lists.
        if self.is_stopped() {
            return;
        }
        let _ = self.give_back_later();
        let told = match told {
            Told::GivenBack { layer, segments } => {
                let segments = segments
                    .into_iter()
                    .map(|segment| (segment, None))
                    .collect();
                match self.let_go_of(&layer, segments) {
                    Some(segments) => Told::GivenBack { layer, segments },
                    None => return,
                }
            }
            told => told,
        };
        self.cluster.tell(told);
    }

    #[cfg(feature = "testing")]
    pub fn kept_back(&self) -> usize {
        self.given_back_later
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// Whether any segment given back is kept for a put still on its way.
    pub(super) fn keeps_any(&self) -> bool {
        !self
            .given_back_later
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    }

    /// Whether a segment of any of `layers`, given back, is kept for a put
    /// still on its way (see [`Self::keep_for_later`]).
    pub(super) fn keeps_any_of(&self, layers: &[AnyLayer]) -> bool {
        self.given_back_later
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .any(|kept| layers.contains(&kept.layer))
    }

    /// Tells the cluster `layer`'s log segments given back, each with its
    /// ordinal: as [`Told::GivenBack`] is told, and a segment kept for a put
    /// on its way remembers which it was (see [`Kept::was`]).
    pub(super) fn give_back_log(&self, layer: &AnyLayer, segments: Vec<((PoolName, u64), u32)>) {
        if self.is_stopped() {
            return;
        }
        let _ = self.give_back_later();
        let segments = segments
            .into_iter()
            .map(|(segment, ordinal)| (segment, Some((SegmentKind::Log, ordinal))))
            .collect();
        if let Some(segments) = self.let_go_of(layer, segments) {
            self.cluster.tell(Told::GivenBack {
                layer: layer.clone(),
                segments,
            });
            self.room_came_back();
        }
    }

    /// How many times room came back so far: read before an ask, so room
    /// that comes back while it is refused is not missed.
    pub(super) fn room_back_count(&self) -> u64 {
        self.room_back.load(Ordering::Acquire)
    }

    /// Notes `layer`, whose ask for room for a waiting write was refused, to
    /// be woken when room comes back; woken now if room came back since
    /// `back` was read, before the ask.
    pub(super) fn wait_for_room_back(&self, layer: &Arc<super::layer::Layer>, back: u64) {
        {
            let mut waiting = self
                .waiting_for_room
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            waiting.retain(|known| known.strong_count() > 0);
            if !waiting
                .iter()
                .any(|known| std::ptr::eq(known.as_ptr(), Arc::as_ptr(layer)))
            {
                waiting.push(Arc::downgrade(layer));
            }
        }
        if self.room_back_count() != back {
            layer.room_back();
        }
    }

    /// Room came back to this worker from outside a layer: each layer whose
    /// waiting write was refused room asks again at once (no sooner than
    /// ROOM_ASKED_FIRST after its last ask), and a push that waits to ask
    /// again goes on.
    pub(super) fn room_came_back(&self) {
        self.room_back.fetch_add(1, Ordering::AcqRel);
        self.wake_room_pauses();
        let waiting = std::mem::take(
            &mut *self
                .waiting_for_room
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        for layer in waiting.iter().filter_map(std::sync::Weak::upgrade) {
            layer.room_back();
        }
    }

    /// Waits `wait`, as [`Shared::pause`] does, unless room comes back from
    /// outside first: whether the engine stopped, and whether room came back.
    /// How many times room came back so far: read before a try that may
    /// fail for want of room, and given to [`Self::pause_for_room`] after,
    /// so that room coming back between the two ends the pause at once.
    pub fn rooms_back(&self) -> u64 {
        self.room_back.load(Ordering::Acquire)
    }

    pub fn pause_for_room(&self, since: u64, wait: Duration) -> (bool, bool) {
        let started = Instant::now();
        // However often room comes back, a wait ends for it no sooner than
        // ROOM_ASKED_FIRST: one ask of a layer in that long at the most.
        let least = super::layer::ROOM_ASKED_FIRST.min(wait);
        let (lock, woken) = &self.room_woken;
        let mut held = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let back = since;
        loop {
            if self.is_stopped() {
                return (true, false);
            }
            let room_back = self.room_back.load(Ordering::Acquire) != back;
            let until = match room_back {
                true => least,
                false => wait,
            };
            let Some(left) = until
                .checked_sub(started.elapsed())
                .filter(|left| !left.is_zero())
            else {
                return (false, room_back);
            };
            held = woken
                .wait_timeout(held, left)
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0;
            self.room_pause_wakes.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Wakes every pause for room, to look again.
    fn wake_room_pauses(&self) {
        let (lock, woken) = &self.room_woken;
        let _held = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        woken.notify_all();
    }

    /// How many times a pause for room woke so far.
    #[cfg(feature = "testing")]
    pub fn room_pause_wakes(&self) -> u64 {
        self.room_pause_wakes.load(Ordering::Relaxed)
    }

    /// Lets each pool of `segments`, given back by `layer`, go of it: those
    /// that can be told given back now, or None; one a write of which is on
    /// its way is kept, in the life it is given back in. The lives are read
    /// before the pools are asked, while the record still holds each for
    /// `layer`, told nothing: so the life kept is the one given back in, by
    /// construction.
    fn let_go_of(
        &self,
        layer: &AnyLayer,
        segments: Vec<(Place, Option<Which>)>,
    ) -> Option<Vec<(PoolName, u64)>> {
        let lives: Vec<u64> = segments
            .iter()
            .map(|(segment, _)| self.pools.life(segment))
            .collect();
        let places: Vec<(PoolName, u64)> = segments
            .iter()
            .map(|(segment, _)| segment.clone())
            .collect();
        let kept = self.pools.give_back(&places);
        let mut told = Vec::new();
        let mut keep = Vec::new();
        for ((segment, was), life) in segments.into_iter().zip(lives) {
            match kept.contains(&segment) {
                true => keep.push(Kept {
                    layer: layer.clone(),
                    segment,
                    life,
                    was,
                }),
                false => told.push(segment),
            }
        }
        if !keep.is_empty() {
            let kept: Vec<&(PoolName, u64)> = keep.iter().map(|kept| &kept.segment).collect();
            tracing::info!(%layer, segments = ?kept, "segments given back with a write still on its way are kept, and given back once it has landed");
            self.given_back_later
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .extend(keep);
        }
        (!told.is_empty()).then_some(told)
    }

    /// Gives back what was kept for a write still on its way, now let go of:
    /// whether anything was. What is kept stays in the list while it is
    /// tried, so that a wait for a layer's kept give-backs (a drop's, a
    /// let-go's, a freeze's) never finds it gone while it is still on its
    /// way; each is taken off only once let go of, by the one caller that
    /// takes it off, who alone tells it given back. The pools are asked with
    /// the list let go of: they answer writes waiting on what they let go
    /// of, which may tell the cluster.
    pub(super) fn give_back_later(&self) -> bool {
        let waiting: Vec<Kept> = self
            .given_back_later
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if waiting.is_empty() {
            return false;
        }
        // Each is let go of in the life it was given back in: a copy taken
        // here may be tried after the place was granted again or found as
        // another layer's, and then lets go of nothing of that life (None),
        // and is not told: the record has freed it already.
        let tried: Vec<(Kept, Option<LetGo>)> = waiting
            .into_iter()
            .map(|kept| {
                let answer = self.pools.give_back_in(&kept.segment, kept.life);
                (kept, answer)
            })
            .filter(|(_, answer)| *answer != Some(LetGo::NotYet))
            .collect();
        let mut done: Vec<(AnyLayer, Vec<(PoolName, u64)>)> = Vec::new();
        {
            let mut kept = self
                .given_back_later
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (entry, answer) in tried {
                let Some(at) = kept.iter().position(|held| *held == entry) else {
                    continue;
                };
                let Kept { layer, segment, .. } = kept.remove(at);
                if answer.is_none() {
                    continue;
                }
                match done.iter_mut().find(|(held, _)| *held == layer) {
                    Some((_, segments)) => segments.push(segment),
                    None => done.push((layer, vec![segment])),
                }
            }
        }
        let handed = !done.is_empty();
        for (layer, segments) in done {
            self.cluster.tell(Told::GivenBack { layer, segments });
        }
        if handed {
            self.room_came_back();
        }
        handed
    }

    /// Waits until no give-back of `layers` is kept for a put on its way,
    /// handing back what has landed meanwhile, until `until`.
    pub(super) fn kept_handed_back(
        &self,
        layers: &[AnyLayer],
        until: Instant,
    ) -> Result<(), KeptWait> {
        loop {
            let _ = self.give_back_later();
            if !self.keeps_any_of(layers) {
                return Ok(());
            }
            // Stopped: nothing is told, and the wait does not hold the stop.
            if self.is_stopped() {
                return Err(KeptWait::Stopped);
            }
            if Instant::now() >= until {
                return Err(KeptWait::Late);
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Waits, within the shared bound, until no give-back of `layer` is kept
    /// for a put on its way, before the cluster is told it `what` (whole, or
    /// a point's state kept): that frees every place this worker holds for
    /// the layer that the report does not name, and a kept one would be
    /// freed, and could be granted again, under its put.
    pub(super) fn kept_gone_before(&self, layer: &AnyLayer, what: &str) -> Result<(), EngineError> {
        match self.kept_handed_back(
            std::slice::from_ref(layer),
            Instant::now() + self.kept_waits_most(),
        ) {
            Ok(()) => Ok(()),
            Err(KeptWait::Stopped) => Err(EngineError::Stopped),
            Err(KeptWait::Late) => Err(EngineError::Invalid(format!(
                "layer {layer}: a segment it gave back is still kept for a put on its way; it is not told {what} yet"
            ))),
        }
    }

    /// How long a wait for kept give-backs lasts at most.
    pub(super) fn kept_waits_most(&self) -> Duration {
        Duration::from_millis(self.kept_waits_most_ms.load(Ordering::Acquire))
    }

    /// Takes `segment`, granted to `layer`, as its `kind` segment `ordinal`.
    /// The cluster grants only a place it has freed: what was kept of it for
    /// a put of its life before is let go of here, and never given back
    /// later in the pool, where it would let go of the new life's writes.
    pub(super) fn take(
        &self,
        segment: Segment,
        kind: SegmentKind,
        ordinal: u32,
        layer: &AnyLayer,
    ) -> Result<PoolPlace, EngineError> {
        let place = (segment.on.clone(), segment.at);
        self.given_back_later
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|kept| kept.segment != place);
        self.pools.take(segment, kind, ordinal, layer)
    }

    /// Finds `layer`'s places among `segments` (see [`Pools::find`]), as
    /// [`Self::adopt`] adopts them.
    pub(super) fn find(
        &self,
        layer: &AnyLayer,
        segments: &[Segment],
    ) -> Result<Found, EngineError> {
        let found = self.pools.find(layer, segments)?;
        self.refuse_pushed_unread(layer, &found)?;
        self.adopt(layer, &found);
        Ok(found)
    }

    /// Finds `layer`'s places among `segments` (see [`Pools::find_all`]), as
    /// [`Self::adopt`] adopts them.
    pub(super) fn find_all(
        &self,
        layer: &AnyLayer,
        segments: &[Segment],
    ) -> Result<Found, EngineError> {
        let found = self.pools.find_all(layer, segments)?;
        self.refuse_pushed_unread(layer, &found)?;
        self.adopt(layer, &found);
        Ok(found)
    }

    /// Finds `layer`'s places for its writer (see [`Pools::find_writing`]),
    /// as [`Self::adopt`] adopts them.
    pub(super) fn find_writing(
        &self,
        layer: &AnyLayer,
        segments: &[Segment],
    ) -> Result<(Found, Vec<super::layer::Settled>), EngineError> {
        let (found, settled) = self.pools.find_writing(layer, segments)?;
        self.refuse_pushed_unread(layer, &found)?;
        self.adopt(layer, &found);
        Ok((found, settled))
    }

    /// Refuses `layer`'s open where a place held here whose header reads as
    /// never written after the pool's patience may be one this worker
    /// pushed: a segment it has a part of, below its push marker and from
    /// the newest checkpoint on, is not among the places found. Such a place
    /// holds the layer's writes, whatever the store answers, and is never
    /// taken as a stray. Where every pushed segment is found, it is taken as
    /// before.
    fn refuse_pushed_unread(&self, layer: &AnyLayer, found: &Found) -> Result<(), EngineError> {
        let AnyLayer::Disk(name) = layer else {
            return Ok(());
        };
        if found.unread.is_empty() {
            return Ok(());
        }
        let dir = self.layers_root.join(super::store::escaped(name.as_str()));
        let unread = |what: &str, path: &std::path::Path, source: std::io::Error| EngineError::Io {
            what: format!("reading {what} {}", path.display()),
            source,
        };
        let marker = dir.join("pushed");
        let Some(through) = super::store::read_unless_gone(&marker)
            .map_err(|source| unread("the push marker", &marker, source))?
            .and_then(|record| super::format::Pushed::decode(&record).ok())
            .filter(|pushed| pushed.tag == super::format::tag(name.as_str()))
            .map(|pushed| pushed.through)
        else {
            return Ok(());
        };
        // Segments before the newest checkpoint may be given back since, and
        // are not asked for; from it on, every segment this worker has a part
        // of below where it pushed is in the pool, and is among the places
        // found, unless it is the place that reads as never written.
        let floor = super::layer::newest_checkpoint(
            Some(&dir),
            &found.checkpoint,
            self.segment,
            super::format::tag(name.as_str()),
        )
        // A checkpoint that cannot be read is said, as the open says it: a
        // floor taken as 0 would count every old part on this worker's disk.
        .map_err(|failure| super::layer::checkpoints_unread(name, failure))?
        .map_or(0, |checkpoint| checkpoint.at / self.segment);
        let entries =
            std::fs::read_dir(&dir).map_err(|source| unread("the layer's copy", &dir, source))?;
        for entry in entries.flatten() {
            let Some(ordinal) = entry
                .file_name()
                .to_str()
                .and_then(|file| file.parse::<u32>().ok())
            else {
                continue;
            };
            let begins = u64::from(ordinal) * self.segment + super::format::BLOCK_U64;
            if u64::from(ordinal) >= floor && through > begins && !found.log.contains_key(&ordinal)
            {
                tracing::error!(layer = %name, ordinal, through, unread = ?found.unread, "a segment this worker pushed is not among the layer's places in the pool, and a place held here reads as never written: the layer is not opened, and nothing of it is given back");
                return Err(EngineError::Corrupt(
                    layer.clone(),
                    format!(
                        "its segment {ordinal} is not among its places in the pool, though this worker pushed it through {through}, and a place held for it here has no header in the pool: {:?}",
                        found.unread
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Takes the places found as `layer`'s as its own here. One kept for a
    /// put of another layer's life before was freed by the record and is
    /// `layer`'s now, adopted without a grant (an open, a take-over, a
    /// follow of a layer that came here): what was kept of it is let go of
    /// here, and it begins a new life in its pool, so that no give-back of
    /// the life before lets go of anything of this one. One kept for
    /// `layer` itself is still its own give-back, owed, and stays kept.
    fn adopt(&self, layer: &AnyLayer, found: &Found) {
        let kinds = [
            (SegmentKind::Log, &found.log),
            (SegmentKind::Map, &found.map),
            (SegmentKind::Memory, &found.memory),
            (SegmentKind::State, &found.state),
            (SegmentKind::Checkpoint, &found.checkpoint),
        ];
        let places: Vec<((PoolName, u64), (SegmentKind, u32))> = kinds
            .iter()
            .flat_map(|(kind, places)| {
                places
                    .iter()
                    .map(|(ordinal, place)| ((place.name.clone(), place.at), (*kind, *ordinal)))
            })
            .collect();
        // Another life: the place found for another layer, or for this one
        // as another of its segments than the one it gave back.
        let another = |kept: &Kept| {
            places.iter().any(|(segment, as_found)| {
                *segment == kept.segment
                    && (kept.layer != *layer || kept.was.is_some_and(|was| was != *as_found))
            })
        };
        let overtaken: Vec<(PoolName, u64)> = {
            let mut kept = self
                .given_back_later
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let overtaken: Vec<(PoolName, u64)> = kept
                .iter()
                .filter(|kept| another(kept))
                .map(|kept| kept.segment.clone())
                .collect();
            kept.retain(|kept| !overtaken.contains(&kept.segment));
            overtaken
        };
        for segment in &overtaken {
            tracing::info!(%layer, ?segment, "a place kept for a put of a life before is found as this layer's in another: what was kept of it is let go of");
            self.pools.new_life(segment);
        }
    }

    /// Says that a local copy may have become droppable, once the state that
    /// makes it so is in place: a layer opened here, or one no longer open,
    /// pushed or used, what was written pushed through another segment, or
    /// a layer whole in the pool. (A fetched chunk kept says it through
    /// [`said_droppable`].)
    pub fn may_drop(&self) {
        said_droppable(&self.droppable);
    }

    /// How many times [`Shared::may_drop`] was said so far.
    pub fn droppable_count(&self) -> u64 {
        *self
            .droppable
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Waits at most `at_most` for [`Shared::may_drop`] to be said after
    /// `seen`, its count when the caller last looked, or for the engine to
    /// stop.
    pub fn wait_droppable(&self, seen: u64, at_most: Duration) {
        let (count, changed) = &*self.droppable;
        let count = count
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = changed
            .wait_timeout_while(count, at_most, |count| *count == seen && !self.is_stopped())
            .unwrap_or_else(std::sync::PoisonError::into_inner);
    }

    /// Whether this engine has told the cluster that the layer is whole in
    /// the pool.
    /// Says, once while this program runs, that frozen disk layer `layer`,
    /// whole in the pool, holds nothing (see [`Told::Empty`]).
    pub(super) fn say_empty(&self, layer: &super::cluster::LayerName) {
        let first = self
            .empty_said
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(layer.clone());
        if first {
            tracing::info!(%layer, "a frozen layer whole in the pool holds nothing");
            self.tell(Told::Empty(vec![layer.clone()]));
        }
    }

    pub fn told_whole(&self, layer: &super::cluster::LayerName) -> bool {
        self.whole.lock().is_ok_and(|whole| whole.contains(layer))
    }

    /// A segment granted to a layer of memory or a point's state, written
    /// by this worker alone, once, and sealed. Its pool is told it is fresh
    /// when it is taken ([`super::place::Pools::take`]), as any grant's is.
    pub fn segment_written_once(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.segment(layer)
    }

    /// A segment for `layer`, asked of the cluster once what was kept back
    /// for a write on its way and has landed since is given back: a place
    /// kept back goes back as a layer next asks for one, told or not.
    pub fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        let _ = self.give_back_later();
        self.cluster.segment(layer)
    }

    /// A loan for `layer`, asked as [`Self::segment`] is.
    pub fn lend(&self, layer: AnyLayer, count: u32, returns: u32) -> Vec<Segment> {
        let _ = self.give_back_later();
        self.cluster.lend(layer, count, returns)
    }

    pub fn segment_waiting(&self, layer: &AnyLayer) -> Result<Segment, EngineError> {
        let mut wait = Duration::from_millis(50);
        loop {
            match self.segment(layer.clone()) {
                Ok(segment) => return Ok(segment),
                Err(Asking::No(PoolFull)) => {
                    tracing::warn!(%layer, "the pool has no free segment; asking again")
                }
                Err(Asking::Unanswered(why)) => {
                    tracing::warn!(%layer, why, "no answer to a segment asked for; asking again")
                }
            }
            if self.pause(wait) {
                return Err(EngineError::Stopped);
            }
            wait = (wait * 2).min(Duration::from_secs(5));
        }
    }

    pub fn pause(&self, wait: Duration) -> bool {
        let step = Duration::from_millis(20);
        let mut waited = Duration::ZERO;
        while waited < wait {
            if self.is_stopped() {
                return true;
            }
            thread::sleep(step);
            waited += step;
        }
        self.is_stopped()
    }
}
