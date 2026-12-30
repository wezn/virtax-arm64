use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::Duration;
use std::time::SystemTime;

use super::cluster::LayerName;
use super::engine::Engine;
use super::format::LayerState;
use super::layer::{Layer, Phase};
use super::store::unescaped;

pub(super) const DROPPED: &str = "%dropped";

/// How long the room keeper waits for a new want before it looks again.
const LOOK_AGAIN: Duration = Duration::from_secs(1);
/// How often a keeper backing off looks at the disk, which costs nothing,
/// unlike a turn: writes that begin to wait end the back-off within it.
const LOOK_BETWEEN: Duration = Duration::from_millis(200);
/// How long writes go on waiting after the keeper's first chance at the wait
/// (its first turn then, or its finding that no turn could help) before it
/// says that they wait, whatever later turns let go of: five of the
/// watcher's looks, so that a wait of a look or two, or a free figure that
/// shows a delete a look or two late, says nothing.
const SAID_AFTER: Duration = Duration::from_millis(500);
/// How old a reading of the disk may be for the keeper to act on it: the
/// watcher looks every 100 ms.
const FRESH: Duration = Duration::from_millis(500);
/// The first wait after a turn that freed less than it wanted.
const BACK_OFF_FIRST: Duration = Duration::from_secs(1);
/// The longest wait after turns that freed nothing.
const BACK_OFF_MOST: Duration = Duration::from_secs(30);

/// What the room keeper has done: its turns, the bytes they freed, how often
/// it said that the disk is short (and of those, how often that nothing here
/// could be let go of), and that it has room again.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RoomKept {
    pub turns: u64,
    pub freed: u64,
    pub short_said: u64,
    pub nothing_said: u64,
    pub back_said: u64,
}

#[derive(Debug, Default)]
pub(super) struct KeptRoom {
    turns: AtomicU64,
    freed: AtomicU64,
    short_said: AtomicU64,
    nothing_said: AtomicU64,
    back_said: AtomicU64,
    /// The disk as the watcher saw it last: a turn wants what the disk
    /// lacks when it runs, not what it lacked when it was asked for.
    seen: std::sync::Mutex<Option<SeenDisk>>,
    /// What a test runs during this keeper's next turn.
    #[cfg(feature = "testing")]
    during: DuringTurn,
}

/// What a test runs during a room keeper's next turn, on a thread of its
/// own, before the turn lets anything go.
#[cfg(feature = "testing")]
#[derive(Default)]
struct DuringTurn(std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>);

#[cfg(feature = "testing")]
impl std::fmt::Debug for DuringTurn {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("DuringTurn")
    }
}

#[cfg(feature = "testing")]
impl DuringTurn {
    fn run(&self) {
        let then = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(then) = then {
            let _ = std::thread::spawn(then).join();
        }
    }
}

/// The worker's disk as the watcher saw it: what is free of `total`, and the
/// reserve under which a disk's writes wait.
#[derive(Debug, Clone, Copy)]
struct SeenDisk {
    free: u64,
    reserve: u64,
    total: u64,
    /// Which look of the watcher it is, counted from one.
    look: u64,
    /// When the watcher took it.
    at: std::time::Instant,
    /// How many times, up to this look, the disk's writes went on after
    /// waiting: the keeper sees each wait end, even one it did not look at.
    went_on: u64,
}

/// The disk's writes waiting: what the keeper's turns let go of meanwhile,
/// since when, and whether it said that they wait.
#[derive(Debug, Clone, Copy, Default)]
struct Waiting {
    /// The disk's `went_on` when the wait began.
    went_on: u64,
    freed: u64,
    /// The keeper's first chance at the wait: its first turn while they
    /// wait, or its finding that no turn could help them.
    since: Option<std::time::Instant>,
    said: bool,
}

impl SeenDisk {
    /// How much room to make: under the reserve and a margin of 1/64 of the
    /// disk, enough for twice the margin above the reserve; else none.
    fn want(self) -> u64 {
        let margin = self.total / 64;
        match self.free < self.reserve.saturating_add(margin) {
            true => self.reserve.saturating_add(2 * margin) - self.free,
            false => 0,
        }
    }

    /// Whether a disk's writes wait now.
    fn writes_wait(self) -> bool {
        self.free < self.reserve
    }
}

/// How long the keeper waits after a turn that freed `freed`, less than it
/// wanted, the wait before it being `before`: twice that while turns free
/// nothing, up to `BACK_OFF_MOST`, and the first wait again after a turn
/// that freed something.
fn next_wait(before: Option<Duration>, freed: u64) -> Duration {
    match before {
        Some(wait) if freed == 0 => (wait * 2).min(BACK_OFF_MOST),
        _ => BACK_OFF_FIRST,
    }
}

/// A turn that freed less than it wanted: the keeper waits until `until`,
/// or until a local copy may have become droppable after `seen`.
#[derive(Debug, Clone, Copy)]
struct BackingOff {
    until: std::time::Instant,
    wait: Duration,
    seen: u64,
    /// What the turn before it let go of.
    freed: u64,
}

fn allocated(path: &Path) -> u64 {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => fs::read_dir(path)
            .map(|entries| {
                entries
                    .filter_map(Result::ok)
                    .map(|entry| allocated(&entry.path()))
                    .sum()
            })
            .unwrap_or(0),
        Ok(metadata) => metadata.blocks().saturating_mul(512),
        Err(_) => 0,
    }
}

fn newest(path: &Path) -> SystemTime {
    fs::read_dir(path)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .filter_map(|entry| entry.metadata().ok()?.modified().ok())
                .max()
                .unwrap_or(SystemTime::UNIX_EPOCH)
        })
        .unwrap_or(SystemTime::UNIX_EPOCH)
}

pub(super) fn deleted(paths: &[PathBuf]) -> u64 {
    let mut freed = 0;
    for path in paths {
        let size = allocated(path);
        let removed = match fs::symlink_metadata(path) {
            Ok(metadata) if metadata.is_dir() => fs::remove_dir_all(path),
            Ok(_) => fs::remove_file(path),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        };
        match removed {
            Ok(()) => freed += size,
            Err(error) => {
                tracing::warn!(path = %path.display(), %error, "a local copy was not deleted")
            }
        }
    }
    freed
}

impl Engine {
    fn dropped_dir(&self) -> PathBuf {
        self.shared.layers_root.join(DROPPED)
    }

    /// Deletes what an earlier drop of whole directories left half deleted.
    pub(super) fn clear_dropped(&self) {
        deleted(&[self.dropped_dir()]);
    }

    /// The directories of layers no machine here uses and nothing pushes,
    /// whose every byte is in the pool, least recently used first.
    fn closed_and_whole(&self) -> Vec<(SystemTime, LayerName, PathBuf)> {
        let open: BTreeSet<LayerName> = self
            .open_layers()
            .iter()
            .map(|layer| layer.name.clone())
            .collect();
        let served = self.layers_in_use();
        let pushing: BTreeSet<LayerName> = self.left_to_push().into_iter().collect();
        let Ok(entries) = fs::read_dir(&self.shared.layers_root) else {
            return Vec::new();
        };
        let mut found: Vec<(SystemTime, LayerName, PathBuf)> = entries
            .filter_map(Result::ok)
            .filter_map(|entry| {
                let name = LayerName::from(unescaped(entry.file_name().to_str()?)?);
                if open.contains(&name) || served.contains(&name) || pushing.contains(&name) {
                    return None;
                }
                let path = entry.path();
                // Nothing is dropped of a dir whose links cannot be read.
                if self.shared.followers.unread_why(&path).is_some() {
                    return None;
                }
                let state = LayerState::decode(&fs::read(path.join("layer")).ok()?).ok()?;
                (state.local_from == u64::MAX || self.shared.told_whole(&name))
                    .then(|| (newest(&path), name, path))
            })
            .collect();
        found.sort();
        found
    }

    fn drop_closed(&self, name: &LayerName, path: &Path) -> u64 {
        static DROPS: AtomicU64 = AtomicU64::new(0);
        let away = {
            let _forgetting = self.forgetting();
            if self.open_layers().iter().any(|layer| layer.name == *name) {
                return 0;
            }
            let away = self.dropped_dir().join(format!(
                "{}-{}",
                DROPS.fetch_add(1, Ordering::Relaxed),
                path.file_name()
                    .and_then(|file| file.to_str())
                    .unwrap_or("layer")
            ));
            if let Err(error) =
                fs::create_dir_all(self.dropped_dir()).and_then(|()| fs::rename(path, &away))
            {
                tracing::warn!(layer = %name, %error, "a layer's local copy was not set aside");
                return 0;
            }
            away
        };
        deleted(&[away])
    }

    /// Sets the dir of `layer`, given up here, aside among those dropped,
    /// to be deleted once nothing of the layer runs: none when it cannot be
    /// set aside (it is then removed where it is).
    pub(super) fn set_dir_aside(&self, layer: &Layer) -> Option<PathBuf> {
        static ASIDE: AtomicU64 = AtomicU64::new(0);
        let path = layer.store.dir();
        let away = self.dropped_dir().join(format!(
            "given-up-{}-{}",
            ASIDE.fetch_add(1, Ordering::Relaxed),
            path.file_name()
                .and_then(|file| file.to_str())
                .unwrap_or("layer")
        ));
        match fs::create_dir_all(self.dropped_dir()).and_then(|()| fs::rename(path, &away)) {
            Ok(()) => Some(away),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && !path.exists() => None,
            Err(error) => {
                tracing::warn!(layer = %layer.name, %error, "a given-up layer's dir was not set aside; it is removed where it is");
                None
            }
        }
    }

    fn drop_open(layer: &Arc<Layer>) -> u64 {
        let Some(to) = layer.droppable_to() else {
            return 0;
        };
        match layer.drop_local(to) {
            Ok(paths) => deleted(&paths),
            Err(error) => {
                tracing::warn!(layer = %layer.name, %error, "a layer's local copies were not let go of");
                0
            }
        }
    }

    /// Lets go of local copies of what is in the pool until `want` bytes are
    /// free again: first the directories of layers nothing here uses, then
    /// the local copies of layers that are whole, then the pushed segments of
    /// live layers, each least recently read first. Nothing unpushed goes,
    /// nothing a read is in, and nothing of a pinned layer. Answers how much
    /// it freed.
    pub fn make_room(&self, want: u64) -> u64 {
        // The pins' copies from before the start that no pin claimed yet go
        // first: room that is no one's.
        let mut freed = self.free_unclaimed();
        // Parts set aside past a log's end go before anything served.
        freed += super::store::free_set_aside(&self.shared.layers_root);
        for (_, name, path) in self.closed_and_whole() {
            if freed >= want {
                return freed;
            }
            let dropped = self.drop_closed(&name, &path);
            if dropped > 0 {
                tracing::info!(layer = %name, bytes = dropped, "a layer's local copy is dropped; it is read from the pool");
            }
            freed += dropped;
        }
        let mut open = self.open_layers();
        open.retain(|layer| !self.is_pinned(&layer.name));
        open.sort_by_key(|layer| (layer.phase() != Phase::Whole, layer.last_read()));
        for layer in &open {
            if freed >= want {
                return freed;
            }
            let dropped = Self::drop_open(layer);
            if dropped > 0 {
                tracing::info!(layer = %layer.name, bytes = dropped, "local copies of a layer in the pool are dropped");
            }
            freed += dropped;
        }
        freed
    }

    /// Starts the thread that makes room whenever `room_seen` asks for it,
    /// for what the disk lacks as the watcher saw it last. A turn that frees
    /// less than it wanted waits before the next, until a local copy may
    /// have become droppable (`Shared::may_drop`) or for a time that starts
    /// at a second and doubles up to 30 seconds while turns free nothing: a
    /// disk that is short with nothing here to let go of is not scanned again
    /// and again. When the disk's writes wait and a turn cannot free enough
    /// for them, it says so once; and once more when they go on.
    pub(super) fn keep_room(engine: &Arc<Engine>) {
        let weak = Arc::downgrade(engine);
        let wanted = Arc::clone(&engine.wanted);
        let shared = Arc::clone(&engine.shared);
        let kept = Arc::clone(&engine.kept_room);
        engine.shared.spawn("virtax-room".to_owned(), move || {
            let mut backing_off: Option<BackingOff> = None;
            // While the disk's writes wait: what turns let go of meanwhile,
            // since when they have waited with no turn that could help, and
            // whether the WARN was said.
            let mut waiting: Option<Waiting> = None;
            // The watcher's last look when the last turn ended: a turn runs
            // only on a look taken after it, which sees what that turn freed.
            let mut ended_at_look = 0;
            while !shared.is_stopped() {
                {
                    let (asked, asking) = &*wanted;
                    let mut asked = asked.lock().unwrap_or_else(PoisonError::into_inner);
                    if *asked == 0 {
                        asked = asking
                            .wait_timeout(asked, LOOK_AGAIN)
                            .unwrap_or_else(PoisonError::into_inner)
                            .0;
                    }
                    *asked = 0;
                }
                if let Some(engine) = weak.upgrade() {
                    engine.seen_packed.let_go_idle();
                }
                let Some(disk) = *kept.seen.lock().unwrap_or_else(PoisonError::into_inner)
                else {
                    continue;
                };
                // A reading the watcher did not renew (it could not see the
                // disk) is acted on no more: nothing is let go of on it.
                if disk.at.elapsed() > FRESH {
                    continue;
                }
                if let Some(was) = waiting
                    && (!disk.writes_wait() || was.went_on != disk.went_on)
                {
                    waiting = None;
                    if was.said {
                        kept.back_said.fetch_add(1, Ordering::Relaxed);
                        tracing::info!(
                            free_mib = disk.free >> 20,
                            "the worker's disk has room again: its writes go on"
                        );
                    }
                }
                if disk.writes_wait() && waiting.is_none() {
                    waiting = Some(Waiting {
                        went_on: disk.went_on,
                        ..Waiting::default()
                    });
                }
                // Writes that have gone on waiting SAID_AFTER since the keeper's
                // first chance at the wait: said once while they wait. Not as
                // "nothing can be let go of" while something became droppable
                // after the last turn: the turn it is owed comes first.
                let undropped = backing_off
                    .is_none_or(|off| shared.droppable_count() == off.seen);
                if let Some(now) = waiting.as_mut()
                    && !now.said
                    && now.since.is_some_and(|since| since.elapsed() >= SAID_AFTER)
                    && (now.freed > 0 || undropped)
                {
                    now.said = true;
                    kept.short_said.fetch_add(1, Ordering::Relaxed);
                    let short_mib = disk.reserve.saturating_sub(disk.free) >> 20;
                    match now.freed {
                        0 => {
                            kept.nothing_said.fetch_add(1, Ordering::Relaxed);
                            tracing::warn!(
                            short_mib,
                            free_mib = disk.free >> 20,
                            reserve_mib = disk.reserve >> 20,
                            "the worker's disk is short by {short_mib} MiB of its reserve and nothing here can be let go of: its writes wait"
                            );
                        }
                        freed => tracing::warn!(
                            short_mib,
                            freed_mib = freed >> 20,
                            free_mib = disk.free >> 20,
                            reserve_mib = disk.reserve >> 20,
                            "the worker's disk is short by {short_mib} MiB of its reserve though {} MiB was let go of: its writes wait",
                            freed >> 20
                        ),
                    }
                }
                if disk.look <= ended_at_look {
                    continue;
                }
                let want = disk.want();
                if want == 0 {
                    continue;
                }
                if let Some(off) = backing_off {
                    let now = std::time::Instant::now();
                    let droppable = shared.droppable_count() != off.seen;
                    // Writes that begin to wait end the wait only when the
                    // last turn let go of something: else no turn can help
                    // them until something becomes droppable.
                    let newly_waiting = waiting.is_some_and(|now| now.since.is_none());
                    if now < off.until && !droppable && !(newly_waiting && off.freed > 0) {
                        if let Some(now) = waiting.as_mut()
                            && now.since.is_none()
                        {
                            now.since = Some(std::time::Instant::now());
                        }
                        shared.wait_droppable(off.seen, (off.until - now).min(LOOK_BETWEEN));
                        continue;
                    }
                }
                let Some(engine) = weak.upgrade() else {
                    return;
                };
                let seen = shared.droppable_count();
                #[cfg(feature = "testing")]
                kept.during.run();
                let freed = engine.make_room(want);
                drop(engine);
                ended_at_look = kept
                    .seen
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .map_or(0, |seen| seen.look);
                // The clock of a wait starts at the keeper's first chance at
                // it, and only then.
                if let Some(now) = waiting.as_mut() {
                    now.since.get_or_insert_with(std::time::Instant::now);
                    now.freed += freed;
                }
                kept.turns.fetch_add(1, Ordering::Relaxed);
                kept.freed.fetch_add(freed, Ordering::Relaxed);
                crate::metered::evicted(freed);
                tracing::debug!(want, freed, "room was made on the worker's disk");
                if freed >= want {
                    backing_off = None;
                    continue;
                }
                let wait = next_wait(backing_off.map(|off| off.wait), freed);
                backing_off = Some(BackingOff {
                    until: std::time::Instant::now() + wait,
                    wait,
                    seen,
                    freed,
                });
            }
        });
    }

    /// Whether a pin's fetch may take a step of `bytes`: the disk, as the
    /// watcher saw it last, keeps above the line under which it is tight
    /// after it, a margin above the mark at which room is made, so that a
    /// pin's fetch never has the keeper let go of what machines read. A
    /// step taken between two looks the watcher has not seen yet is within
    /// that margin. Before the watcher's first look, the disk is taken to
    /// have room.
    pub(super) fn room_for(&self, bytes: u64) -> bool {
        if self.tight.load(Ordering::Acquire) {
            return false;
        }
        self.kept_room
            .seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_none_or(|disk| {
                let line = disk.reserve.saturating_add(2 * (disk.total / 64));
                disk.free >= line.saturating_add(bytes)
            })
    }

    /// For a test: runs `then` on a thread of its own during the room
    /// keeper's next turn, before it lets anything go.
    #[cfg(feature = "testing")]
    pub fn during_next_turn(&self, then: impl FnOnce() + Send + 'static) {
        *self
            .kept_room
            .during
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Box::new(then));
    }

    /// For a test: says that a local copy may have become droppable, as a
    /// push that crossed a segment does.
    #[cfg(feature = "testing")]
    pub fn say_droppable(&self) {
        self.shared.may_drop();
    }

    /// For a test: how many times a local copy may have become droppable so
    /// far, which ends a back-off by itself.
    #[cfg(feature = "testing")]
    pub fn droppable_said(&self) -> u64 {
        self.shared.droppable_count()
    }

    /// What the room keeper has done so far.
    pub fn room_kept(&self) -> RoomKept {
        RoomKept {
            turns: self.kept_room.turns.load(Ordering::Relaxed),
            freed: self.kept_room.freed.load(Ordering::Relaxed),
            short_said: self.kept_room.short_said.load(Ordering::Relaxed),
            nothing_said: self.kept_room.nothing_said.load(Ordering::Relaxed),
            back_said: self.kept_room.back_said.load(Ordering::Relaxed),
        }
    }

    /// What the file system the local layers are on has free, of `total`,
    /// against the `reserve` under which a disk's writes wait. Under the
    /// reserve and a margin of 1/64 of the disk, room is made for twice the
    /// margin above the reserve; and until there is that much free, what a
    /// read fetches from the pool is not kept.
    pub fn room_seen(&self, free: u64, reserve: u64, total: u64) {
        let margin = total / 64;
        let enough = reserve.saturating_add(2 * margin);
        let tight = free < enough;
        if self.tight.swap(tight, Ordering::AcqRel) != tight {
            match tight {
                true => tracing::info!(
                    free,
                    reserve,
                    "the worker's disk is short: fetched chunks are not kept"
                ),
                false => tracing::info!(
                    free,
                    reserve,
                    "the worker's disk has room again: fetched chunks are kept"
                ),
            }
        }
        let (disk, turned) = {
            let mut seen = self
                .kept_room
                .seen
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let before = *seen;
            let disk = SeenDisk {
                free,
                reserve,
                total,
                look: seen.map_or(1, |before| before.look + 1),
                at: std::time::Instant::now(),
                went_on: seen.map_or(0, |before| {
                    before.went_on + u64::from(before.writes_wait() && free >= reserve)
                }),
            };
            *seen = Some(disk);
            let turned = before.is_some_and(|before| before.writes_wait() != disk.writes_wait());
            (disk, turned)
        };
        // Asked for room, and told whenever the disk's writes begin or stop
        // waiting, so that the keeper sees each wait begin and end.
        if disk.want() > 0 || turned {
            let (asked, asking) = &*self.wanted;
            *asked.lock().unwrap_or_else(PoisonError::into_inner) = 1;
            asking.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_wait_doubles_only_while_turns_free_nothing_and_stops_at_thirty_seconds() {
        let first = next_wait(None, 0);
        assert_eq!(first, BACK_OFF_FIRST);
        assert_eq!(next_wait(Some(first), 0), 2 * BACK_OFF_FIRST);
        assert_eq!(
            next_wait(Some(Duration::from_secs(8)), 0),
            Duration::from_secs(16)
        );
        assert_eq!(next_wait(Some(Duration::from_secs(16)), 0), BACK_OFF_MOST);
        assert_eq!(next_wait(Some(BACK_OFF_MOST), 0), BACK_OFF_MOST);
        assert_eq!(
            next_wait(Some(Duration::from_secs(16)), 1),
            BACK_OFF_FIRST,
            "a turn that freed something, if not all it wanted, starts over"
        );
        assert_eq!(BACK_OFF_MOST, Duration::from_secs(30));
    }
}
