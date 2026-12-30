//! What a power loss leaves of this worker's files, for tests: each file as
//! it was when it was last made safe (synced), and what was never made safe
//! read back as zeros, at the length the file has. A directory's entries
//! (a rename, a create, a removal) are taken to stay as they are: the model
//! is of the data a power loss takes, the harm the kernel's cache does.
//! Only a removal the code says with [`removed`] is taken back by a power
//! loss, until its directory is said synced with [`dir_synced`].
//!
//! The code that makes a file safe says so with [`synced`]; outside tests it
//! does nothing.

/// Says that `path` was made safe as it is now: synced, or renamed into place
/// after it was synced.
#[cfg(not(feature = "testing"))]
pub fn synced(_path: &std::path::Path) {}

/// Whether a sync of `path` is to fail, as a disk's writeback fails: only
/// where a test asks it.
#[cfg(not(feature = "testing"))]
pub fn sync_fails(_path: &std::path::Path) -> bool {
    false
}

/// Waits as a slow disk does before a sync of `path` answers: only where a
/// test asks it.
#[cfg(not(feature = "testing"))]
pub fn sync_waits(_path: &std::path::Path) {}

/// Waits as a thread slow to start does before it begins to write `path`:
/// only where a test asks it.
#[cfg(not(feature = "testing"))]
pub fn start_waits(_path: &std::path::Path) {}

/// Says that `path` was removed, its directory not synced since: a power
/// loss puts it back as it was last made safe.
#[cfg(not(feature = "testing"))]
pub fn removed(_path: &std::path::Path) {}

/// Says that directory `dir` was synced: the removals in it are for good.
#[cfg(not(feature = "testing"))]
pub fn dir_synced(_dir: &std::path::Path) {}

/// Says that directory `dir` is about to be removed with all it holds, its
/// parent not synced after: a power loss puts it back with each file as it
/// was last made safe.
#[cfg(not(feature = "testing"))]
pub fn dir_removed(_dir: &std::path::Path) {}

/// Whether the write of a layer's record at `path` is to fail: only where a
/// test asks it.
#[cfg(not(feature = "testing"))]
pub fn record_fails(_path: &std::path::Path) -> bool {
    false
}

/// Waits as a slow disk does before the sync of a copy's segment `path`
/// answers: only where a test asks it.
#[cfg(not(feature = "testing"))]
pub fn copy_waits(_path: &std::path::Path) {}

/// A sync of the file at `path` begins: what a sync makes safe is what the
/// file held then, not what was written while it ran.
#[cfg(not(feature = "testing"))]
pub fn sync_begins(_path: &std::path::Path) {}

/// Says that `len` bytes of the file at `path` were written from `at`, as a
/// layer's part is written in place: what a sync then makes safe, or a
/// failed one loses, is kept by page. Nothing outside tests.
#[cfg(not(feature = "testing"))]
pub fn wrote(_path: &std::path::Path, _at: u64, _len: u64) {}

#[cfg(feature = "testing")]
pub use model::{
    PowerLoss, copy_syncs, copy_waits, dir_removed, dir_synced, fail_records, fail_syncs, reclaims,
    record_fails, removed, slow_copies, slow_starts, slow_syncs, start_waits, sync_begins,
    sync_fails, sync_waits, synced, watch, wrote,
};

#[cfg(feature = "testing")]
mod model {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Mutex, MutexGuard, PoisonError};

    #[derive(Default)]
    struct Watched {
        roots: Vec<PathBuf>,
        safe: HashMap<PathBuf, Vec<u8>>,
        /// Where syncs fail, for now.
        failing: Vec<PathBuf>,
        /// Where the pages a failed sync lost are reclaimed at once: read
        /// back from then on as they were last made safe, as the kernel
        /// hands them back once it has dropped them from its cache.
        reclaiming: Vec<PathBuf>,
        /// Where syncs take this long before they answer, for now.
        slow: Vec<(PathBuf, std::time::Duration)>,
        /// Where a copy's segment's sync answers only after this long.
        slow_copies: Vec<(PathBuf, std::time::Duration)>,
        /// The syncs of copies' segments begun, by the segment's path.
        copy_syncs: Vec<PathBuf>,
        /// Where a write begins only after this long, for now.
        slow_starts: Vec<(PathBuf, std::time::Duration)>,
        /// Files written in place whose writes are said ([`wrote`]), by page:
        /// what a sync makes safe, and what a failed one loses, is kept page
        /// by page, as a disk keeps it.
        pages: HashMap<PathBuf, Pages>,
        /// Files a sync of failed, of those whose writes are not said (a
        /// record written whole): as the kernel marks the pages of a failed
        /// writeback clean, a later sync answers well and makes nothing of
        /// them safe, so none of the file is counted safe again.
        failed: std::collections::HashSet<PathBuf>,
        /// Files removed whose removal is not safe yet, with what each was
        /// last made safe as, and the directory whose sync makes it safe: a
        /// power loss puts them back.
        unlinked: HashMap<PathBuf, (Vec<u8>, PathBuf)>,
        /// Where the writes of layers' records fail, for now.
        failing_records: Vec<PathBuf>,
        /// What each file held when the sync of it now under way began:
        /// what that sync makes safe, whatever is written while it runs.
        begun: HashMap<PathBuf, Vec<u8>>,
        /// The syncs of files written in place now under way, each with what
        /// its file held and the pages dirty when it began.
        syncing: Syncing,
    }

    /// The pages of a file written in place, as a disk's cache has them.
    #[derive(Default)]
    struct Pages {
        /// Written since a sync last made them safe, and not lost since: by
        /// page, the count of its writes so far.
        dirty: std::collections::BTreeMap<u64, u64>,
        /// Each page's count of writes so far.
        writes: HashMap<u64, u64>,
        /// The pages a failed sync lost, each at its count of writes then: a
        /// sync that began before that failure and answers after it makes
        /// none of them safe, as the kernel marked them clean, unless the
        /// page was written again since.
        lost: HashMap<u64, u64>,
    }

    /// A sync under way, by the file and the thread that syncs it: what it
    /// began with.
    type Syncing =
        HashMap<(PathBuf, std::thread::ThreadId), (Vec<u8>, std::collections::BTreeMap<u64, u64>)>;

    /// The size of a page of the kernel's cache.
    const PAGE: u64 = 4096;

    static WATCHED: Mutex<Option<Watched>> = Mutex::new(None);

    fn watched() -> MutexGuard<'static, Option<Watched>> {
        WATCHED.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Notes, from now on, what each file under `root` holds whenever it is
    /// made safe.
    pub fn watch(root: &Path) {
        watched()
            .get_or_insert_with(Watched::default)
            .roots
            .push(root.to_path_buf());
    }

    /// Syncs of files under `root` fail from now on, or no more.
    pub fn fail_syncs(root: &Path, failing: bool) {
        let mut watched = watched();
        let watched = watched.get_or_insert_with(Watched::default);
        watched.failing.retain(|under| under != root);
        if failing {
            watched.failing.push(root.to_path_buf());
        }
    }

    /// The pages a failed sync of a file under `root` loses are read back,
    /// from then on, as they were last made safe (zeros where never), as
    /// the kernel reads them again once it has reclaimed them; or no more.
    pub fn reclaims(root: &Path, reclaiming: bool) {
        let mut watched = watched();
        let watched = watched.get_or_insert_with(Watched::default);
        watched.reclaiming.retain(|under| under != root);
        if reclaiming {
            watched.reclaiming.push(root.to_path_buf());
        }
    }

    /// Syncs of files under `root` take `slow` before they answer from now
    /// on, or no time with zero.
    pub fn slow_syncs(root: &Path, slow: std::time::Duration) {
        let mut watched = watched();
        let watched = watched.get_or_insert_with(Watched::default);
        watched.slow.retain(|(under, _)| under != root);
        if !slow.is_zero() {
            watched.slow.push((root.to_path_buf(), slow));
        }
    }

    /// Writes of files under `root` begin only after `slow` from now on, or
    /// at once with zero.
    pub fn slow_starts(root: &Path, slow: std::time::Duration) {
        let mut watched = watched();
        let watched = watched.get_or_insert_with(Watched::default);
        watched.slow_starts.retain(|(under, _)| under != root);
        if !slow.is_zero() {
            watched.slow_starts.push((root.to_path_buf(), slow));
        }
    }

    /// Syncs of copies' segments under `root` take `slow` from now on, or
    /// no time with zero.
    pub fn slow_copies(root: &Path, slow: std::time::Duration) {
        let mut watched = watched();
        let watched = watched.get_or_insert_with(Watched::default);
        watched.slow_copies.retain(|(under, _)| under != root);
        if !slow.is_zero() {
            watched.slow_copies.push((root.to_path_buf(), slow));
        }
    }

    /// How many syncs of copies' segments under `root` have begun.
    pub fn copy_syncs(root: &Path) -> usize {
        watched().as_ref().map_or(0, |watched| {
            watched
                .copy_syncs
                .iter()
                .filter(|path| path.starts_with(root))
                .count()
        })
    }

    pub fn copy_waits(path: &Path) {
        if let Some(watched) = watched().as_mut()
            && watched.roots.iter().any(|root| path.starts_with(root))
        {
            watched.copy_syncs.push(path.to_path_buf());
        }
        let slow = watched().as_ref().and_then(|watched| {
            watched
                .slow_copies
                .iter()
                .find(|(root, _)| path.starts_with(root))
                .map(|(_, slow)| *slow)
        });
        if let Some(slow) = slow {
            std::thread::sleep(slow);
        }
    }

    pub fn start_waits(path: &Path) {
        let slow = watched().as_ref().and_then(|watched| {
            watched
                .slow_starts
                .iter()
                .find(|(root, _)| path.starts_with(root))
                .map(|(_, slow)| *slow)
        });
        if let Some(slow) = slow {
            std::thread::sleep(slow);
        }
    }

    pub fn sync_waits(path: &Path) {
        let slow = watched().as_ref().and_then(|watched| {
            watched
                .slow
                .iter()
                .find(|(root, _)| path.starts_with(root))
                .map(|(_, slow)| *slow)
        });
        if let Some(slow) = slow {
            std::thread::sleep(slow);
        }
    }

    pub fn sync_fails(path: &Path) -> bool {
        let mut watched = watched();
        let Some(watched) = watched.as_mut() else {
            return false;
        };
        if !watched.failing.iter().any(|root| path.starts_with(root)) {
            return false;
        }
        let key = (path.to_path_buf(), std::thread::current().id());
        match watched.pages.get_mut(path) {
            // The pages the sync was to write out are lost, as the kernel
            // marks a failed writeback's pages clean: each keeps what it was
            // last made safe as. A page written again since this sync began
            // is still to be written.
            Some(pages) => {
                let began = watched
                    .syncing
                    .remove(&key)
                    .map_or_else(|| pages.dirty.clone(), |(_, dirty)| dirty);
                let mut lost = Vec::new();
                for (page, writes) in began {
                    if pages.dirty.get(&page) == Some(&writes) {
                        pages.dirty.remove(&page);
                        pages.lost.insert(page, writes);
                        lost.push(page);
                    }
                }
                watched.begun.remove(path);
                if watched.reclaiming.iter().any(|root| path.starts_with(root)) {
                    reclaimed(path, &lost, watched.safe.get(path));
                }
            }
            None => {
                watched.failed.insert(path.to_path_buf());
            }
        }
        true
    }

    /// Writes back into `path` each of the `lost` pages as `safe` has it
    /// (zeros past it), as a read of a page the kernel reclaimed hands back
    /// what the disk holds.
    fn reclaimed(path: &Path, lost: &[u64], safe: Option<&Vec<u8>>) {
        use std::os::unix::fs::FileExt;
        let Ok(file) = std::fs::OpenOptions::new().write(true).open(path) else {
            return;
        };
        let len = file.metadata().map_or(0, |metadata| metadata.len());
        for page in lost {
            let from = page * PAGE;
            if from >= len {
                continue;
            }
            let to = (from + PAGE).min(len);
            let mut bytes = vec![0; usize::try_from(to - from).unwrap_or(0)];
            if let Some(safe) = safe {
                let (from, to) = (from as usize, to as usize);
                if from < safe.len() {
                    let end = to.min(safe.len());
                    bytes[..end - from].copy_from_slice(&safe[from..end]);
                }
            }
            let _ = file.write_all_at(&bytes, from);
        }
    }

    /// The writes of layers' records under `root` fail from now on, or no
    /// more.
    pub fn fail_records(root: &Path, failing: bool) {
        let mut watched = watched();
        let watched = watched.get_or_insert_with(Watched::default);
        watched.failing_records.retain(|at| at != root);
        if failing {
            watched.failing_records.push(root.to_path_buf());
        }
    }

    pub fn record_fails(path: &Path) -> bool {
        watched().as_ref().is_some_and(|watched| {
            watched
                .failing_records
                .iter()
                .any(|root| path.starts_with(root))
        })
    }

    pub fn removed(path: &Path) {
        let mut watched = watched();
        let Some(watched) = watched.as_mut() else {
            return;
        };
        if !watched.roots.iter().any(|root| path.starts_with(root)) {
            return;
        }
        // Its bytes as last made safe, or none: its entry may be safe where
        // its bytes never were (a dir's sync after its making).
        let bytes = watched.safe.remove(path).unwrap_or_default();
        watched.pages.remove(path);
        if let Some(dir) = path.parent() {
            watched
                .unlinked
                .insert(path.to_path_buf(), (bytes, dir.to_path_buf()));
        }
    }

    pub fn dir_removed(dir: &Path) {
        let mut watched = watched();
        let Some(watched) = watched.as_mut() else {
            return;
        };
        let Some(parent) = dir.parent() else {
            return;
        };
        if !watched.roots.iter().any(|root| dir.starts_with(root)) {
            return;
        }
        watched.pages.retain(|path, _| !path.starts_with(dir));
        // Every file it holds now (said before it goes), as last made safe
        // or with no bytes.
        let held: Vec<PathBuf> = std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.is_file())
            .collect();
        for path in held {
            let bytes = watched.safe.remove(&path).unwrap_or_default();
            watched.unlinked.insert(path, (bytes, parent.to_path_buf()));
        }
        // A file removed in it before, its removal not safe, now goes or
        // stays with the directory.
        for (path, (_, by)) in watched.unlinked.iter_mut() {
            if path.starts_with(dir) {
                *by = parent.to_path_buf();
            }
        }
    }

    pub fn dir_synced(dir: &Path) {
        let mut watched = watched();
        let Some(watched) = watched.as_mut() else {
            return;
        };
        watched.unlinked.retain(|_, (_, by)| by != dir);
    }

    pub fn synced(path: &Path) {
        let mut watched = watched();
        let Some(watched) = watched.as_mut() else {
            return;
        };
        if !watched.roots.iter().any(|root| path.starts_with(root)) || watched.failed.contains(path)
        {
            return;
        }
        let key = (path.to_path_buf(), std::thread::current().id());
        if let Some(pages) = watched.pages.get_mut(path) {
            // Written in place: only the pages dirty when this sync began
            // are made safe, each as it was then; a page written again since
            // stays dirty, and a page lost to a failed sync and not written
            // since keeps what it was last made safe as.
            let (bytes, began) = match watched.syncing.remove(&key) {
                Some(began) => began,
                None => match std::fs::read(path) {
                    Ok(bytes) => (bytes, pages.dirty.clone()),
                    Err(_) => return,
                },
            };
            let mut safe = watched.safe.remove(path).unwrap_or_default();
            safe.resize(bytes.len(), 0);
            for (page, writes) in began {
                // Lost to another sync's failure since this one began, and
                // not written again: this one answers well with nothing of it.
                if pages.lost.get(&page) == Some(&writes) {
                    continue;
                }
                if let Ok(from) = usize::try_from(page * PAGE) {
                    let to = (from + PAGE as usize).min(bytes.len());
                    if from < to {
                        safe[from..to].copy_from_slice(&bytes[from..to]);
                    }
                }
                if pages.dirty.get(&page) == Some(&writes) {
                    pages.dirty.remove(&page);
                }
            }
            watched.safe.insert(path.to_path_buf(), safe);
            watched.begun.remove(path);
            return;
        }
        let bytes = match watched.begun.remove(path) {
            Some(bytes) => Some(bytes),
            None => std::fs::read(path).ok(),
        };
        if let Some(bytes) = bytes {
            watched.safe.insert(path.to_path_buf(), bytes);
        }
    }

    /// `len` bytes of the file at `path` were written from `at`, in place.
    pub fn wrote(path: &Path, at: u64, len: u64) {
        let mut watched = watched();
        let Some(watched) = watched.as_mut() else {
            return;
        };
        if len == 0 || !watched.roots.iter().any(|root| path.starts_with(root)) {
            return;
        }
        let pages = watched.pages.entry(path.to_path_buf()).or_default();
        for page in at / PAGE..(at + len).div_ceil(PAGE) {
            let writes = pages.writes.entry(page).or_default();
            *writes += 1;
            pages.dirty.insert(page, *writes);
            pages.lost.remove(&page);
        }
    }

    /// A sync of `path` begins: what it makes safe once it answers is what
    /// the file holds now, as a disk's flush covers only what was written
    /// before it.
    pub fn sync_begins(path: &Path) {
        let mut watched = watched();
        let Some(watched) = watched.as_mut() else {
            return;
        };
        if !watched.roots.iter().any(|root| path.starts_with(root)) {
            return;
        }
        if let Ok(bytes) = std::fs::read(path) {
            watched.begun.insert(path.to_path_buf(), bytes);
        }
        if let Some(pages) = watched.pages.get(path)
            && let Ok(bytes) = std::fs::read(path)
        {
            let dirty = pages.dirty.clone();
            watched.syncing.insert(
                (path.to_path_buf(), std::thread::current().id()),
                (bytes, dirty),
            );
        }
    }

    /// A power loss of the host whose disk holds `root`, at the moment it is
    /// cut: what each file under it was last made safe as.
    pub struct PowerLoss {
        root: PathBuf,
        safe: HashMap<PathBuf, Vec<u8>>,
        unlinked: HashMap<PathBuf, (Vec<u8>, PathBuf)>,
    }

    impl PowerLoss {
        /// The power goes now: nothing made safe under `root` after this
        /// counts.
        pub fn cut(root: &Path) -> Self {
            let mut watched = watched();
            let watched = watched.get_or_insert_with(Watched::default);
            watched.roots.retain(|watching| watching != root);
            let safe = watched
                .safe
                .iter()
                .filter(|(path, _)| path.starts_with(root))
                .map(|(path, bytes)| (path.clone(), bytes.clone()))
                .collect();
            watched.safe.retain(|path, _| !path.starts_with(root));
            watched.pages.retain(|path, _| !path.starts_with(root));
            watched
                .syncing
                .retain(|(path, _), _| !path.starts_with(root));
            let unlinked = watched
                .unlinked
                .iter()
                .filter(|(path, _)| path.starts_with(root))
                .map(|(path, bytes)| (path.clone(), bytes.clone()))
                .collect();
            watched.unlinked.retain(|path, _| !path.starts_with(root));
            Self {
                root: root.to_path_buf(),
                safe,
                unlinked,
            }
        }

        /// Puts every file under the root back to what it was last made safe
        /// as, what was never made safe zeros, as the host finds its disk
        /// when it comes back. Answers how many files lost what they held.
        pub fn come_back(mut self) -> std::io::Result<usize> {
            let mut lost = 0;
            // A removal not made safe did not happen: the file is back as it
            // was last made safe (and kept so by the walk below), its
            // directory with it if that went too.
            for (path, (bytes, _)) in std::mem::take(&mut self.unlinked) {
                if !path.exists() {
                    if let Some(dir) = path.parent() {
                        std::fs::create_dir_all(dir)?;
                    }
                    std::fs::write(&path, &bytes)?;
                    lost += 1;
                }
                self.safe.insert(path, bytes);
            }
            let mut dirs = vec![self.root.clone()];
            while let Some(dir) = dirs.pop() {
                for entry in std::fs::read_dir(&dir)? {
                    let entry = entry?;
                    let path = entry.path();
                    let kind = entry.file_type()?;
                    if kind.is_dir() {
                        dirs.push(path);
                        continue;
                    }
                    if !kind.is_file() {
                        continue;
                    }
                    let now = std::fs::read(&path)?;
                    let back = match self.safe.get(&path) {
                        Some(safe) => safe.clone(),
                        None => vec![0; now.len()],
                    };
                    if back != now {
                        lost += 1;
                        std::fs::write(&path, &back)?;
                    }
                }
            }
            Ok(lost)
        }
    }
}

#[cfg(all(test, feature = "testing"))]
mod page_tests {
    use super::{PowerLoss, fail_syncs, sync_begins, sync_fails, synced, watch, wrote};
    use std::os::unix::fs::FileExt;

    const PAGE: usize = 4096;

    /// A file of three pages written in place, its writes said, as a
    /// layer's part is.
    fn part(root: &std::path::Path) -> (std::path::PathBuf, std::fs::File) {
        let path = root.join("0");
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .expect("a part");
        file.set_len(3 * PAGE as u64).expect("sized");
        wrote(&path, 0, 3 * PAGE as u64);
        (path, file)
    }

    fn put(path: &std::path::Path, file: &std::fs::File, page: usize, byte: u8) {
        file.write_all_at(&[byte; PAGE], (page * PAGE) as u64)
            .expect("a write");
        wrote(path, (page * PAGE) as u64, PAGE as u64);
    }

    /// As a sync of the engine's: begun, then failed or answered well.
    fn sync(path: &std::path::Path) -> bool {
        sync_begins(path);
        if sync_fails(path) {
            return false;
        }
        synced(path);
        true
    }

    fn page(path: &std::path::Path, page: usize) -> u8 {
        let bytes = std::fs::read(path).expect("read");
        bytes[page * PAGE]
    }

    /// A page dirty when a sync failed, and never written again, stays lost
    /// even when the same file is synced well later, as the kernel drops it:
    /// it reads back as it was last made safe. A page made safe before the
    /// failure stays safe.
    #[test]
    fn a_page_lost_to_a_failed_sync_and_never_written_again_stays_lost() {
        let root = tempfile::tempdir().expect("a dir");
        watch(root.path());
        let (path, file) = part(root.path());
        put(&path, &file, 0, 1);
        put(&path, &file, 1, 1);
        assert!(sync(&path), "made safe");
        put(&path, &file, 1, 2);
        fail_syncs(root.path(), true);
        assert!(!sync(&path), "the sync fails");
        fail_syncs(root.path(), false);
        put(&path, &file, 2, 3);
        assert!(sync(&path), "a later sync answers well");
        drop(file);
        PowerLoss::cut(root.path()).come_back().expect("back");
        assert_eq!(page(&path, 0), 1, "made safe before the failure: kept");
        assert_eq!(
            page(&path, 1),
            1,
            "dirty at the failure, never written again: its last safe bytes"
        );
        assert_eq!(
            page(&path, 2),
            3,
            "written after the failure and synced well: kept"
        );
    }

    /// A page lost to a failed sync, written again after it and synced well,
    /// is safe: what a fetched chunk written after a failed sync is.
    #[test]
    fn a_page_written_again_after_a_failed_sync_and_synced_well_is_safe() {
        let root = tempfile::tempdir().expect("a dir");
        watch(root.path());
        let (path, file) = part(root.path());
        put(&path, &file, 0, 5);
        fail_syncs(root.path(), true);
        assert!(!sync(&path), "the sync fails");
        fail_syncs(root.path(), false);
        put(&path, &file, 0, 5);
        assert!(sync(&path), "a later sync answers well");
        drop(file);
        PowerLoss::cut(root.path()).come_back().expect("back");
        assert_eq!(page(&path, 0), 5, "written again and synced: on the disk");
        assert_eq!(page(&path, 1), 0, "never written: zeros");
    }

    /// Two syncs of one part at once: one begun before the other fails.
    /// The failure loses the pages dirty when it began, and the first, which
    /// answers well after it, makes none of them safe (the kernel marked them
    /// clean): after a power loss they read as last made safe.
    #[test]
    fn a_sync_that_answers_well_after_another_failed_makes_its_lost_pages_safe_never() {
        let root = tempfile::tempdir().expect("a dir");
        watch(root.path());
        let (path, file) = part(root.path());
        put(&path, &file, 0, 1);
        assert!(sync(&path), "made safe");
        put(&path, &file, 0, 2);
        let (begun, failed) = (std::sync::Barrier::new(2), std::sync::Barrier::new(2));
        std::thread::scope(|threads| {
            threads.spawn(|| {
                sync_begins(&path);
                begun.wait();
                failed.wait();
                assert!(!sync_fails(&path), "this one answers well");
                synced(&path);
            });
            threads.spawn(|| {
                begun.wait();
                fail_syncs(root.path(), true);
                assert!(!sync(&path), "this one fails");
                fail_syncs(root.path(), false);
                failed.wait();
            });
        });
        drop(file);
        PowerLoss::cut(root.path()).come_back().expect("back");
        assert_eq!(
            page(&path, 0),
            1,
            "lost to the failed sync: its last safe bytes, whatever the other answered"
        );
    }
}
