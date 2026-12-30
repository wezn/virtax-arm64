//! The assets machines were shown, as files this worker's vmms keep in their
//! cache (`seen/<name>.assets`): one is made at every start over the guest's
//! directories that changed, at every file a machine gains, and at every
//! fetch from a peer or the pool. Nothing else removes them. Each is kept
//! while a vmm here maps it, while it is the guest's directories' own, and
//! while it was used lately; past [`BUDGET`] the rest go, the longest unused
//! first. A state whose assets went is carried on over its point's copy in
//! the pool, which the worker brings when its vmm says it has them not.

use std::collections::BTreeSet;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use virtax_vmm::assets::seen::SEEN;

/// How much of the worker's disk the assets seen here may take, by their
/// blocks, beyond those kept whatever their size.
pub const BUDGET: u64 = 2 << 30;

/// How long a file used is kept whatever the budget: what a vmm made or was
/// handed a moment ago may not be mapped yet.
pub const LATELY: Duration = Duration::from_secs(600);

/// How much of the cache's disk must stay free: below it, the assets seen
/// here go past the budget too, the longest unused first, so that a vmm can
/// still make the assets a start needs.
pub const LOW: u64 = 2 << 30;

/// Where the vmms of a build before kept their assets: tmpfs, memory.
pub const BEFORE: &str = "/run/virtax/assets";

const SUFFIX: &str = ".assets";

#[derive(Debug, Clone, PartialEq, Eq)]
struct Seen {
    path: PathBuf,
    bytes: u64,
    used: SystemTime,
}

/// The assets files in `cache`.
fn seen_in(cache: &Path) -> Vec<Seen> {
    let Ok(entries) = std::fs::read_dir(cache.join(SEEN)) else {
        return Vec::new();
    };
    entries
        .filter_map(Result::ok)
        .filter(|entry| {
            entry.file_name().to_str().is_some_and(|name| {
                name.strip_suffix(SUFFIX).is_some_and(|stem| {
                    !stem.is_empty() && stem.bytes().all(|byte| byte.is_ascii_hexdigit())
                })
            })
        })
        .filter_map(|entry| {
            let metadata = entry.metadata().ok().filter(std::fs::Metadata::is_file)?;
            let used = [metadata.accessed(), metadata.modified()]
                .into_iter()
                .filter_map(Result::ok)
                .max()?;
            Some(Seen {
                path: entry.path(),
                bytes: metadata.blocks().saturating_mul(512),
                used,
            })
        })
        .collect()
}

/// The files under `directory` some process here maps, as /proc says, with
/// every link in their path resolved, as the kernel prints them.
pub use virtax_vmm::assets::seen::mapped_under;

/// `path` with every link in it resolved, as the kernel prints a mapping's
/// path; as it is given when it cannot be resolved (it is gone).
fn resolved(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// What a sweep of the assets seen here came to.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Swept {
    pub removed: Vec<PathBuf>,
    /// The bytes the files left take.
    pub left: u64,
}

/// The bytes free for an unprivileged writer on the filesystem of `path`.
pub fn free_at(path: &Path) -> Option<u64> {
    let path =
        std::ffi::CString::new(std::os::unix::ffi::OsStrExt::as_bytes(path.as_os_str())).ok()?;
    // SAFETY: a zeroed statvfs is a valid value for the call to fill.
    let mut found: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `path` is NUL-terminated and outlives the call, which fills `found`.
    if unsafe { libc::statvfs(path.as_ptr(), &raw mut found) } != 0 {
        return None;
    }
    Some(found.f_bavail.saturating_mul(found.f_frsize))
}

/// Removes the assets seen in `cache` past `budget`, and further while
/// `free` says the disk has less than [`LOW`] free, the longest unused
/// first, but none of `kept` (mapped by a vmm, or the guest directories'
/// own) and none used since `now - LATELY`; and with each file removed the
/// pointers to it from the digests of directories that made it. Then the
/// digests kept under looks whose pointer is gone.
pub fn sweep(
    cache: &Path,
    kept: &BTreeSet<PathBuf>,
    budget: u64,
    now: SystemTime,
    free: &dyn Fn() -> Option<u64>,
) -> Swept {
    let short = || free().is_some_and(|free| free < LOW);
    // Both sides compared as the kernel prints a mapping: every link in the
    // cache's path, or a kept file's, resolved.
    let cache = &resolved(cache);
    let kept: BTreeSet<PathBuf> = kept.iter().map(|path| resolved(path)).collect();
    let kept = &kept;
    let mut all = seen_in(cache);
    let mut left: u64 = all.iter().map(|seen| seen.bytes).sum();
    let lately = now.checked_sub(LATELY).unwrap_or(SystemTime::UNIX_EPOCH);
    all.retain(|seen| !kept.contains(&seen.path) && seen.used < lately);
    all.sort_by_key(|seen| seen.used);
    let mut removed = Vec::new();
    for seen in all {
        if left <= budget && !short() {
            break;
        }
        match std::fs::remove_file(&seen.path) {
            Ok(()) => {
                left = left.saturating_sub(seen.bytes);
                removed.push(seen.path);
            }
            Err(error) => {
                tracing::warn!(file = %seen.path.display(), %error, "assets seen here past the budget are not removed");
            }
        }
    }
    if !removed.is_empty() {
        forget_pointers(cache, &removed);
    }
    forget_looks(cache, lately);
    if let Some(free) = free().filter(|free| *free < LOW) {
        tracing::warn!(free, low = LOW, cache = %cache.display(), "the worker's disk is short of room for the assets seen here, with none left to remove that is not in use: a start whose assets must be made may fail for want of room");
    }
    Swept { removed, left }
}

/// Removes the digests kept under looks (`looked/<key>`) in `cache` whose
/// `<digest>.seen` pointer is gone, and that were written before `lately`:
/// a look kept a moment ago may wait for its pointer to be written.
fn forget_looks(cache: &Path, lately: SystemTime) {
    let directory = cache.join(virtax_vmm::assets::look::LOOKED);
    let Ok(entries) = std::fs::read_dir(&directory) else {
        return;
    };
    for entry in entries.filter_map(Result::ok) {
        let path = entry.path();
        let old = entry
            .metadata()
            .ok()
            .filter(std::fs::Metadata::is_file)
            .and_then(|metadata| metadata.modified().ok())
            .is_some_and(|modified| modified < lately);
        if !old {
            continue;
        }
        let pointed = std::fs::read_to_string(&path)
            .ok()
            .is_some_and(|digest| cache.join(format!("{}.seen", digest.trim())).is_file());
        if !pointed {
            let _ = std::fs::remove_file(&path);
        }
    }
}

/// Removes the pointers (`<digest>.seen`) in `cache` that name one of the
/// files `removed`: the directories they were made of are shown again by
/// making their assets again, as if never made.
fn forget_pointers(cache: &Path, removed: &[PathBuf]) {
    let Ok(entries) = std::fs::read_dir(cache) else {
        return;
    };
    for entry in entries.filter_map(Result::ok) {
        let path = entry.path();
        if path.extension().is_none_or(|extension| extension != "seen") || !path.is_file() {
            continue;
        }
        let Some(named) = std::fs::read_to_string(&path)
            .ok()
            .map(|name| cache.join(SEEN).join(format!("{}{SUFFIX}", name.trim())))
        else {
            continue;
        };
        if removed.contains(&named) {
            let _ = std::fs::remove_file(&path);
        }
    }
}

/// The files under `directory` some process here holds open, as
/// /proc/*/fd says, resolved as the kernel prints them: a vmm that opened a
/// file it will map, or names one it has not mapped yet.
pub fn open_under(directory: &Path) -> BTreeSet<PathBuf> {
    let directory = resolved(directory);
    let mut open = BTreeSet::new();
    let Ok(processes) = std::fs::read_dir("/proc") else {
        return open;
    };
    for process in processes.filter_map(Result::ok) {
        if !process
            .file_name()
            .to_str()
            .is_some_and(|name| name.bytes().all(|byte| byte.is_ascii_digit()))
        {
            continue;
        }
        let Ok(descriptors) = std::fs::read_dir(process.path().join("fd")) else {
            continue;
        };
        for descriptor in descriptors.filter_map(Result::ok) {
            let Ok(target) = std::fs::read_link(descriptor.path()) else {
                continue;
            };
            let target = PathBuf::from(
                target
                    .to_string_lossy()
                    .trim_end_matches(" (deleted)")
                    .to_owned(),
            );
            if target.starts_with(&directory) {
                open.insert(target);
            }
        }
    }
    open
}

/// Brings the assets a build before kept in `before` into `cache`: those
/// `in_use` (a process maps or holds open, or a vmm names), and then the
/// most lately used while they fit in `budget`, each copied whole under its
/// own name (one there already is left as it is). Nothing is removed from
/// `before` while any of its files is in use: that is a vmm of a build
/// before, which may name any file there next, an old one included (a vmm
/// names the file already there when it makes the same assets again). Once
/// none is, and every copy wanted went through, everything in `before`
/// goes, the directory with it. Says how many were copied.
pub fn carry_over(before: &Path, cache: &Path, in_use: &BTreeSet<PathBuf>, budget: u64) -> usize {
    let (before, cache) = (&resolved(before), &resolved(cache));
    if before == cache {
        return 0;
    }
    let in_use: BTreeSet<PathBuf> = in_use.iter().map(|path| resolved(path)).collect();
    let mut all = seen_in(before);
    all.sort_by_key(|seen| (!in_use.contains(&seen.path), std::cmp::Reverse(seen.used)));
    let into = cache.join(SEEN);
    let (mut copied, mut taken, mut failed) = (0, 0u64, false);
    for seen in all {
        let Some(name) = seen.path.file_name() else {
            continue;
        };
        let target = into.join(name);
        let wanted = in_use.contains(&seen.path) || taken.saturating_add(seen.bytes) <= budget;
        if wanted && !target.exists() {
            let making = into.join(format!(".{}.carried", name.to_string_lossy()));
            let done = std::fs::create_dir_all(&into)
                .and_then(|()| std::fs::copy(&seen.path, &making))
                .and_then(|_| std::fs::rename(&making, &target));
            match done {
                Ok(()) => copied += 1,
                Err(error) => {
                    let _ = std::fs::remove_file(&making);
                    tracing::warn!(file = %seen.path.display(), %error, "assets a build before kept in memory are not carried to the worker's disk: they are left where they are");
                    failed = true;
                    continue;
                }
            }
        }
        if wanted {
            taken = taken.saturating_add(seen.bytes);
        }
    }
    // A copy that failed leaves everything where it is, to be tried again
    // at the next pass: what it says stays true.
    if in_use.is_empty() && !failed {
        let _ = std::fs::remove_dir_all(before);
    }
    copied
}

/// How often the assets seen here are swept.
const EVERY: Duration = Duration::from_secs(600);

/// How long a vmm is given to say what assets its machine sees.
const ASKING: Duration = Duration::from_secs(2);

/// How many vmms are asked at once.
const ASKED_AT_ONCE: usize = 32;

/// What the vmms here said their machines see.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Named {
    /// The files they named.
    pub files: BTreeSet<PathBuf>,
    /// The sockets of the vmms that listen but did not say in time: a vmm in
    /// the middle of a capture, a hibernation or a resize holds what it
    /// would say with, and the file it names may be read next. While any is
    /// here, nothing is removed. Each with what it answered instead.
    pub unanswered: std::collections::BTreeMap<PathBuf, String>,
}

/// What the vmm on `socket` says its machine sees.
enum Said {
    File(PathBuf),
    /// It answered, and names no file: a spare, or a machine with no assets.
    Nothing,
    /// It listens and did not say in time, or failed to: why.
    Unanswered(String),
    /// Nothing listens there: what is left of a vmm that ended.
    Gone,
}

async fn ask(socket: PathBuf) -> (PathBuf, Said) {
    #[cfg(test)]
    assert!(
        !socket.ends_with("vmm.panics.sock"),
        "an ask that panics, for a test"
    );
    let mut orders = crate::vmm::orders(&socket);
    let said = match tokio::time::timeout(ASKING, orders.seen(virtax_vmm::SeenRequest {})).await {
        Ok(Ok(seen)) => {
            let file = seen.into_inner().file;
            match file.is_empty() {
                true => Said::Nothing,
                false => Said::File(PathBuf::from(file)),
            }
        }
        Ok(Err(status)) if status.code() == tonic::Code::FailedPrecondition => Said::Nothing,
        Ok(Err(status)) if crate::vmm::listened(&socket) => Said::Unanswered(format!(
            "it answered {:?}: {}",
            status.code(),
            status.message()
        )),
        Err(_) if crate::vmm::listened(&socket) => {
            Said::Unanswered(format!("it did not answer within {} s", ASKING.as_secs()))
        }
        _ => Said::Gone,
    };
    (socket, said)
}

/// What the vmms listening in `vmms` say their machines see now, all of
/// them asked at once, [`ASKED_AT_ONCE`] at a time. Every vmm is asked, of
/// this build or one before: a vmm before this build names the file its
/// gained assets were kept in without mapping it, and a file a vmm names is
/// one a capture, a hibernation or a move of its machine reads.
pub async fn named_by_vmms(vmms: &Path) -> Named {
    let mut named = Named::default();
    let Ok(entries) = std::fs::read_dir(vmms) else {
        return named;
    };
    let sockets: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|socket| {
            socket
                .extension()
                .is_some_and(|extension| extension == "sock")
        })
        .collect();
    let mut asking = tokio::task::JoinSet::new();
    // Which socket each ask is of: one whose task panicked is unanswered,
    // as one that did not say in time is.
    let mut asked_of = std::collections::HashMap::new();
    let mut sockets = sockets.into_iter();
    loop {
        while asking.len() < ASKED_AT_ONCE {
            let Some(socket) = sockets.next() else {
                break;
            };
            let task = asking.spawn(ask(socket.clone()));
            asked_of.insert(task.id(), socket);
        }
        let Some(asked) = asking.join_next_with_id().await else {
            break;
        };
        let (socket, said) = match asked {
            Ok((_, asked)) => asked,
            Err(failed) => match asked_of.remove(&failed.id()) {
                Some(socket) => (
                    socket,
                    Said::Unanswered(format!("asking it failed: {failed}")),
                ),
                None => continue,
            },
        };
        match said {
            Said::File(file) => {
                named.files.insert(file);
            }
            Said::Unanswered(why) => {
                named.unanswered.insert(socket, why);
            }
            Said::Nothing | Said::Gone => {}
        }
    }
    named
}

/// One pass over the assets seen in `cache`: what a build before kept in
/// [`BEFORE`] is carried over, then the cache is swept, keeping what a
/// process here maps, what a vmm `named`, and the assets of the guest's
/// directories `guest` (made there if they are not yet). Nothing at all
/// when a vmm that listens did not say what it names.
pub fn pass(
    cache: &Path,
    guest: Option<&Path>,
    named: &Named,
    budget: u64,
    free: &dyn Fn() -> Option<u64>,
) -> Swept {
    // A vmm that did not say may name a file no one maps: nothing goes,
    // and the next pass asks again.
    if !named.unanswered.is_empty() {
        return Swept::default();
    }
    let named = &named.files;
    let before = Path::new(BEFORE);
    let mut mapped_before = mapped_under(&before.join(SEEN));
    mapped_before.extend(open_under(&before.join(SEEN)));
    mapped_before.extend(
        named
            .iter()
            .filter(|file| file.starts_with(before))
            .cloned(),
    );
    let carried = carry_over(before, cache, &mapped_before, budget);
    if carried > 0 {
        tracing::info!(carried, from = %before.display(), to = %cache.display(), "assets a build before kept in memory are carried to the worker's disk");
    }
    let mut kept = mapped_under(&cache.join(SEEN));
    kept.extend(named.iter().cloned());
    if let Some(guest) = guest {
        let own = virtax_vmm::assets::Assets {
            from: vec![guest.to_path_buf()],
        };
        match own.image(cache) {
            Ok(path) => {
                kept.insert(path);
            }
            Err(error) => {
                tracing::warn!(error = %anyhow::Error::from(error), "the guest's own assets are not made: every assets seen here may be swept");
            }
        }
    }
    let swept = sweep(cache, &kept, budget, SystemTime::now(), free);
    if !swept.removed.is_empty() {
        tracing::info!(
            removed = swept.removed.len(),
            left = swept.left,
            budget,
            "assets seen here and unused the longest are removed past the budget"
        );
    }
    swept
}

/// Keeps the assets seen in `cache` until `stop`: a [`pass`] every
/// [`EVERY`], after asking every vmm in `vmms` what its machine sees.
pub async fn keep(
    cache: PathBuf,
    guest: Option<PathBuf>,
    vmms: PathBuf,
    stop: tokio_util::sync::CancellationToken,
) {
    let mut said_unanswered: BTreeSet<PathBuf> = BTreeSet::new();
    loop {
        let named = named_by_vmms(&vmms).await;
        for (socket, why) in &named.unanswered {
            if !said_unanswered.contains(socket) {
                tracing::warn!(socket = %socket.display(), why, "a vmm here did not say what assets its machine sees ({why}): no assets seen here are removed until it does");
            }
        }
        said_unanswered = named.unanswered.keys().cloned().collect();
        let (cache, guest) = (cache.clone(), guest.clone());
        let passed = tokio::task::spawn_blocking(move || {
            pass(&cache, guest.as_deref(), &named, BUDGET, &|| {
                free_at(&cache)
            });
        });
        tokio::select! {
            _ = passed => {}
            () = stop.cancelled() => return,
        }
        tokio::select! {
            () = tokio::time::sleep(EVERY) => {}
            () = stop.cancelled() => return,
        }
    }
}

#[cfg(test)]
#[path = "seen_kept_tests.rs"]
mod tests;
