//! What the storage server keeps of machines on the host's own disk (their
//! disks' and memory's bytes not yet in the pool, points' states, the
//! records of each) is root's alone: every file 0600 and every directory
//! 0700, wherever it lies, so that a host service running as a user of its
//! own, or any other user of the host, reads none of it.

use std::fs::{self, OpenOptions, Permissions};
use std::io;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

/// A file's mode once private.
pub const FILE: u32 = 0o600;
/// A directory's mode once private.
pub const DIRECTORY: u32 = 0o700;
/// Kept in the local store once every file an older build left in it was
/// made private, so that the pass runs once a store.
const MADE_PRIVATE: &str = ".private";

/// Makes everything this process makes from now on private to its user: for
/// the storage server's program, before it opens or makes anything.
pub fn from_now_on() {
    // SAFETY: umask has no failure and touches no memory of ours.
    unsafe {
        libc::umask(0o077);
    }
}

/// A root that could not be made private: its path, its mode, and why.
#[derive(Debug)]
pub struct Open {
    pub root: PathBuf,
    pub mode: u32,
    pub error: io::Error,
}

/// Makes each of `roots` private at once: a directory 0700, a file 0600. From
/// then on nothing under a root is reached by another user, whatever its
/// own mode. A configured root that is a link is resolved once, and what it
/// names is opened without following a link again, then changed through that
/// descriptor alone, so that nothing swapped in for it meanwhile is changed.
/// A root not there yet is left to be made private when made, and one
/// private already is left as it is. Answers the roots that could not be
/// made private (a link that does not resolve, a device, whose mode is the
/// host's, a file system that refuses root's chmod): the store is served as
/// before, and the caller says so.
pub fn roots(roots: &[&Path]) -> Vec<Open> {
    roots_with(roots, |file, mode| {
        file.set_permissions(Permissions::from_mode(mode))
    })
}

fn roots_with(roots: &[&Path], set: impl Fn(&std::fs::File, u32) -> io::Result<()>) -> Vec<Open> {
    let mut open = Vec::new();
    for root in roots {
        let mut answer = |mode: u32, error: io::Error| {
            open.push(Open {
                root: root.to_path_buf(),
                mode,
                error,
            });
        };
        let target = match fs::canonicalize(root) {
            Ok(target) => target,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // Not there yet, or a link to nothing: a link is said.
                if fs::symlink_metadata(root).is_ok_and(|metadata| metadata.is_symlink()) {
                    answer(0, error);
                }
                continue;
            }
            Err(error) => {
                answer(0, error);
                continue;
            }
        };
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
            .open(&target)
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => {
                answer(0, error);
                continue;
            }
        };
        let metadata = match file.metadata() {
            Ok(metadata) => metadata,
            Err(error) => {
                answer(0, error);
                continue;
            }
        };
        let mode = metadata.permissions().mode() & 0o7777;
        let wanted = if metadata.is_dir() {
            DIRECTORY
        } else if metadata.is_file() {
            FILE
        } else {
            answer(
                mode,
                io::Error::other(
                    "neither a directory nor a file (a device keeps the mode the host gives it)",
                ),
            );
            continue;
        };
        if mode == wanted {
            continue;
        }
        if let Err(error) = set(&file, wanted) {
            answer(mode, error);
        }
    }
    open
}

/// The directories on `root`'s resolved path, above it, that someone other
/// than root can change: owned by another user, or writable by its group or
/// others without the sticky bit. Such a user can put another directory in
/// the root's place, whatever the root's own mode, so a store under one of
/// them is not private to root. Each with its owner and mode.
pub fn writable_above(root: &Path) -> Vec<(PathBuf, u32, u32)> {
    writable_above_for(root, 0)
}

fn writable_above_for(root: &Path, owner: u32) -> Vec<(PathBuf, u32, u32)> {
    use std::os::unix::fs::MetadataExt;
    let Ok(target) = fs::canonicalize(root) else {
        return Vec::new();
    };
    target
        .ancestors()
        .skip(1)
        .filter_map(|dir| {
            let metadata = fs::metadata(dir).ok()?;
            let mode = metadata.mode() & 0o7777;
            let sticky = mode & 0o1000 != 0;
            let others_write = mode & 0o022 != 0 && !sticky;
            (metadata.uid() != owner || others_write)
                .then(|| (dir.to_path_buf(), metadata.uid(), mode))
        })
        .collect()
}

/// Whether the files under the local store `local` were made private once
/// already.
pub fn done(local: &Path) -> bool {
    local.join(MADE_PRIVATE).exists()
}

/// Makes every file under `local` 0600 and every directory 0700, each by its
/// own descriptor, opened without following a link, so that nothing out of
/// the store is changed through a link in it; then notes it done. Answers how
/// many it changed. A file gone meanwhile is passed over. One the engine
/// renames during the pass into a directory the pass has left keeps its old
/// mode; the roots are closed, so no other user reaches it.
pub fn every_file(local: &Path) -> io::Result<usize> {
    let mut changed = 0;
    let mut dirs: Vec<PathBuf> = vec![local.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        changed += usize::from(private(&dir, DIRECTORY, true)?);
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = entry?;
            let kind = match entry.file_type() {
                Ok(kind) => kind,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            if kind.is_dir() {
                dirs.push(entry.path());
            } else if kind.is_file() {
                changed += usize::from(private(&entry.path(), FILE, false)?);
            }
        }
    }
    OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(FILE)
        .open(local.join(MADE_PRIVATE))?
        .sync_all()?;
    Ok(changed)
}

/// Sets `path` to `mode` through a descriptor of its own, unless it is so
/// already: whether it changed. A link, or a path gone, is passed over.
fn private(path: &Path, mode: u32, directory: bool) -> io::Result<bool> {
    let mut open = OpenOptions::new();
    open.read(true);
    let flags = libc::O_NOFOLLOW | libc::O_CLOEXEC | if directory { libc::O_DIRECTORY } else { 0 };
    open.custom_flags(flags);
    let file = match open.open(path) {
        Ok(file) => file,
        Err(error)
            if error.kind() == io::ErrorKind::NotFound
                || error.raw_os_error() == Some(libc::ELOOP) =>
        {
            return Ok(false);
        }
        Err(error) => return Err(error),
    };
    if file.metadata()?.permissions().mode() & 0o7777 == mode {
        return Ok(false);
    }
    file.set_permissions(Permissions::from_mode(mode))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn mode(path: &Path) -> u32 {
        fs::symlink_metadata(path)
            .expect("its metadata")
            .permissions()
            .mode()
            & 0o7777
    }

    /// A store an older build left readable by every user: its root is made
    /// 0700 at once, then every file 0600 and every directory 0700 by the
    /// pass, a link out of the store left as it is, and the pass is noted done.
    #[test]
    fn a_store_left_readable_is_made_private_to_its_user() {
        let host = tempfile::tempdir().expect("a directory");
        let local = host.path().join("storage");
        let layer = local.join("layers").join("v-0");
        fs::create_dir_all(&layer).expect("a layer's dir");
        fs::write(layer.join("0"), b"a machine's disk").expect("a part");
        fs::write(layer.join("layer"), b"its record").expect("a record");
        let outside = host.path().join("outside");
        fs::write(&outside, b"not the store's").expect("a file out of the store");
        fs::set_permissions(&outside, Permissions::from_mode(0o644)).expect("its mode");
        std::os::unix::fs::symlink(&outside, layer.join("a-link")).expect("a link");
        for dir in [&local, &local.join("layers"), &layer] {
            fs::set_permissions(dir, Permissions::from_mode(0o755)).expect("as an older build");
        }
        for file in [layer.join("0"), layer.join("layer")] {
            fs::set_permissions(&file, Permissions::from_mode(0o644)).expect("as an older build");
        }
        assert!(roots(&[&local]).is_empty(), "the root made private");
        assert_eq!(mode(&local), DIRECTORY, "the root at once");
        assert!(!done(&local));
        let changed = every_file(&local).expect("the pass");
        assert_eq!(changed, 4, "two dirs below the root and two files");
        for dir in [&local, &local.join("layers"), &layer] {
            assert_eq!(mode(dir), DIRECTORY, "{}", dir.display());
        }
        for file in [layer.join("0"), layer.join("layer")] {
            assert_eq!(mode(&file), FILE, "{}", file.display());
        }
        assert_eq!(
            mode(&outside),
            0o644,
            "nothing out of the store, through a link"
        );
        assert!(done(&local), "noted done");
        assert_eq!(
            every_file(&local).expect("again"),
            0,
            "nothing more to change"
        );
    }

    /// A root whose mode cannot be changed (a file system that refuses root's
    /// chmod) is answered with its mode and why, and nothing fails; a root
    /// private already is not touched, so nothing is said of it.
    #[test]
    fn a_root_that_cannot_be_made_private_is_answered_not_failed() {
        let host = tempfile::tempdir().expect("a directory");
        let loose = host.path().join("loose");
        let closed = host.path().join("closed");
        fs::create_dir_all(&loose).expect("a root");
        fs::create_dir_all(&closed).expect("a root");
        fs::set_permissions(&loose, Permissions::from_mode(0o755)).expect("its mode");
        fs::set_permissions(&closed, Permissions::from_mode(DIRECTORY)).expect("its mode");
        let refused = |_: &std::fs::File, _: u32| -> io::Result<()> {
            Err(io::Error::from_raw_os_error(libc::EPERM))
        };
        let open = roots_with(&[&loose, &closed], refused);
        assert_eq!(open.len(), 1, "only the root not private: {open:?}");
        assert_eq!(open[0].root, loose);
        assert_eq!(open[0].mode, 0o755);
        assert_eq!(open[0].error.raw_os_error(), Some(libc::EPERM));
    }

    /// A file pool's path that is a link: what it names is made 0600, and the
    /// link itself is left a link.
    #[test]
    fn a_root_that_is_a_link_has_what_it_names_made_private() {
        let host = tempfile::tempdir().expect("a directory");
        let pool = host.path().join("pool-on-another-disk");
        fs::write(&pool, b"every disk").expect("a pool");
        fs::set_permissions(&pool, Permissions::from_mode(0o644)).expect("its mode");
        let link = host.path().join("pool");
        std::os::unix::fs::symlink(&pool, &link).expect("a link");
        let open = roots(&[&link]);
        assert!(open.is_empty(), "{open:?}");
        assert_eq!(mode(&pool), FILE, "what the link names");
        assert!(
            fs::symlink_metadata(&link).expect("the link").is_symlink(),
            "the link left a link"
        );
    }

    /// A root that is a device keeps the host's mode, and is said; one that is
    /// a link to nothing is said too.
    #[test]
    fn a_device_or_a_dangling_link_as_a_root_is_said() {
        let host = tempfile::tempdir().expect("a directory");
        let dangling = host.path().join("gone");
        std::os::unix::fs::symlink(host.path().join("nowhere"), &dangling).expect("a link");
        let device = Path::new("/dev/null");
        let before = mode(device);
        let open = roots(&[device, &dangling]);
        assert_eq!(open.len(), 2, "{open:?}");
        assert_eq!(open[0].root, device);
        assert_eq!(
            mode(device),
            before,
            "a device's mode left as the host has it"
        );
        assert_eq!(open[1].root, dangling);
    }

    /// A directory above a root that another can change is named, with its
    /// owner and mode; a sticky one, such as /tmp, is not, nor one only its
    /// owner writes.
    #[test]
    fn a_directory_above_a_root_that_another_can_change_is_named() {
        use std::os::unix::fs::MetadataExt;
        let host = tempfile::tempdir().expect("a directory");
        let me = fs::metadata(host.path()).expect("its metadata").uid();
        let open = host.path().join("open");
        let kept = open.join("kept");
        let local = kept.join("storage");
        fs::create_dir_all(&local).expect("the store");
        fs::set_permissions(host.path(), Permissions::from_mode(0o755)).expect("its mode");
        fs::set_permissions(&open, Permissions::from_mode(0o777)).expect("open to others");
        fs::set_permissions(&kept, Permissions::from_mode(0o755)).expect("its mode");
        let named: Vec<PathBuf> = writable_above_for(&local, me)
            .into_iter()
            .map(|(dir, _, _)| dir)
            .filter(|dir| dir.starts_with(host.path()))
            .collect();
        assert_eq!(named, vec![fs::canonicalize(&open).expect("its path")]);
        fs::set_permissions(&open, Permissions::from_mode(0o1777)).expect("sticky");
        assert!(
            writable_above_for(&local, me)
                .iter()
                .all(|(dir, _, _)| !dir.starts_with(host.path())),
            "a sticky one is not named"
        );
    }

    /// A file pool's file is made 0600 as a root.
    #[test]
    fn a_file_pool_is_made_private_as_a_root() {
        let host = tempfile::tempdir().expect("a directory");
        let pool = host.path().join("pool");
        fs::write(&pool, b"every disk").expect("a pool");
        fs::set_permissions(&pool, Permissions::from_mode(0o644)).expect("its mode");
        assert!(
            roots(&[&pool, &host.path().join("not-there")]).is_empty(),
            "made private"
        );
        assert_eq!(mode(&pool), FILE);
    }
}
