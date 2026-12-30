//! What a machine is told of its files is the whole of them. At each telling
//! init writes every file it is told, and removes every file it wrote at an
//! earlier telling and is no longer told of, wherever it wrote it, while that
//! path still names the file it wrote. It never touches a file it did not
//! write.
//!
//! What init wrote is kept in a record of its own on the machine's root,
//! beside the files: it goes wherever they go (a move, init's own
//! replacement, a stop and a start of a machine whose root is kept), so a
//! file written by an earlier boot that this boot is not told of is removed
//! at its first telling. A file is known by its inode, the time it was last
//! written, its size and a digest of its bytes as init left it: a program
//! that replaced it or wrote into it has made it its own, and it is left.
//!
//! A telling syncs each file's own data before its rename, and each
//! directory it touched once, at its end, before init answers: what it
//! answered is what a stop that comes at once leaves. It never waits for
//! what other programs wrote on the same file system.
//!
//! A program that holds a removed or replaced file open reads what it opened
//! until it closes it: nothing takes an open file away.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read as _};
use std::os::fd::OwnedFd;
use std::path::Path;

use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag};
use nix::sys::stat::{FileStat, Mode, SFlag};
use prost::Message;
use sha2::{Digest, Sha256};
use virtax_init_proto::init::File;

/// Init's own record of the files it wrote, on the machine's root.
pub const RECORD: &str = "/var/lib/virtax/written";

/// A file init wrote, as it left it.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Wrote {
    #[prost(string, tag = "1")]
    pub path: String,
    #[prost(uint64, tag = "2")]
    pub inode: u64,
    #[prost(int64, tag = "3")]
    pub written: i64,
    #[prost(int64, tag = "4")]
    pub written_nanos: i64,
    #[prost(uint64, tag = "5")]
    pub size: u64,
    #[prost(bytes = "vec", tag = "6")]
    pub digest: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Record {
    #[prost(message, repeated, tag = "1")]
    wrote: Vec<Wrote>,
}

fn digest(bytes: &[u8]) -> Vec<u8> {
    Sha256::digest(bytes).to_vec()
}

fn regular(stat: &FileStat) -> bool {
    SFlag::from_bits_truncate(stat.st_mode & SFlag::S_IFMT.bits()) == SFlag::S_IFREG
}

impl Wrote {
    pub fn of(path: &str, stat: &FileStat, bytes: &[u8]) -> Self {
        Self {
            path: named(path),
            inode: stat.st_ino,
            written: stat.st_mtime,
            written_nanos: stat.st_mtime_nsec,
            size: u64::try_from(stat.st_size).unwrap_or(0),
            digest: digest(bytes),
        }
    }

    /// Whether the file found, holding `bytes`, is this one as init left it.
    fn is(&self, stat: &FileStat, bytes: Option<&[u8]>) -> bool {
        regular(stat) && bytes.is_some_and(|bytes| *self == Self::of(&self.path, stat, bytes))
    }
}

/// A file's path as it is compared: from the root, `.` and `..` resolved as
/// the way to it resolves them, with no empty parts.
pub fn named(path: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            part => parts.push(part),
        }
    }
    format!("/{}", parts.join("/"))
}

/// The directories a telling touched, each by its device and inode: listed
/// once and synced once, at the telling's end. None is held open: each is
/// taken again by its way at the end, and only while it is the same.
#[derive(Default)]
struct Touched(BTreeMap<(u64, u64), Dir>);

/// A directory a telling touched: its way from the root, the names it
/// touched there, and whether it changed one of them.
struct Dir {
    way: Vec<u8>,
    names: BTreeSet<Vec<u8>>,
    changed: bool,
}

impl Touched {
    /// A name placed or removed in `directory`, at `way` from the root.
    fn add(&mut self, directory: &OwnedFd, way: &[u8], name: &[u8]) -> io::Result<()> {
        self.name(directory, way, name, true)
    }

    /// A name told whose file was left as it is, its staged copies to go
    /// all the same.
    fn left(&mut self, directory: &OwnedFd, way: &[u8], name: &[u8]) -> io::Result<()> {
        self.name(directory, way, name, false)
    }

    fn name(
        &mut self,
        directory: &OwnedFd,
        way: &[u8],
        name: &[u8],
        changed: bool,
    ) -> io::Result<()> {
        let seen = nix::sys::stat::fstat(directory)?;
        let dir = self
            .0
            .entry((seen.st_dev, seen.st_ino))
            .or_insert_with(|| Dir {
                way: way.to_vec(),
                names: BTreeSet::new(),
                changed: false,
            });
        dir.names.insert(name.to_vec());
        dir.changed |= changed;
        Ok(())
    }

    /// Clears the staged copies of every name touched, each directory listed
    /// once, then makes what the telling did there last: a directory where
    /// nothing was placed, removed or cleared is not synced. A directory no
    /// longer at its way is not settled.
    fn settle(self, top: &OwnedFd) -> io::Result<()> {
        for (
            at,
            Dir {
                way,
                names,
                changed,
            },
        ) in self.0
        {
            let opened = crate::way::existing(top, &way)?;
            let seen = nix::sys::stat::fstat(&opened)?;
            if (seen.st_dev, seen.st_ino) != at {
                return Err(io::Error::other(format!(
                    "/{} is no longer the directory the telling touched",
                    String::from_utf8_lossy(&way)
                )));
            }
            let cleared = clear_staged(&opened, &names)?;
            if changed || cleared {
                synced(&opened)?;
            }
        }
        Ok(())
    }
}

/// The most directories a telling holds open for the files it writes; a
/// file's past them is taken again by its way.
const DIRECTORIES_HELD: usize = 256;

/// Tells the machine under `root` its files: `told`, the whole of them.
/// `earlier` is what init was told at the last telling of this boot: a file
/// it names that the record does not (none is kept yet), and that is not
/// told now, is removed only while it holds exactly what init was told of it.
///
/// Every file is first written whole under its staged name, the record with
/// them, and their own data synced, all at once; only then is each renamed
/// into place, the record first, and each directory touched synced once. The record holds what is written now and every
/// file of the record before that is still as init left it (one to go, or
/// one about to be written over), so a telling cut anywhere leaves all of
/// them known to the next, and a file is only ever seen whole.
pub fn tell(root: &Path, told: &[File], earlier: &[File]) -> io::Result<()> {
    let top = top(root)?;
    let root_at = nix::sys::stat::fstat(&top)?;
    let root_at = (root_at.st_dev, root_at.st_ino);
    let settled = settled_roots().contains(&root_at);
    let (record_parent, record_name) = split(RECORD);
    let record_directory = crate::way::directory(&top, record_parent)?;
    let record_at = nix::sys::stat::fstat(&record_directory)?;
    let recorded = match read(&record_directory, record_name) {
        Ok(recorded) => recorded,
        Err(error) => {
            tracing::warn!(%error, "init's record of the files it wrote cannot be read; it is begun again");
            None
        }
    };
    // The record is init's own, however a told path spells its way to it.
    let refuse = |directory: &OwnedFd, name: &[u8]| {
        let at = nix::sys::stat::fstat(directory)?;
        match (at.st_dev, at.st_ino) == (record_at.st_dev, record_at.st_ino) && name == record_name
        {
            true => Err(io::Error::other(format!(
                "{RECORD} is init's own and is not written as a machine's file"
            ))),
            false => Ok(()),
        }
    };
    let told_paths: BTreeSet<String> = told.iter().map(|file| named(&file.path)).collect();
    // A path told twice holds the last told of it, as one written after the
    // other would.
    let last: BTreeMap<String, &File> = told.iter().map(|file| (named(&file.path), file)).collect();
    let recorded = recorded.unwrap_or_default();
    let mut staged = Vec::with_capacity(last.len());
    let mut touched = Touched::default();
    let mut by_path: BTreeMap<&str, Vec<&Wrote>> = BTreeMap::new();
    for wrote in &recorded {
        by_path.entry(wrote.path.as_str()).or_default().push(wrote);
    }
    let mut directory = None;
    // One descriptor for each directory files are written in, shared by them
    // until each is placed or taken away.
    let mut directories = BTreeMap::new();
    let mut comparing = settled;
    for file in last.into_values() {
        // A file already there as told is left as it is, once a telling of
        // this init has settled: before, every file is written.
        if comparing {
            match as_told(root, &top, file, &by_path, &mut directory, &mut touched)? {
                Told::There => continue,
                Told::Not => {}
                // Pages let go are seldom let go one by one: the rest are
                // written without asking.
                Told::NotInMemory => comparing = false,
            }
        }
        // Written, then let go: whatever its size, a telling holds none of
        // the files it wrote open, only their directories.
        let mut written =
            crate::machine::stage_file(root, file, refuse, crate::machine::Durable::Later)?;
        written.let_go();
        written.share(&mut directories, DIRECTORIES_HELD);
        staged.push(written);
    }
    let recorded_paths: BTreeSet<&str> = recorded.iter().map(|wrote| wrote.path.as_str()).collect();
    let unrecorded = |file: &&File| {
        let path = named(&file.path);
        !told_paths.contains(&path) && !recorded_paths.contains(path.as_str())
    };
    // With nothing to write and nothing to go, the telling is done: the
    // record is not written. Only what a telling cut short staged beside a
    // name told (the record's too) is cleared, and a directory synced only
    // where it was.
    if settled
        && staged.is_empty()
        && recorded
            .iter()
            .all(|wrote| told_paths.contains(&wrote.path))
        && !earlier.iter().any(|file| unrecorded(&file))
    {
        touched.left(&record_directory, record_parent, record_name)?;
        touched.settle(&top)?;
        settled_roots().insert(root_at);
        return Ok(());
    }
    // What is written now, the file the record held at a path told now
    // while its status says it is still there (until the rename it is, and
    // a telling cut before it must still know it), and every one to go that
    // is still as init left it. A path told again keeps two entries at
    // most: the one written now and the one it replaces, which the next
    // telling drops by its status alone.
    let mut kept: Vec<Wrote> = staged.iter().map(|staged| staged.wrote.clone()).collect();
    for old in &recorded {
        let to_keep = match told_paths.contains(&old.path) {
            true => still(&top, old, Bytes::Unread)?,
            false => still(&top, old, Bytes::Read)?,
        };
        if to_keep {
            kept.push(old.clone());
        }
    }
    let mut record = crate::machine::stage_file(
        root,
        &File {
            path: RECORD.to_owned(),
            bytes: Record { wrote: kept }.encode_to_vec(),
            mode: Some(0o600),
            user: None,
        },
        |_, _| Ok(()),
        crate::machine::Durable::Later,
    )?;
    // Every file's own data made to last before the first rename, the
    // record's too, all at once, so that the file system takes their syncs
    // together.
    record.let_go();
    synced_together(staged.iter().chain([&record]))?;
    // From the first rename until this telling settles, what it placed may
    // be in memory only: a telling until then writes every file again.
    settled_roots().remove(&root_at);
    // The record's directory taken again by its way, as each file's is.
    let record_directory = crate::way::existing(&top, record_parent)?;
    record.place_in(&record_directory)?;
    touched.add(&record_directory, record_parent, record_name)?;
    // Each directory taken again by its way once for the files after one
    // another in it; a file is placed only in the directory it was written in.
    let mut within: Option<(Vec<u8>, OwnedFd)> = None;
    for staged in staged {
        let directory = match within.take() {
            Some((way, directory)) if way == staged.parent => directory,
            _ => crate::way::existing(&top, &staged.parent)?,
        };
        let (way, name) = (staged.parent.clone(), staged.name.clone());
        staged.place_in(&directory)?;
        touched.add(&directory, &way, &name)?;
        within = Some((way, directory));
    }
    drop(within);
    for gone in recorded
        .iter()
        .filter(|wrote| !told_paths.contains(&wrote.path))
    {
        remove(
            &top,
            &gone.path,
            gone.size,
            |found, bytes| gone.is(found, bytes),
            &mut touched,
        )?;
    }
    for gone in earlier.iter().filter(unrecorded) {
        remove(
            &top,
            &named(&gone.path),
            gone.bytes.len() as u64,
            |found, bytes| regular(found) && bytes == Some(gone.bytes.as_slice()),
            &mut touched,
        )?;
    }
    touched.settle(&top)?;
    settled_roots().insert(root_at);
    Ok(())
}

/// The roots (by device and inode) whose last telling in this init
/// settled. Of any other, a telling may have renamed files and the record
/// into place and failed before it synced their directories, and nothing
/// told is known to be in memory: an init's first telling, or the next
/// after one that failed, writes every file as told, as one that compares
/// nothing.
fn settled_roots() -> std::sync::MutexGuard<'static, BTreeSet<(u64, u64)>> {
    static SETTLED: std::sync::Mutex<BTreeSet<(u64, u64)>> = std::sync::Mutex::new(BTreeSet::new());
    SETTLED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The directory of the file told last, by its way from the root, if any.
struct Found {
    way: Vec<u8>,
    directory: Option<(OwnedFd, FileStat)>,
}

/// What a told file is found to be at its path.
enum Told {
    /// There as told: it is left, and its name touched.
    There,
    /// Not as told: it is written.
    Not,
    /// Its bytes are not all in memory, so not read: it is written.
    NotInMemory,
}

/// Whether `file` is at its path already as told: the file init wrote there,
/// as its record has it (inode, write time, size), with the mode and owner
/// told now, and with the bytes told now, all of the file opened. Those
/// bytes are read and compared: a file written into in place, its size kept
/// and its time set back, holds another's bytes whatever its status says,
/// and is written again. They are read only from memory: a file whose bytes
/// would come from the disk (an init's start, or pages let go) costs as much
/// to read as to write, and is written.
fn as_told(
    root: &Path,
    top: &OwnedFd,
    file: &File,
    recorded: &BTreeMap<&str, Vec<&Wrote>>,
    last: &mut Option<Found>,
    touched: &mut Touched,
) -> io::Result<Told> {
    let path = named(&file.path);
    let (parent, name) = split(&path);
    // A directory is found once for the files after one another in it, and
    // only the last one found is held.
    if last.as_ref().is_none_or(|found| found.way != parent) {
        *last = None;
        let directory = match crate::way::existing(top, parent) {
            Ok(directory) => {
                let at = nix::sys::stat::fstat(&directory)?;
                Some((directory, at))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        *last = Some(Found {
            way: parent.to_vec(),
            directory,
        });
    }
    let Some(Found {
        directory: Some((directory, within)),
        ..
    }) = last.as_ref()
    else {
        return Ok(Told::Not);
    };
    let size_told = |found: &FileStat| {
        regular(found) && u64::try_from(found.st_size).ok() == Some(file.bytes.len() as u64)
    };
    // Nothing but a regular file of the size told is opened: never a pipe.
    match nix::sys::stat::fstatat(directory, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(found) if size_told(&found) => {}
        Ok(_) | Err(Errno::ENOENT) => return Ok(Told::Not),
        Err(errno) => return Err(errno.into()),
    }
    let Ok(opened) = nix::fcntl::openat(
        directory,
        name,
        OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
        Mode::empty(),
    ) else {
        return Ok(Told::Not);
    };
    let found = nix::sys::stat::fstat(&opened)?;
    if !size_told(&found) {
        return Ok(Told::Not);
    }
    let inits = recorded.get(path.as_str()).is_some_and(|wrote| {
        wrote.iter().any(|wrote| {
            **wrote
                == Wrote {
                    digest: wrote.digest.clone(),
                    ..Wrote::of(&path, &found, &[])
                }
        })
    });
    if !inits || found.st_mode & 0o7777 != file.mode.unwrap_or(0o644) & 0o7777 {
        return Ok(Told::Not);
    }
    let owner = match &file.user {
        Some(user) => match crate::users::find(root, Some(user)) {
            Ok(user) => (user.identity.uid, user.identity.gid),
            Err(_) => return Ok(Told::Not),
        },
        // Without an owner told, a file is init's own user's, as one it
        // makes, in its directory's group where that directory gives its
        // own.
        None => {
            let group = match within.st_mode & libc::S_ISGID != 0 {
                true => within.st_gid,
                false => nix::unistd::getegid().as_raw(),
            };
            (nix::unistd::geteuid().as_raw(), group)
        }
    };
    if (found.st_uid, found.st_gid) != owner {
        return Ok(Told::Not);
    }
    if !in_memory(&opened, file.bytes.len()) {
        return Ok(Told::NotInMemory);
    }
    match holds(&opened, &file.bytes) {
        true => {
            touched.left(directory, parent, name)?;
            Ok(Told::There)
        }
        false => Ok(Told::Not),
    }
}

/// Whether the first `size` bytes of `opened` are all in memory, by the
/// pages of a mapping of them, let go before anything is read.
fn in_memory(opened: &OwnedFd, size: usize) -> bool {
    use std::os::fd::AsRawFd as _;
    if size == 0 {
        return true;
    }
    let Some(page) = nix::unistd::sysconf(nix::unistd::SysconfVar::PAGE_SIZE)
        .ok()
        .flatten()
        .and_then(|page| usize::try_from(page).ok())
    else {
        return false;
    };
    let mut pages = vec![0u8; size.div_ceil(page)];
    // SAFETY: a new read-only shared mapping of an open file, `size` bytes
    // long; nothing reads through it, and it is unmapped below.
    let mapped = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            size,
            libc::PROT_READ,
            libc::MAP_SHARED,
            opened.as_raw_fd(),
            0,
        )
    };
    if mapped == libc::MAP_FAILED {
        return false;
    }
    // SAFETY: `mapped` is the mapping just made, `size` bytes long, and
    // `pages` has room for one byte for each of its pages.
    let asked = unsafe { libc::mincore(mapped, size, pages.as_mut_ptr()) };
    // SAFETY: the mapping made above, unmapped once, and not used after.
    unsafe { libc::munmap(mapped, size) };
    asked == 0 && pages.iter().all(|page| page & 1 == 1)
}

/// Whether `opened` holds `told` and no more, read a piece at a time.
fn holds(opened: &OwnedFd, told: &[u8]) -> bool {
    let mut piece = vec![0u8; told.len().clamp(1, 1 << 16)];
    let mut at = 0usize;
    loop {
        let Ok(offset) = libc::off_t::try_from(at) else {
            return false;
        };
        match nix::sys::uio::pread(opened, &mut piece, offset) {
            Ok(0) => return at == told.len(),
            Ok(read) if told.get(at..at + read) == Some(&piece[..read]) => at += read,
            Ok(_) => return false,
            Err(Errno::EINTR) => {}
            Err(_) => return false,
        }
    }
}

/// Syncs the data of every staged file, a few at once, each opened again
/// in the directory it holds and let go once synced.
fn synced_together<'a>(staged: impl Iterator<Item = &'a crate::machine::Staged>) -> io::Result<()> {
    const AT_ONCE: usize = 16;
    let staged: Vec<&crate::machine::Staged> = staged.collect();
    let share = staged.len().div_ceil(AT_ONCE).max(1);
    std::thread::scope(|scope| {
        let syncing: Vec<_> = staged
            .chunks(share)
            .map(|some| {
                scope.spawn(move || some.iter().try_for_each(|staged| staged.sync_data_again()))
            })
            .collect();
        syncing.into_iter().try_for_each(|syncing| {
            syncing
                .join()
                .unwrap_or_else(|_| Err(io::Error::other("a sync of a staged file panicked")))
        })
    })
}

/// Whether the file a record names is still as init left it: by its status
/// first, then, when `bytes` asks it and the status is so, by its bytes.
fn still(top: &OwnedFd, wrote: &Wrote, bytes: Bytes) -> io::Result<bool> {
    let (parent, name) = split(&wrote.path);
    let directory = match crate::way::existing(top, parent) {
        Ok(directory) => directory,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let found = match nix::sys::stat::fstatat(&directory, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(found) => found,
        Err(Errno::ENOENT) => return Ok(false),
        Err(errno) => return Err(errno.into()),
    };
    let seen = Wrote {
        digest: wrote.digest.clone(),
        ..Wrote::of(&wrote.path, &found, &[])
    };
    if !regular(&found) || seen != *wrote {
        return Ok(false);
    }
    match bytes {
        Bytes::Unread => Ok(true),
        Bytes::Read => {
            between(Between::Still);
            let bytes = read_judged(&directory, name, &found).ok().flatten();
            Ok(wrote.is(&found, bytes.as_deref()))
        }
    }
}

/// Whether a record's file is known by its status alone, or by its bytes
/// too.
#[derive(Clone, Copy)]
enum Bytes {
    Unread,
    Read,
}

fn top(root: &Path) -> io::Result<OwnedFd> {
    Ok(nix::fcntl::open(
        root,
        OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
        Mode::empty(),
    )?)
}

/// Splits a path from the root into its directory and its name.
fn split(path: &str) -> (&[u8], &[u8]) {
    let path = path.trim_start_matches('/').as_bytes();
    match path.iter().rposition(|byte| *byte == b'/') {
        Some(at) => (&path[..at], &path[at + 1..]),
        None => (&path[..0], path),
    }
}

/// Removes the file at `path` while `ours` says it is the one init wrote,
/// from its status and its bytes; nothing when it is gone already, or is
/// another's now. Its bytes are read only while it is a file of the `size`
/// init wrote: one of another size is another's by its status alone. Its directory is touched either way, so that the staged
/// copies a stop left beside it go with it.
fn remove(
    top: &OwnedFd,
    path: &str,
    size: u64,
    ours: impl Fn(&FileStat, Option<&[u8]>) -> bool,
    touched: &mut Touched,
) -> io::Result<()> {
    let (parent, name) = split(path);
    let directory = match crate::way::existing(top, parent) {
        Ok(directory) => directory,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let found = match nix::sys::stat::fstatat(&directory, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(found) => Some(found),
        Err(Errno::ENOENT) => None,
        Err(errno) => return Err(errno.into()),
    };
    if let Some(found) = found {
        between(Between::Remove);
        let bytes = match regular(&found) && u64::try_from(found.st_size).ok() == Some(size) {
            true => read_judged(&directory, name, &found).ok().flatten(),
            false => None,
        };
        match ours(&found, bytes.as_deref()) {
            true => {
                nix::unistd::unlinkat(&directory, name, nix::unistd::UnlinkatFlags::NoRemoveDir)?;
                tracing::info!(path, "a file the machine is no longer told of is removed");
            }
            false => tracing::info!(
                path,
                "a file init wrote and is no longer told of is another's now: it is left"
            ),
        }
    }
    touched.add(&directory, parent, name)
}

/// What a test does between a file's status and the open of its bytes.
#[cfg(test)]
type Hook = Box<dyn FnMut(Between)>;

#[cfg(test)]
thread_local! {
    /// How many bytes [`read_judged`] has read on this thread.
    static READ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// What a test does between a file's status and the open of its bytes.
    static BETWEEN: std::cell::RefCell<Option<Hook>> = const { std::cell::RefCell::new(None) };
}

/// Where a file's status is judged before its bytes are read.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Between {
    Still,
    Remove,
}

/// The moment between a file's status and the open of its bytes, where a
/// test may change what is at its name.
fn between(at: Between) {
    #[cfg(test)]
    BETWEEN.with(|between| {
        if let Some(between) = between.borrow_mut().as_mut() {
            between(at);
        }
    });
    #[cfg(not(test))]
    let _ = at;
}

/// The bytes of the file `name` while it is the very file `judged` is the
/// status of: opened once, without following a link or taking a terminal,
/// and read from that descriptor alone. None when what was opened is not
/// that file (another regular file, its device, inode, size or time
/// another), or changed while it was read; its size alone is read, nothing
/// more.
fn read_judged(directory: &OwnedFd, name: &[u8], judged: &FileStat) -> io::Result<Option<Vec<u8>>> {
    let opened = std::fs::File::from(nix::fcntl::openat(
        directory,
        name,
        OFlag::O_RDONLY
            | OFlag::O_NOFOLLOW
            | OFlag::O_NONBLOCK
            | OFlag::O_NOCTTY
            | OFlag::O_CLOEXEC,
        Mode::empty(),
    )?);
    let same = |seen: &FileStat| {
        regular(seen)
            && (seen.st_dev, seen.st_ino, seen.st_size)
                == (judged.st_dev, judged.st_ino, judged.st_size)
            && (seen.st_mtime, seen.st_mtime_nsec) == (judged.st_mtime, judged.st_mtime_nsec)
    };
    if !same(&nix::sys::stat::fstat(&opened)?) {
        return Ok(None);
    }
    let size = usize::try_from(judged.st_size).map_err(|_| io::Error::other("a file too large"))?;
    let mut bytes = vec![0; size];
    if let Err(error) = (&opened).read_exact(&mut bytes) {
        return match error.kind() {
            io::ErrorKind::UnexpectedEof => Ok(None),
            _ => Err(error),
        };
    }
    #[cfg(test)]
    READ.with(|read| read.set(read.get().saturating_add(bytes.len() as u64)));
    Ok(same(&nix::sys::stat::fstat(&opened)?).then_some(bytes))
}

/// Makes what was renamed or removed in `directory` last: a stop that comes
/// at once after leaves it as it is now.
pub fn synced(directory: &OwnedFd) -> io::Result<()> {
    let opened = nix::fcntl::openat(
        directory,
        ".",
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
        Mode::empty(),
    )?;
    Ok(nix::unistd::fsync(&opened)?)
}

/// Whether `entry` is a name init stages `name` under: `.<name>.virtax-<n>`,
/// for the process number `n` of the init that wrote it.
fn staged_for(entry: &[u8], name: &[u8]) -> bool {
    // Staged under the name itself, or under its digest only where the name
    // itself could not be, for that entry's process number
    // (crate::machine::staged_name): the clearing is as narrow as the
    // staging.
    let number = |stem: &[u8]| {
        entry
            .strip_prefix(b".")
            .and_then(|rest| rest.strip_prefix(stem))
            .and_then(|rest| rest.strip_prefix(b".virtax-"))
            .filter(|number| !number.is_empty() && number.iter().all(u8::is_ascii_digit))
            .map(<[u8]>::len)
    };
    if number(name).is_some() {
        return true;
    }
    let digest = crate::machine::staged_digest(name);
    number(digest.as_bytes()).is_some_and(|digits| {
        1 + name.len() + b".virtax-".len() + digits > crate::machine::NAME_MAX
    })
}

/// Removes every staged copy of each of `names` in `directory`, by init's
/// own pattern (a copy a stop left when its rename was never kept, holding
/// what was written): only regular files, nothing else of that name. The
/// directory is listed once. Whether it removed one.
fn clear_staged(directory: &OwnedFd, names: &BTreeSet<Vec<u8>>) -> io::Result<bool> {
    let listed = nix::fcntl::openat(
        directory,
        ".",
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
        Mode::empty(),
    )?;
    let mut entries = nix::dir::Dir::from_fd(listed)?;
    let staged: Vec<Vec<u8>> = entries
        .iter()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_bytes().to_vec())
        // A told file is never a staged copy: a name told in the directory,
        // or on record from a telling before, is left whatever it looks like.
        .filter(|entry| !names.contains(entry))
        .filter(|entry| names.iter().any(|name| staged_for(entry, name)))
        .collect();
    let mut cleared = false;
    for entry in &staged {
        let is_file =
            nix::sys::stat::fstatat(directory, entry.as_slice(), AtFlags::AT_SYMLINK_NOFOLLOW)
                .is_ok_and(|found| regular(&found));
        if !is_file {
            continue;
        }
        match nix::unistd::unlinkat(
            directory,
            entry.as_slice(),
            nix::unistd::UnlinkatFlags::NoRemoveDir,
        ) {
            Ok(()) => cleared = true,
            Err(Errno::ENOENT) => {}
            Err(errno) => return Err(errno.into()),
        }
    }
    Ok(cleared)
}

/// Whether only init (root, in a machine) can change what `stat` is of: it
/// is init's own user's, and neither its group nor anyone else may write it.
fn inits_alone(stat: &FileStat) -> bool {
    stat.st_uid == nix::unistd::geteuid().as_raw() && stat.st_mode & 0o022 == 0
}

/// Init's record, or none when it has never written one here, or when its
/// directory or the record itself is not init's alone: then it is begun
/// again, for nobody else's record is read.
fn read(directory: &OwnedFd, name: &[u8]) -> io::Result<Option<Vec<Wrote>>> {
    let opened = match nix::fcntl::openat(
        directory,
        name,
        OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
        Mode::empty(),
    ) {
        Ok(opened) => opened,
        Err(Errno::ENOENT) => return Ok(None),
        Err(errno) => return Err(errno.into()),
    };
    let seen = nix::sys::stat::fstat(&opened)?;
    if !inits_alone(&nix::sys::stat::fstat(directory)?)
        || !regular(&seen)
        || !inits_alone(&seen)
        || seen.st_mode & 0o077 != 0
    {
        tracing::warn!(
            "init's record of the files it wrote is not init's alone; it is begun again"
        );
        return Ok(None);
    }
    let mut bytes = Vec::new();
    std::fs::File::from(opened).read_to_end(&mut bytes)?;
    Record::decode(bytes.as_slice())
        .map(|record| Some(record.wrote))
        .map_err(io::Error::other)
}

#[cfg(test)]
mod tests;
