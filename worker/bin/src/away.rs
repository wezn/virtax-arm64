use std::fs::OpenOptions;
use std::os::fd::AsRawFd;
use std::path::Path;

use anyhow::{Context, bail};
use virtax_cluster::configuration::PutAway;
use virtax_host_module::Control;
use virtax_machine::{Bytes, HostFile};

const GIB: u64 = 1 << 30;

pub fn reserve(memory: u64) -> u64 {
    (2 * GIB).max(memory / 16)
}

pub fn keep(put_away: &PutAway, memory: u64) -> u64 {
    put_away
        .keep
        .map_or_else(|| memory.saturating_sub(reserve(memory)), |keep| keep.0)
}

/// What a `keep` set in the configuration leaves the host of its `memory`,
/// and the least it should leave ([`reserve`]), when it leaves less: a keep
/// the host cannot spare is taken as given, and the host's kernel may end a
/// vmm, or more, when the module holds that much. None for a keep that
/// leaves enough, and for one not set, which is reckoned from the memory.
pub fn too_little_left(put_away: &PutAway, memory: u64) -> Option<(u64, u64)> {
    let keep = put_away.keep?.0;
    let left = memory.saturating_sub(keep);
    let least = reserve(memory);
    (left < least).then_some((left, least))
}

/// How the file to put memory away in was found at a start with nothing put
/// away.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Prepared {
    /// A file of the size asked for, every extent of it written, was at the
    /// path, and is kept as it is.
    Kept,
    /// The file was made anew, its room taken and every byte of it written
    /// once, in `took`, for the reason `why`.
    Made {
        why: Remade,
        took: std::time::Duration,
    },
}

/// Why the file to put memory away in was made anew.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Remade {
    /// No file was at the path.
    Missing,
    /// The file at the path was of another size.
    OtherSize,
    /// The file had extents not written yet, as one whose room was only
    /// taken (fallocate) by a build before has.
    Unwritten,
    /// The file system does not say which of the file's extents are written
    /// (no FIEMAP), so it is written to be sure.
    Unknown,
    /// Another open of the file was there from before it was made private
    /// (the kernel refused the worker a write lease on it), so it is made
    /// anew, a new file at its path, which that open does not reach.
    HeldOpen,
}

impl Remade {
    pub fn said(self) -> &'static str {
        match self {
            Self::Missing => "no file was at its path",
            Self::OtherSize => "the file at its path was of another size",
            Self::Unwritten => "the file at its path had extents not written yet",
            Self::Unknown => "the file system does not say whether its extents are written",
            Self::HeldOpen => "another process had the file open from before it was made private",
        }
    }
}

/// The file systems that keep their files in memory, by their statfs type: a
/// file on one is memory itself, and the module's bound on the file's pages in
/// the page cache is spent by the file alone, so nothing is ever put away; a
/// file on hugetlbfs takes no write at all. A file system the kernel shows as
/// on a disk is taken as one, even where that disk is memory (a loop device
/// over a file on tmpfs, a brd ram disk, zram).
const IN_MEMORY: [(u64, &str); 3] = [
    (0x0102_1994, "tmpfs"),
    (0x8584_58f6, "ramfs"),
    (0x9584_58f6, "hugetlbfs"),
];

fn memory_file_system(kind: u64) -> Option<&'static str> {
    IN_MEMORY
        .iter()
        .find(|(magic, _)| *magic == kind)
        .map(|(_, name)| *name)
}

/// The file system `file` is or would be made on, when it keeps its files in memory: that of the file itself when it
/// is there, else of the nearest directory of its path that is there. A file that is a symlink is judged by where it
/// points, there or not, as the module opens it through the link. An overlayfs has its own type and passes, even over
/// a tmpfs: what is under it is not seen.
fn in_memory(file: &Path) -> anyhow::Result<Option<&'static str>> {
    let mut file = file.to_path_buf();
    for _ in 0..40 {
        match std::fs::read_link(&file) {
            Ok(target) => {
                file = file.parent().unwrap_or(Path::new("/")).join(target);
            }
            Err(_) => break,
        }
    }
    let mut there = file.as_path();
    while !there.exists() {
        there = there.parent().unwrap_or(Path::new("/"));
    }
    let path = std::ffi::CString::new(there.as_os_str().as_encoded_bytes())
        .context("the path of the file to put memory away in has a NUL in it")?;
    let mut found = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: path is a NUL-terminated string, and found has room for the statfs it is given.
    if unsafe { libc::statfs(path.as_ptr(), found.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("the file system of {} cannot be told", there.display()));
    }
    // SAFETY: statfs succeeded and filled it.
    let found = unsafe { found.assume_init() };
    #[allow(clippy::unnecessary_cast)]
    Ok(memory_file_system(found.f_type as u64))
}

/// Refuses a file to put memory away in that is not named from /, or that is or would be on a file system that keeps
/// its files in memory: before anything is made, laid or told to the module.
fn refuse_in_memory(file: &Path) -> anyhow::Result<()> {
    if !file.is_absolute() {
        bail!(
            "the file to put memory away in, {}, is not an absolute path: it is named from /, never from the worker's working directory",
            file.display()
        );
    }
    if let Some(memory) = in_memory(file)? {
        bail!(
            "the file to put memory away in, {}, is on {memory}, a file system that keeps its files in memory: nothing put away into it would ever leave memory (its pages never leave the page cache), so a machine would stand still for room; it must be on the worker's disk",
            file.display()
        );
    }
    Ok(())
}

/// Makes the file to put memory away in ready: kept when one of `size` bytes
/// is at `file` already with every extent written, else made anew and
/// written once with zeros. A file whose room is only taken (fallocate) has
/// extents not written yet, and on xfs every write into such a range converts
/// it, a journal transaction at each write's end, which slows putting memory
/// away a lot.
pub fn prepared(file: &Path, size: u64) -> anyhow::Result<Prepared> {
    prepared_waiting(
        file,
        size,
        |why| {
            tracing::info!(file = %file.display(), size, why = why.said(), "{}", writing_said(why));
        },
        |waited| {
            tracing::warn!(file = %file.display(), waited_s = waited.as_secs(), "{}", waiting_said(file, waited));
        },
    )
}

/// As [`prepared`], with `say` told why the file is made anew, before it
/// is: the file locked, nothing of it changed yet; and `waits` told how long
/// the worker has waited for a lock another holds on the file, at once and
/// every [`SAID_WAITING`] while it waits.
fn prepared_waiting(
    file: &Path,
    size: u64,
    say: impl FnOnce(Remade),
    waits: impl FnMut(std::time::Duration),
) -> anyhow::Result<Prepared> {
    refuse_in_memory(file)?;
    let why = match std::fs::metadata(file) {
        Err(_) => Remade::Missing,
        Ok(found) if !found.is_file() || found.len() != size => Remade::OtherSize,
        Ok(_) => match all_written(file, size) {
            Some(true) => return Ok(Prepared::Kept),
            Some(false) => Remade::Unwritten,
            None => Remade::Unknown,
        },
    };
    // Locked before it is said, and while it is made and written: a
    // worker that ends meanwhile lets go of its lock with its last
    // descriptor, so that a lock held is a worker writing the file.
    let _writing = writing(file, waits)?;
    say(why);
    let started = std::time::Instant::now();
    made(file, size)?;
    written(file, size, why)?;
    Ok(Prepared::Made {
        why,
        took: started.elapsed(),
    })
}

/// What a worker says before it makes and writes its file to put memory
/// away in, and why it does: before it begins, as it does not begin until
/// the file is written whole.
pub fn writing_said(why: Remade) -> String {
    format!(
        "the file to put memory away in is made and written once with zeros before the worker begins, as {}; the worker holds a lock on it (flock) while it writes it, and says how far it is every 10 seconds",
        why.said()
    )
}

/// The file to put memory away in, at `file`, opened and locked (flock,
/// exclusive) for its making and writing: made empty when there is none,
/// and left as it is otherwise, for `made` to make anew. The lock goes with
/// the descriptor, when the file is written or the worker ends, however it
/// ends: from outside, a lock held on the file is a worker writing it.
fn writing(
    file: &Path,
    mut waits: impl FnMut(std::time::Duration),
) -> anyhow::Result<std::fs::File> {
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
    // Made, when it is not there, as `made` makes it: its owner's alone,
    // and so is a directory made for it.
    if let Some(directory) = file.parent() {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(directory)?;
    }
    let opened = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(file)
        .with_context(|| format!("the file to put memory away in, {}", file.display()))?;
    // Never waited for unsaid: a lock another holds (an installer that
    // looks, a backup) is said at once, and again while it is held.
    let started = std::time::Instant::now();
    let mut said = None::<std::time::Instant>;
    loop {
        // SAFETY: flock takes an open descriptor, and touches nothing else.
        if unsafe { libc::flock(opened.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
            return Ok(opened);
        }
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::EWOULDBLOCK) {
            return Err(error).with_context(|| {
                format!(
                    "the file to put memory away in, {}, cannot be locked for its writing",
                    file.display()
                )
            });
        }
        if said.is_none_or(|said| said.elapsed() >= SAID_WAITING) {
            said = Some(std::time::Instant::now());
            waits(started.elapsed());
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

/// How often a worker that waits for a lock another holds on its file to
/// put memory away in says so again.
const SAID_WAITING: std::time::Duration = std::time::Duration::from_secs(30);

/// What a worker says while another process holds a lock on its file to put
/// memory away in, having waited `waited`.
fn waiting_said(file: &Path, waited: std::time::Duration) -> String {
    format!(
        "another process holds a lock on the file to put memory away in, {}: the worker waits for it to let go before it writes the file, and does not begin until then; it has waited {} s",
        file.display(),
        waited.as_secs()
    )
}

/// A file's extents as FS_IOC_FIEMAP asks for and answers them.
#[repr(C)]
struct Fiemap {
    start: u64,
    length: u64,
    flags: u32,
    mapped: u32,
    count: u32,
    reserved: u32,
    extents: [FiemapExtent; FIEMAP_EXTENTS],
}

#[repr(C)]
#[derive(Clone, Copy)]
struct FiemapExtent {
    logical: u64,
    physical: u64,
    length: u64,
    reserved64: [u64; 2],
    flags: u32,
    reserved: [u32; 3],
}

const FIEMAP_EXTENTS: usize = 256;
/// _IOWR('f', 11, struct fiemap): the size is that of the header alone.
const FS_IOC_FIEMAP: libc::c_ulong = 0xC020_660B;
const FIEMAP_FLAG_SYNC: u32 = 0x1;
const FIEMAP_EXTENT_LAST: u32 = 0x1;
const FIEMAP_EXTENT_UNWRITTEN: u32 = 0x800;

/// Whether the first `size` bytes of `file` are all written: covered by
/// extents with no hole before the first or between two, and none of them
/// only taken (fallocate). None when the file system does not say (no
/// FIEMAP).
fn all_written(file: &Path, size: u64) -> Option<bool> {
    let opened = std::fs::File::open(file).ok()?;
    let empty = FiemapExtent {
        logical: 0,
        physical: 0,
        length: 0,
        reserved64: [0; 2],
        flags: 0,
        reserved: [0; 3],
    };
    let mut start = 0;
    while start < size {
        let mut asked = Box::new(Fiemap {
            start,
            length: size - start,
            flags: FIEMAP_FLAG_SYNC,
            mapped: 0,
            count: FIEMAP_EXTENTS as u32,
            reserved: 0,
            extents: [empty; FIEMAP_EXTENTS],
        });
        // SAFETY: the argument is a fiemap header followed by room for `count` extents, as FS_IOC_FIEMAP takes, and lives through the call.
        let done = unsafe {
            libc::ioctl(
                opened.as_raw_fd(),
                FS_IOC_FIEMAP,
                std::ptr::from_mut(&mut *asked),
            )
        };
        if done != 0 {
            return None;
        }
        let mapped = &asked.extents[..asked.mapped as usize];
        if mapped
            .iter()
            .any(|extent| extent.flags & FIEMAP_EXTENT_UNWRITTEN != 0)
        {
            return Some(false);
        }
        let Some(last) = mapped.last() else {
            return Some(false);
        };
        for extent in mapped {
            if extent.logical > start {
                return Some(false);
            }
            start = start.max(extent.logical.saturating_add(extent.length));
        }
        if last.flags & FIEMAP_EXTENT_LAST != 0 {
            return Some(start >= size);
        }
    }
    Some(true)
}

fn made(file: &Path, size: u64) -> anyhow::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
    // A directory made for it is its owner's alone; one there is left.
    if let Some(directory) = file.parent() {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(directory)?;
    }
    let made = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(file)
        .with_context(|| format!("the file to put memory away in, {}", file.display()))?;
    let length = i64::try_from(size).context("the file to put memory away in is too large")?;
    // SAFETY: posix_fallocate takes an open descriptor and a range, and touches nothing else.
    let failed = unsafe { libc::posix_fallocate(made.as_raw_fd(), 0, length) };
    if failed != 0 {
        bail!(
            "room for {} cannot be kept in {}: {}",
            size,
            file.display(),
            std::io::Error::from_raw_os_error(failed)
        );
    }
    Ok(())
}

/// How much is written at once when a file to put memory away in is written:
/// large direct writes, as NVMe disks take best.
const WRITTEN_AT_ONCE: usize = 64 << 20;

/// A page-aligned run of zeros, as direct writes need.
#[repr(C, align(4096))]
#[derive(Clone, Copy)]
struct Page([u8; 4096]);

/// Writes every byte of `file`, `size` long, once with zeros, past the page
/// cache where the file system allows it, so as not to crowd out machines'
/// memory, saying how far it is every 10 seconds.
fn written(file: &Path, size: u64, why: Remade) -> anyhow::Result<()> {
    written_through(file, file, size, why)
}

/// As [`written`], opening `through` to write (the file's path, or a
/// descriptor's under /proc/self/fd), and saying `file` in its words.
fn written_through(through: &Path, file: &Path, size: u64, why: Remade) -> anyhow::Result<()> {
    use std::os::unix::fs::{FileExt, OpenOptionsExt};
    let direct = OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_DIRECT)
        .open(through);
    let writing = match direct {
        Ok(opened) => opened,
        Err(_) => OpenOptions::new()
            .write(true)
            .open(through)
            .with_context(|| format!("the file to put memory away in, {}", file.display()))?,
    };
    let pages = vec![Page([0; 4096]); WRITTEN_AT_ONCE / 4096];
    // SAFETY: the pages are plain bytes laid out one after the other, live through every use of the slice, and never written through it.
    let zeros: &[u8] =
        unsafe { std::slice::from_raw_parts(pages.as_ptr().cast::<u8>(), WRITTEN_AT_ONCE) };
    let whole = size - size % 4096;
    let started = std::time::Instant::now();
    let mut told = started;
    let mut at = 0;
    while at < whole {
        let length = usize::try_from((whole - at).min(WRITTEN_AT_ONCE as u64))?;
        writing
            .write_all_at(&zeros[..length], at)
            .with_context(|| format!("{} cannot be written at {at}", file.display()))?;
        at += length as u64;
        if told.elapsed() >= std::time::Duration::from_secs(10) {
            told = std::time::Instant::now();
            tracing::info!(file = %file.display(), written = at, size, took_s = started.elapsed().as_secs(), why = why.said(), "the file to put memory away in is being written once, as {}", why.said());
        }
    }
    if whole < size {
        let tail = OpenOptions::new().write(true).open(through)?;
        let length = usize::try_from(size - whole)?;
        tail.write_all_at(&zeros[..length], whole)?;
        tail.sync_data()?;
    }
    writing
        .sync_data()
        .with_context(|| format!("{} cannot be synced", file.display()))?;
    Ok(())
}

/// What came of making the file to put memory away in its owner's alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Private {
    /// Its owner's alone, the worker's, and 0600 already.
    Already,
    /// Made so now: its mode and owner as they were.
    Made { mode: u32, owner: u32 },
    /// It could not be made so, for the reason said: it is used as before.
    Not(String),
}

/// Makes the file to put memory away in its owner's alone, the worker's
/// (root, on a host), and readable and writable by it alone (0600). A link
/// is resolved once, and what it names is opened without following a link:
/// the mode and owner are read and set through that one descriptor, never
/// by a path. What cannot be made so is answered, never refused: a worker
/// that ran with it before starts with it as before.
pub fn made_private(file: &Path) -> Private {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    let not = |mode: Option<u32>, why: String| {
        Private::Not(format!(
            "the file to put memory away in, {}{}, can be read by other users of this host and could not be made private: {why}; it is used as before",
            file.display(),
            mode.map_or_else(String::new, |mode| format!(" (mode {mode:04o})"))
        ))
    };
    let named = match std::fs::canonicalize(file) {
        Ok(named) => named,
        Err(error) => return not(None, format!("it does not resolve: {error}")),
    };
    let opened = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
        .open(&named)
    {
        Ok(opened) => opened,
        Err(error) => return not(None, format!("{} does not open: {error}", named.display())),
    };
    let found = match opened.metadata() {
        Ok(found) => found,
        Err(error) => return not(None, format!("it cannot be looked at: {error}")),
    };
    let (mode, owner) = (found.mode() & 0o7777, found.uid());
    if !found.file_type().is_file() {
        return not(
            Some(mode),
            format!("{} is not a plain file", named.display()),
        );
    }
    // SAFETY: geteuid and getegid take nothing and cannot fail.
    let (worker, group) = unsafe { (libc::geteuid(), libc::getegid()) };
    if mode == 0o600 && owner == worker && found.gid() == group {
        return Private::Already;
    }
    // The mode first: what others may do is taken from them before the
    // owner changes.
    if mode != 0o600 {
        // SAFETY: fchmod takes an open descriptor and a mode, and touches nothing else.
        if unsafe { libc::fchmod(opened.as_raw_fd(), 0o600) } != 0 {
            let error = std::io::Error::last_os_error();
            return not(
                Some(mode),
                format!("its mode cannot be set to 0600: {error}"),
            );
        }
    }
    if (owner, found.gid()) != (worker, group) {
        // SAFETY: fchown takes an open descriptor and ids, and touches nothing else.
        if unsafe { libc::fchown(opened.as_raw_fd(), worker, group) } != 0 {
            let error = std::io::Error::last_os_error();
            return not(
                Some(0o600),
                format!(
                    "its owner cannot be set to the worker's (its mode was {mode:04o}, and is 0600 now): {error}"
                ),
            );
        }
    }
    Private::Made { mode, owner }
}

/// A process that holds the file to put memory away in open or mapped, as
/// `/proc` names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holder {
    pub pid: u32,
    pub user: u32,
    pub command: String,
}

impl std::fmt::Display for Holder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "pid {} of user {} ({})",
            self.pid, self.user, self.command
        )
    }
}

/// What the kernel answers when the worker asks it for a write lease on
/// the file: granted only when no other open of that inode is there
/// anywhere on the host.
#[derive(Debug)]
enum Lease {
    /// Nobody else holds the file: the lease was let go at once.
    Granted,
    /// Another open holds it (EAGAIN).
    Refused,
    /// The kernel cannot say (a file system without leases, NFS or some
    /// FUSE: EINVAL; or another failure), so the look is `/proc`'s.
    CannotSay(std::io::Error),
}

/// How many times the worker asks for a write lease before it takes a
/// refusal for another's open.
const LEASE_TRIES: usize = 5;

/// Asks the kernel for a write lease on `file` through a descriptor of the
/// worker's own, opened read-only without following a link, and lets it go
/// at once. A write lease is granted only if no other open file description
/// of the inode is there, the kernel's own count: a process of any PID
/// namespace, a descriptor in flight over a socket, a registered io_uring
/// file, a loop device or an overlay over it, a mapping. The worker's own
/// other descriptors of it count too, so none may be open when it asks.
fn write_lease(file: &Path) -> Lease {
    use std::os::unix::fs::OpenOptionsExt;
    let opened = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
        .open(file)
    {
        Ok(opened) => opened,
        Err(error) => return Lease::CannotSay(error),
    };
    // A process this worker forks holds a copy of each of its descriptors
    // until its exec closes them, and the kernel counts that copy: a
    // refusal is asked again a few times, a moment apart, before it is
    // taken for another's open.
    for _ in 0..LEASE_TRIES {
        // SAFETY: fcntl takes an open descriptor and a lease kind, and touches nothing else.
        if unsafe { libc::fcntl(opened.as_raw_fd(), libc::F_SETLEASE, libc::F_WRLCK) } == 0 {
            // SAFETY: as above; the lease is let go.
            unsafe { libc::fcntl(opened.as_raw_fd(), libc::F_SETLEASE, libc::F_UNLCK) };
            return Lease::Granted;
        }
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::EAGAIN) {
            return Lease::CannotSay(error);
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    Lease::Refused
}

/// The processes other than this worker that hold `file` (its device and
/// inode) open or mapped, or as a registered file of an io_uring, as
/// `/proc` shows them, read as root. It misses what the kernel holds for
/// no process: a loop device set on the file, an overlay whose lower layer
/// it is, a descriptor in flight between processes over a socket. A
/// process of another PID namespace is under `/proc` for root.
pub fn holders(file: &Path) -> Vec<Holder> {
    use std::os::unix::fs::MetadataExt;
    let Ok(found) = std::fs::metadata(file) else {
        return Vec::new();
    };
    holders_of(found.dev(), found.ino(), std::fs::canonicalize(file).ok())
}

/// As [`holders`], of the inode `ino` on device `dev`, `named` the path it
/// had, for io_uring's fdinfo, which names registered files by path.
fn holders_of(dev: u64, ino: u64, named: Option<std::path::PathBuf>) -> Vec<Holder> {
    let started = std::time::Instant::now();
    let found = holders_looked(dev, ino, named);
    let took = started.elapsed();
    match took >= std::time::Duration::from_secs(1) {
        true => tracing::info!(
            took_ms = took.as_millis(),
            holders = found.len(),
            "looking through /proc for other opens of the file to put memory away in took over a second"
        ),
        false => tracing::debug!(
            took_ms = took.as_millis(),
            holders = found.len(),
            "looked through /proc for other opens of the file to put memory away in"
        ),
    }
    found
}

fn holders_looked(dev: u64, ino: u64, named: Option<std::path::PathBuf>) -> Vec<Holder> {
    use std::os::unix::fs::MetadataExt;
    let (major, minor) = (
        ((dev >> 8) & 0xfff) | ((dev >> 32) & !0xfff),
        (dev & 0xff) | ((dev >> 12) & !0xff),
    );
    let me = std::process::id();
    let Ok(processes) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for process in processes.flatten() {
        let Some(pid) = process
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        if pid == me {
            continue;
        }
        let at = process.path();
        let opened = std::fs::read_dir(at.join("fd"))
            .into_iter()
            .flatten()
            .flatten()
            .any(|fd| {
                if std::fs::metadata(fd.path())
                    .is_ok_and(|held| held.dev() == dev && held.ino() == ino)
                {
                    return true;
                }
                // A registered file of an io_uring is named in its fdinfo.
                std::fs::read_link(fd.path())
                    .is_ok_and(|target| target.as_os_str() == "anon_inode:[io_uring]")
                    && named.as_ref().is_some_and(|named| {
                        std::fs::read_to_string(at.join("fdinfo").join(fd.file_name()))
                            .is_ok_and(|info| info.contains(named.to_string_lossy().as_ref()))
                    })
            });
        let mapped = !opened
            && std::fs::read_to_string(at.join("maps")).is_ok_and(|maps| {
                maps.lines().any(|line| {
                    let fields: Vec<&str> = line.split_whitespace().collect();
                    let Some((map_major, map_minor)) =
                        fields.get(3).and_then(|dev| dev.split_once(':'))
                    else {
                        return false;
                    };
                    u64::from_str_radix(map_major, 16).ok() == Some(major)
                        && u64::from_str_radix(map_minor, 16).ok() == Some(minor)
                        && fields.get(4).and_then(|inode| inode.parse::<u64>().ok()) == Some(ino)
                })
            });
        if opened || mapped {
            let user = std::fs::metadata(&at).map_or(u32::MAX, |found| found.uid());
            let command = std::fs::read(at.join("cmdline"))
                .ok()
                .map(|line| {
                    String::from_utf8_lossy(&line)
                        .split('\0')
                        .filter(|word| !word.is_empty())
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .filter(|line| !line.is_empty())
                .or_else(|| {
                    std::fs::read_to_string(at.join("comm"))
                        .ok()
                        .map(|comm| comm.trim().to_owned())
                })
                .unwrap_or_default();
            found.push(Holder { pid, user, command });
        }
    }
    found
}

/// What came of looking for another open of the file to put memory away in,
/// once it is private.
#[derive(Debug)]
pub enum Holding {
    /// The kernel says nobody else holds it: kept as it is.
    Nobody,
    /// Another open held it: the file was made anew, a new file at its path,
    /// and these were found holding the old one. `weaker` when the kernel
    /// could not say, and `/proc` alone was looked at.
    MadeAnew { holders: Vec<Holder>, weaker: bool },
    /// The module holds the file with memory put away in it, so it is not
    /// made anew; these hold it besides, as `/proc` shows them.
    HeldBesides(Vec<Holder>),
    /// Another open held it, and making it anew failed (no room for a
    /// second file of its size, a write that failed): the file is used as
    /// it is, private, the old open still reading it.
    NotMadeAnew {
        holders: Vec<Holder>,
        weaker: bool,
        error: String,
    },
}

/// The name a making anew writes the new file under, beside the old one.
fn anew_beside(file: &Path) -> std::path::PathBuf {
    let name = file.file_name().map_or_else(
        || "memory".into(),
        |name| name.to_string_lossy().into_owned(),
    );
    file.with_file_name(format!("{name}.anew"))
}

/// Removes, by unlinking its name and never opening it, the new file an
/// earlier start's making anew left beside the file to put memory away in
/// under the fixed name it used then: answers whether there was one. A
/// making anew now leaves no name of its own behind.
pub fn stray_removed(file: &Path) -> bool {
    let beside = anew_beside(file);
    match std::fs::remove_file(&beside) {
        Ok(()) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => {
            tracing::warn!(file = %beside.display(), "a new file to put memory away in, left by a making anew cut short, cannot be removed: {error}");
            false
        }
    }
}

/// Makes sure no open of the file to put memory away in from before it was
/// made private reads what is put away into it from now on. With the module
/// not holding the file, the kernel is asked for a write lease: refused,
/// another open holds it, and the file is made anew under a temporary name
/// beside it, renamed over the old one (a new inode, written once with the
/// lock and progress lines of [`prepared`]); `/proc` then names who held it.
/// A file system without leases is looked at through `/proc` alone. With
/// the module holding the file (memory put away in it), it cannot be made
/// anew under it, and `/proc` alone names who else holds it. The worker's
/// own descriptors of the file are all closed here.
pub fn let_go_of_holders(file: &Path, size: u64, module_holds: bool) -> anyhow::Result<Holding> {
    // Resolved once: the lease, the holders, the making anew and its new
    // file all go by the file the configured path names, never its link.
    let resolved = std::fs::canonicalize(file).unwrap_or_else(|_| file.to_path_buf());
    let file = resolved.as_path();
    if stray_removed(file) {
        tracing::info!(file = %file.display(), "a new file to put memory away in, left beside it by a making anew of an earlier start, is removed");
    }
    let (strays, bytes) = strays_removed(file);
    if strays != 0 {
        tracing::info!(file = %file.display(), strays, bytes, "the new files to put memory away in that makings anew cut short left beside it are removed");
    }
    if module_holds {
        return Ok(Holding::HeldBesides(holders(file)));
    }
    let weaker = match write_lease(file) {
        Lease::Granted => return Ok(Holding::Nobody),
        Lease::Refused => false,
        Lease::CannotSay(error) => {
            tracing::warn!(file = %file.display(), %error, "the kernel cannot say whether another process holds the file to put memory away in (no lease on this file system): /proc is looked at instead, which does not see a loop device, an overlay or a descriptor in flight");
            if holders(file).is_empty() {
                return Ok(Holding::Nobody);
            }
            true
        }
    };
    // Named by the old file's inode, read before it is replaced.
    let old = {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(file).map(|old| (old.dev(), old.ino()))
    };
    let named = std::fs::canonicalize(file).ok();
    let made = made_anew(file, size);
    let holders = match old {
        Ok((dev, ino)) => holders_of(dev, ino, named),
        Err(_) => Vec::new(),
    };
    Ok(match made {
        Ok(()) => Holding::MadeAnew { holders, weaker },
        Err(error) if error.is::<Swapped>() => return Err(error),
        Err(error) => Holding::NotMadeAnew {
            holders,
            weaker,
            error: format!("{error:#}"),
        },
    })
}

/// Makes the file to put memory away in anew: written whole under a
/// temporary name beside it, then renamed over it, so that its path names
/// a new inode, which no open of the old one reaches. The old one is
/// locked meanwhile, as for any making, and its holders keep it alive
/// until they let go.
fn made_anew(file: &Path, size: u64) -> anyhow::Result<()> {
    let (directory, base) = match (file.parent(), file.file_name()) {
        (Some(directory), Some(base)) => (directory, base.to_owned()),
        _ => bail!(
            "the file to put memory away in, {}, has no directory",
            file.display()
        ),
    };
    let held = std::fs::File::open(directory)
        .with_context(|| format!("{} does not open", directory.display()))?;
    // The old file's lock is tried once, never waited for: whoever holds the
    // old file may hold a lock on it too, for as long as it likes.
    let _writing = locked_now(file);
    tracing::info!(file = %file.display(), size, why = Remade::HeldOpen.said(), "{}", writing_said(Remade::HeldOpen));
    let (made, mut named) = new_file(&held, &base)?;
    let done = (|| {
        let length = i64::try_from(size).context("the file to put memory away in is too large")?;
        // SAFETY: posix_fallocate takes an open descriptor and a range, and touches nothing else.
        let failed = unsafe { libc::posix_fallocate(made.as_raw_fd(), 0, length) };
        if failed != 0 {
            bail!(
                "room for {size} cannot be kept beside {}: {}",
                file.display(),
                std::io::Error::from_raw_os_error(failed)
            );
        }
        let through = std::path::PathBuf::from(format!("/proc/self/fd/{}", made.as_raw_fd()));
        written_through(&through, file, size, Remade::HeldOpen)?;
        made.sync_all()?;
        let linked = match &named {
            Some(name) => name.clone(),
            None => {
                let name = linked_anew(&made, &held, &base)?;
                named = Some(name.clone());
                name
            }
        };
        put_in_place(&made, &held, &linked, &base, file)
    })();
    match done {
        Ok(()) => {}
        Err(error) => {
            if let Some(name) = &named {
                unlink_if_made(&held, name, &made);
            }
            return Err(error);
        }
    }
    if let Err(error) = held.sync_all() {
        tracing::warn!(file = %file.display(), "the file to put memory away in is made anew, but its directory cannot be synced ({error}): after a power loss the old one may be at its path again, and is made anew at the next start");
    }
    Ok(())
}

/// A new file of the worker's in `directory`, no other's at any name: one
/// of no name (O_TMPFILE), or, where the file system has none, one made
/// under a fresh random name that was free (O_EXCL, O_NOFOLLOW), and that
/// name. Readable and writable by the worker alone.
fn new_file(
    directory: &std::fs::File,
    base: &std::ffi::OsStr,
) -> anyhow::Result<(std::fs::File, Option<std::ffi::OsString>)> {
    use std::os::fd::FromRawFd;
    // SAFETY: openat takes an open directory, a NUL-terminated name and flags, and answers a new descriptor or -1.
    let unnamed = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            c".".as_ptr(),
            libc::O_TMPFILE | libc::O_RDWR | libc::O_CLOEXEC,
            0o600 as libc::c_uint,
        )
    };
    if unnamed >= 0 {
        // SAFETY: the descriptor was just opened, and is owned here alone.
        return Ok((unsafe { std::fs::File::from_raw_fd(unnamed) }, None));
    }
    let (made, name) = named_file(directory, base)?;
    Ok((made, Some(name)))
}

/// A new file of the worker's in `directory` under a fresh random name that
/// was free (O_CREAT|O_EXCL|O_NOFOLLOW, 0600), and that name: the way where
/// the file system makes no file of no name.
fn named_file(
    directory: &std::fs::File,
    base: &std::ffi::OsStr,
) -> anyhow::Result<(std::fs::File, std::ffi::OsString)> {
    use std::os::fd::FromRawFd;
    for _ in 0..16 {
        let name = random_name(base)?;
        let named = std::ffi::CString::new(name.as_encoded_bytes())?;
        // SAFETY: as above, a new file that no name held before.
        let made = unsafe {
            libc::openat(
                directory.as_raw_fd(),
                named.as_ptr(),
                libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_RDWR | libc::O_CLOEXEC,
                0o600 as libc::c_uint,
            )
        };
        if made >= 0 {
            // SAFETY: the descriptor was just opened, and is owned here alone.
            return Ok((unsafe { std::fs::File::from_raw_fd(made) }, name));
        }
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::EEXIST) {
            return Err(error).context("a new file to put memory away in cannot be made");
        }
    }
    bail!("a new file to put memory away in cannot be made: no random name was free")
}

/// Removes the new files makings anew cut short left beside `file` under a
/// random name (`.<base>.anew-<16 hex>`), by unlinking their names and never
/// opening them: only a plain file of the worker's own (fstatat, no link
/// followed); a link or another's file of such a name is left as it is.
/// Answers how many, and how many bytes they held.
fn strays_removed(file: &Path) -> (usize, u64) {
    let (Some(directory), Some(base)) = (file.parent(), file.file_name()) else {
        return (0, 0);
    };
    let Ok(held) = std::fs::File::open(directory) else {
        return (0, 0);
    };
    let Ok(entries) = std::fs::read_dir(directory) else {
        return (0, 0);
    };
    let prefix = format!(".{}.anew-", base.to_string_lossy());
    // SAFETY: geteuid takes nothing and cannot fail.
    let worker = unsafe { libc::geteuid() };
    let mut removed = (0, 0);
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(stamp) = name.to_str().and_then(|name| name.strip_prefix(&prefix)) else {
            continue;
        };
        if stamp.len() != 16 || !stamp.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            continue;
        }
        let Ok(named) = std::ffi::CString::new(name.as_encoded_bytes()) else {
            continue;
        };
        let mut found = std::mem::MaybeUninit::<libc::stat>::uninit();
        // SAFETY: fstatat fills the stat it is given, for a NUL-terminated name in an open directory.
        if unsafe {
            libc::fstatat(
                held.as_raw_fd(),
                named.as_ptr(),
                found.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
        {
            continue;
        }
        // SAFETY: fstatat succeeded and filled it.
        let found = unsafe { found.assume_init() };
        if found.st_mode & libc::S_IFMT != libc::S_IFREG || found.st_uid != worker {
            continue;
        }
        // SAFETY: unlinkat takes an open directory and a NUL-terminated name, and touches nothing else.
        if unsafe { libc::unlinkat(held.as_raw_fd(), named.as_ptr(), 0) } == 0 {
            removed.0 += 1;
            removed.1 += u64::try_from(found.st_size).unwrap_or(0);
        }
    }
    removed
}

/// A fresh name beside `base`, of 64 random bits.
fn random_name(base: &std::ffi::OsStr) -> anyhow::Result<std::ffi::OsString> {
    let mut bytes = [0u8; 8];
    // SAFETY: getrandom fills the buffer it is given, of the length given.
    let got = unsafe { libc::getrandom(bytes.as_mut_ptr().cast(), bytes.len(), 0) };
    if usize::try_from(got).ok() != Some(bytes.len()) {
        return Err(std::io::Error::last_os_error()).context("no random name");
    }
    let mut name = std::ffi::OsString::from(".");
    name.push(base);
    name.push(format!(".anew-{:016x}", u64::from_ne_bytes(bytes)));
    Ok(name)
}

/// Links the file of no name `made` into `directory` under a fresh random
/// name that was free, and answers that name.
fn linked_anew(
    made: &std::fs::File,
    directory: &std::fs::File,
    base: &std::ffi::OsStr,
) -> anyhow::Result<std::ffi::OsString> {
    let from = std::ffi::CString::new(format!("/proc/self/fd/{}", made.as_raw_fd()))?;
    for _ in 0..16 {
        let name = random_name(base)?;
        let to = std::ffi::CString::new(name.as_encoded_bytes())?;
        // SAFETY: linkat takes NUL-terminated names and open descriptors, and touches nothing else.
        let done = unsafe {
            libc::linkat(
                libc::AT_FDCWD,
                from.as_ptr(),
                directory.as_raw_fd(),
                to.as_ptr(),
                libc::AT_SYMLINK_FOLLOW,
            )
        };
        if done == 0 {
            return Ok(name);
        }
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::EEXIST) {
            return Err(error).context("the new file to put memory away in cannot be given a name");
        }
    }
    bail!("the new file to put memory away in cannot be given a name: no random name was free")
}

/// The device and inode `name` in `directory` names, not following a link.
fn named_inode(directory: &std::fs::File, name: &std::ffi::OsStr) -> Option<(u64, u64)> {
    let name = std::ffi::CString::new(name.as_encoded_bytes()).ok()?;
    let mut found = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: fstatat fills the stat it is given, for a NUL-terminated name in an open directory.
    let done = unsafe {
        libc::fstatat(
            directory.as_raw_fd(),
            name.as_ptr(),
            found.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    // SAFETY: fstatat succeeded and filled it.
    (done == 0)
        .then(|| unsafe { found.assume_init() })
        .map(|found| (found.st_dev, found.st_ino))
}

fn inode_of(file: &std::fs::File) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    file.metadata().ok().map(|found| (found.dev(), found.ino()))
}

/// Renames `linked` over `base` in `directory`, each checked to name the
/// worker's new file `made`: before, so that no other's file is put in
/// the file's place, and after, so that one put there meanwhile is told.
fn put_in_place(
    made: &std::fs::File,
    directory: &std::fs::File,
    linked: &std::ffi::OsStr,
    base: &std::ffi::OsStr,
    file: &Path,
) -> anyhow::Result<()> {
    let ours = inode_of(made).ok_or_else(|| anyhow::anyhow!("the new file cannot be looked at"))?;
    if named_inode(directory, linked) != Some(ours) {
        bail!(
            "the name of the new file to put memory away in names another file: another changed the directory meanwhile"
        );
    }
    let from = std::ffi::CString::new(linked.as_encoded_bytes())?;
    let to = std::ffi::CString::new(base.as_encoded_bytes())?;
    // SAFETY: renameat takes open directories and NUL-terminated names, and touches nothing else.
    if unsafe {
        libc::renameat(
            directory.as_raw_fd(),
            from.as_ptr(),
            directory.as_raw_fd(),
            to.as_ptr(),
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("the new file cannot be put in place of {}", file.display()));
    }
    if named_inode(directory, base) != Some(ours) {
        return Err(anyhow::Error::new(Swapped(file.to_path_buf())));
    }
    Ok(())
}

/// Removes `name` from `directory` if it still names the worker's `made`.
fn unlink_if_made(directory: &std::fs::File, name: &std::ffi::OsStr, made: &std::fs::File) {
    if named_inode(directory, name).is_none() || named_inode(directory, name) != inode_of(made) {
        return;
    }
    if let Ok(name) = std::ffi::CString::new(name.as_encoded_bytes()) {
        // SAFETY: unlinkat takes an open directory and a NUL-terminated name, and touches nothing else.
        unsafe { libc::unlinkat(directory.as_raw_fd(), name.as_ptr(), 0) };
    }
}

/// Another put a file of theirs at the put-away file's path while the
/// worker made it anew: the worker does not start on it.
#[derive(Debug, thiserror::Error)]
#[error("the file to put memory away in, {}, was put in place by another while the worker made it anew (its directory can be changed by a user who is not root): the worker does not start on it; make its directory root's alone", .0.display())]
struct Swapped(std::path::PathBuf);

/// The file at `file` locked for its making anew, if no one else holds a
/// lock on it now; else none, said: the new file is written without it.
fn locked_now(file: &Path) -> Option<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    // Opened without waiting and without following a link: a FIFO or a
    // link at its path is never locked, and never holds the start.
    let opened = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
        .open(file)
        .ok()?;
    if !opened.metadata().ok()?.file_type().is_file() {
        return None;
    }
    // SAFETY: flock takes an open descriptor, and touches nothing else.
    if unsafe { libc::flock(opened.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Some(opened);
    }
    tracing::warn!(file = %file.display(), "another process holds a lock on the file to put memory away in, which it opened before the file was made private: the file is made anew without waiting for it");
    None
}

/// What a worker says once a start while the module holds the file with
/// memory put away and `/proc` names no other holder: the kernel's look
/// could not be made, and how a person makes it.
fn unlooked_said() -> String {
    "the kernel cannot be asked whether another open holds the file to put memory away in while the module holds it with memory put away: /proc names none, but it does not see a loop device, an overlay or a descriptor in flight; for the certain look, turn the putting away off in the worker's configuration and start the worker again (once nothing is put away the module lets go of the file, and the next start with putting away on looks through the kernel and makes the file anew if another holds it)".to_owned()
}

fn said_holders(holders: &[Holder]) -> String {
    holders
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

/// What a worker says at every start while the module holds the file to
/// put memory away in, memory put away in it, and other processes hold it
/// too: who, what they can do, and how a person ends it now.
fn held_besides_said(holders: &[Holder]) -> String {
    format!(
        "{} opened the file to put memory away in before it was made private and can still read what is put away into it: end that process, or turn the putting away off in the worker's configuration and start the worker again (once nothing is put away the module lets go of the file, and the next start with putting away on makes it anew); a holder may also be a loop device, an overlay or a descriptor in flight, which this look does not see",
        said_holders(holders)
    )
}

/// The directories on the put-away file's resolved path, above it, that
/// someone other than root can change: owned by another user, or writable
/// by its group or others without the sticky bit. Such a user can put
/// another file in its place. Each with its owner and mode.
pub fn writable_above(file: &Path) -> Vec<(std::path::PathBuf, u32, u32)> {
    writable_above_for(file, 0)
}

fn writable_above_for(file: &Path, owner: u32) -> Vec<(std::path::PathBuf, u32, u32)> {
    use std::os::unix::fs::MetadataExt;
    let Ok(target) = std::fs::canonicalize(file) else {
        return Vec::new();
    };
    target
        .ancestors()
        .skip(1)
        .filter_map(|dir| {
            let metadata = std::fs::metadata(dir).ok()?;
            let mode = metadata.mode() & 0o7777;
            let sticky = mode & 0o1000 != 0;
            let others_write = mode & 0o022 != 0 && !sticky;
            (metadata.uid() != owner || others_write)
                .then(|| (dir.to_path_buf(), metadata.uid(), mode))
        })
        .collect()
}

/// The oldest ABI of the host module a worker that puts memory away runs
/// on: one whose writes make room themselves and say when the file is full.
pub const PUT_AWAY_ABI: u32 = 2;

/// Refuses a worker told to put memory away with no host module loaded, or
/// on one whose ABI is older than [`PUT_AWAY_ABI`], naming where it read the
/// module's ABI and both numbers.
pub fn refuse_an_older_module(abi: Option<u32>) -> anyhow::Result<()> {
    let Some(abi) = abi else {
        anyhow::bail!(
            "[own] put_away is set and no host module is loaded: putting memory away needs the host module, of ABI {PUT_AWAY_ABI} or later"
        );
    };
    anyhow::ensure!(
        abi >= PUT_AWAY_ABI,
        "[own] put_away is set and the loaded host module speaks ABI {abi} ({}, 1 when it says nothing): putting memory away needs ABI {PUT_AWAY_ABI} or later",
        virtax_host_module::ABI_PARAMETER
    );
    Ok(())
}

/// What a worker says at its start of a keep that leaves the host too
/// little ([`too_little_left`]), its memory counted as the kernel's MemTotal,
/// in the installer's words and figures: what the host needs rounded up, the
/// keep it may have rounded down. None for a keep that leaves enough.
pub fn too_little_said(put_away: &PutAway, memory: u64) -> Option<String> {
    let keep = put_away.keep?.0;
    let (_, least) = too_little_left(put_away, memory)?;
    Some(format!(
        "[own] put_away.keep is {} on a host with {} of memory, which leaves the host less than the {} it needs for itself (2 GiB, or a sixteenth of its memory where that is more): give it a keep of at most {}, or leave keep unset; the worker starts all the same",
        in_gib(keep, Round::Near),
        in_gib(memory, Round::Near),
        in_gib(least, Round::Up),
        in_gib(memory.saturating_sub(least), Round::Down)
    ))
}

/// Which way a figure in GiB is taken to a tenth.
#[derive(Debug, Clone, Copy)]
enum Round {
    Near,
    Up,
    Down,
}

/// `bytes` in GiB to a tenth, as the installer says them: "6.3 GiB", and
/// "96 GiB" for a whole number.
fn in_gib(bytes: u64, round: Round) -> String {
    let (scaled, gib) = (u128::from(bytes) * 10, u128::from(GIB));
    let tenths = match round {
        Round::Near => (scaled + gib / 2) / gib,
        Round::Up => scaled.div_ceil(gib),
        Round::Down => scaled / gib,
    };
    match tenths % 10 {
        0 => format!("{} GiB", tenths / 10),
        tenth => format!("{}.{tenth} GiB", tenths / 10),
    }
}

/// The least keep the host module takes: two pages, as one touch of a
/// machine's memory may take two (a page brought back and the copy a write
/// makes of it); under that every touch would wait for ever for room.
pub const LEAST_KEEP: u64 = 2 * virtax_host_module::PAGE;

/// Why a worker with `put_away` on a host of `memory` does not start, when
/// the keep it would give the host module is under [`LEAST_KEEP`]: set so,
/// or worked out from the host's memory, which then is too small for
/// putting memory away at all. In the installer's words and figures.
pub fn too_small_said(put_away: &PutAway, memory: u64) -> Option<String> {
    let kept = keep(put_away, memory);
    if kept >= LEAST_KEEP {
        return None;
    }
    Some(match put_away.keep {
        Some(_) => format!(
            "[own] put_away.keep is {kept} bytes on a host with {} of memory, under the {LEAST_KEEP} bytes the host module takes at the least (two pages: one touch of a machine's memory may take two, and with less every touch would wait for room for ever): give it a larger keep; the worker does not start",
            in_gib(memory, Round::Near)
        ),
        None => format!(
            "[own] put_away is set with no keep on a host with {} of memory, which the host needs for itself ({}: 2 GiB, or a sixteenth of its memory where that is more), so this host is too small for put_away: give it more memory, or set put_away.keep; the worker does not start",
            in_gib(memory, Round::Near),
            in_gib(reserve(memory), Round::Up)
        ),
    })
}

pub fn settle(put_away: &PutAway, memory: u64) -> anyhow::Result<()> {
    // Before anything is made, laid or told to the module.
    if let Some(why) = too_small_said(put_away, memory) {
        bail!("{why}");
    }
    if let Some(said) = too_little_said(put_away, memory) {
        tracing::warn!("{said}");
    }
    refuse_in_memory(&put_away.file)?;
    for (dir, owner, mode) in writable_above(&put_away.file) {
        tracing::warn!(file = %put_away.file.display(), dir = %dir.display(), owner, mode = format!("{mode:o}"), "a directory above the file to put memory away in can be changed by a user who is not root: that user can put another file in its place, so the file is not private to root");
    }
    refuse_an_older_module(
        virtax_host_module::module_abi().context("the host module's ABI does not read")?,
    )?;
    let control = Control::open().context("the host module's control device does not open")?;
    let held = control
        .held()
        .context("the host module does not say what it holds")?;
    match held.put_away.0 + held.room.0 {
        0 => prepared_and_said(put_away)?,
        _ if written_again(
            held.put_away.0,
            all_written(&put_away.file, put_away.size.0),
            std::fs::metadata(&put_away.file).is_ok_and(|found| found.len() == put_away.size.0),
        ) =>
        {
            match control.put_away(None, None) {
                Ok(_) => {
                    tracing::info!(
                        file = %put_away.file.display(),
                        "the host module holds the file with nothing put away, and the file is not written through or is of another size: the module's putting away is turned off while the file is written once"
                    );
                    prepared_and_said(put_away)?;
                }
                Err(error) => tracing::warn!(
                    file = %put_away.file.display(),
                    "the host module holds a file not written through, and its putting away cannot be turned off to write it ({error}): it is left as it is"
                ),
            }
        }
        _ => tracing::info!(
            file = %put_away.file.display(),
            put_away = held.put_away.0,
            "the host module puts memory away already; its file is left as it is"
        ),
    }
    // Whoever made it, before anything is put away into it.
    match made_private(&put_away.file) {
        Private::Already => {}
        Private::Made { mode, owner } => tracing::info!(
            file = %put_away.file.display(),
            mode = format!("{mode:04o}"),
            owner,
            "the file to put memory away in is made readable and writable by the worker alone (0600)"
        ),
        Private::Not(why) => tracing::error!(file = %put_away.file.display(), "{why}"),
    }
    // Then, private, no open of it from before reads what is put away.
    let now = control
        .held()
        .context("the host module does not say what it holds")?;
    let mut module_holds = now.put_away.0 + now.room.0 != 0;
    if module_holds && now.put_away.0 == 0 {
        // Nothing put away: the module lets go of the file while it is
        // looked at, and takes it again below.
        match control.put_away(None, None) {
            Ok(_) => module_holds = false,
            Err(error) => {
                tracing::warn!(file = %put_away.file.display(), "the host module holds the file to put memory away in with nothing put away, and cannot let go of it to look for other opens of it ({error}): /proc alone is looked at")
            }
        }
    }
    match let_go_of_holders(&put_away.file, put_away.size.0, module_holds)? {
        Holding::Nobody => {}
        Holding::MadeAnew { holders, weaker } => tracing::warn!(
            file = %put_away.file.display(),
            holders = %said_holders(&holders),
            weaker,
            "another open of the file to put memory away in was there from before it was made private: the file is made anew, a new file at its path, which that open does not reach{}",
            match holders.is_empty() {
                true => "; no process holds it in /proc: it is held by a loop device, an overlay or a descriptor in flight",
                false => "",
            }
        ),
        Holding::NotMadeAnew {
            holders,
            weaker,
            error,
        } => tracing::error!(
            file = %put_away.file.display(),
            holders = %said_holders(&holders),
            weaker,
            "another open of the file to put memory away in was there from before it was made private, and the file could not be made anew ({error}): it is used as before, private now, and that open can still read what is put away into it; end the process that holds it, or give its disk room for a second file of its size, and start the worker again"
        ),
        Holding::HeldBesides(holders) if holders.is_empty() => {
            tracing::warn!(file = %put_away.file.display(), "{}", unlooked_said());
        }
        Holding::HeldBesides(holders) => tracing::error!(
            file = %put_away.file.display(),
            holders = %said_holders(&holders),
            "{}",
            held_besides_said(&holders)
        ),
    }
    let keep = keep(put_away, memory);
    let keeping = control
        .put_away(
            Some(&HostFile::from(put_away.file.clone())),
            Some(Bytes(keep)),
        )
        .map_err(|error| anyhow::anyhow!("the host module does not put memory away: {error}"))??;
    tracing::info!(
        file = %put_away.file.display(),
        keep,
        room = keeping.room.0,
        "machines' memory beyond what they may hold is put away"
    );
    Ok(())
}

/// Makes the file ready (see [`prepared`]) and says how it was found.
fn prepared_and_said(put_away: &PutAway) -> anyhow::Result<()> {
    match prepared(&put_away.file, put_away.size.0)? {
        Prepared::Kept => tracing::info!(
            file = %put_away.file.display(),
            size = put_away.size.0,
            "the file to put memory away in is kept as it was: a file of its size is at its path, written already"
        ),
        Prepared::Made { why, took } => tracing::info!(
            file = %put_away.file.display(),
            size = put_away.size.0,
            why = why.said(),
            took_s = took.as_secs(),
            "the file to put memory away in is made and written once with zeros"
        ),
    }
    Ok(())
}

/// Whether a file the host module holds already is written again at a
/// start: only with nothing put away in it (the module's putting away is
/// turned off for the write, and nothing of it is lost), and only when it
/// is of another size or has extents not written yet. A file system that
/// does not say (no FIEMAP) leaves it as it is, so that no restart writes
/// the whole file again.
fn written_again(put_away: u64, written: Option<bool>, its_size: bool) -> bool {
    put_away == 0 && (written == Some(false) || !its_size)
}

/// A worker whose configuration puts no memory away turns the host module's
/// putting away off, if a configuration before had it on and nothing is put
/// away; with pages put away still, it says so and leaves the module as it
/// is, as those pages come back only as their machines touch them or end.
pub fn stop_if_unused() {
    let Ok(control) = Control::open() else {
        return;
    };
    let Ok(held) = control.held() else {
        return;
    };
    if held.put_away.0 + held.room.0 == 0 {
        return;
    }
    if held.put_away.0 != 0 {
        tracing::warn!(
            put_away = held.put_away.0,
            "this worker's configuration puts no memory away, and the host module still holds pages put away: it goes on putting memory away until they are all back, and is turned off at a start after that"
        );
        return;
    }
    match control.put_away(None, None) {
        Ok(_) => tracing::info!(
            "this worker's configuration puts no memory away: the host module no longer does"
        ),
        Err(error) => tracing::warn!(
            "this worker's configuration puts no memory away, and the host module goes on: {error}"
        ),
    }
}

pub fn held() -> Option<(u64, u64)> {
    let held = Control::open().and_then(|control| control.held()).ok()?;
    Some((held.put_away.0, held.room.0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use virtax_cluster::configuration::Size;

    #[test]
    fn a_worker_keeps_two_gib_or_a_sixteenth_of_its_memory_for_itself_unless_told_how_much_machines_may_hold()
     {
        let put_away = |keep| PutAway {
            file: "/var/lib/virtax/put-away".into(),
            size: Size(64 * GIB),
            keep,
        };
        assert_eq!(keep(&put_away(None), 16 * GIB), 14 * GIB);
        assert_eq!(keep(&put_away(None), 512 * GIB), 480 * GIB);
        assert_eq!(keep(&put_away(Some(Size(100 * GIB))), 512 * GIB), 100 * GIB);
    }

    /// A keep set in the configuration that leaves the host less than it
    /// should keep for itself is said, with both figures: public 3010's 4 GiB
    /// host with keep = "3GiB" leaves 1 GiB of the 2 GiB. One that leaves
    /// enough, and one not set, are not.
    #[test]
    fn a_keep_that_leaves_the_host_less_than_it_should_keep_is_said_with_both_figures() {
        let put_away = |keep| PutAway {
            file: "/var/lib/virtax/put-away".into(),
            size: Size(8 * GIB),
            keep,
        };
        assert_eq!(
            too_little_left(&put_away(Some(Size(3 * GIB))), 4 * GIB),
            Some((GIB, 2 * GIB)),
            "public 3010's host"
        );
        assert_eq!(
            too_little_left(&put_away(Some(Size(62 * GIB))), 64 * GIB),
            Some((2 * GIB, 4 * GIB)),
            "a sixteenth of 64 GiB is the larger"
        );
        assert_eq!(
            too_little_left(&put_away(Some(Size(2 * GIB))), 4 * GIB),
            None
        );
        assert_eq!(
            too_little_left(&put_away(Some(Size(6 * GIB))), 4 * GIB),
            Some((0, 2 * GIB))
        );
        assert_eq!(
            too_little_left(&put_away(None), 4 * GIB),
            None,
            "reckoned, not set"
        );
    }

    /// The worker says it in the installer's words and figures.
    #[test]
    fn a_keep_that_leaves_too_little_is_said_as_the_installer_says_it() {
        let put_away = PutAway {
            file: "/var/lib/virtax/put-away".into(),
            size: Size(8 * GIB),
            keep: Some(Size(96 * GIB)),
        };
        assert_eq!(
            too_little_said(&put_away, 100 * GIB).as_deref(),
            Some(
                "[own] put_away.keep is 96 GiB on a host with 100 GiB of memory, which leaves the host less than the 6.3 GiB it needs for itself (2 GiB, or a sixteenth of its memory where that is more): give it a keep of at most 93.7 GiB, or leave keep unset; the worker starts all the same"
            )
        );
    }

    #[test]
    fn a_worker_s_own_configuration_says_where_and_how_much_memory_is_put_away() {
        let put_away = |line: &str| -> Result<Option<PutAway>, toml::de::Error> {
            let configuration: virtax_cluster::Configuration = toml::from_str(&format!(
                r#"
                [common]
                controls = [{{ name = "ctl-0", at = "127.0.0.1" }}]
                kek = "a test kek"
                node_key = "a test node key"

                [own]
                name = "worker-0"
                at = "127.0.0.1"
                {line}
                "#
            ))?;
            Ok(configuration.own.put_away)
        };
        assert_eq!(put_away("").unwrap(), None);
        assert_eq!(
            put_away(r#"put_away = { file = "/var/lib/virtax/away", size = "64G" }"#).unwrap(),
            Some(PutAway {
                file: "/var/lib/virtax/away".into(),
                size: Size(64 * GIB),
                keep: None,
            })
        );
        assert_eq!(
            put_away(r#"put_away = { file = "/away", size = 1073741824, keep = "512MiB" }"#)
                .unwrap()
                .map(|put_away| (put_away.size, put_away.keep)),
            Some((Size(GIB), Some(Size(512 << 20))))
        );
        assert!(put_away(r#"put_away = { file = "/away", size = "lots" }"#).is_err());
        assert!(put_away(r#"put_away = { file = "/away" }"#).is_err());
    }
}

#[cfg(test)]
mod in_memory_tests {
    use super::*;

    #[test]
    fn tmpfs_ramfs_and_hugetlbfs_are_told_by_their_type_and_no_other_is() {
        assert_eq!(memory_file_system(0x0102_1994), Some("tmpfs"));
        assert_eq!(memory_file_system(0x8584_58f6), Some("ramfs"));
        assert_eq!(memory_file_system(0x9584_58f6), Some("hugetlbfs"));
        for disk in [0xef53_u64, 0x5846_5342, 0x9123_683e] {
            assert_eq!(
                memory_file_system(disk),
                None,
                "{disk:#x} (ext4, xfs, btrfs)"
            );
        }
    }

    fn on_tmpfs() -> Option<tempfile::TempDir> {
        let shm = tempfile::tempdir_in("/dev/shm").ok()?;
        (in_memory(&shm.path().join("x")).ok().flatten() == Some("tmpfs")).then_some(shm)
    }

    /// A host of 2 GiB with put_away and no keep does not start: the keep
    /// worked out from its memory (all of it the host's own) is nothing, and
    /// the host module would leave every touch waiting for ever. A keep set
    /// under two pages is refused the same way; two pages are taken.
    #[test]
    fn a_worker_whose_keep_is_under_two_pages_does_not_start_and_says_why() {
        let put_away = |keep: Option<u64>| PutAway {
            file: "/var/lib/virtax/away/memory".into(),
            size: virtax_cluster::configuration::Size(8 * GIB),
            keep: keep.map(virtax_cluster::configuration::Size),
        };
        let refused = settle(&put_away(None), 2 * GIB).expect_err("a host of 2 GiB is too small");
        let said = refused.to_string();
        for named in [
            "no keep",
            "2 GiB of memory",
            "too small for put_away",
            "does not start",
        ] {
            assert!(said.contains(named), "it says {named}: {said}");
        }
        for keep in [0, virtax_host_module::PAGE] {
            let refused =
                settle(&put_away(Some(keep)), 16 * GIB).expect_err("a keep under two pages");
            let said = refused.to_string();
            assert!(
                said.contains(&format!(
                    "put_away.keep is {keep} bytes on a host with 16 GiB"
                )),
                "{said}"
            );
            assert!(said.contains("does not start"), "{said}");
        }
        assert_eq!(too_small_said(&put_away(Some(LEAST_KEEP)), 16 * GIB), None);
        assert_eq!(too_small_said(&put_away(None), 4 * GIB), None);
    }

    #[test]
    fn every_start_refuses_a_file_on_a_tmpfs_before_the_module_is_opened_or_told() {
        let Some(shm) = on_tmpfs() else { return };
        let put_away = PutAway {
            file: shm.path().join("away/memory"),
            size: virtax_cluster::configuration::Size(1 << 20),
            keep: Some(virtax_cluster::configuration::Size(64 << 20)),
        };
        let refused = settle(&put_away, 1 << 30).expect_err("refused");
        assert!(
            refused
                .to_string()
                .contains("is on tmpfs, a file system that keeps its files in memory"),
            "{refused:#}"
        );
        assert!(!shm.path().join("away").exists());
    }

    #[test]
    fn a_file_that_is_a_symlink_is_judged_by_where_it_points() {
        let Some(shm) = on_tmpfs() else { return };
        let disk = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).expect("a directory on disk");
        std::fs::write(shm.path().join("there"), b"").expect("a file on tmpfs");
        for target in [shm.path().join("there"), shm.path().join("not-yet/memory")] {
            let link = disk.path().join("memory");
            let _ = std::fs::remove_file(&link);
            std::os::unix::fs::symlink(&target, &link).expect("a link");
            assert_eq!(
                in_memory(&link).unwrap(),
                Some("tmpfs"),
                "{}",
                target.display()
            );
            prepared(&link, 1 << 20).expect_err("refused through the link");
        }
        assert!(!shm.path().join("not-yet").exists(), "nothing was made");
        let back = shm.path().join("to-disk");
        std::os::unix::fs::symlink(disk.path().join("memory-on-disk"), &back).expect("a link");
        assert_eq!(in_memory(&back).unwrap(), None);
    }

    #[test]
    fn a_file_on_a_tmpfs_is_refused_before_anything_is_made_and_one_on_a_disk_is_not() {
        let shm = Path::new("/dev/shm");
        if in_memory(&shm.join("x")).ok().flatten() == Some("tmpfs") {
            let file = shm.join(format!(
                "virtax-away-test-{}/not-yet/memory",
                std::process::id()
            ));
            let refused =
                prepared(&file, 1 << 20).expect_err("a put-away file on tmpfs is refused");
            assert!(
                refused
                    .to_string()
                    .contains("is on tmpfs, a file system that keeps its files in memory")
                    && refused
                        .to_string()
                        .contains("it must be on the worker's disk"),
                "{refused}"
            );
            assert!(
                !file.parent().unwrap().exists(),
                "nothing was made before the refusal"
            );
        }
        let relative =
            prepared(Path::new("away/memory"), 1 << 20).expect_err("a relative path is refused");
        assert_eq!(
            relative.to_string(),
            "the file to put memory away in, away/memory, is not an absolute path: it is named from /, never from the worker's working directory"
        );
        let disk = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        assert_eq!(in_memory(&disk.path().join("memory")).unwrap(), None);
    }
}

#[cfg(test)]
mod abi_tests {
    use super::*;

    #[test]
    fn a_worker_puts_memory_away_only_on_a_module_of_abi_2_or_later() {
        let refused = refuse_an_older_module(None).expect_err("no module is refused");
        assert!(
            refused.to_string().contains("no host module is loaded"),
            "{refused}"
        );
        let refused = refuse_an_older_module(Some(1)).expect_err("version 1 is refused");
        let said = refused.to_string();
        assert!(
            said.contains(virtax_host_module::ABI_PARAMETER)
                && said.contains("ABI 1")
                && said.contains("ABI 2"),
            "{said}"
        );
        refuse_an_older_module(Some(2)).expect("version 2");
        refuse_an_older_module(Some(3)).expect("a later version");
    }

    #[test]
    fn a_file_of_its_size_is_kept_only_when_written_and_another_is_made_anew_and_written_once() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let file = directory.path().join("away/memory");
        let size = 3 * (1 << 20) + 3 * 4096 + 100;
        assert!(matches!(
            prepared(&file, size).expect("made"),
            Prepared::Made {
                why: Remade::Missing,
                ..
            }
        ));
        let made_once = std::fs::read(&file).expect("read");
        assert_eq!(made_once.len() as u64, size);
        assert!(
            made_once.iter().all(|byte| *byte == 0),
            "written with zeros"
        );

        let mut marked = made_once;
        marked[4096] = 7;
        std::fs::write(&file, &marked).expect("a mark");
        let says = all_written(&file, size);
        match prepared(&file, size).expect("prepared") {
            Prepared::Kept => {
                assert_eq!(says, Some(true));
                assert_eq!(
                    std::fs::read(&file).expect("read")[4096],
                    7,
                    "a written file of its size is kept as it is"
                );
            }
            Prepared::Made { why, .. } => {
                assert_eq!(
                    says, None,
                    "only a file system that does not say has it written again"
                );
                assert_eq!(why, Remade::Unknown);
            }
        }

        made(&file, size).expect("a file whose room is only taken");
        let fallocated = all_written(&file, size);
        let why = match prepared(&file, size).expect("prepared") {
            Prepared::Made { why, .. } => why,
            Prepared::Kept => panic!("a file whose room was only taken is never kept"),
        };
        assert!(
            (fallocated == Some(false) && why == Remade::Unwritten)
                || (fallocated.is_none() && why == Remade::Unknown),
            "{fallocated:?} {why:?}"
        );

        assert!(matches!(
            prepared(&file, size + 4096).expect("made anew"),
            Prepared::Made {
                why: Remade::OtherSize,
                ..
            }
        ));
        let anew = std::fs::read(&file).expect("read");
        assert_eq!(anew.len() as u64, size + 4096);
        assert!(
            anew.iter().all(|byte| *byte == 0),
            "a file of another size is made anew"
        );
    }

    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::symlink_metadata(path)
            .expect("there")
            .permissions()
            .mode()
            & 0o7777
    }

    /// The file to put memory away in that the worker makes is read and
    /// written by its owner alone, and so is a directory the worker makes
    /// for it; a directory that was there is left as it was.
    #[test]
    fn the_put_away_file_the_worker_makes_is_its_owner_s_alone() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let file = directory.path().join("away/deeper/memory");
        prepared(&file, 1 << 20).expect("made");
        assert_eq!(mode_of(&file), 0o600, "the file");
        assert_eq!(mode_of(&directory.path().join("away/deeper")), 0o700);
        assert_eq!(mode_of(&directory.path().join("away")), 0o700);
        let there = directory.path().join("there");
        std::fs::create_dir(&there).expect("a directory there");
        std::fs::set_permissions(&there, std::fs::Permissions::from_mode(0o755)).expect("0755");
        prepared(&there.join("memory"), 1 << 20).expect("made");
        assert_eq!(mode_of(&there.join("memory")), 0o600);
        assert_eq!(mode_of(&there), 0o755, "a directory that was there is left");
    }

    /// A file of its size, written already, of mode 0644, is kept, and at
    /// the start made its owner's alone, the worker's, before the module is
    /// told of it; once so, nothing more is done or said of it.
    #[test]
    fn a_kept_put_away_file_of_mode_0644_is_made_0600_at_the_start() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let file = directory.path().join("memory");
        let size = 1 << 20;
        std::fs::write(&file, vec![0; size as usize]).expect("a file written as dd writes it");
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).expect("0644");
        if all_written(&file, size) == Some(true) {
            assert!(matches!(
                prepared(&file, size).expect("kept"),
                Prepared::Kept
            ));
        }
        // SAFETY: geteuid takes nothing and cannot fail.
        let worker = unsafe { libc::geteuid() };
        assert_eq!(
            made_private(&file),
            Private::Made {
                mode: 0o644,
                owner: worker
            }
        );
        assert_eq!(mode_of(&file), 0o600);
        assert_eq!(std::fs::metadata(&file).expect("there").uid(), worker);
        assert_eq!(made_private(&file), Private::Already, "nothing said again");
    }

    /// A put-away file named by a link, to a file on another disk as a
    /// host may set it, is used through it: what it names is made 0600 and
    /// the link stays a link.
    #[test]
    fn a_link_to_a_put_away_file_of_mode_0644_is_followed_and_what_it_names_made_0600() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let target = directory.path().join("on-another-disk");
        let size = 1 << 20;
        std::fs::write(&target, vec![0; size as usize]).expect("a file");
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644)).expect("0644");
        let link = directory.path().join("memory");
        std::os::unix::fs::symlink(&target, &link).expect("a link");
        prepared(&link, size).expect("prepared through the link");
        assert!(matches!(
            made_private(&link),
            Private::Made { mode: 0o644, .. }
        ));
        assert_eq!(mode_of(&target), 0o600);
        assert!(
            std::fs::symlink_metadata(&link)
                .expect("there")
                .file_type()
                .is_symlink(),
            "the link stays a link"
        );
    }

    /// A file whose mode the worker cannot set (one of another owner, here
    /// root's, to a worker that is not root) is said, with the file, its
    /// mode and why, and used as before: the start goes on.
    #[test]
    fn a_put_away_file_whose_mode_cannot_be_set_is_said_and_used_as_before() {
        // SAFETY: geteuid takes nothing and cannot fail.
        if unsafe { libc::geteuid() } == 0 {
            println!("run as root, every file's mode can be set: nothing to judge");
            return;
        }
        let file = Path::new("/etc/passwd");
        let before = mode_of(file);
        let Private::Not(said) = made_private(file) else {
            panic!("a file of root's is not made private by another user");
        };
        for words in [
            "the file to put memory away in, /etc/passwd",
            &format!("(mode {before:04o})"),
            "can be read by other users of this host and could not be made private",
            "its mode cannot be set to 0600",
            "it is used as before",
        ] {
            assert!(said.contains(words), "it says {words:?}: {said}");
        }
        assert_eq!(mode_of(file), before);
    }

    /// Prepares `file` of `size` bytes, made anew for `why`: the worker
    /// says that it writes it, and why, before it begins, the file as it
    /// was and locked against an installer that looks from outside; and
    /// once it is written no lock is left on it.
    fn says_why_before_it_writes(file: &Path, size: u64, why: Remade) {
        let before = std::fs::metadata(file).ok().map(|found| found.len());
        let mut said = None;
        match prepared_waiting(
            file,
            size,
            |told| {
                let length = std::fs::metadata(file).ok().map(|found| found.len());
                let free = std::fs::File::open(file).is_ok_and(|opened| {
                    // SAFETY: flock takes an open descriptor, and touches nothing else.
                    unsafe { libc::flock(opened.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) == 0 }
                });
                said = Some((writing_said(told), length, !free));
            },
            |_| {},
        )
        .expect("prepared")
        {
            Prepared::Made { why: made, .. } => assert_eq!(made, why),
            Prepared::Kept => panic!("made anew for {why:?}"),
        }
        let (line, length, locked) = said.expect("the worker says it writes the file");
        for words in [
            "the file to put memory away in is made and written once with zeros before the worker begins",
            &format!("as {};", why.said()),
            "holds a lock on it (flock) while it writes it",
        ] {
            assert!(line.contains(words), "it says {words:?}: {line}");
        }
        assert_eq!(
            length,
            before.or(Some(0)),
            "said before anything of the file is written"
        );
        assert!(locked, "locked when it is said, as seen from outside");
        // A process forked meanwhile by another test holds a copy of the
        // descriptor until its exec closes it: the lock is let go then.
        let opened = std::fs::File::open(file).expect("the file is there");
        let started = std::time::Instant::now();
        // SAFETY: flock takes an open descriptor, and touches nothing else.
        while unsafe { libc::flock(opened.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) } != 0 {
            assert!(
                started.elapsed() < std::time::Duration::from_secs(5),
                "no lock is left once the file is written"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    /// A file another process holds a lock on (an installer looking, a
    /// backup) is waited for, the worker saying so at once and again while
    /// it waits, and written once it is let go.
    #[test]
    fn a_worker_says_it_waits_for_a_lock_another_holds_on_its_put_away_file() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let file = directory.path().join("memory");
        std::fs::write(&file, b"short").expect("a file of another size");
        let held = std::fs::File::open(&file).expect("the file opens");
        // SAFETY: flock takes an open descriptor, and touches nothing else.
        assert_eq!(unsafe { libc::flock(held.as_raw_fd(), libc::LOCK_SH) }, 0);
        let (told, waits) = std::sync::mpsc::channel();
        let preparing = {
            let file = file.clone();
            std::thread::spawn(move || {
                prepared_waiting(
                    &file,
                    1 << 20,
                    |_| {},
                    |waited| {
                        let _ = told.send(waited);
                    },
                )
            })
        };
        let first = waits
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("the worker says at once that it waits for the lock");
        assert!(first < std::time::Duration::from_secs(1), "{first:?}");
        assert_eq!(
            std::fs::metadata(&file).expect("there").len(),
            5,
            "nothing is written while another holds its lock"
        );
        drop(held);
        let prepared = preparing.join().expect("it ends").expect("prepared");
        assert!(matches!(
            prepared,
            Prepared::Made {
                why: Remade::OtherSize,
                ..
            }
        ));
        assert_eq!(std::fs::metadata(&file).expect("there").len(), 1 << 20);
        let said = waiting_said(&file, std::time::Duration::from_secs(31));
        for words in [
            "another process holds a lock on the file to put memory away in",
            &file.display().to_string(),
            "the worker waits for it to let go before it writes the file",
            "31 s",
        ] {
            assert!(said.contains(words), "it says {words:?}: {said}");
        }
    }

    /// A worker says that it writes its file to put memory away in, and
    /// why, before it begins: for a file missing, of another size, and one
    /// whose room was only taken (fallocate), not written yet, or one its
    /// file system does not say of.
    #[test]
    fn a_worker_says_why_it_writes_its_put_away_file_before_it_begins() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let file = directory.path().join("away/memory");
        let size: u64 = 2 << 20;
        says_why_before_it_writes(&file, size, Remade::Missing);
        says_why_before_it_writes(&file, size + 4096, Remade::OtherSize);
        made(&file, size).expect("a file whose room is only taken, as by fallocate");
        let why = match all_written(&file, size) {
            Some(false) => Remade::Unwritten,
            None => Remade::Unknown,
            Some(true) => panic!("a file whose room was only taken is not written"),
        };
        says_why_before_it_writes(&file, size, why);
    }

    /// What a worker says before it writes its file names each of the four
    /// reasons it writes it for, the one a file system that does not say
    /// of its extents included, which no test here can make.
    #[test]
    fn what_a_worker_says_before_it_writes_its_put_away_file_names_its_reason() {
        for (why, words) in [
            (Remade::Missing, "as no file was at its path;"),
            (
                Remade::OtherSize,
                "as the file at its path was of another size;",
            ),
            (
                Remade::Unwritten,
                "as the file at its path had extents not written yet;",
            ),
            (
                Remade::Unknown,
                "as the file system does not say whether its extents are written;",
            ),
        ] {
            let said = writing_said(why);
            assert!(said.contains(words), "{why:?}: {said}");
            assert!(said.starts_with("the file to put memory away in is made and written once with zeros before the worker begins"), "{said}");
        }
    }

    /// A written, private file to put memory away in, of `size` bytes, its
    /// first bytes `first`.
    fn private_file(directory: &Path, size: u64, first: &[u8]) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let file = directory.join("memory");
        let mut bytes = vec![0; size as usize];
        bytes[..first.len()].copy_from_slice(first);
        std::fs::write(&file, bytes).expect("a file");
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).expect("0600");
        file
    }

    fn inode(file: &Path) -> u64 {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(file).expect("there").ino()
    }

    /// A process of the test's that holds `file` open, as one that opened
    /// it before it was made private would.
    fn held_by_another(file: &Path) -> std::process::Child {
        std::process::Command::new("sleep")
            .arg("60")
            .stdin(std::fs::File::open(file).expect("opened"))
            .spawn()
            .expect("a process that holds the file")
    }

    /// No other open of the file: the kernel grants the worker's lease, and
    /// the file is kept, the same inode, written no more.
    #[test]
    fn a_put_away_file_nobody_else_holds_is_kept_as_it_is() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let file = private_file(directory.path(), 1 << 20, b"kept");
        let before = inode(&file);
        assert!(matches!(
            let_go_of_holders(&file, 1 << 20, false).expect("looked"),
            Holding::Nobody
        ));
        assert_eq!(inode(&file), before, "the same file");
        assert_eq!(
            &std::fs::read(&file).expect("read")[..4],
            b"kept",
            "not written again"
        );
    }

    /// A descriptor another process opened on the file before it was made
    /// private: the kernel refuses the worker's lease, the file is made
    /// anew at its path, and the old descriptor reads nothing written into
    /// the new one; that process is named.
    #[test]
    fn a_put_away_file_another_process_holds_is_made_anew_and_the_holder_named() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let size = 1 << 20;
        let file = private_file(directory.path(), size, b"old!");
        let before = inode(&file);
        let mut holder = held_by_another(&file);
        let looked = let_go_of_holders(&file, size, false).expect("looked");
        let Holding::MadeAnew { holders, weaker } = looked else {
            let _ = holder.kill();
            panic!("made anew: {looked:?}");
        };
        assert!(!weaker, "the kernel said");
        assert!(
            holders
                .iter()
                .any(|named| named.pid == holder.id() && named.command.contains("sleep")),
            "{holders:?}"
        );
        assert_ne!(inode(&file), before, "a new file at its path");
        assert_eq!(mode_of(&file), 0o600);
        assert_eq!(std::fs::metadata(&file).expect("there").len(), size);
        assert!(
            !file.with_file_name("memory.anew").exists(),
            "nothing left beside it"
        );
        {
            use std::os::unix::fs::FileExt;
            std::fs::OpenOptions::new()
                .write(true)
                .open(&file)
                .expect("the new file")
                .write_all_at(b"new!", 0)
                .expect("put away into it");
        }
        let through =
            std::fs::read(format!("/proc/{}/fd/0", holder.id())).expect("what the holder reads");
        let _ = holder.kill();
        let _ = holder.wait();
        assert_eq!(
            &through[..4],
            b"old!",
            "the old descriptor reads nothing of the new file"
        );
    }

    /// The module holds the file, memory put away in it, and another process
    /// holds it besides: it is not made anew under the module, and the
    /// holder is named with what a person does to end it.
    #[test]
    fn a_put_away_file_the_module_and_another_hold_is_left_and_the_holder_named() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let size = 1 << 20;
        let file = private_file(directory.path(), size, b"held");
        let before = inode(&file);
        let mut holder = held_by_another(&file);
        let looked = let_go_of_holders(&file, size, true).expect("looked");
        let pid = holder.id();
        let _ = holder.kill();
        let _ = holder.wait();
        let Holding::HeldBesides(holders) = looked else {
            panic!("left under the module: {looked:?}");
        };
        assert!(holders.iter().any(|named| named.pid == pid), "{holders:?}");
        assert_eq!(inode(&file), before, "not made anew under the module");
        let said = held_besides_said(&holders);
        for words in [
            &format!("pid {pid} of user"),
            "opened the file to put memory away in before it was made private and can still read what is put away into it",
            "end that process, or turn the putting away off in the worker's configuration and start the worker again",
            "a holder may also be a loop device, an overlay or a descriptor in flight, which this look does not see",
        ] {
            assert!(said.contains(words), "it says {words:?}: {said}");
        }
    }

    /// Another process holds the file, and the file cannot be made anew (no
    /// room for a second one of its size): said, the new one's remains
    /// removed, and the file used as it is; the start goes on.
    #[test]
    fn a_put_away_file_that_cannot_be_made_anew_is_used_as_it_is() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let file = private_file(directory.path(), 1 << 20, b"used");
        let before = inode(&file);
        let mut holder = held_by_another(&file);
        let pid = holder.id();
        let looked = let_go_of_holders(&file, 1 << 62, false);
        let _ = holder.kill();
        let _ = holder.wait();
        let looked = looked.expect("the start goes on");
        let Holding::NotMadeAnew { holders, error, .. } = looked else {
            panic!("not made anew: {looked:?}");
        };
        assert!(holders.iter().any(|named| named.pid == pid), "{holders:?}");
        assert!(!error.is_empty());
        assert_eq!(inode(&file), before, "used as it is");
        assert!(!anew_beside(&file).exists(), "nothing left beside it");
        assert_eq!(
            std::fs::read_dir(directory.path()).expect("listed").count(),
            1,
            "no new file of any name left beside it"
        );
    }

    /// The process that holds the file from before holds a lock on it too:
    /// the making anew does not wait for it, and the file is made anew.
    #[test]
    fn a_making_anew_does_not_wait_for_a_lock_the_holder_holds() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let size = 1 << 20;
        let file = private_file(directory.path(), size, b"lock");
        let before = inode(&file);
        let mut holder = std::process::Command::new("flock")
            .args(["--shared"])
            .arg(&file)
            .args(["sleep", "60"])
            .spawn()
            .expect("a holder with a lock");
        let started = std::time::Instant::now();
        while holders(&file).is_empty() {
            assert!(
                started.elapsed() < std::time::Duration::from_secs(10),
                "it holds the file"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let (done, looked) = std::sync::mpsc::channel();
        {
            let file = file.clone();
            std::thread::spawn(move || {
                let _ = done
                    .send(let_go_of_holders(&file, size, false).map(|held| format!("{held:?}")));
            });
        }
        let answer = looked.recv_timeout(std::time::Duration::from_secs(20));
        let _ = holder.kill();
        let _ = holder.wait();
        let answer = answer.expect("the making anew does not wait for the holder's lock");
        assert!(answer.expect("looked").starts_with("MadeAnew"));
        assert_ne!(inode(&file), before, "made anew");
    }

    /// A new file a making anew left, cut short, is removed at the start.
    #[test]
    fn a_new_file_a_making_anew_left_is_removed_at_the_start() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let file = private_file(directory.path(), 4096, b"kept");
        std::fs::write(anew_beside(&file), b"cut short").expect("left");
        assert!(stray_removed(&file), "there was one");
        assert!(!anew_beside(&file).exists());
        assert!(!stray_removed(&file), "and none now");
        assert_eq!(&std::fs::read(&file).expect("read")[..4], b"kept");
    }

    /// Another user who may write in the file's directory keeps putting a
    /// link at the name a making anew used to take beside it, to a file of
    /// theirs: the making anew never writes through it.
    #[test]
    fn a_making_anew_never_writes_through_a_link_put_beside_the_file() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let size = 1 << 20;
        let file = private_file(directory.path(), size, b"link");
        let victim = directory.path().join("victim");
        std::fs::write(&victim, b"not the worker's").expect("a file of another's");
        let mut holder = held_by_another(&file);
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let racing = {
            let (beside, victim, stop) = (
                anew_beside(&file),
                victim.clone(),
                std::sync::Arc::clone(&stop),
            );
            std::thread::spawn(move || {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let _ = std::os::unix::fs::symlink(&victim, &beside);
                }
            })
        };
        let looked = let_go_of_holders(&file, size, false).expect("looked");
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        racing.join().expect("the race ends");
        let _ = holder.kill();
        let _ = holder.wait();
        assert_eq!(
            std::fs::read(&victim).expect("there"),
            b"not the worker's",
            "nothing written through the link: {looked:?}"
        );
        assert!(
            !std::fs::symlink_metadata(&file)
                .expect("there")
                .file_type()
                .is_symlink(),
            "the file is no link"
        );
    }

    /// Another user who may write in the file's directory keeps making a
    /// file of theirs at the name a making anew used to take, held open:
    /// none of theirs is ever written, nor put in the file's place.
    #[test]
    fn a_making_anew_never_writes_a_file_another_made_beside_the_file() {
        use std::os::unix::fs::OpenOptionsExt;
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let size = 1 << 20;
        let file = private_file(directory.path(), size, b"held");
        let mut holder = held_by_another(&file);
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let racing = {
            let (beside, stop) = (anew_beside(&file), std::sync::Arc::clone(&stop));
            std::thread::spawn(move || {
                let mut theirs = Vec::new();
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    if let Ok(made) = std::fs::OpenOptions::new()
                        .read(true)
                        .write(true)
                        .create_new(true)
                        .mode(0o644)
                        .open(&beside)
                    {
                        theirs.push(made);
                    }
                }
                theirs
            })
        };
        let looked = let_go_of_holders(&file, size, false).expect("looked");
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let theirs = racing.join().expect("the race ends");
        let _ = holder.kill();
        let _ = holder.wait();
        for made in &theirs {
            assert_eq!(
                made.metadata().expect("theirs").len(),
                0,
                "no file of theirs is written: {looked:?}"
            );
        }
        use std::os::unix::fs::MetadataExt;
        let now = std::fs::metadata(&file).expect("there");
        assert!(
            theirs
                .iter()
                .all(|made| made.metadata().expect("theirs").ino() != now.ino()),
            "none of theirs is put in the file's place"
        );
    }

    /// A put-away path that is a link, to a file on another disk that
    /// another process holds open: the file it names is made anew there,
    /// and the link stays a link; nothing is made beside the link.
    #[test]
    fn a_linked_put_away_file_another_holds_is_made_anew_where_the_link_points() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let size = 1 << 20;
        let other = directory.path().join("other-disk");
        let configured = directory.path().join("configured");
        std::fs::create_dir(&other).expect("a directory");
        std::fs::create_dir(&configured).expect("a directory");
        let target = private_file(&other, size, b"targ");
        let link = configured.join("memory");
        std::os::unix::fs::symlink(&target, &link).expect("a link");
        let before = inode(&target);
        let mut holder = held_by_another(&target);
        let looked = let_go_of_holders(&link, size, false).expect("looked");
        let _ = holder.kill();
        let _ = holder.wait();
        assert!(
            matches!(looked, Holding::MadeAnew { weaker: false, .. }),
            "{looked:?}"
        );
        assert!(
            std::fs::symlink_metadata(&link)
                .expect("there")
                .file_type()
                .is_symlink(),
            "the link stays a link"
        );
        assert_eq!(std::fs::read_link(&link).expect("a link"), target);
        assert_ne!(inode(&target), before, "made anew where the link points");
        assert_eq!(
            std::fs::read_dir(&configured).expect("listed").count(),
            1,
            "nothing made beside the link"
        );
    }

    /// While the module holds the file with memory put away, the kernel
    /// cannot be asked: that is said, with the way to the certain look.
    #[test]
    fn a_look_that_cannot_be_the_kernel_s_is_said_with_the_way_out() {
        let said = unlooked_said();
        for words in [
            "the kernel cannot be asked whether another open holds the file to put memory away in while the module holds it with memory put away",
            "does not see a loop device, an overlay or a descriptor in flight",
            "turn the putting away off in the worker's configuration and start the worker again",
        ] {
            assert!(said.contains(words), "it says {words:?}: {said}");
        }
    }

    /// Where the file system makes no file of no name, the new file is
    /// made under a fresh random name, the worker's alone, never one there.
    #[test]
    fn a_new_file_under_a_name_is_made_at_a_fresh_name_the_worker_s_alone() {
        use std::os::unix::fs::MetadataExt;
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let held = std::fs::File::open(directory.path()).expect("the directory");
        let (made, name) = named_file(&held, std::ffi::OsStr::new("memory")).expect("made");
        let (again, other) = named_file(&held, std::ffi::OsStr::new("memory")).expect("made");
        assert_ne!(name, other, "a fresh name each time");
        let name = name.to_string_lossy().into_owned();
        assert!(
            name.starts_with(".memory.anew-") && name.len() == ".memory.anew-".len() + 16,
            "{name}"
        );
        let found = made.metadata().expect("made");
        assert_eq!(found.mode() & 0o7777, 0o600);
        // SAFETY: geteuid takes nothing and cannot fail.
        assert_eq!(found.uid(), unsafe { libc::geteuid() });
        assert_ne!(found.ino(), again.metadata().expect("made").ino());
    }

    /// A name of the new file that another changed before the rename is
    /// never put in the file's place.
    #[test]
    fn a_new_file_whose_name_another_changed_is_not_put_in_place() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let file = private_file(directory.path(), 4096, b"kept");
        let before = inode(&file);
        let held = std::fs::File::open(directory.path()).expect("the directory");
        let base = std::ffi::OsStr::new("memory");
        let (made, name) = named_file(&held, base).expect("made");
        let victim = directory.path().join("victim");
        std::fs::write(&victim, b"another's").expect("a file");
        std::fs::remove_file(directory.path().join(&name)).expect("its name taken");
        std::os::unix::fs::symlink(&victim, directory.path().join(&name))
            .expect("a link put there");
        let refused = put_in_place(&made, &held, &name, base, &file).expect_err("not put in place");
        assert!(
            refused.to_string().contains("names another file"),
            "{refused:#}"
        );
        assert_eq!(inode(&file), before, "the file is as it was");
        assert_eq!(std::fs::read(&victim).expect("there"), b"another's");
    }

    /// A new file of a making anew cut short, under a random name, is
    /// removed at the start when it is a plain file of the worker's; a link
    /// of such a name, and what it names, are left as they are.
    #[test]
    fn a_new_file_of_a_random_name_a_making_anew_left_is_removed_at_the_start() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let file = private_file(directory.path(), 4096, b"kept");
        let held = std::fs::File::open(directory.path()).expect("the directory");
        let (left, name) = named_file(&held, std::ffi::OsStr::new("memory")).expect("left");
        left.set_len(8192).expect("its size");
        drop(left);
        let victim = directory.path().join("victim");
        std::fs::write(&victim, b"another's").expect("a file");
        let linked = directory.path().join(".memory.anew-00000000000000aa");
        std::os::unix::fs::symlink(&victim, &linked).expect("a link of that name");
        assert_eq!(strays_removed(&file), (1, 8192), "one, of 8192 bytes");
        assert!(
            !directory.path().join(&name).exists(),
            "the worker's is removed"
        );
        assert!(
            std::fs::symlink_metadata(&linked)
                .expect("there")
                .file_type()
                .is_symlink(),
            "the link is left"
        );
        assert_eq!(std::fs::read(&victim).expect("there"), b"another's");
        assert_eq!(&std::fs::read(&file).expect("read")[..4], b"kept");
        assert_eq!(strays_removed(&file), (0, 0), "none left");
    }

    /// What stands at the old file's path when it is locked for a making
    /// anew is opened without waiting and without following a link: a FIFO
    /// or a link there is never locked, and never holds the start.
    #[test]
    fn the_old_file_s_lock_never_waits_on_what_is_not_a_plain_file() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let fifo = directory.path().join("memory");
        let path = std::ffi::CString::new(fifo.as_os_str().as_encoded_bytes()).expect("a path");
        // SAFETY: mkfifo takes a NUL-terminated path and a mode, and touches nothing else.
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0, "a FIFO");
        let target = directory.path().join("target");
        std::fs::write(&target, b"").expect("a file");
        let link = directory.path().join("linked");
        std::os::unix::fs::symlink(&target, &link).expect("a link");
        let (done, locked) = std::sync::mpsc::channel();
        {
            let (fifo, link) = (fifo.clone(), link.clone());
            std::thread::spawn(move || {
                let _ = done.send((locked_now(&fifo).is_some(), locked_now(&link).is_some()));
            });
        }
        let answer = locked.recv_timeout(std::time::Duration::from_secs(5));
        if answer.is_err() {
            // Let the open that waits for a writer go.
            let _ = std::fs::OpenOptions::new().write(true).open(&fifo);
        }
        assert_eq!(
            answer.expect("it never waits on a FIFO"),
            (false, false),
            "neither a FIFO nor a link is locked"
        );
    }

    /// A directory above the put-away file that another user may write in
    /// is named, with its owner and mode; one only its owner may change is
    /// not.
    #[test]
    fn a_directory_above_the_put_away_file_others_may_change_is_named() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let open = directory.path().join("open");
        std::fs::create_dir(&open).expect("a directory");
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o777)).expect("0777");
        let file = open.join("memory");
        std::fs::write(&file, b"").expect("a file");
        // SAFETY: geteuid takes nothing and cannot fail.
        let me = unsafe { libc::geteuid() };
        let named = writable_above_for(&file, me);
        let open = std::fs::canonicalize(&open).expect("resolved");
        assert!(named.contains(&(open.clone(), me, 0o777)), "{named:?}");
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o700)).expect("0700");
        assert!(
            !writable_above_for(&file, me)
                .iter()
                .any(|(dir, ..)| *dir == open),
            "a directory its owner alone may change is not named"
        );
    }

    /// Punches a hole of `length` bytes at `at` into `file`, its size kept;
    /// false where its file system punches none.
    fn punched(file: &Path, at: u64, length: u64) -> bool {
        let opened = std::fs::OpenOptions::new()
            .write(true)
            .open(file)
            .expect("the file opens");
        // SAFETY: fallocate takes an open descriptor and a range, and touches nothing else.
        let done = unsafe {
            libc::fallocate(
                opened.as_raw_fd(),
                libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                i64::try_from(at).expect("an offset"),
                i64::try_from(length).expect("a length"),
            )
        };
        done == 0
    }

    #[test]
    fn a_file_with_a_hole_at_its_start_or_in_its_middle_is_not_written_and_is_made_again() {
        let directory = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .expect("a directory on the build's disk");
        let file = directory.path().join("away/memory");
        let size: u64 = 4 << 20;
        for (at, place) in [(0, "at its start"), (2 << 20, "in its middle")] {
            prepared(&file, size).expect("made");
            if all_written(&file, size).is_none() {
                println!("the file system says nothing of extents: nothing to judge");
                return;
            }
            assert_eq!(all_written(&file, size), Some(true), "made whole");
            if !punched(&file, at, 256 << 10) {
                println!("the file system punches no holes: nothing to judge");
                return;
            }
            assert_eq!(
                all_written(&file, size),
                Some(false),
                "a file with a hole {place} is not written"
            );
            assert!(
                matches!(
                    prepared(&file, size).expect("prepared"),
                    Prepared::Made {
                        why: Remade::Unwritten,
                        ..
                    }
                ),
                "a file with a hole {place} is made again"
            );
            assert_eq!(all_written(&file, size), Some(true), "and is whole again");
        }
    }

    #[test]
    fn a_file_the_module_holds_is_written_again_only_with_nothing_put_away_and_not_written_through()
    {
        assert!(
            written_again(0, Some(false), true),
            "extents not written yet"
        );
        assert!(written_again(0, Some(true), false), "another size");
        assert!(
            !written_again(0, Some(true), true),
            "written through and of its size"
        );
        assert!(
            !written_again(0, None, true),
            "a file system that does not say"
        );
        assert!(
            !written_again(4096, Some(false), true),
            "never while anything is put away in it"
        );
    }
}
