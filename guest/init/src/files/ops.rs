use std::fs::File;
use std::io::Write;
use std::os::fd::{BorrowedFd, OwnedFd};
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicU64, Ordering};

use nix::dir::Dir;
use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, RenameFlags, openat, renameat2};
use nix::sys::stat::{FileStat, Mode, fchmod, fstat, fstatat, mkdirat};
use nix::unistd::{Gid, Uid, UnlinkatFlags, fchown, unlinkat};
use tokio::sync::mpsc;
use tonic::Status;
use virtax_init_proto::files::{Browsed, Chunk, End, Entry, EntryType, Page, Read, browsed, read};

use super::failure::{At, Failure, Kind};
use super::user::Place;
use super::walk::{Given, Leaf, Type, entry, joined, leaf, open, permissions, resolve};

pub(crate) const CHUNK: usize = 128 * 1024;
const NEW_FILE: u32 = 0o644;
const NEW_DIRECTORY: u32 = 0o755;

pub(crate) enum Arrived {
    Bytes(Vec<u8>),
    End,
    Cut(Status),
}

pub(crate) type Items<T> = mpsc::Sender<Result<T, Status>>;

pub(crate) fn stat(place: &Place, given: &Given) -> Result<Entry, Failure> {
    let absolute = given.absolute(place.home());
    entry(
        place.root(),
        &absolute,
        given.bytes().to_vec(),
        given.name(),
    )
    .at(given.bytes())
}

pub(crate) fn realpath(place: &Place, given: &Given) -> Result<Vec<u8>, Failure> {
    let absolute = given.absolute(place.home());
    resolve(place.root(), &absolute)
        .map(|parts| joined(&parts))
        .at(given.bytes())
}

/// How many times the opening of a file that was renamed over between its
/// look and its opening is tried before it is refused.
const OPENINGS: usize = 5;

/// Why one opening of a file did not come to a file opened.
pub(crate) enum Opening {
    /// Another file came to the path between the look and the opening: try again.
    Overtaken,
    Refused(Failure),
}

impl From<Failure> for Opening {
    fn from(failure: Failure) -> Self {
        Self::Refused(failure)
    }
}

/// `open` tried until it is not overtaken, at most OPENINGS times: a file
/// renamed over the path again and again is refused as missing, as the
/// file looked at is.
pub(crate) fn tried<T>(
    path: &[u8],
    mut open: impl FnMut() -> Result<T, Opening>,
) -> Result<T, Failure> {
    for _ in 1..OPENINGS {
        match open() {
            Ok(opened) => return Ok(opened),
            Err(Opening::Refused(failure)) => return Err(failure),
            Err(Opening::Overtaken) => {}
        }
    }
    match open() {
        Ok(opened) => Ok(opened),
        Err(Opening::Refused(failure)) => Err(failure),
        Err(Opening::Overtaken) => Err(Failure::At(Kind::NotFound, path.to_vec())),
    }
}

/// The regular file at `given`, opened once to be read, with its entry: the
/// file that is at the path now, whatever is renamed over the path or
/// removed from it after. The entry is of that file: its size, mode, times
/// and owner are read from it, and only its name and how the path reaches it
/// from the path.
pub(crate) fn opened(place: &Place, given: &Given) -> Result<(File, Entry), Failure> {
    let absolute = given.absolute(place.home());
    let path = given.bytes();
    let (opened, stat) = tried(path, || {
        let found = open(place.root(), &absolute, OFlag::O_PATH).at(path)?;
        let seen = regular(&fstat(&found).at(path)?, path)?;
        let opened = open(
            place.root(),
            &absolute,
            OFlag::O_RDONLY | OFlag::O_NONBLOCK | OFlag::O_NOCTTY,
        )
        .at(path)?;
        let now = regular(&fstat(&opened).at(path)?, path)?;
        if (now.st_dev, now.st_ino) != (seen.st_dev, seen.st_ino) {
            return Err(Opening::Overtaken);
        }
        Ok((opened, now))
    })?;
    let link = linked(place.root(), &absolute);
    Ok((
        File::from(opened),
        described(&stat, path.to_vec(), given.name(), link),
    ))
}

/// What the path itself is, when it is a symlink: what it points at. A path
/// renamed over since, or that cannot be looked at, says nothing.
fn linked(root: BorrowedFd<'_>, absolute: &[u8]) -> Option<Vec<u8>> {
    let own = open(root, absolute, OFlag::O_PATH | OFlag::O_NOFOLLOW).ok()?;
    let stat = fstat(&own).ok()?;
    (Type::of(&stat) == Type::Symlink)
        .then(|| nix::fcntl::readlinkat(&own, "").ok())
        .flatten()
        .map(std::ffi::OsString::into_vec)
}

/// The entry of an opened regular file, from what the file itself says.
pub(crate) fn described(
    stat: &FileStat,
    path: Vec<u8>,
    name: Vec<u8>,
    link: Option<Vec<u8>>,
) -> Entry {
    let kind = match link {
        Some(_) => EntryType::Symlink,
        None => EntryType::File,
    };
    Entry {
        name,
        path,
        r#type: kind.into(),
        target: Some(EntryType::File.into()),
        size: u64::try_from(stat.st_size).unwrap_or(0),
        mode: permissions(stat),
        modified: Some(prost_types::Timestamp {
            seconds: stat.st_mtime,
            nanos: i32::try_from(stat.st_mtime_nsec).unwrap_or(0),
        }),
        uid: stat.st_uid,
        gid: stat.st_gid,
        symlink: link,
    }
}

/// At most `length` bytes of `file` from `offset`: fewer only at its end.
pub(crate) fn piece_of(file: &File, offset: u64, length: usize) -> std::io::Result<Vec<u8>> {
    let mut bytes = vec![0; length];
    let mut filled = 0;
    while filled < length {
        match file.read_at(&mut bytes[filled..], offset.saturating_add(filled as u64)) {
            Ok(0) => break,
            Ok(count) => filled += count,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    bytes.truncate(filled);
    Ok(bytes)
}

pub(crate) fn read(
    place: &Place,
    given: &Given,
    offset: u64,
    length: Option<u64>,
    items: &Items<Read>,
) -> Result<(), Failure> {
    let path = given.bytes();
    let (file, described) = opened(place, given)?;
    if !said(items, piece(read::Read::Entry(described))) {
        return Ok(());
    }
    let mut at = offset;
    let mut left = length;
    let mut sent = 0u64;
    let mut buffer = vec![0; CHUNK];
    loop {
        let wanted = match left {
            Some(0) => break,
            Some(left) => usize::try_from(left).map_or(CHUNK, |left| left.min(CHUNK)),
            None => CHUNK,
        };
        let count = match file.read_at(&mut buffer[..wanted], at) {
            Ok(0) => break,
            Ok(count) => count,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error).at(path),
        };
        let moved = count as u64;
        at = at.saturating_add(moved);
        sent = sent.saturating_add(moved);
        left = left.map(|left| left.saturating_sub(moved));
        let chunk = Chunk {
            bytes: buffer[..count].to_vec(),
        };
        if !said(items, piece(read::Read::Chunk(chunk))) {
            return Ok(());
        }
    }
    said(items, piece(read::Read::End(End { sent })));
    Ok(())
}

fn piece(read: read::Read) -> Read {
    Read { read: Some(read) }
}

fn regular(stat: &FileStat, path: &[u8]) -> Result<FileStat, Failure> {
    match Type::of(stat) {
        Type::File => Ok(*stat),
        Type::Directory => Err(Failure::At(Kind::IsDirectory, path.to_vec())),
        Type::Symlink | Type::Other => Err(Failure::At(Kind::NotRegular, path.to_vec())),
    }
}

pub(crate) fn list(place: &Place, given: &Given, items: &Items<Entry>) -> Result<(), Failure> {
    let absolute = given.absolute(place.home());
    let path = given.bytes();
    let opened = open(
        place.root(),
        &absolute,
        OFlag::O_RDONLY | OFlag::O_DIRECTORY,
    )
    .at(path)?;
    let mut directory = Dir::from_fd(opened).at(path)?;
    for found in directory.iter() {
        let found = found.at(path)?;
        let name = found.file_name().to_bytes();
        if matches!(name, b"." | b"..") {
            continue;
        }
        let inside = given.child(name);
        let described = entry(
            place.root(),
            &[&absolute[..], b"/", name].concat(),
            inside.bytes().to_vec(),
            name.to_vec(),
        );
        let described = match described {
            Ok(described) => described,
            Err(Errno::ENOENT) => continue,
            Err(errno) => return Err(Failure::At(Kind::of(errno), inside.into_bytes())),
        };
        if !said(items, described) {
            break;
        }
    }
    Ok(())
}

/// The most entries one page of a directory being browsed gives.
pub(crate) const MOST_PAGE: usize = 100;

/// The directory at `given`, browsed: its entry first, then for each page
/// `asked` gives the most of, at most that many (and MOST_PAGE) of the
/// entries not yet given, as `list` gives them (a most of 0 is MOST_PAGE); an
/// empty page once all are.
/// It ends when nothing more is asked, or no one takes what it says.
pub(crate) fn browse(
    place: &Place,
    given: &Given,
    asked: &mut mpsc::Receiver<u32>,
    items: &Items<Browsed>,
) -> Result<(), Failure> {
    let absolute = given.absolute(place.home());
    let path = given.bytes();
    let opened = open(
        place.root(),
        &absolute,
        OFlag::O_RDONLY | OFlag::O_DIRECTORY,
    )
    .at(path)?;
    let seen = fstat(&opened).at(path)?;
    let link = linked(place.root(), &absolute);
    // A directory, opened as one: said so, as Stat says it. By a symlink's
    // path, that is the link's own mode, owner and times, and the size of
    // what it points at.
    let own = link
        .as_ref()
        .and_then(|_| open(place.root(), &absolute, OFlag::O_PATH | OFlag::O_NOFOLLOW).ok())
        .and_then(|own| fstat(&own).ok())
        .filter(|own| Type::of(own) == Type::Symlink);
    let mut itself = described(
        own.as_ref().unwrap_or(&seen),
        path.to_vec(),
        given.name(),
        link,
    );
    itself.size = u64::try_from(seen.st_size).unwrap_or(0);
    itself.target = Some(EntryType::Directory.into());
    if itself.symlink.is_none() {
        itself.r#type = EntryType::Directory.into();
    }
    let first = Browsed {
        browsed: Some(browsed::Browsed::Directory(itself)),
    };
    if !said(items, first) {
        return Ok(());
    }
    let mut directory = Dir::from_fd(opened).at(path)?;
    let mut found = directory.iter();
    while let Some(most) = asked.blocking_recv() {
        // A page of none would read as the end: one asked so is a whole page.
        let most = match usize::try_from(most).unwrap_or(usize::MAX) {
            0 => MOST_PAGE,
            most => most.min(MOST_PAGE),
        };
        let mut entries = Vec::with_capacity(most);
        while entries.len() < most {
            let Some(next) = found.next() else {
                break;
            };
            let next = next.at(path)?;
            let name = next.file_name().to_bytes();
            if matches!(name, b"." | b"..") {
                continue;
            }
            let inside = given.child(name);
            let described = entry(
                place.root(),
                &[&absolute[..], b"/", name].concat(),
                inside.bytes().to_vec(),
                name.to_vec(),
            );
            match described {
                Ok(described) => entries.push(described),
                Err(Errno::ENOENT) => {}
                Err(errno) => return Err(Failure::At(Kind::of(errno), inside.into_bytes())),
            }
        }
        let page = Browsed {
            browsed: Some(browsed::Browsed::Page(Page { entries })),
        };
        if !said(items, page) {
            return Ok(());
        }
    }
    Ok(())
}

fn said<T>(items: &Items<T>, item: T) -> bool {
    items.blocking_send(Ok(item)).is_ok()
}

pub(crate) fn mkdir(place: &Place, given: &Given, mode: Option<u32>) -> Result<Entry, Failure> {
    let path = given.bytes();
    let absolute = given.absolute(place.home());
    let parts = resolve(place.root(), &absolute).at(path)?;
    let mode = mode.unwrap_or(NEW_DIRECTORY);
    directories(place.root(), &parts, mode, Last::Made, path)?;
    stat(place, given)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Last {
    Made,
    OnTheWay,
}

fn directories(
    root: BorrowedFd<'_>,
    parts: &[Vec<u8>],
    mode: u32,
    last: Last,
    path: &[u8],
) -> Result<OwnedFd, Failure> {
    let _umask = NoUmask::take().at(path)?;
    let mut directory = open(root, b"/", OFlag::O_PATH | OFlag::O_DIRECTORY).at(path)?;
    for (index, part) in parts.iter().enumerate() {
        let wanted = match (last, index + 1 == parts.len()) {
            (Last::Made, true) => mode,
            _ => NEW_DIRECTORY,
        };
        directory = match step(&directory, part) {
            Ok(next) => next,
            Err(Errno::ENOENT) => {
                let made = mkdirat(
                    &directory,
                    part.as_slice(),
                    Mode::from_bits_truncate(wanted),
                );
                match made {
                    Ok(()) | Err(Errno::EEXIST) => {}
                    Err(errno) => return Err(Failure::At(Kind::of(errno), path.to_vec())),
                }
                let next = step(&directory, part)
                    .map_err(|errno| in_the_way(errno, last, index, parts, path))?;
                // mkdirat gave every bit asked but setuid and setgid, which a
                // directory is never made with: those are given only to the
                // very directory made here.
                if made.is_ok() && wanted & 0o6000 != 0 && made_here(&next, wanted).at(path)? {
                    chmod_itself(&next, wanted).at(path)?;
                }
                next
            }
            Err(errno) => return Err(in_the_way(errno, last, index, parts, path)),
        };
    }
    Ok(directory)
}

/// No umask for this thread while it is held: the thread is the operation's
/// own (`as_user` starts one for each), its umask unshared from init's other
/// threads first, so that what mkdirat makes has the bits asked at once and
/// nothing is changed after by name. The umask is the thread's again after.
struct NoUmask(libc::mode_t);

impl NoUmask {
    fn take() -> std::io::Result<Self> {
        // SAFETY: unshare takes a flag; afterwards this thread's root, working directory and umask
        // are its own copy, and no other thread's change.
        if unsafe { libc::unshare(libc::CLONE_FS) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: umask takes a mode and changes only this thread's own, unshared above.
        Ok(Self(unsafe { libc::umask(0) }))
    }
}

impl Drop for NoUmask {
    fn drop(&mut self) {
        // SAFETY: as in take.
        unsafe { libc::umask(self.0) };
    }
}

/// Whether `opened` is surely the directory mkdirat just made with `wanted`:
/// this thread's user's, empty, and of the bits mkdirat gave it. Another
/// renamed to its name meanwhile is not, and is left as it is.
fn made_here(opened: &OwnedFd, wanted: u32) -> nix::Result<bool> {
    let seen = fstat(opened)?;
    // SAFETY: setfsuid with -1 changes nothing and gives this thread's fsuid.
    let fsuid = unsafe { libc::syscall(libc::SYS_setfsuid, -1) };
    Ok(i64::from(seen.st_uid) == fsuid
        && seen.st_nlink == 2
        && seen.st_mode & 0o1777 == wanted & 0o1777)
}

/// Gives `mode` to the very file `opened` is (an O_PATH descriptor, which
/// fchmod does not take), by the link /proc keeps to it.
pub(crate) fn chmod_itself(opened: &OwnedFd, mode: u32) -> std::io::Result<()> {
    let itself = format!(
        "/proc/thread-self/fd/{}",
        std::os::fd::AsRawFd::as_raw_fd(opened)
    );
    std::fs::set_permissions(
        itself,
        std::os::unix::fs::PermissionsExt::from_mode(mode & 0o7777),
    )
}

fn step(directory: &OwnedFd, part: &[u8]) -> nix::Result<OwnedFd> {
    openat(
        directory,
        part,
        OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        Mode::empty(),
    )
}

fn in_the_way(errno: Errno, last: Last, index: usize, parts: &[Vec<u8>], path: &[u8]) -> Failure {
    let kind = match (errno, last, index + 1 == parts.len()) {
        (Errno::ENOTDIR | Errno::ELOOP, Last::Made, true) => Kind::Exists,
        (Errno::ENOTDIR | Errno::ELOOP, _, _) => Kind::NotDirectory,
        (errno, _, _) => Kind::of(errno),
    };
    Failure::At(kind, path.to_vec())
}

/// Gives `file` the owner and group `(uid, gid)`.
fn give(file: &File, (uid, gid): (u32, u32)) -> nix::Result<()> {
    fchown(file, Some(Uid::from_raw(uid)), Some(Gid::from_raw(gid)))
}

/// Whether this thread may give a file any owner: CAP_CHOWN in its effective
/// set, which root has and a thread whose fsuid is another user's has not.
fn may_chown() -> bool {
    #[repr(C)]
    struct Header {
        version: u32,
        pid: i32,
    }
    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct Data {
        effective: u32,
        permitted: u32,
        inheritable: u32,
    }
    const VERSION_3: u32 = 0x2008_0522;
    const CAP_CHOWN: u32 = 0;
    let mut header = Header {
        version: VERSION_3,
        pid: 0,
    };
    let mut data = [Data::default(); 2];
    // SAFETY: capget reads into a header and two data structs that live across the call.
    let asked = unsafe { libc::syscall(libc::SYS_capget, &raw mut header, data.as_mut_ptr()) };
    asked == 0 && data[0].effective & (1 << CAP_CHOWN) != 0
}

pub(crate) fn write(
    place: &Place,
    given: &Given,
    mode: Option<u32>,
    size: Option<u64>,
    new: bool,
    mut arrivals: mpsc::Receiver<Arrived>,
) -> Result<Entry, Status> {
    let path = given.bytes();
    let absolute = given.absolute(place.home());
    // A new file's own name is taken as given, its directory as resolved: a
    // link at the path, dangling or not, is something there, never followed
    // to a name of its target's.
    let (parts, name) = match new {
        true => {
            let Some(Leaf { parent, name }) = leaf(&absolute) else {
                return Err(Failure::At(Kind::IsDirectory, path.to_vec()).into());
            };
            (resolve(place.root(), &parent).at(path)?, name)
        }
        false => {
            let mut parts = resolve(place.root(), &absolute).at(path)?;
            let Some(name) = parts.pop() else {
                return Err(Failure::At(Kind::IsDirectory, path.to_vec()).into());
            };
            (parts, name)
        }
    };
    let directory = directories(place.root(), &parts, NEW_DIRECTORY, Last::OnTheWay, path)?;
    let found = match fstatat(&directory, name.as_slice(), AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(found) => Some(found),
        Err(Errno::ENOENT) => None,
        Err(errno) => return Err(Failure::At(Kind::of(errno), path.to_vec()).into()),
    };
    if new && found.is_some() {
        return Err(Failure::At(Kind::Exists, path.to_vec()).into());
    }
    let existing = match found {
        Some(found) => Some(regular(&found, path)?),
        None => None,
    };
    let temporary = Temporary::make(&directory, path)?;
    let mut file = File::from(temporary.opened.try_clone().at(path)?);
    // The old file's owner, when the new one is not already its.
    let made = fstat(&file).at(path)?;
    let owner = existing
        .as_ref()
        .map(|existing| (existing.st_uid, existing.st_gid))
        .filter(|owner| *owner != (made.st_uid, made.st_gid));
    let gives_any_owner = may_chown();
    // A writer who may not give any owner gives it while the new file is
    // empty, before anything is sent: one who may not give it this owner is
    // refused at once, as the kernel says it, not once every byte has come.
    // One who may (root) gives it after the bytes, so that the old owner
    // never has the part that has come.
    if let Some(owner) = owner
        && !gives_any_owner
    {
        give(&file, owner).at(path)?;
    }
    let mut arrived = 0u64;
    loop {
        match arrivals.blocking_recv() {
            Some(Arrived::Bytes(bytes)) => {
                arrived = arrived.saturating_add(bytes.len() as u64);
                if let Some(said) = size
                    && arrived > said
                {
                    return Err(Failure::SizeMismatch { said, arrived }.into());
                }
                file.write_all(&bytes).at(path)?;
            }
            Some(Arrived::End) => break,
            Some(Arrived::Cut(status)) => return Err(status),
            None => return Err(Status::cancelled("the write was cut short")),
        }
    }
    if let Some(said) = size
        && arrived != said
    {
        return Err(Failure::SizeMismatch { said, arrived }.into());
    }
    if let Some(owner) = owner
        && gives_any_owner
    {
        give(&file, owner).at(path)?;
    }
    let mode = mode.unwrap_or_else(|| existing.as_ref().map_or(NEW_FILE, permissions));
    fchmod(&file, Mode::from_bits_truncate(mode)).at(path)?;
    file.sync_all().at(path)?;
    // A new file is put only where nothing is, the kernel's own test at the
    // rename: what came there meanwhile refuses it; a file system that
    // cannot test so refuses it too, never replacing what is there.
    let flags = match new {
        true => RenameFlags::RENAME_NOREPLACE,
        false => RenameFlags::empty(),
    };
    match renameat2(
        &directory,
        temporary.name.as_slice(),
        &directory,
        name.as_slice(),
        flags,
    ) {
        Ok(()) => {}
        Err(Errno::EINVAL) if new => {
            return Err(Status::failed_precondition(
                "this file system cannot put a file only where nothing is: the new file is not written",
            ));
        }
        Err(errno) => return Err(Failure::At(Kind::of(errno), path.to_vec()).into()),
    }
    temporary.kept();
    Ok(stat(place, given)?)
}

struct Temporary<'a> {
    directory: &'a OwnedFd,
    name: Vec<u8>,
    opened: OwnedFd,
    kept: bool,
}

static MADE: AtomicU64 = AtomicU64::new(0);

impl<'a> Temporary<'a> {
    fn make(directory: &'a OwnedFd, path: &[u8]) -> Result<Self, Failure> {
        loop {
            let name = format!(
                ".virtax-write-{}-{}",
                std::process::id(),
                MADE.fetch_add(1, Ordering::Relaxed)
            )
            .into_bytes();
            match openat(
                directory,
                name.as_slice(),
                OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_CLOEXEC,
                Mode::from_bits_truncate(0o600),
            ) {
                Ok(opened) => {
                    return Ok(Self {
                        directory,
                        name,
                        opened,
                        kept: false,
                    });
                }
                Err(Errno::EEXIST) => continue,
                Err(errno) => return Err(Failure::At(Kind::of(errno), path.to_vec())),
            }
        }
    }

    fn kept(mut self) {
        self.kept = true;
    }
}

impl Drop for Temporary<'_> {
    fn drop(&mut self) {
        if !self.kept
            && let Err(errno) = unlinkat(
                self.directory,
                self.name.as_slice(),
                UnlinkatFlags::NoRemoveDir,
            )
        {
            tracing::warn!(%errno, name = %self.name.escape_ascii(), "cannot remove a write's temporary file");
        }
    }
}

/// What [`set`] changes: each thing given, and nothing else.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Settings {
    pub(crate) mode: Option<u32>,
    pub(crate) size: Option<u64>,
    pub(crate) accessed: Option<libc::timespec>,
    pub(crate) modified: Option<libc::timespec>,
    pub(crate) uid: Option<u32>,
    pub(crate) gid: Option<u32>,
}

/// One change [`set`] makes of a file's owner and permission bits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    Mode(u32),
    Owner,
}

/// The changes of owner and mode a set makes, in order, given whether an
/// owner is asked, the mode asked, and, when both are, the file's own mode
/// now (its type among it). Asked both, the file is first left only the
/// permission bits it has now and is asked too, with the bits that hold
/// something back kept as they are: the sticky bit, and a directory's
/// set-group-id (what is made in it meanwhile keeps the directory's group);
/// then given its owner; then the mode asked. At no moment may anyone do
/// more with it than both the old owner and mode and the new ones let them
/// (a new group never meets the old bits), and the change of owner, which
/// clears the set-id bits of what is not a directory, clears none of the
/// mode asked. A file's set-id bits are left out of the first step, which
/// the change of owner would clear anyway.
pub(crate) fn steps(owned: bool, mode: Option<u32>, now: Option<u32>) -> Vec<Step> {
    // The bits of a mode that hold something back, which a narrowing keeps.
    let held = |now: u32| match now & libc::S_IFMT == libc::S_IFDIR {
        true => 0o3000,
        false => 0o1000,
    };
    match (owned, mode, now) {
        (true, Some(mode), Some(now)) => vec![
            Step::Mode(now & mode & 0o777 | now & held(now)),
            Step::Owner,
            Step::Mode(mode & 0o7777),
        ],
        (true, Some(mode), None) => vec![Step::Owner, Step::Mode(mode & 0o7777)],
        (true, None, _) => vec![Step::Owner],
        (false, Some(mode), _) => vec![Step::Mode(mode & 0o7777)],
        (false, None, _) => Vec::new(),
    }
}

/// Changes what is at the path, a symlink followed, as the user this runs as
/// may: its size (a regular file only), its owner and its permission bits
/// ([`Step`]), and its times, in that order (so that a mode taking away the
/// user's own write does not refuse the size asked with it), each only when
/// given; then its entry as it is.
/// The file is found once, inside the root, and every change is made to that
/// one file: what is renamed over the path meanwhile is not touched. The
/// kernel says what the user may not do (EPERM, EACCES).
pub(crate) fn set(place: &Place, given: &Given, settings: Settings) -> Result<Entry, Failure> {
    let path = given.bytes();
    let absolute = given.absolute(place.home());
    let file = open(place.root(), &absolute, OFlag::O_PATH).at(path)?;
    // The file itself, by its descriptor: a path the kernel follows to this
    // very file, under this thread's own rights.
    let itself = format!(
        "/proc/thread-self/fd/{}",
        std::os::fd::AsRawFd::as_raw_fd(&file)
    );
    if let Some(size) = settings.size {
        let kind = Type::of(&fstat(&file).at(path)?);
        match kind {
            Type::File => {}
            Type::Directory => return Err(Failure::At(Kind::IsDirectory, path.to_vec())),
            Type::Symlink | Type::Other => {
                return Err(Failure::At(Kind::NotRegular, path.to_vec()));
            }
        }
        let written = File::options().write(true).open(&itself).at(path)?;
        written.set_len(size).at(path)?;
    }
    let owned = settings.uid.is_some() || settings.gid.is_some();
    let now = match (owned, settings.mode) {
        (true, Some(_)) => Some(fstat(&file).at(path)?.st_mode),
        _ => None,
    };
    let moded = |mode: u32| {
        std::fs::set_permissions(&itself, std::os::unix::fs::PermissionsExt::from_mode(mode))
            .at(path)
    };
    for step in steps(owned, settings.mode, now) {
        match step {
            Step::Mode(mode) => moded(mode)?,
            Step::Owner => {
                let owner = nix::unistd::fchownat(
                    &file,
                    "",
                    settings.uid.map(Uid::from_raw),
                    settings.gid.map(Gid::from_raw),
                    AtFlags::AT_EMPTY_PATH,
                )
                .at(path);
                if let Err(refused) = owner {
                    // Refused: the file is left as it was, its mode among it.
                    if let Some(now) = now
                        && let Err(error) = moded(now & 0o7777)
                    {
                        tracing::warn!(
                            ?error,
                            "a set whose owner was refused cannot put the file's mode back"
                        );
                    }
                    return Err(refused);
                }
            }
        }
    }
    if settings.accessed.is_some() || settings.modified.is_some() {
        let omitted = libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_OMIT,
        };
        let times = [
            settings.accessed.unwrap_or(omitted),
            settings.modified.unwrap_or(omitted),
        ];
        let named = std::ffi::CString::new(itself).map_err(|_| Failure::BadPath)?;
        // SAFETY: a path and two times that live across the call.
        let done = unsafe { libc::utimensat(libc::AT_FDCWD, named.as_ptr(), times.as_ptr(), 0) };
        if done < 0 {
            return Err(Errno::last()).at(path);
        }
    }
    stat(place, given)
}

/// Why rmdir did not remove a directory: POSIX lets it answer EEXIST for
/// one that is not empty, as ENOTEMPTY, and some file systems do (NFS
/// servers among them), so that is NotEmpty too, never Exists.
pub(crate) fn not_removed(errno: Errno) -> Kind {
    match errno {
        Errno::EEXIST => Kind::NotEmpty,
        other => Kind::of(other),
    }
}

pub(crate) fn remove(place: &Place, given: &Given, recursive: bool) -> Result<Vec<u8>, Failure> {
    let path = given.bytes();
    let Leaf { parent, name } = leaf(&given.absolute(place.home()))
        .ok_or_else(|| Failure::At(Kind::Busy, path.to_vec()))?;
    let parent = open(place.root(), &parent, OFlag::O_PATH | OFlag::O_DIRECTORY).at(path)?;
    let found = fstatat(&parent, name.as_slice(), AtFlags::AT_SYMLINK_NOFOLLOW).at(path)?;
    match (Type::of(&found), recursive) {
        // Without recursive, an empty directory alone: one with anything in
        // it is refused as NotEmpty, as rmdir refuses it.
        (Type::Directory, false) => {
            unlinkat(&parent, name.as_slice(), UnlinkatFlags::RemoveDir)
                .map_err(|errno| Failure::At(not_removed(errno), path.to_vec()))?;
        }
        (Type::Directory, true) => {
            empty(&parent, &name, given)?;
            unlinkat(&parent, name.as_slice(), UnlinkatFlags::RemoveDir).at(path)?;
        }
        (Type::File | Type::Symlink | Type::Other, _) => {
            unlinkat(&parent, name.as_slice(), UnlinkatFlags::NoRemoveDir).at(path)?;
        }
    }
    Ok(given.bytes().to_vec())
}

struct Level {
    directory: OwnedFd,
    name: Vec<u8>,
    path: Given,
    left: Vec<Vec<u8>>,
}

impl Level {
    fn open(parent: &OwnedFd, name: &[u8], path: Given) -> Result<Self, Failure> {
        let directory = openat(
            parent,
            name,
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .at(path.bytes())?;
        let mut listed = Dir::from_fd(directory.try_clone().at(path.bytes())?).at(path.bytes())?;
        let mut left = Vec::new();
        for found in listed.iter() {
            let found = found.at(path.bytes())?;
            let name = found.file_name().to_bytes();
            if !matches!(name, b"." | b"..") {
                left.push(name.to_vec());
            }
        }
        Ok(Self {
            directory,
            name: name.to_vec(),
            path,
            left,
        })
    }
}

fn empty(parent: &OwnedFd, name: &[u8], given: &Given) -> Result<(), Failure> {
    let mut levels = vec![Level::open(parent, name, given.clone())?];
    while let Some(level) = levels.last_mut() {
        let Some(next) = level.left.pop() else {
            let done = levels.pop();
            if let (Some(done), Some(above)) = (done, levels.last()) {
                unlinkat(
                    &above.directory,
                    done.name.as_slice(),
                    UnlinkatFlags::RemoveDir,
                )
                .at(done.path.bytes())?;
            }
            continue;
        };
        let inside = level.path.child(&next);
        let found = match fstatat(
            &level.directory,
            next.as_slice(),
            AtFlags::AT_SYMLINK_NOFOLLOW,
        ) {
            Ok(found) => found,
            Err(Errno::ENOENT) => continue,
            Err(errno) => return Err(Failure::At(Kind::of(errno), inside.into_bytes())),
        };
        match Type::of(&found) {
            Type::Directory => {
                let deeper = Level::open(&level.directory, &next, inside)?;
                levels.push(deeper);
            }
            Type::File | Type::Symlink | Type::Other => {
                match unlinkat(
                    &level.directory,
                    next.as_slice(),
                    UnlinkatFlags::NoRemoveDir,
                ) {
                    Ok(()) | Err(Errno::ENOENT) => {}
                    Err(errno) => return Err(Failure::At(Kind::of(errno), inside.into_bytes())),
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn rename(
    place: &Place,
    from: &Given,
    to: &Given,
    overwrite: bool,
) -> Result<Entry, Failure> {
    let (from_parent, from_name) = parent(place, from)?;
    let (to_parent, to_name) = parent(place, to)?;
    let flags = match overwrite {
        true => RenameFlags::empty(),
        false => RenameFlags::RENAME_NOREPLACE,
    };
    renameat2(
        &from_parent,
        from_name.as_slice(),
        &to_parent,
        to_name.as_slice(),
        flags,
    )
    .map_err(|errno| {
        let (kind, path) = match errno {
            Errno::EEXIST | Errno::EISDIR => (Kind::Exists, to),
            Errno::ENOTEMPTY | Errno::ENOTDIR => (Kind::of(errno), to),
            Errno::EINVAL => (Kind::Busy, from),
            errno => (Kind::of(errno), from),
        };
        Failure::At(kind, path.bytes().to_vec())
    })?;
    stat(place, to)
}

fn parent(place: &Place, given: &Given) -> Result<(OwnedFd, Vec<u8>), Failure> {
    let path = given.bytes();
    let Leaf { parent, name } = leaf(&given.absolute(place.home()))
        .ok_or_else(|| Failure::At(Kind::Busy, path.to_vec()))?;
    let parent = open(place.root(), &parent, OFlag::O_PATH | OFlag::O_DIRECTORY).at(path)?;
    Ok((parent, name))
}
