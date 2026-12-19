use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{CStr, CString};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};

use crate::mount;

const BOOT: &str = "boot";
const ASSETS: &CStr = c"/virtax";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Ext4,
    Xfs,
    Btrfs,
    Erofs,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Ext4 => "ext4",
            Self::Xfs => "xfs",
            Self::Btrfs => "btrfs",
            Self::Erofs => "erofs",
        }
    }

    fn of(start: &[u8]) -> Option<Self> {
        let at = |offset: usize, length: usize| start.get(offset..offset + length);
        if at(1080, 2) == Some(&[0x53, 0xef]) {
            Some(Self::Ext4)
        } else if at(0, 4) == Some(b"XFSB") {
            Some(Self::Xfs)
        } else if at(65600, 8) == Some(b"_BHRfS_M") {
            Some(Self::Btrfs)
        } else if at(1024, 4) == Some(&[0xe2, 0xe1, 0xf5, 0xe0]) {
            Some(Self::Erofs)
        } else {
            None
        }
    }
}

fn other(why: String) -> io::Error {
    io::Error::other(why)
}

fn read_at(directory: BorrowedFd<'_>, name: &str) -> io::Result<Vec<u8>> {
    let name = CString::new(name).map_err(|_| other(format!("{name} is not a name")))?;
    let file = mount::open_at(directory, &name, libc::O_RDONLY)?;
    let mut bytes = Vec::new();
    File::from(file).read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn device(sys: BorrowedFd<'_>, block: &str) -> io::Result<String> {
    let blocks = mount::open_at(sys, c"block", libc::O_RDONLY | libc::O_DIRECTORY)?;
    let mut entries = nix::dir::Dir::from_fd(blocks).map_err(io::Error::from)?;
    let directory = entries.as_raw_fd();
    // SAFETY: the directory descriptor stays open for as long as `entries` lives, beyond this borrow.
    let directory = unsafe { BorrowedFd::borrow_raw(directory) };
    let names: Vec<String> = entries
        .iter()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| !name.starts_with('.'))
        .collect();
    names
        .into_iter()
        .find(|name| {
            read_at(directory, &format!("{name}/serial"))
                .is_ok_and(|serial| String::from_utf8_lossy(&serial).trim() == block)
        })
        .ok_or_else(|| other(format!("the machine has no block named {block}")))
}

fn kind(dev: BorrowedFd<'_>, device: &str) -> io::Result<Kind> {
    let name = CString::new(device).map_err(|_| other(format!("{device} is not a name")))?;
    let file = File::from(mount::open_at(dev, &name, libc::O_RDONLY)?);
    let mut start = vec![0u8; 65600 + 64];
    let read = file.read_at(&mut start, 0)?;
    start.truncate(read);
    Kind::of(&start).ok_or_else(|| other(format!("{device} holds no file system init knows")))
}

fn fresh(device: &str, dev: BorrowedFd<'_>, kind: Kind) -> io::Result<OwnedFd> {
    match by_path(device, kind) {
        Ok(mounted) => Ok(mounted),
        Err(error) => {
            tracing::warn!(device, %error, "cannot mount the disk by its path; mounting it by its name");
            by_name(device, dev, kind)
        }
    }
}

fn done(result: libc::c_int) -> io::Result<()> {
    match result {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

/// Mounts `device` from `/dev/{device}`, so that the machine reads where its
/// disk is mounted from as a path it can open. The machine's own /dev may not
/// be there yet, so it is mounted from a thread whose root is a small tree of
/// its own with the devices at /dev.
fn by_path(device: &str, kind: Kind) -> io::Result<OwnedFd> {
    let source = format!("/dev/{device}");
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                // SAFETY: unshare(CLONE_FS) gives this thread alone its own root and working directory.
                done(unsafe { libc::unshare(libc::CLONE_FS) })?;
                let root = mount::detached("tmpfs")?;
                // SAFETY: fchdir to the open tmpfs, which only this thread's lookups start from.
                done(unsafe { libc::fchdir(root.as_raw_fd()) })?;
                // SAFETY: mkdir with a C string, in the tmpfs.
                done(unsafe { libc::mkdir(c"dev".as_ptr(), 0o755) })?;
                let devices = mount::detached("devtmpfs")?;
                mount::attach(devices.as_fd(), c"dev")?;
                // SAFETY: chroot into the working directory, the tmpfs, for this thread alone.
                done(unsafe { libc::chroot(c".".as_ptr()) })?;
                let context = mount::Context::open(kind.name())?;
                context.set("source", &source)?;
                context.mount(0)
            })
            .join()
            .unwrap_or_else(|_| Err(other("mounting the disk by its path panicked".into())))
    })
}

fn by_name(device: &str, dev: BorrowedFd<'_>, kind: Kind) -> io::Result<OwnedFd> {
    // SAFETY: fchdir to an open directory, so that the device's name is found relative to it.
    if unsafe { libc::fchdir(dev.as_raw_fd()) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let context = mount::Context::open(kind.name())?;
    context.set("source", device)?;
    context.mount(0)
}

const SUPERBLOCK: usize = 1024;
const EXT4_IOC_RESIZE_FS: libc::c_ulong = 0x4008_6610;

struct Disk {
    device: String,
    kind: Kind,
}

fn little(superblock: &[u8], at: usize) -> u64 {
    superblock
        .get(at..at + 4)
        .and_then(|bytes| <[u8; 4]>::try_from(bytes).ok())
        .map_or(0, |bytes| u64::from(u32::from_le_bytes(bytes)))
}

fn growth(superblock: &[u8], disk: u64) -> Option<(u64, u64)> {
    if superblock.get(0x38..0x3a) != Some(&[0x53, 0xef]) {
        return None;
    }
    let block = 1024u64.checked_shl(u32::try_from(little(superblock, 0x18)).ok()?)?;
    let mut blocks = little(superblock, 0x04);
    if little(superblock, 0x60) & 0x80 != 0 {
        blocks |= little(superblock, 0x150) << 32;
    }
    let wanted = disk / block;
    (wanted > blocks).then_some((blocks, wanted))
}

pub struct Devices {
    sys: OwnedFd,
    dev: OwnedFd,
}

impl Devices {
    pub fn open() -> io::Result<Self> {
        Ok(Self {
            sys: mount::detached("sysfs")?,
            dev: mount::detached("devtmpfs")?,
        })
    }

    pub fn device(&self, block: &str) -> io::Result<String> {
        device(self.sys.as_fd(), block)
    }

    fn mount(&self, block: &str) -> io::Result<(OwnedFd, Disk)> {
        let device = self.device(block)?;
        let kind = kind(self.dev.as_fd(), &device)?;
        let mounted = fresh(&device, self.dev.as_fd(), kind)?;
        Ok((mounted, Disk { device, kind }))
    }

    fn grow(&self, disk: &Disk, at: &Path) {
        if disk.kind != Kind::Ext4 {
            return;
        }
        match self.grown(&disk.device, at) {
            Ok(Some((from, to))) => {
                tracing::info!(device = %disk.device, from, to, "the file system grew to its disk");
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(device = %disk.device, %error, "cannot grow the file system")
            }
        }
    }

    fn grown(&self, device: &str, at: &Path) -> io::Result<Option<(u64, u64)>> {
        let name = CString::new(device).map_err(|_| other(format!("{device} is not a name")))?;
        let mut device = File::from(mount::open_at(self.dev.as_fd(), &name, libc::O_RDONLY)?);
        let size = device.seek(SeekFrom::End(0))?;
        let mut superblock = [0u8; SUPERBLOCK];
        device.read_exact_at(&mut superblock, SUPERBLOCK as u64)?;
        let Some((from, to)) = growth(&superblock, size) else {
            return Ok(None);
        };
        let root = File::open(at)?;
        if root.metadata()?.dev() != device.metadata()?.rdev() {
            return Err(other(format!(
                "{} does not hold the disk's file system",
                at.display()
            )));
        }
        // SAFETY: EXT4_IOC_RESIZE_FS reads one u64 from a local that lives across the call.
        if unsafe { libc::ioctl(root.as_raw_fd(), EXT4_IOC_RESIZE_FS, &raw const to) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Some((from, to)))
    }
}

pub struct Mounted {
    pub block: String,
    pub at: PathBuf,
}

impl Mounted {
    pub fn boot() -> Self {
        Self {
            block: BOOT.to_owned(),
            at: PathBuf::from("/"),
        }
    }
}

#[derive(Default)]
struct Failing(BTreeSet<String>);

impl Failing {
    fn first(&mut self, block: &str) -> bool {
        self.0.insert(block.to_owned())
    }

    fn over(&mut self, block: &str) {
        self.0.remove(block);
    }

    fn keep(&mut self, disks: &[Mounted]) {
        self.0
            .retain(|block| disks.iter().any(|disk| disk.block == *block));
    }
}

pub struct Fitting {
    devices: Devices,
    named: BTreeMap<String, String>,
    failing: Failing,
}

impl Fitting {
    pub fn open() -> io::Result<Self> {
        Ok(Self {
            devices: Devices::open()?,
            named: BTreeMap::new(),
            failing: Failing::default(),
        })
    }

    pub fn fit(&mut self, disks: &[Mounted]) {
        self.named
            .retain(|block, _| disks.iter().any(|disk| disk.block == *block));
        self.failing.keep(disks);
        for disk in disks {
            match self.fitted(disk) {
                Ok(grown) => {
                    if let Some((from, to)) = grown {
                        tracing::info!(block = %disk.block, from, to, "the file system grew to its disk");
                    }
                    self.failing.over(&disk.block);
                }
                Err(error) => {
                    if self.failing.first(&disk.block) {
                        tracing::warn!(block = %disk.block, at = %disk.at.display(), %error, "cannot grow the file system");
                    }
                }
            }
        }
    }

    fn fitted(&mut self, disk: &Mounted) -> io::Result<Option<(u64, u64)>> {
        if let Some(device) = self.named.get(&disk.block) {
            let grown = self.devices.grown(device, &disk.at);
            if grown.is_ok() {
                return grown;
            }
            self.named.remove(&disk.block);
        }
        let device = self.devices.device(&disk.block)?;
        let grown = self.devices.grown(&device, &disk.at)?;
        self.named.insert(disk.block.clone(), device);
        Ok(grown)
    }
}

fn classic(
    source: &CStr,
    at: &CStr,
    kind: &CStr,
    flags: libc::c_ulong,
    data: &CStr,
) -> io::Result<()> {
    // SAFETY: mount(2) with C strings.
    let done = unsafe {
        libc::mount(
            source.as_ptr(),
            at.as_ptr(),
            kind.as_ptr(),
            flags,
            data.as_ptr().cast(),
        )
    };
    match done {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

fn place(at: &Path) -> io::Result<CString> {
    std::fs::create_dir_all(at)?;
    CString::new(at.as_os_str().as_bytes())
        .map_err(|_| other(format!("{} is not a path", at.display())))
}

const LINKS: [(&str, &str); 5] = [
    ("fd", "/proc/self/fd"),
    ("stdin", "/proc/self/fd/0"),
    ("stdout", "/proc/self/fd/1"),
    ("stderr", "/proc/self/fd/2"),
    ("ptmx", "pts/ptmx"),
];

fn links(dev: &Path) {
    for (name, target) in LINKS {
        let link = dev.join(name);
        if link.symlink_metadata().is_ok() {
            continue;
        }
        if let Err(error) = std::os::unix::fs::symlink(target, &link) {
            tracing::warn!(link = %link.display(), %error, "cannot make a link in /dev");
        }
    }
}

fn system(source: &CStr, at: &str, kind: &CStr, flags: libc::c_ulong, data: &CStr) {
    let attempt = place(Path::new(at)).and_then(|at| classic(source, &at, kind, flags, data));
    if let Err(error) = attempt {
        tracing::warn!(at, %error, "cannot mount");
    }
}

pub fn drop_into_image(devices: &Devices) -> io::Result<()> {
    let (boot, disk) = devices.mount(BOOT)?;
    let assets = mount::clone_tree(c"/")?;
    mount::attach(boot.as_fd(), c"/")?;
    // SAFETY: fchdir to the boot disk's mount, then chroot into it.
    unsafe {
        if libc::fchdir(boot.as_raw_fd()) < 0
            || libc::chroot(c".".as_ptr()) < 0
            || libc::chdir(c"/".as_ptr()) < 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    devices.grow(&disk, Path::new("/"));
    let nosuid = libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC;
    system(c"proc", "/proc", c"proc", 0, c"");
    system(c"sysfs", "/sys", c"sysfs", 0, c"");
    system(c"devtmpfs", "/dev", c"devtmpfs", 0, c"");
    system(
        c"devpts",
        "/dev/pts",
        c"devpts",
        0,
        c"newinstance,ptmxmode=0666,mode=0620,gid=5",
    );
    system(
        c"tmpfs",
        "/dev/shm",
        c"tmpfs",
        nosuid,
        c"mode=1777,size=50%",
    );
    system(c"mqueue", "/dev/mqueue", c"mqueue", nosuid, c"");
    links(Path::new("/dev"));
    system(c"tmpfs", "/run", c"tmpfs", 0, c"");
    system(c"tmpfs", "/tmp", c"tmpfs", 0, c"");
    place(Path::new("/virtax"))?;
    mount::attach(assets.as_fd(), ASSETS)?;
    classic(c"", c"/", c"", libc::MS_REC | libc::MS_SHARED, c"")?;
    classic(c"", c"/proc", c"", libc::MS_PRIVATE, c"")?;
    Ok(())
}

pub fn mount_at(devices: &Devices, block: &str, at: &Path) -> io::Result<Mark> {
    let (mounted, disk) = devices.mount(block)?;
    let number = {
        let name = CString::new(disk.device.as_str())
            .map_err(|_| other(format!("{} is not a name", disk.device)))?;
        File::from(mount::open_at(devices.dev.as_fd(), &name, libc::O_PATH)?)
            .metadata()?
            .rdev()
    };
    let place = place(at)?;
    mount::attach(mounted.as_fd(), &place)?;
    let Some(id) = top(at) else {
        // Attached but not to be found: taken off again, so that neither the
        // machine nor a next begin finds it mounted with no mark.
        let _ = detach(at);
        return Err(other(format!(
            "the disk mounted at {} cannot be found there",
            at.display()
        )));
    };
    devices.grow(&disk, at);
    Ok(Mark { id, disk: number })
}

#[derive(Debug)]
pub enum Unmounted {
    Gone,
    ReadOnly,
}

#[derive(Debug, thiserror::Error)]
pub enum Unmounting {
    #[error("the disk at {0} is in use inside the machine")]
    Busy(String),
    #[error(transparent)]
    Io(#[from] io::Error),
}

fn sync(at: &Path) -> io::Result<()> {
    let mounted = File::open(at)?;
    // SAFETY: syncfs takes an open descriptor on the file system.
    match unsafe { libc::syncfs(mounted.as_raw_fd()) } {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

pub fn unmount(at: &Path) -> Result<Unmounted, Unmounting> {
    sync(at)?;
    match nix::mount::umount2(at, nix::mount::MntFlags::empty()) {
        Ok(()) => Ok(Unmounted::Gone),
        Err(nix::errno::Errno::EBUSY) => {
            if let_go(at).is_err() {
                return Err(Unmounting::Busy(at.display().to_string()));
            }
            sync(at)?;
            nix::mount::umount2(at, nix::mount::MntFlags::MNT_DETACH).map_err(io::Error::from)?;
            Ok(Unmounted::ReadOnly)
        }
        Err(error) => Err(Unmounting::Io(io::Error::from(error))),
    }
}

/// Takes the mount at `at` out of the tree at once, with nothing synced: for
/// a disk that has left the machine, whose file system can write nothing.
pub fn detach(at: &Path) -> io::Result<()> {
    nix::mount::umount2(at, nix::mount::MntFlags::MNT_DETACH).map_err(io::Error::from)
}

/// What init knows of a disk it mounted: the mount's unique id (64 bits,
/// never given to another mount, unlike mountinfo's first field, which the
/// kernel gives again to the next mount once one goes) and the device number
/// of the disk it was mounted from, so that it can tell later whether that
/// very mount is still there and whether the disk has left, whatever else is
/// mounted at the path or anywhere.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mark {
    pub id: u64,
    pub disk: u64,
}

const STATX_MNT_ID_UNIQUE: u32 = 0x4000;
const SYS_STATMOUNT: libc::c_long = 457;
const STATMOUNT_SB_BASIC: u64 = 1;

/// The unique id of the mount a lookup of `at` reaches (its symbolic links
/// followed), or None when `at` cannot be looked up.
pub fn top(at: &Path) -> Option<u64> {
    let at = CString::new(at.as_os_str().as_bytes()).ok()?;
    // SAFETY: statx writes into a zeroed statx that lives across the call.
    let mut seen: libc::statx = unsafe { std::mem::zeroed() };
    // SAFETY: statx with a C string and an out struct of the right type.
    let done = unsafe {
        libc::statx(
            libc::AT_FDCWD,
            at.as_ptr(),
            0,
            STATX_MNT_ID_UNIQUE,
            &raw mut seen,
        )
    };
    (done == 0 && seen.stx_mask & STATX_MNT_ID_UNIQUE != 0).then_some(seen.stx_mnt_id)
}

/// The request statmount(2) takes (struct mnt_id_req, as first published).
#[repr(C)]
struct MountRequest {
    size: u32,
    spare: u32,
    id: u64,
    want: u64,
}

/// Whether the mount whose unique id is `id` is still in this mount
/// namespace: statmount(2) finds it, or answers ENOENT.
pub fn there(id: u64) -> io::Result<bool> {
    let request = MountRequest {
        size: std::mem::size_of::<MountRequest>() as u32,
        spare: 0,
        id,
        want: STATMOUNT_SB_BASIC,
    };
    let mut answer = [0u64; 512];
    // SAFETY: statmount reads the request and writes at most the answer's
    // size into it; both live across the call.
    let done = unsafe {
        libc::syscall(
            SYS_STATMOUNT,
            &raw const request,
            answer.as_mut_ptr(),
            std::mem::size_of_val(&answer),
            0,
        )
    };
    match done {
        0 => Ok(true),
        _ => match io::Error::last_os_error() {
            error if error.raw_os_error() == Some(libc::ENOENT) => Ok(false),
            error => Err(error),
        },
    }
}

impl Devices {
    /// The device number of the disk named `block` now, or None when the
    /// machine has no such disk.
    pub fn number(&self, block: &str) -> Option<u64> {
        let device = self.device(block).ok()?;
        let name = CString::new(device).ok()?;
        let file = File::from(mount::open_at(self.dev.as_fd(), &name, libc::O_PATH).ok()?);
        Some(file.metadata().ok()?.rdev())
    }
}

pub fn let_go(at: &Path) -> io::Result<()> {
    let at = CString::new(at.as_os_str().as_bytes())
        .map_err(|_| other(format!("{} is not a path", at.display())))?;
    classic(c"", &at, c"", libc::MS_REMOUNT | libc::MS_RDONLY, c"")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Off {
    PowerOff,
    Restart,
}

pub fn turn(off: Off) {
    let how = match off {
        Off::PowerOff => libc::RB_POWER_OFF,
        Off::Restart => libc::RB_AUTOBOOT,
    };
    // SAFETY: sync and reboot take no pointers; reboot only acts when this process is the machine's init.
    unsafe {
        libc::sync();
        if libc::getpid() == 1 {
            libc::reboot(how);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mount_is_there_by_its_unique_id_and_one_never_made_is_not() {
        let root = top(Path::new("/")).expect("the root's mount has a unique id");
        assert!(there(root).expect("statmount answers"));
        assert!(!there(u64::MAX - 1).expect("statmount answers"));
    }

    fn superblock(blocks: u64, log: u32, wide: bool) -> Vec<u8> {
        let mut superblock = vec![0u8; SUPERBLOCK];
        superblock[0x38..0x3a].copy_from_slice(&[0x53, 0xef]);
        superblock[0x18..0x1c].copy_from_slice(&log.to_le_bytes());
        superblock[0x04..0x08].copy_from_slice(&((blocks & 0xffff_ffff) as u32).to_le_bytes());
        if wide {
            superblock[0x60..0x64].copy_from_slice(&0x80u32.to_le_bytes());
            superblock[0x150..0x154].copy_from_slice(&((blocks >> 32) as u32).to_le_bytes());
        }
        superblock
    }

    #[test]
    fn a_file_system_smaller_than_its_disk_grows_to_fill_it() {
        let four_k = superblock(65_536, 2, true);
        assert_eq!(growth(&four_k, 1 << 30), Some((65_536, 262_144)));
    }

    #[test]
    fn a_file_system_that_fills_its_disk_does_not_grow() {
        let four_k = superblock(262_144, 2, false);
        assert_eq!(growth(&four_k, 1 << 30), None);
    }

    #[test]
    fn what_is_not_ext4_does_not_grow() {
        assert_eq!(growth(&[0u8; SUPERBLOCK], 1 << 30), None);
    }

    #[test]
    fn a_disk_that_cannot_grow_is_told_of_once_until_it_grows_again() {
        let mut failing = Failing::default();
        assert!(failing.first("data"));
        assert!(!failing.first("data"));
        assert!(failing.first("boot"));
        failing.over("data");
        assert!(failing.first("data"));
        failing.keep(&[Mounted::boot()]);
        assert!(failing.first("data"));
        assert!(!failing.first("boot"));
    }

    #[test]
    fn a_disk_is_named_by_what_is_on_it() {
        let mut start = vec![0u8; 65_600 + 64];
        assert_eq!(Kind::of(&start), None);
        start[1080..1082].copy_from_slice(&[0x53, 0xef]);
        assert_eq!(Kind::of(&start), Some(Kind::Ext4));
    }
}

#[cfg(test)]
mod dev {
    use super::*;

    #[test]
    fn dev_gets_the_links_every_container_runtime_makes() {
        let dev = tempfile::tempdir().unwrap();
        std::fs::write(dev.path().join("ptmx"), b"").unwrap();
        links(dev.path());
        for (name, target) in [
            ("fd", "/proc/self/fd"),
            ("stdin", "/proc/self/fd/0"),
            ("stdout", "/proc/self/fd/1"),
            ("stderr", "/proc/self/fd/2"),
        ] {
            assert_eq!(
                std::fs::read_link(dev.path().join(name)).unwrap(),
                Path::new(target)
            );
        }
        assert!(
            dev.path()
                .join("ptmx")
                .symlink_metadata()
                .unwrap()
                .is_file()
        );
        links(dev.path());
    }
}
