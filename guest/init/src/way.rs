//! The way to a directory inside the machine, walked from its root by
//! descriptor, so that nothing anyone inside the machine puts on the way
//! leads a write elsewhere.

use std::collections::VecDeque;
use std::io;
use std::os::fd::OwnedFd;

use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, openat, readlinkat};
use nix::sys::stat::{Mode, SFlag, fstat, fstatat, mkdirat};

/// How many links one way may follow.
const MOST_LINKS: usize = 40;

/// The mode of a directory made on the way.
const MADE: u32 = 0o755;

/// Whether only root can change what is in the directory: it is root's,
/// neither its group nor anyone else may write to it, and the kernel itself
/// says so: the directory is on a file system the kernel keeps
/// ([`KEPT_BY_THE_KERNEL`]), never one whose owner and mode are whatever a
/// server answers (FUSE, which a user can serve, and NFS, SMB, 9p and their
/// like, which root mounts from a server a user may run).
fn only_root_changes(directory: &OwnedFd) -> io::Result<bool> {
    let seen = fstat(directory)?;
    Ok(seen.st_uid == 0 && seen.st_mode & 0o022 == 0 && kept_by_the_kernel(directory)?)
}

/// Whether the file system `directory` is on is one the kernel keeps, not
/// one a process serves.
fn kept_by_the_kernel(directory: &OwnedFd) -> io::Result<bool> {
    // SAFETY: fstatfs writes into a zeroed statfs that lives across the call.
    let mut seen: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: fstatfs with an open descriptor and an out struct of the right type.
    if unsafe { libc::fstatfs(std::os::fd::AsRawFd::as_raw_fd(directory), &raw mut seen) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(of_the_kernel(seen.f_type))
}

/// The file systems the kernel keeps, by statfs's f_type: those whose
/// owner and mode the kernel itself holds or reads from a local disk. They
/// are the machine's own disks, what init mounts for it, every local disk
/// kind a person may mount inside it, and the kernel's own file systems that
/// an init like systemd mounts. Any other, one a server answers for (FUSE,
/// NFS, SMB, 9p, Ceph, AFS and their like) or one not named yet, is not
/// trusted. Which kinds the kernel keeps is all this says: a disk image a
/// person made and root mounts carries whatever owner and mode its maker
/// wrote on it.
pub(crate) const KEPT_BY_THE_KERNEL: [i64; 45] = [
    // The machine's own disks.
    libc::EXT4_SUPER_MAGIC, // ext2, ext3 and ext4
    libc::XFS_SUPER_MAGIC,
    libc::BTRFS_SUPER_MAGIC,
    0xE0F5_E1E2, // EROFS_SUPER_MAGIC_V1
    // What init mounts for the machine.
    libc::TMPFS_MAGIC, // devtmpfs too
    0x8584_58F6,       // RAMFS_MAGIC: the first root, whose tree is the assets
    libc::PROC_SUPER_MAGIC,
    libc::SYSFS_MAGIC,
    libc::DEVPTS_SUPER_MAGIC,
    0x1980_0202, // MQUEUE_MAGIC
    libc::CGROUP2_SUPER_MAGIC,
    // The local disk kinds a person may mount inside the machine.
    libc::OVERLAYFS_SUPER_MAGIC,
    libc::MSDOS_SUPER_MAGIC, // vfat
    0x2011_BAB0,             // EXFAT_SUPER_MAGIC
    libc::ISOFS_SUPER_MAGIC,
    0x1501_3346, // UDF_SUPER_MAGIC
    0x7371_7368, // SQUASHFS_MAGIC
    libc::F2FS_SUPER_MAGIC,
    0x2FC1_2FC1, // ZFS
    0xCA45_1A4E, // BCACHEFS_SUPER_MAGIC
    0x7366_746E, // NTFS (ntfs3)
    0x3434,      // NILFS_SUPER_MAGIC
    0x3153_464A, // JFS_SUPER_MAGIC
    0x482B,      // HFSPLUS_SUPER_MAGIC
    0x5265_4973, // REISERFS_SUPER_MAGIC
    0x137F,      // MINIX_SUPER_MAGIC
    0x138F,      // MINIX_SUPER_MAGIC2
    0x2468,      // MINIX2_SUPER_MAGIC
    0x2478,      // MINIX2_SUPER_MAGIC2
    0x4D5A,      // MINIX3_SUPER_MAGIC
    0x28CD_3D45, // CRAMFS_MAGIC
    0x7275,      // ROMFS_MAGIC
    // The kernel's own file systems an init like systemd mounts.
    0x6462_6720, // DEBUGFS_MAGIC
    0xCAFE_4A11, // BPF_FS_MAGIC
    0x9584_58F6, // HUGETLBFS_MAGIC
    0x4249_4E4D, // BINFMTFS_MAGIC
    0x7472_6163, // TRACEFS_MAGIC
    0x7363_6673, // SECURITYFS_MAGIC
    0x6265_6570, // CONFIGFS_MAGIC
    0x6165_676C, // PSTOREFS_MAGIC
    0xDE5E_81E4, // EFIVARFS_MAGIC
    0x0027_E0EB, // CGROUP_SUPER_MAGIC (v1)
    0x0187,      // AUTOFS_SUPER_MAGIC
    0x6573_5543, // FUSE_CTL_SUPER_MAGIC: the kernel's own, no server's
    0x6E73_6673, // NSFS_MAGIC
];

/// Whether a file system of the type `kind` (statfs's f_type) is kept by the
/// kernel: one of [`KEPT_BY_THE_KERNEL`], never one a server answers for.
pub(crate) fn of_the_kernel(kind: i64) -> bool {
    KEPT_BY_THE_KERNEL.contains(&kind)
}

fn parts(path: &[u8]) -> impl Iterator<Item = Vec<u8>> + '_ {
    path.split(|byte| *byte == b'/')
        .filter(|part| !part.is_empty())
        .map(<[u8]>::to_vec)
}

fn untrusted(way: &[u8], at: &[u8]) -> io::Error {
    io::Error::other(format!(
        "the way to /{} cannot be trusted: {} is a link in a directory someone other than root can change",
        String::from_utf8_lossy(way.strip_prefix(b"/").unwrap_or(way)),
        String::from_utf8_lossy(at),
    ))
}

/// Opens the directory at `path` from `root`, making each one missing on the
/// way (root's, 0755). A link on the way is followed only where it sits in a
/// directory that only root can change; anywhere else the way cannot be
/// trusted and the walk stops. Nothing is ever looked up again by a name
/// once it is open, so a link put on the way after a step changes nothing.
pub(crate) fn directory(root: &OwnedFd, path: &[u8]) -> io::Result<OwnedFd> {
    walk(root, path, true)
}

/// As [`directory`], making nothing: a directory missing on the way is
/// NotFound.
pub(crate) fn existing(root: &OwnedFd, path: &[u8]) -> io::Result<OwnedFd> {
    walk(root, path, false)
}

/// Where `path` is from `root`: the directory that holds it, walked as
/// [`directory`] walks (as [`existing`] when `make` is false), and its name
/// there, for what is done to that name through that directory alone, as a
/// mount made or let go. A link at the name is followed only where it sits
/// in a directory that only root can change, as on the way; with `make`, a
/// directory missing at the name is made. A path that names nothing below
/// the root ("/", or one ending in "." or "..") has no place.
pub(crate) fn place(root: &OwnedFd, path: &[u8], make: bool) -> io::Result<(OwnedFd, Vec<u8>)> {
    let mut now = path.to_vec();
    let mut links = 0;
    loop {
        let mut names: Vec<Vec<u8>> = parts(&now).collect();
        let name = names
            .pop()
            .filter(|name| name != b"." && name != b"..")
            .ok_or_else(|| {
                io::Error::other(format!(
                    "{} names no place below /",
                    String::from_utf8_lossy(path)
                ))
            })?;
        let way = names.join(&b'/');
        let holding = walk(root, &way, make)?;
        let mut at = b"/".to_vec();
        at.extend_from_slice(&way);
        if at.len() > 1 {
            at.push(b'/');
        }
        at.extend_from_slice(&name);
        match fstatat(&holding, name.as_slice(), AtFlags::AT_SYMLINK_NOFOLLOW) {
            Ok(seen)
                if SFlag::from_bits_truncate(seen.st_mode) & SFlag::S_IFMT == SFlag::S_IFLNK =>
            {
                if !only_root_changes(&holding)? {
                    return Err(untrusted(path, &at));
                }
                links += 1;
                if links > MOST_LINKS {
                    return Err(Errno::ELOOP.into());
                }
                let target = readlinkat(&holding, name.as_slice())?;
                let target = std::os::unix::ffi::OsStrExt::as_bytes(target.as_os_str()).to_vec();
                now = match target.first() {
                    Some(b'/') => target,
                    _ => [way, target].join(&b'/'),
                };
            }
            Ok(_) => return Ok((holding, name)),
            Err(Errno::ENOENT) if make => {
                match mkdirat(&holding, name.as_slice(), Mode::from_bits_truncate(MADE)) {
                    Ok(()) => return Ok((holding, name)),
                    Err(Errno::EEXIST) => {}
                    Err(errno) => return Err(errno.into()),
                }
            }
            Err(errno) => return Err(errno.into()),
        }
    }
}

fn walk(root: &OwnedFd, path: &[u8], make: bool) -> io::Result<OwnedFd> {
    let mut walked: Vec<(OwnedFd, Vec<u8>)> = vec![(root.try_clone()?, b"/".to_vec())];
    let mut left: VecDeque<Vec<u8>> = parts(path).collect();
    let mut links = 0;
    while let Some(part) = left.pop_front() {
        match part.as_slice() {
            b"." => continue,
            b".." => {
                if walked.len() > 1 {
                    walked.pop();
                }
                continue;
            }
            _ => {}
        }
        let (here, named) = walked
            .last()
            .map_or((None, Vec::new()), |(fd, named)| (Some(fd), named.clone()));
        let Some(here) = here else {
            return Err(io::Error::from(io::ErrorKind::NotFound));
        };
        let mut at = named;
        if at.last() != Some(&b'/') {
            at.push(b'/');
        }
        at.extend_from_slice(&part);
        let step = || {
            openat(
                here,
                part.as_slice(),
                OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
                Mode::empty(),
            )
        };
        let opened = match step() {
            Err(Errno::ENOENT) if make => {
                match mkdirat(here, part.as_slice(), Mode::from_bits_truncate(MADE)) {
                    Ok(()) | Err(Errno::EEXIST) => step(),
                    Err(errno) => Err(errno),
                }
            }
            opened => opened,
        };
        match opened {
            Ok(next) => walked.push((next, at)),
            Err(Errno::ENOTDIR | Errno::ELOOP) => {
                let target = match readlinkat(here, part.as_slice()) {
                    Ok(target) => target,
                    Err(Errno::EINVAL) => {
                        return Err(io::Error::other(format!(
                            "{} is not a directory",
                            String::from_utf8_lossy(&at)
                        )));
                    }
                    Err(errno) => return Err(errno.into()),
                };
                if !only_root_changes(here)? {
                    return Err(untrusted(path, &at));
                }
                links += 1;
                if links > MOST_LINKS {
                    return Err(Errno::ELOOP.into());
                }
                let target = std::os::unix::ffi::OsStrExt::as_bytes(target.as_os_str()).to_vec();
                if target.first() == Some(&b'/') {
                    walked.truncate(1);
                }
                for part in parts(&target).collect::<Vec<_>>().into_iter().rev() {
                    left.push_front(part);
                }
            }
            Err(errno) => return Err(errno.into()),
        }
    }
    walked
        .pop()
        .map(|(directory, _)| directory)
        .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))
}

#[cfg(test)]
mod tests;
