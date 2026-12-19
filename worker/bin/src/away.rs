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
}

impl Remade {
    pub fn said(self) -> &'static str {
        match self {
            Self::Missing => "no file was at its path",
            Self::OtherSize => "the file at its path was of another size",
            Self::Unwritten => "the file at its path had extents not written yet",
            Self::Unknown => "the file system does not say whether its extents are written",
        }
    }
}

/// The file systems that keep their files in memory, by their statfs type: a
/// file on one is memory itself, and the module's bound on the file's pages in
/// the page cache is spent by the file alone, so nothing is ever put away.
const IN_MEMORY: [(u64, &str); 2] = [(0x0102_1994, "tmpfs"), (0x8584_58f6, "ramfs")];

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
    let started = std::time::Instant::now();
    made(file, size)?;
    written(file, size)?;
    Ok(Prepared::Made {
        why,
        took: started.elapsed(),
    })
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

/// Whether every extent of the first `size` bytes of `file` is written:
/// None when the file system does not say (no FIEMAP).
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
        if last.flags & FIEMAP_EXTENT_LAST != 0 {
            return Some(last.logical + last.length >= size);
        }
        start = last.logical + last.length;
    }
    Some(true)
}

fn made(file: &Path, size: u64) -> anyhow::Result<()> {
    if let Some(directory) = file.parent() {
        std::fs::create_dir_all(directory)?;
    }
    let made = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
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
fn written(file: &Path, size: u64) -> anyhow::Result<()> {
    use std::os::unix::fs::{FileExt, OpenOptionsExt};
    let direct = OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_DIRECT)
        .open(file);
    let writing = match direct {
        Ok(opened) => opened,
        Err(_) => OpenOptions::new()
            .write(true)
            .open(file)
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
            tracing::info!(file = %file.display(), written = at, size, took_s = started.elapsed().as_secs(), "the file to put memory away in is being written once");
        }
    }
    if whole < size {
        let tail = OpenOptions::new().write(true).open(file)?;
        let length = usize::try_from(size - whole)?;
        tail.write_all_at(&zeros[..length], whole)?;
        tail.sync_data()?;
    }
    writing
        .sync_data()
        .with_context(|| format!("{} cannot be synced", file.display()))?;
    Ok(())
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

pub fn settle(put_away: &PutAway, memory: u64) -> anyhow::Result<()> {
    refuse_in_memory(&put_away.file)?;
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
    let keep = keep(put_away, memory);
    let keeping = control
        .put_away(
            Some(&HostFile::from(put_away.file.clone())),
            Some(Bytes(keep)),
        )
        .map_err(|error| anyhow::anyhow!("the host module does not put memory away: {error}"))?;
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
    fn tmpfs_and_ramfs_are_told_by_their_type_and_no_other_is() {
        assert_eq!(memory_file_system(0x0102_1994), Some("tmpfs"));
        assert_eq!(memory_file_system(0x8584_58f6), Some("ramfs"));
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

    #[test]
    fn every_start_refuses_a_file_on_a_tmpfs_before_the_module_is_opened_or_told() {
        let Some(shm) = on_tmpfs() else { return };
        let put_away = PutAway {
            file: shm.path().join("away/memory"),
            size: virtax_cluster::configuration::Size(1 << 20),
            keep: None,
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
