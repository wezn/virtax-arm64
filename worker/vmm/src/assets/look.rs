//! A look at the assets' directories that reads none of their files: each
//! entry's name, kind, permissions, size, device and inode, and its change
//! and modification times to the nanosecond. A file replaced (a new inode)
//! or changed in place (a new change time) gives another look, so the digest
//! of the files' contents found under a look is the digest of the same files
//! while the look stays the same, and is kept beside the assets under it.
//!
//! A change time is as coarse as the kernel's clock tick: a file changed
//! again within the tick of a look could keep its look. So a digest is kept
//! under a look only once the newest change time in it is [`SETTLED`] old,
//! and only when the look taken again after the files were read is the same.
//! The key names how the digest is made and the images' version, so that a
//! build that makes them otherwise never finds what an older one kept.

use std::fs::Metadata;
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};

use super::tree::{Unreadable, io};

/// How old the newest change time in a look must be before a digest is kept under
/// it: well past any kernel's clock tick.
#[cfg(not(test))]
pub const SETTLED: Duration = Duration::from_secs(2);
#[cfg(test)]
pub const SETTLED: Duration = Duration::from_millis(100);

/// Where the digests found under looks are kept, in the assets' cache.
pub const LOOKED: &str = "looked";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Look {
    bytes: Vec<u8>,
    /// The newest change time in it, in nanoseconds since the epoch.
    newest: i128,
}

impl Look {
    pub fn of(directories: &[PathBuf]) -> Result<Self, Unreadable> {
        Self::under(directories, super::tree::SCHEME, super::seen::VERSION)
    }

    /// The look, keyed as a build whose digest is made by `scheme` and whose
    /// seen images are of `version` keys it: what one build kept is never
    /// what another finds.
    fn under(directories: &[PathBuf], scheme: &[u8], version: u32) -> Result<Self, Unreadable> {
        let mut bytes = b"virtax assets look 2".to_vec();
        bytes.extend_from_slice(&(scheme.len() as u64).to_le_bytes());
        bytes.extend_from_slice(scheme);
        bytes.extend_from_slice(&version.to_le_bytes());
        let mut look = Self {
            bytes,
            newest: i128::MIN,
        };
        for directory in directories {
            let metadata = std::fs::metadata(directory).map_err(io(directory))?;
            look.directory(directory, &metadata)?;
        }
        Ok(look)
    }

    fn directory(&mut self, path: &Path, metadata: &Metadata) -> Result<(), Unreadable> {
        self.entry(b"", metadata);
        let mut entries = std::fs::read_dir(path)
            .map_err(io(path))?
            .map(|entry| entry.map(|entry| entry.file_name()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(io(path))?;
        entries.sort();
        self.bytes
            .extend_from_slice(&(entries.len() as u64).to_le_bytes());
        for name in entries {
            let child = path.join(&name);
            let metadata = std::fs::symlink_metadata(&child).map_err(io(&child))?;
            self.entry(name.as_bytes(), &metadata);
            if metadata.is_dir() {
                self.directory(&child, &metadata)?;
            }
        }
        Ok(())
    }

    fn entry(&mut self, name: &[u8], metadata: &Metadata) {
        self.bytes
            .extend_from_slice(&(name.len() as u64).to_le_bytes());
        self.bytes.extend_from_slice(name);
        for word in [
            u64::from(metadata.mode()),
            metadata.size(),
            metadata.dev(),
            metadata.ino(),
            metadata.nlink(),
        ] {
            self.bytes.extend_from_slice(&word.to_le_bytes());
        }
        for (seconds, nanoseconds) in [
            (metadata.mtime(), metadata.mtime_nsec()),
            (metadata.ctime(), metadata.ctime_nsec()),
        ] {
            self.bytes.extend_from_slice(&seconds.to_le_bytes());
            self.bytes.extend_from_slice(&nanoseconds.to_le_bytes());
        }
        // Settled by its change time alone: the kernel sets it, to its own
        // clock, at every change, where a modification time is whatever an
        // archive or a copy set, in the future as well.
        let changed =
            i128::from(metadata.ctime()) * 1_000_000_000 + i128::from(metadata.ctime_nsec());
        self.newest = self.newest.max(changed);
    }

    fn key(&self) -> String {
        super::hex(&Sha256::digest(&self.bytes))
    }

    /// Whether the newest change time in the look is [`SETTLED`] old now.
    fn settled(&self) -> bool {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos());
        let settled = i128::try_from(SETTLED.as_nanos()).unwrap_or(i128::MAX);
        i128::try_from(now).is_ok_and(|now| self.newest <= now - settled)
    }

    /// The digest kept under this look in `cache`, if any.
    pub fn remembered(&self, cache: &Path) -> Option<String> {
        let kept = std::fs::read_to_string(cache.join(LOOKED).join(self.key())).ok()?;
        let digest = kept.trim();
        (digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .then(|| digest.to_owned())
    }

    /// Keeps `digest`, found by reading the files after this look was taken,
    /// under it in `cache`: only when the look is settled and `again`, taken
    /// once the files were read, is the same. Says whether it was kept; a
    /// digest not kept is only found again by reading the files.
    pub fn remember(&self, again: &Self, cache: &Path, digest: &str) -> bool {
        if self != again || !self.settled() {
            return false;
        }
        let directory = cache.join(LOOKED);
        let key = self.key();
        let making = directory.join(format!(".{key}.{}", std::process::id()));
        let kept = std::fs::create_dir_all(&directory)
            .and_then(|()| std::fs::File::create(&making))
            .and_then(|mut file| file.write_all(digest.as_bytes()))
            .and_then(|()| std::fs::rename(&making, directory.join(&key)));
        if let Err(error) = kept {
            let _ = std::fs::remove_file(&making);
            tracing::warn!(%error, "the digest of the assets is not kept under their look; it is found by reading them again");
            return false;
        }
        true
    }
}

#[cfg(test)]
impl Look {
    pub(super) fn under_scheme(directories: &[PathBuf], scheme: &[u8]) -> Result<Self, Unreadable> {
        Self::under(directories, scheme, super::seen::VERSION)
    }
}
