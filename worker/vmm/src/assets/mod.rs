pub mod erofs;
pub mod look;
pub mod seen;
pub mod shown;
pub mod tree;

use std::fs::OpenOptions;
use std::io;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

pub use erofs::{Addition, Image, Refused, Room, Store, Unwritable};
pub use look::Look;
pub use seen::{SeenName, Unseen};
pub use shown::{Mapping, Outside, Shown, Ungained, Within};
pub use tree::{Meta, Node, Unreadable};

/// Where a vmm keeps the assets it made, gained or was handed, when it is not
/// told: the worker's disk, so that a guest's mapping of them is page cache
/// the host can take back, not memory. Builds before kept them in
/// /run/virtax/assets, tmpfs; the worker carries those over.
pub const CACHE: &str = "/var/lib/virtax/vmm-assets";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assets {
    pub from: Vec<PathBuf>,
}

#[derive(Debug, thiserror::Error)]
pub enum Unmade {
    #[error(transparent)]
    Unreadable(#[from] Unreadable),
    #[error(transparent)]
    Unwritable(#[from] Unwritable),
    #[error("cannot show the assets {path} to the machine")]
    Unmappable {
        path: PathBuf,
        #[source]
        error: io::Error,
    },
    #[error(transparent)]
    Unseen(#[from] Unseen),
    #[error("cannot keep the assets in {path}")]
    Cache {
        path: PathBuf,
        #[source]
        error: io::Error,
    },
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

impl Assets {
    pub fn image(&self, cache: &Path) -> Result<PathBuf, Unmade> {
        Ok(self.made(cache)?.path)
    }

    pub fn shown(&self, cache: &Path) -> Result<Shown, Unmade> {
        let Made { path, name, opened } = self.made(cache)?;
        Shown::new(&path, name, opened).map_err(|error| Unmade::Unmappable { path, error })
    }

    /// The assets of the directories, made once into the cache and found
    /// there again. Their files are read only when their look is not one
    /// whose digest was kept (see [`look`]): a take, a capture or a move
    /// looks at the directories, and reads them only after they changed.
    fn made(&self, cache: &Path) -> Result<Made, Unmade> {
        let look = Look::of(&self.from)?;
        if let Some(made) = look
            .remembered(cache)
            .and_then(|digest| Self::kept_under(cache, &digest))
        {
            return Ok(made);
        }
        let tree = Node::merged(&self.from)?;
        let digest = hex(&tree.digest()?);
        if let Ok(again) = Look::of(&self.from) {
            look.remember(&again, cache, &digest);
        }
        if let Some(made) = Self::kept_under(cache, &digest) {
            return Ok(made);
        }
        let pointer = cache.join(format!("{digest}.seen"));
        let kept = |error| Unmade::Cache {
            path: cache.to_path_buf(),
            error,
        };
        std::fs::create_dir_all(cache).map_err(kept)?;
        let making = cache.join(format!(".{digest}.{}", std::process::id()));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&making)
            .map_err(kept)?;
        let made = Image::create(&tree, Room::default(), 0, &file)
            .map_err(Unmade::from)
            .and_then(|image| {
                let header = seen::header(&image);
                let read = |at: u64, into: &mut [u8]| {
                    use std::os::unix::fs::FileExt;
                    file.read_exact_at(into, at)
                };
                Ok(seen::write(cache, &header, image.bytes(), &read)?)
            });
        let _ = std::fs::remove_file(&making);
        let (name, path) = made?;
        let pointing = cache.join(format!(".{digest}.seen.{}", std::process::id()));
        std::fs::write(&pointing, name.as_str())
            .and_then(|()| std::fs::rename(&pointing, &pointer))
            .map_err(kept)?;
        let opened = seen::open(&path)?;
        tracing::info!(assets = %name, bytes = opened.image.bytes(), "the assets are made");
        Ok(Made { path, name, opened })
    }
}

impl Assets {
    /// The assets made before from files of `digest`, when they are kept
    /// and can be read.
    fn kept_under(cache: &Path, digest: &str) -> Option<Made> {
        let pointer = cache.join(format!("{digest}.seen"));
        let name = std::fs::read_to_string(&pointer)
            .ok()?
            .trim()
            .parse::<SeenName>()
            .ok()?;
        let path = seen::kept(cache, &name);
        match seen::open(&path) {
            Ok(opened) => {
                tracing::debug!(assets = %name, "the assets are already made");
                Some(Made { path, name, opened })
            }
            Err(error) => {
                tracing::warn!(assets = %name, error = %anyhow::Error::from(error), "the assets made before cannot be read; they are made again");
                None
            }
        }
    }
}

struct Made {
    path: PathBuf,
    name: SeenName,
    opened: seen::Opened,
}

#[cfg(test)]
mod tests;
