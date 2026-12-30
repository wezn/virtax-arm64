use std::fmt;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};

use prost::Message;
use sha2::{Digest, Sha256};

use super::erofs::{BadPlan, Image};
use crate::proto::saved::Plan;

const MAGIC: &[u8; 8] = b"virtax-a";
pub(super) const VERSION: u32 = 1;
const FIXED: u64 = 20;
pub(super) const PAGE: u64 = 4096;
const CHUNK: usize = 1 << 20;
const MOST_PLAN: u64 = 64 << 20;

pub const SEEN: &str = "seen";

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SeenName(String);

#[derive(Debug, thiserror::Error)]
#[error("{0:?} does not name assets")]
pub struct NotAName(pub String);

impl FromStr for SeenName {
    type Err = NotAName;

    fn from_str(name: &str) -> Result<Self, NotAName> {
        let fits = name.len() == 64
            && name
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
        if fits {
            Ok(Self(name.to_owned()))
        } else {
            Err(NotAName(name.to_owned()))
        }
    }
}

impl SeenName {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SeenName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Unseen {
    #[error("cannot read the assets in {path}")]
    Read {
        path: PathBuf,
        #[source]
        error: io::Error,
    },
    #[error("{0} holds no assets a vmm wrote")]
    Foreign(PathBuf),
    #[error("{path} holds assets in version {version}, and this vmm reads only version {VERSION}")]
    Version { path: PathBuf, version: u32 },
    #[error("{path} holds damaged assets: {why}")]
    Damaged { path: PathBuf, why: String },
    #[error("{path} holds the assets {found}, not {wanted}")]
    Other {
        path: PathBuf,
        wanted: SeenName,
        found: SeenName,
    },
    #[error("cannot keep the assets in {path}")]
    Write {
        path: PathBuf,
        #[source]
        error: io::Error,
    },
}

pub struct Opened {
    pub file: File,
    pub image: Image,
    pub at: u64,
}

pub fn header(image: &Image) -> Vec<u8> {
    let plan = image.planned_as().encode_to_vec();
    let mut header = Vec::with_capacity(FIXED as usize + plan.len());
    header.extend_from_slice(MAGIC);
    header.extend_from_slice(&VERSION.to_le_bytes());
    header.extend_from_slice(&(plan.len() as u64).to_le_bytes());
    header.extend_from_slice(&plan);
    header.resize(header.len().next_multiple_of(PAGE as usize), 0);
    header
}

pub fn open(path: &Path) -> Result<Opened, Unseen> {
    let read = |error| Unseen::Read {
        path: path.to_path_buf(),
        error,
    };
    let damaged = |why: String| Unseen::Damaged {
        path: path.to_path_buf(),
        why,
    };
    let file = File::open(path).map_err(read)?;
    let mut fixed = [0u8; FIXED as usize];
    file.read_exact_at(&mut fixed, 0)
        .map_err(|_| Unseen::Foreign(path.to_path_buf()))?;
    if &fixed[..8] != MAGIC {
        return Err(Unseen::Foreign(path.to_path_buf()));
    }
    let version = u32::from_le_bytes(fixed[8..12].try_into().expect("four bytes"));
    if version != VERSION {
        return Err(Unseen::Version {
            path: path.to_path_buf(),
            version,
        });
    }
    let length = u64::from_le_bytes(fixed[12..20].try_into().expect("eight bytes"));
    if length > MOST_PLAN {
        return Err(damaged(format!("its plan says it is {length} bytes")));
    }
    let mut plan = vec![0; length as usize];
    file.read_exact_at(&mut plan, FIXED).map_err(read)?;
    let plan = Plan::decode(plan.as_slice()).map_err(|error| damaged(error.to_string()))?;
    let image = Image::from_plan(plan).map_err(|BadPlan(why)| damaged(why.to_owned()))?;
    let at = (FIXED + length).next_multiple_of(PAGE);
    let size = file.metadata().map_err(read)?.len();
    if size != at + image.bytes() {
        return Err(damaged(format!(
            "it is {size} bytes, not the {} its plan needs",
            at + image.bytes()
        )));
    }
    // Found again: said used, for the worker's sweep, by its modification
    // time, which no read moves and no mount option (noatime, relatime)
    // leaves out. Nothing else reads it: the image is named by what it holds.
    if let Err(error) =
        file.set_times(std::fs::FileTimes::new().set_modified(std::time::SystemTime::now()))
    {
        tracing::debug!(file = %path.display(), %error, "the assets found again are not said used");
    }
    Ok(Opened { file, image, at })
}

pub fn name_of(file: &File, path: &Path) -> Result<SeenName, Unseen> {
    let size = file
        .metadata()
        .map_err(|error| Unseen::Read {
            path: path.to_path_buf(),
            error,
        })?
        .len();
    let mut hash = Sha256::new();
    let mut chunk = vec![0; CHUNK];
    let mut at = 0;
    while at < size {
        let length = (size - at).min(CHUNK as u64) as usize;
        file.read_exact_at(&mut chunk[..length], at)
            .map_err(|error| Unseen::Read {
                path: path.to_path_buf(),
                error,
            })?;
        hash.update(&chunk[..length]);
        at += length as u64;
    }
    Ok(SeenName(super::hex(&hash.finalize())))
}

pub fn opened_as(path: &Path, wanted: &SeenName) -> Result<Opened, Unseen> {
    let opened = open(path)?;
    let found = name_of(&opened.file, path)?;
    if found != *wanted {
        return Err(Unseen::Other {
            path: path.to_path_buf(),
            wanted: wanted.clone(),
            found,
        });
    }
    Ok(opened)
}

/// The files under `directory` some process here maps, as /proc/*/maps
/// says. The kernel prints a mapping's path with every link in it resolved,
/// so `directory` is resolved too before the two are compared: a cache
/// reached through a link (a directory moved to another disk and linked
/// back) is found mapped as well.
pub fn mapped_under(directory: &Path) -> std::collections::BTreeSet<PathBuf> {
    let directory = std::fs::canonicalize(directory).unwrap_or_else(|_| directory.to_path_buf());
    let mut mapped = std::collections::BTreeSet::new();
    let Ok(processes) = std::fs::read_dir("/proc") else {
        return mapped;
    };
    for process in processes.filter_map(Result::ok) {
        if !process
            .file_name()
            .to_str()
            .is_some_and(|name| name.bytes().all(|byte| byte.is_ascii_digit()))
        {
            continue;
        }
        let Ok(maps) = std::fs::read_to_string(process.path().join("maps")) else {
            continue;
        };
        for line in maps.lines() {
            let Some(at) = line.find('/') else {
                continue;
            };
            let path = Path::new(line[at..].trim_end_matches(" (deleted)"));
            if path.starts_with(&directory) {
                mapped.insert(path.to_path_buf());
            }
        }
    }
    mapped
}

pub fn kept(cache: &Path, name: &SeenName) -> PathBuf {
    cache.join(SEEN).join(format!("{name}.assets"))
}

static MAKING: AtomicU64 = AtomicU64::new(0);

/// Writes `header` and then the image that `read` gives, `bytes` long, as
/// one file under `cache`, named by what it holds. Blocks of zeros are left
/// as holes.
pub fn write(
    cache: &Path,
    header: &[u8],
    bytes: u64,
    read: &dyn Fn(u64, &mut [u8]) -> io::Result<()>,
) -> Result<(SeenName, PathBuf), Unseen> {
    let directory = cache.join(SEEN);
    let kept_in = |error| Unseen::Write {
        path: directory.clone(),
        error,
    };
    std::fs::create_dir_all(&directory).map_err(kept_in)?;
    let making = directory.join(format!(
        ".{}.{}",
        std::process::id(),
        MAKING.fetch_add(1, Ordering::Relaxed)
    ));
    let written = (|| {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o444)
            .open(&making)?;
        let mut hash = Sha256::new();
        hash.update(header);
        file.write_all_at(header, 0)?;
        let start = header.len() as u64;
        let mut chunk = vec![0; CHUNK];
        let mut at = 0;
        while at < bytes {
            let length = (bytes - at).min(CHUNK as u64) as usize;
            read(at, &mut chunk[..length])?;
            hash.update(&chunk[..length]);
            for (index, block) in chunk[..length].chunks(PAGE as usize).enumerate() {
                if block.iter().any(|byte| *byte != 0) {
                    file.write_all_at(block, start + at + (index as u64) * PAGE)?;
                }
            }
            at += length as u64;
        }
        file.set_len(start + bytes)?;
        file.sync_all()?;
        Ok(SeenName(super::hex(&hash.finalize())))
    })();
    let name = match written {
        Ok(name) => name,
        Err(error) => {
            let _ = std::fs::remove_file(&making);
            return Err(kept_in(error));
        }
    };
    let path = kept(cache, &name);
    if path.exists() {
        let _ = std::fs::remove_file(&making);
    } else {
        std::fs::rename(&making, &path).map_err(kept_in)?;
    }
    Ok((name, path))
}

#[cfg(test)]
pub(crate) fn plain(path: &Path) -> Vec<u8> {
    let opened = open(path).expect("the assets open");
    let mut bytes = vec![0; opened.image.bytes() as usize];
    opened
        .file
        .read_exact_at(&mut bytes, opened.at)
        .expect("the image reads");
    bytes
}
