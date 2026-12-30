use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::ffi::OsString;
use std::fs::{File, Metadata};
use std::io::{self, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

/// How the digest of a tree is made: a build that makes it otherwise names
/// another scheme, and finds nothing an older one kept under its own.
pub const SCHEME: &[u8] = b"virtax assets erofs 1";

#[cfg(test)]
thread_local! {
    /// How many files this thread's digests read.
    pub static READ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Meta {
    pub permissions: u16,
    pub uid: u32,
    pub gid: u32,
    pub mtime: i64,
    pub nsec: u32,
}

impl Meta {
    /// What of a file's metadata the assets keep: its permissions alone. Its
    /// times and owner are the same for every file, so that the same contents
    /// make the same assets, under the same name, on every worker, however and
    /// whenever the files came there.
    pub fn of(metadata: &Metadata) -> Self {
        Self {
            permissions: (metadata.mode() & 0o7777) as u16,
            uid: 0,
            gid: 0,
            mtime: 0,
            nsec: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Special {
    Character,
    Block,
    Fifo,
    Socket,
}

impl std::fmt::Display for Special {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Character => "a character device",
            Self::Block => "a block device",
            Self::Fifo => "a fifo",
            Self::Socket => "a socket",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Content {
    Regular { source: PathBuf, size: u64 },
    Directory(BTreeMap<OsString, Node>),
    Symlink(OsString),
    Special(Special, u64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    pub meta: Meta,
    pub content: Content,
}

#[derive(Debug, thiserror::Error)]
pub enum Unreadable {
    #[error("the assets name no directory")]
    Empty,
    #[error("{0} is not a directory")]
    NotADirectory(PathBuf),
    #[error("cannot read {path}")]
    Io {
        path: PathBuf,
        #[source]
        error: io::Error,
    },
}

pub fn io(path: &Path) -> impl FnOnce(io::Error) -> Unreadable + '_ {
    move |error| Unreadable::Io {
        path: path.to_path_buf(),
        error,
    }
}

impl Node {
    pub fn merged(directories: &[PathBuf]) -> Result<Self, Unreadable> {
        let mut merged: Option<Node> = None;
        for directory in directories {
            let metadata = std::fs::metadata(directory).map_err(io(directory))?;
            if !metadata.is_dir() {
                return Err(Unreadable::NotADirectory(directory.clone()));
            }
            let node = Self::read(directory, &metadata)?;
            match merged.as_mut() {
                Some(into) => into.merge(node),
                None => merged = Some(node),
            }
        }
        merged.ok_or(Unreadable::Empty)
    }

    pub fn at(path: &Path) -> Result<Self, Unreadable> {
        let metadata = std::fs::metadata(path).map_err(io(path))?;
        Self::read(path, &metadata)
    }

    fn read(path: &Path, metadata: &Metadata) -> Result<Self, Unreadable> {
        let meta = Meta::of(metadata);
        let kind = metadata.file_type();
        let content = if kind.is_dir() {
            let mut children = BTreeMap::new();
            for entry in std::fs::read_dir(path).map_err(io(path))? {
                let entry = entry.map_err(io(path))?;
                let child = entry.path();
                let metadata = std::fs::symlink_metadata(&child).map_err(io(&child))?;
                children.insert(entry.file_name(), Self::read(&child, &metadata)?);
            }
            Content::Directory(children)
        } else if kind.is_symlink() {
            Content::Symlink(std::fs::read_link(path).map_err(io(path))?.into_os_string())
        } else if kind.is_char_device() {
            Content::Special(Special::Character, metadata.rdev())
        } else if kind.is_block_device() {
            Content::Special(Special::Block, metadata.rdev())
        } else if kind.is_fifo() {
            Content::Special(Special::Fifo, 0)
        } else if kind.is_socket() {
            Content::Special(Special::Socket, 0)
        } else {
            Content::Regular {
                source: path.to_path_buf(),
                size: metadata.len(),
            }
        };
        Ok(Self { meta, content })
    }

    fn merge(&mut self, from: Node) {
        let Node { meta, content } = from;
        self.meta = meta;
        match (&mut self.content, content) {
            (Content::Directory(mine), Content::Directory(theirs)) => {
                for (name, node) in theirs {
                    match mine.entry(name) {
                        Entry::Vacant(vacant) => {
                            vacant.insert(node);
                        }
                        Entry::Occupied(occupied) => occupied.into_mut().merge(node),
                    }
                }
            }
            (slot, content) => *slot = content,
        }
    }

    pub fn digest(&self) -> Result<[u8; 32], Unreadable> {
        let mut hash = Sha256::new();
        hash.update(SCHEME);
        self.feed(&mut hash)?;
        Ok(hash.finalize().into())
    }

    fn feed(&self, hash: &mut Sha256) -> Result<(), Unreadable> {
        let Meta {
            permissions,
            uid,
            gid,
            mtime,
            nsec,
        } = self.meta;
        hash.update(permissions.to_le_bytes());
        hash.update(uid.to_le_bytes());
        hash.update(gid.to_le_bytes());
        hash.update(mtime.to_le_bytes());
        hash.update(nsec.to_le_bytes());
        match &self.content {
            Content::Regular { source, size } => {
                #[cfg(test)]
                READ.with(|read| read.set(read.get() + 1));
                hash.update([0]);
                hash.update(size.to_le_bytes());
                let mut file = File::open(source).map_err(io(source))?;
                let mut buffer = vec![0; 1 << 16];
                loop {
                    let read = file.read(&mut buffer).map_err(io(source))?;
                    if read == 0 {
                        break;
                    }
                    hash.update(&buffer[..read]);
                }
            }
            Content::Directory(children) => {
                hash.update([1]);
                hash.update((children.len() as u64).to_le_bytes());
                for (name, child) in children {
                    hash.update((name.len() as u64).to_le_bytes());
                    hash.update(name.as_bytes());
                    child.feed(hash)?;
                }
            }
            Content::Symlink(target) => {
                hash.update([2]);
                hash.update((target.len() as u64).to_le_bytes());
                hash.update(target.as_bytes());
            }
            Content::Special(special, rdev) => {
                hash.update([3, *special as u8]);
                hash.update(rdev.to_le_bytes());
            }
        }
        Ok(())
    }
}
