//! Local block storage. A game worker can copy a one-sector ticket instead of
//! duplicating a multi-GiB boot image for each player. Only the host CLI can
//! select an image. No path is ever taken from the machine or its disk.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::sync::Mutex;

use vm_memory::mmap::MmapRegion;
use vm_memory::{FileOffset, VolatileMemory, VolatileSlice};

use super::{Direction, SECTOR, Status};
use crate::vm::bus::lock;

pub(super) enum Disk {
    File(File),
    // One mapping per device, shared by its queues. Device reset and pause
    // preserve writes. Releasing the device drops all its private pages.
    Private(Mutex<MmapRegion>),
}

impl Disk {
    pub(super) fn open(name: &str, file: File, base: Option<&Path>) -> io::Result<Self> {
        let Some(path) = base.filter(|_| name == "boot") else {
            return Ok(Self::File(file));
        };
        let ticket = file.metadata()?;
        if !path.is_absolute() || !ticket.is_file() || ticket.len() != SECTOR {
            return Err(io::Error::other("expected a private game boot ticket"));
        }
        let source = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let meta = source.metadata()?;
        if !meta.is_file()
            || meta.mode() & 0o777 != 0o400
            || meta.uid() != ticket.uid()
            || meta.len() < SECTOR
            || meta.len() % SECTOR != 0
            || meta.len() > 64 << 30
        {
            return Err(io::Error::other("expected a read-only game template"));
        }
        // Rebuilding atomically replaces the image. Never attach a newer
        // runtime to a worker still using the previous configuration.
        let stamp = format!(
            "VIRTAX-GAMECAST-1\n{}:{}:{}:{}:{}\n",
            meta.dev(),
            meta.ino(),
            meta.len(),
            meta.mtime(),
            meta.mtime_nsec()
        );
        let mut bytes = [0; SECTOR as usize];
        file.read_exact_at(&mut bytes, 0)?;
        if !bytes.starts_with(stamp.as_bytes()) || bytes[stamp.len()..].iter().any(|&b| b != 0) {
            return Err(io::Error::other(
                "game template does not match the boot ticket",
            ));
        }
        let mapping = MmapRegion::build(
            Some(FileOffset::new(source, 0)),
            usize::try_from(meta.len()).map_err(io::Error::other)?,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_NORESERVE,
        )
        .map_err(io::Error::other)?;
        Ok(Self::Private(Mutex::new(mapping)))
    }

    pub(super) fn len(&self) -> io::Result<u64> {
        match self {
            Self::File(file) => Ok(file.metadata()?.len()),
            Self::Private(pages) => Ok(lock(pages).len() as u64),
        }
    }

    pub(super) fn sync_data(&self) -> io::Result<()> {
        match self {
            Self::File(file) => file.sync_data(),
            // Each write has already reached the VM's volatile disk.
            Self::Private(_) => Ok(()),
        }
    }

    pub(super) fn transfer(
        &self,
        position: u64,
        slice: VolatileSlice<'_>,
        direction: Direction,
    ) -> Result<usize, Status> {
        match self {
            Self::File(file) => {
                let guard = slice.ptr_guard_mut();
                let pointer = guard.as_ptr();
                let offset = libc::off_t::try_from(position).map_err(|_| Status::Failed)?;
                // SAFETY: the guard keeps slice.len() bytes of guest memory
                // mapped for the duration of this synchronous request.
                let moved = unsafe {
                    match direction {
                        Direction::In => {
                            libc::pread(file.as_raw_fd(), pointer.cast(), slice.len(), offset)
                        }
                        Direction::Out => {
                            libc::pwrite(file.as_raw_fd(), pointer.cast(), slice.len(), offset)
                        }
                    }
                };
                usize::try_from(moved).map_err(|_| Status::Failed)
            }
            Self::Private(pages) => {
                let start = usize::try_from(position).map_err(|_| Status::Failed)?;
                let len = slice.len();
                let pages = lock(pages);
                let disk = pages.get_slice(start, len).map_err(|_| Status::Failed)?;
                match direction {
                    Direction::In => disk.copy_to_volatile_slice(slice),
                    Direction::Out => slice.copy_to_volatile_slice(disk),
                }
                Ok(len)
            }
        }
    }
}
