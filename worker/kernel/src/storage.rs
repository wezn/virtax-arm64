use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use virtax_machine::Bytes;

use crate::abi::{self, Plain};
use crate::failures::{NoSuchLayer, NotShared, OutgoingFailure, unknown};
use crate::names::MemoryLayerName;
use crate::pages::{Pages, counted, listed};
use crate::{STORAGE, open_device};

pub struct Storage {
    device: PathBuf,
}

impl Storage {
    pub fn open() -> io::Result<Self> {
        Self::open_at(Path::new(STORAGE))
    }

    pub fn open_at(device: &Path) -> io::Result<Self> {
        open_device(device)?;
        Ok(Self {
            device: device.to_path_buf(),
        })
    }

    fn bind(
        &self,
        layer: &MemoryLayerName,
        how: unsafe fn(i32, *mut abi::Open) -> nix::Result<i32>,
    ) -> io::Result<(File, Box<abi::Open>)> {
        let file = open_device(&self.device)?;
        let mut argument = abi::Open::zeroed();
        argument.layer = layer.encode();
        // SAFETY: how is one of the storage device's open ioctls, which take this struct; it lives through the call.
        unsafe { how(file.as_raw_fd(), &mut *argument) }?;
        Ok((file, argument))
    }

    pub fn outgoing(
        &self,
        layer: &MemoryLayerName,
    ) -> io::Result<Result<Outgoing, OutgoingFailure>> {
        let (file, argument) = self.bind(layer, abi::outgoing)?;
        let layer = layer.clone();
        Ok(match argument.failure {
            abi::NONE => Ok(Outgoing { file, layer }),
            abi::NO_SUCH_LAYER => Err(OutgoingFailure::NoSuchLayer(NoSuchLayer { layer })),
            abi::NOT_SHARED => Err(OutgoingFailure::NotShared(NotShared { layer })),
            other => return Err(unknown(other)),
        })
    }

    pub fn incoming(&self, layer: &MemoryLayerName) -> io::Result<Result<Incoming, NoSuchLayer>> {
        let (file, argument) = self.bind(layer, abi::incoming)?;
        Ok(match argument.failure {
            abi::NONE => Ok(Incoming {
                file,
                layer: layer.clone(),
                size: Bytes(argument.size),
            }),
            abi::NO_SUCH_LAYER => Err(NoSuchLayer {
                layer: layer.clone(),
            }),
            other => return Err(unknown(other)),
        })
    }
}

pub struct Outgoing {
    file: File,
    layer: MemoryLayerName,
}

impl Outgoing {
    pub fn layer(&self) -> &MemoryLayerName {
        &self.layer
    }

    pub fn pages(&self) -> io::Result<Vec<Pages>> {
        let Ok(runs) = listed(|runs| {
            let mut argument = abi::Runs {
                runs: runs.as_mut_ptr().addr() as u64,
                capacity: runs.len() as u64,
                count: 0,
            };
            // SAFETY: the argument is the struct this ioctl takes and points at runs, which has room for capacity runs; both live through the call.
            let answer = unsafe { abi::pages(self.file.as_raw_fd(), &raw mut argument) };
            counted(answer, argument.count).map(Ok::<u64, std::convert::Infallible>)
        })?;
        Ok(runs)
    }

    pub fn read(&self, from: u64, into: &mut [u8]) -> io::Result<()> {
        self.file.read_exact_at(into, from)
    }
}

pub struct Incoming {
    file: File,
    layer: MemoryLayerName,
    size: Bytes,
}

/// The device's file the layer is written through: for writes of the
/// caller's own (a `pwrite` of exactly what it chooses), as [`Incoming::write`]
/// makes them.
impl std::os::fd::AsFd for Incoming {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        self.file.as_fd()
    }
}

impl Incoming {
    pub fn layer(&self) -> &MemoryLayerName {
        &self.layer
    }

    pub fn size(&self) -> u64 {
        self.size.0
    }

    /// Lays `data` into the layer from byte `from`, waiting for room under
    /// keep as long as the module can make it. Refused for want of room only
    /// when keep is reached and the put-away file is full as well: ENOSPC
    /// ([`io::ErrorKind::StorageFull`]), which waiting alone does not change.
    /// EFBIG for bytes past the layer's end.
    pub fn write(&self, from: u64, data: &[u8]) -> io::Result<()> {
        self.file.write_all_at(data, from)
    }

    pub fn finish(self) -> io::Result<()> {
        // SAFETY: finish takes no argument.
        unsafe { abi::finish(self.file.as_raw_fd()) }?;
        Ok(())
    }
}
