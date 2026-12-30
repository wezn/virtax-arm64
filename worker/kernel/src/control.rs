use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::path::Path;

use virtax_machine::{Bytes, HostFile};

use crate::abi::{self, Plain};
use crate::failures::{
    CreateFailure, Error, ExportFailure, ForgetFailure, FreezeFailure, InMemory, KeepTooSmall,
    LayerExists, LayerInUse, LayerIncomplete, MergeFailure, NoRoom, NoSuchLayer, NoSuchRegion,
    NotShared, NotTogether, PutAwayFailure, RegionInUse, RemoveFailure, Unencodable, WriteFailure,
    unknown,
};
use crate::names::{MemoryLayerName, MemoryName, RegionName, decoded};
use crate::pages::{Pages, counted, listed};
use crate::region::Region;
use crate::{CONTROL, PAGE, open_device};

fn path(file: &HostFile) -> Result<abi::Path, Unencodable> {
    let bytes = file.as_path().as_os_str().as_encoded_bytes();
    let mut encoded = [0; abi::PATH_SIZE];
    match bytes.len() {
        1..abi::PATH_SIZE if !bytes.contains(&0) => {
            encoded[..bytes.len()].copy_from_slice(bytes);
            Ok(encoded)
        }
        _ => Err(Unencodable::Path(file.clone())),
    }
}

pub struct Control(File);

/// A piece of the pages written since last asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Told {
    pub runs: Vec<Pages>,
    /// The page to go on from when more may follow; none once the whole
    /// region has been gone through.
    pub next: Option<u64>,
}

impl Control {
    pub fn open() -> io::Result<Self> {
        Self::open_at(Path::new(CONTROL))
    }

    pub fn open_at(device: &Path) -> io::Result<Self> {
        open_device(device).map(Self)
    }

    pub fn import(
        &self,
        layer: &MemoryLayerName,
        from: &HostFile,
    ) -> Result<Result<MemoryLayerName, LayerExists>, Error<Unencodable>> {
        let mut argument = abi::Import::zeroed();
        argument.layer = layer.encode();
        argument.from = path(from).map_err(Error::Failed)?;
        // SAFETY: the argument is the struct this ioctl takes, and lives through the call.
        unsafe { abi::import(self.0.as_raw_fd(), &mut *argument) }.map_err(io::Error::from)?;
        Ok(match argument.failure {
            abi::NONE => Ok(layer.clone()),
            abi::LAYER_EXISTS => Err(LayerExists {
                layer: layer.clone(),
            }),
            other => return Err(unknown(other).into()),
        })
    }

    pub fn create(
        &self,
        size: Bytes,
        over: &[MemoryLayerName],
        own: &MemoryLayerName,
    ) -> Result<Result<Region, CreateFailure>, Error<Unencodable>> {
        if over.len() >= abi::MOST_LAYERS {
            return Err(Error::Failed(Unencodable::Deep));
        }
        let mut argument = abi::Create::zeroed();
        argument.size = size.0;
        argument.depth = u32::try_from(over.len()).map_err(|_| Error::Failed(Unencodable::Deep))?;
        for (slot, layer) in argument.over.iter_mut().zip(over) {
            *slot = layer.encode();
        }
        argument.own = own.encode();
        // SAFETY: the argument is the struct this ioctl takes, and lives through the call.
        unsafe { abi::create(self.0.as_raw_fd(), &mut *argument) }.map_err(io::Error::from)?;
        Ok(match argument.failure {
            abi::NONE => Ok(Region::decode(&argument.region)?),
            abi::NO_SUCH_LAYER => Err(CreateFailure::NoSuchLayer(NoSuchLayer {
                layer: MemoryLayerName(decoded(&argument.missing)),
            })),
            abi::LAYER_INCOMPLETE => Err(CreateFailure::LayerIncomplete(LayerIncomplete {
                layer: MemoryLayerName(decoded(&argument.missing)),
            })),
            abi::LAYER_EXISTS => Err(CreateFailure::LayerExists(LayerExists {
                layer: own.clone(),
            })),
            other => return Err(unknown(other).into()),
        })
    }

    pub fn export(
        &self,
        layer: &MemoryLayerName,
        to: &HostFile,
    ) -> Result<Result<MemoryLayerName, ExportFailure>, Error<Unencodable>> {
        let mut argument = abi::Export::zeroed();
        argument.layer = layer.encode();
        argument.to = path(to).map_err(Error::Failed)?;
        // SAFETY: the argument is the struct this ioctl takes, and lives through the call.
        unsafe { abi::export(self.0.as_raw_fd(), &mut *argument) }.map_err(io::Error::from)?;
        let layer = layer.clone();
        Ok(match argument.failure {
            abi::NONE => Ok(layer),
            abi::NOT_SHARED => Err(ExportFailure::NotShared(NotShared { layer })),
            abi::NO_SUCH_LAYER => Err(ExportFailure::NoSuchLayer(NoSuchLayer { layer })),
            other => return Err(unknown(other).into()),
        })
    }

    pub fn map(
        &self,
        region: &RegionName,
        into: &MemoryName,
        at: Bytes,
    ) -> io::Result<Result<RegionName, NoSuchRegion>> {
        let mut argument = abi::Map::zeroed();
        argument.region = region.encode();
        argument.into = into.encode();
        argument.at = at.0;
        // SAFETY: the argument is the struct this ioctl takes, and lives through the call.
        unsafe { abi::map(self.0.as_raw_fd(), &mut *argument) }?;
        Ok(match argument.failure {
            abi::NONE => Ok(region.clone()),
            abi::NO_SUCH_REGION => Err(NoSuchRegion {
                region: region.clone(),
            }),
            other => return Err(unknown(other)),
        })
    }

    pub fn freeze(
        &self,
        region: &RegionName,
        own: &MemoryLayerName,
    ) -> io::Result<Result<Region, FreezeFailure>> {
        let mut argument = abi::Freeze::zeroed();
        argument.region.name = region.encode();
        argument.own = own.encode();
        // SAFETY: the argument is the struct this ioctl takes, and lives through the call.
        unsafe { abi::freeze(self.0.as_raw_fd(), &mut *argument) }?;
        Ok(match argument.failure {
            abi::NONE => Ok(Region::decode(&argument.region)?),
            abi::NO_SUCH_REGION => Err(FreezeFailure::NoSuchRegion(NoSuchRegion {
                region: region.clone(),
            })),
            abi::LAYER_EXISTS => Err(FreezeFailure::LayerExists(LayerExists {
                layer: own.clone(),
            })),
            other => return Err(unknown(other)),
        })
    }

    /// The shared layers `layers`, bottom to top, which lie one on the other
    /// in the chain of `region`, made into one shared layer named `as_` that
    /// takes their place in this region's chain. The machine runs on
    /// meanwhile and sees no change; the layers stay for whatever else has
    /// them under it.
    pub fn merge(
        &self,
        region: &RegionName,
        layers: &[MemoryLayerName],
        as_: &MemoryLayerName,
    ) -> io::Result<Result<Region, MergeFailure>> {
        if layers.is_empty() || layers.len() > abi::MOST_LAYERS {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut argument = abi::Merge::zeroed();
        argument.region.name = region.encode();
        argument.as_ = as_.encode();
        argument.count = u32::try_from(layers.len()).map_err(|_| io::ErrorKind::InvalidInput)?;
        for (into, layer) in argument.layers.iter_mut().zip(layers) {
            *into = layer.encode();
        }
        // SAFETY: the argument is the struct this ioctl takes, and lives through the call.
        unsafe { abi::merge(self.0.as_raw_fd(), &mut *argument) }?;
        Ok(match argument.failure {
            abi::NONE => Ok(Region::decode(&argument.region)?),
            abi::NO_SUCH_REGION => Err(MergeFailure::NoSuchRegion(NoSuchRegion {
                region: region.clone(),
            })),
            abi::NO_SUCH_LAYER => Err(MergeFailure::NoSuchLayer(NoSuchLayer {
                layer: MemoryLayerName(decoded(&argument.missing)),
            })),
            abi::LAYER_EXISTS => Err(MergeFailure::LayerExists(LayerExists {
                layer: as_.clone(),
            })),
            abi::NOT_TOGETHER => Err(MergeFailure::NotTogether(NotTogether {
                region: region.clone(),
            })),
            other => return Err(unknown(other)),
        })
    }

    /// Every page of the region written since this was last asked, as runs;
    /// asking marks them unwritten again. The pages are told in pieces of
    /// at most [`Control::written_at_most`]'s runs and gathered here.
    ///
    /// An error is fatal to whatever reads the region in rounds: the module
    /// may have taken the marks of pages it could not tell (EFAULT when the
    /// runs could not be copied out), and nothing tells those pages again,
    /// so a move must start over from a freeze rather than ask again.
    pub fn written(
        &self,
        region: &RegionName,
        size: Bytes,
    ) -> io::Result<Result<Vec<Pages>, NoSuchRegion>> {
        let most = usize::try_from(size.0.div_ceil(PAGE).div_ceil(2) + 1)
            .map_err(|_| io::ErrorKind::InvalidInput)?
            .clamp(1, 1 << 16);
        let mut all = Vec::new();
        let mut from = 0;
        loop {
            let told = match self.written_at_most(region, from, most)? {
                Ok(told) => told,
                Err(missing) => return Ok(Err(missing)),
            };
            all.extend(told.runs);
            match told.next {
                Some(next) => from = next,
                None => return Ok(Ok(all)),
            }
        }
    }

    /// At most `most` runs of the pages written since this was last asked,
    /// from page `from` on, and the page to go on from when more may follow:
    /// the rest is left for the next call, so a round can be cut in pieces.
    /// When `next` is given, the marks not told were put back, and the round
    /// goes on by asking again from it. Every page told is write-protected
    /// and its mapping cleaned before this answers, so a write after the
    /// answer is told by a later call. An error is fatal to the round, as
    /// for [`Control::written`].
    pub fn written_at_most(
        &self,
        region: &RegionName,
        from: u64,
        most: usize,
    ) -> io::Result<Result<Told, NoSuchRegion>> {
        let capacity = most.max(1);
        let mut runs: Vec<abi::Pages> = Vec::with_capacity(capacity);
        let mut argument = abi::Written::zeroed();
        argument.region = region.encode();
        argument.runs = runs.as_mut_ptr().addr() as u64;
        argument.capacity = capacity as u64;
        argument.from = from;
        // SAFETY: the argument is the struct this ioctl takes and points at runs, which has room for capacity runs; both live through the call.
        unsafe { abi::written(self.0.as_raw_fd(), &mut *argument) }?;
        match argument.failure {
            abi::NONE => {}
            abi::NO_SUCH_REGION => {
                return Ok(Err(NoSuchRegion {
                    region: region.clone(),
                }));
            }
            other => return Err(unknown(other)),
        }
        let count = usize::try_from(argument.count).map_err(|_| io::ErrorKind::InvalidData)?;
        if count > capacity {
            return Err(io::ErrorKind::InvalidData.into());
        }
        // SAFETY: the module wrote the first count runs, which fit in the capacity, and any bytes make a run.
        unsafe { runs.set_len(count) };
        let next = (argument.next != u64::MAX).then_some(argument.next);
        Ok(Ok(Told {
            runs: runs.iter().map(Pages::decode).collect(),
            next,
        }))
    }

    /// The pages of `pages` as the region's machine sees them at this
    /// instant, whichever layer holds each, read without its vmm: each page
    /// is copied to its place in `into`, which is as large as `pages`, and
    /// the runs that are all zeros are only named, in the answer, and left
    /// as they were in `into`. The machine may go on writing meanwhile: ask
    /// [`Control::written`] for the pages before reading them, and a page it
    /// writes during the read is told again next time.
    pub fn read(
        &self,
        region: &RegionName,
        pages: Pages,
        into: &mut [u8],
    ) -> io::Result<Result<Vec<Pages>, NoSuchRegion>> {
        if !pages.from.0.is_multiple_of(PAGE)
            || !pages.size.0.is_multiple_of(PAGE)
            || into.len() as u64 != pages.size.0
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut zeros = vec![
            abi::Pages::default();
            usize::try_from(pages.size.0 / PAGE / 2 + 1)
                .map_err(|_| io::ErrorKind::InvalidInput)?
        ];
        let mut argument = abi::Read::zeroed();
        argument.region = region.encode();
        argument.from = pages.from.0;
        argument.size = pages.size.0;
        argument.buffer = into.as_mut_ptr().addr() as u64;
        argument.zeros = zeros.as_mut_ptr().addr() as u64;
        argument.capacity = zeros.len() as u64;
        // SAFETY: the argument is the struct this ioctl takes; it points at into, which has room for the pages, and at zeros, which has room for capacity runs; all live through the call.
        unsafe { abi::read(self.0.as_raw_fd(), &mut *argument) }?;
        match argument.failure {
            abi::NONE => {}
            abi::NO_SUCH_REGION => {
                return Ok(Err(NoSuchRegion {
                    region: region.clone(),
                }));
            }
            other => return Err(unknown(other)),
        }
        zeros.truncate(usize::try_from(argument.count).map_err(|_| io::ErrorKind::InvalidData)?);
        Ok(Ok(zeros.iter().map(Pages::decode).collect()))
    }

    /// Puts `bytes` into the region's own layer from `from` on, in place of
    /// whatever it had there, and marks those pages written. Only while no
    /// vmm runs the region's machine: while its memory is taken this is
    /// refused. Several callers may write disjoint runs at once.
    pub fn write(
        &self,
        region: &RegionName,
        from: Bytes,
        bytes: &[u8],
    ) -> io::Result<Result<Bytes, WriteFailure>> {
        if bytes.is_empty() {
            return Ok(Ok(Bytes(0)));
        }
        self.laid(
            region,
            from,
            bytes.len() as u64,
            bytes.as_ptr().addr() as u64,
        )
    }

    /// Makes the run read as zeros from now on, whatever the layers below
    /// the region's own layer hold, as [`Control::write`] does for bytes.
    pub fn write_zeros(
        &self,
        region: &RegionName,
        pages: Pages,
    ) -> io::Result<Result<Bytes, WriteFailure>> {
        self.laid(region, pages.from, pages.size.0, 0)
    }

    fn laid(
        &self,
        region: &RegionName,
        from: Bytes,
        size: u64,
        buffer: u64,
    ) -> io::Result<Result<Bytes, WriteFailure>> {
        if !from.0.is_multiple_of(PAGE) || !size.is_multiple_of(PAGE) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut argument = abi::Write::zeroed();
        argument.region = region.encode();
        argument.from = from.0;
        argument.size = size;
        argument.buffer = buffer;
        // SAFETY: the argument is the struct this ioctl takes; a buffer it points at holds size bytes and lives through the call.
        unsafe { abi::write(self.0.as_raw_fd(), &mut *argument) }?;
        let region = region.clone();
        Ok(match argument.failure {
            abi::NONE => Ok(Bytes(argument.written)),
            abi::NO_SUCH_REGION => Err(WriteFailure::NoSuchRegion(NoSuchRegion { region })),
            abi::REGION_IN_USE => Err(WriteFailure::RegionInUse(RegionInUse { region })),
            abi::NO_ROOM => Err(WriteFailure::NoRoom(NoRoom {
                region,
                laid: Bytes(argument.written),
            })),
            other => return Err(unknown(other)),
        })
    }

    /// Every region the module has, as it tells them (see [`Listed`]); None
    /// from a module that cannot list them (ABI 1 answers ENOTTY). Each call
    /// tells up to 4096 of them under the module's lock; a region made or
    /// removed between two calls may be missed or told twice.
    pub fn regions(&self) -> io::Result<Option<Vec<Listed>>> {
        const AT_ONCE: usize = 4096;
        let mut entries: Vec<abi::Listed> = std::iter::repeat_with(|| *abi::Listed::zeroed())
            .take(AT_ONCE)
            .collect();
        let mut all = Vec::new();
        loop {
            let mut argument = abi::Regions::zeroed();
            argument.entries = entries.as_mut_ptr().addr() as u64;
            argument.capacity = AT_ONCE as u64;
            argument.from = all.len() as u64;
            // SAFETY: the argument is the struct this ioctl takes and points at entries, which has room for capacity entries; both live through the call.
            match unsafe { abi::regions(self.0.as_raw_fd(), &mut *argument) } {
                Err(nix::errno::Errno::ENOTTY) => return Ok(None),
                answer => answer?,
            };
            let count = usize::try_from(argument.count).map_err(|_| io::ErrorKind::InvalidData)?;
            for entry in entries.iter().take(count.min(AT_ONCE)) {
                let memory = decoded(&entry.memory);
                all.push(Listed {
                    region: RegionName(decoded(&entry.region)),
                    own: MemoryLayerName(decoded(&entry.own)),
                    memory: (!memory.is_empty()).then_some(MemoryName(memory)),
                    size: Bytes(entry.size),
                    held: Bytes(entry.held * PAGE),
                    away: Bytes(entry.away * PAGE),
                    taken: entry.taken != 0,
                    mapped: entry.mapped != 0,
                });
            }
            if count == 0 || all.len() as u64 >= argument.total {
                return Ok(Some(all));
            }
        }
    }

    pub fn receive(
        &self,
        layer: &MemoryLayerName,
        size: Bytes,
    ) -> io::Result<Result<MemoryLayerName, LayerExists>> {
        let mut argument = abi::Receive::zeroed();
        argument.layer = layer.encode();
        argument.size = size.0;
        // SAFETY: the argument is the struct this ioctl takes, and lives through the call.
        unsafe { abi::receive(self.0.as_raw_fd(), &mut *argument) }?;
        Ok(match argument.failure {
            abi::NONE => Ok(layer.clone()),
            abi::LAYER_EXISTS => Err(LayerExists {
                layer: layer.clone(),
            }),
            other => return Err(unknown(other)),
        })
    }

    pub fn holds(&self, layer: &MemoryLayerName) -> io::Result<Result<Vec<Pages>, NoSuchLayer>> {
        listed(|runs| {
            let mut argument = abi::Holds::zeroed();
            argument.layer = layer.encode();
            argument.runs = runs.as_mut_ptr().addr() as u64;
            argument.capacity = runs.len() as u64;
            // SAFETY: the argument is the struct this ioctl takes and points at runs, which has room for capacity runs; both live through the call.
            let answer = unsafe { abi::holds(self.0.as_raw_fd(), &mut *argument) };
            let count = counted(answer, argument.count)?;
            match argument.failure {
                abi::NONE => Ok(Ok(count)),
                abi::NO_SUCH_LAYER => Ok(Err(NoSuchLayer {
                    layer: layer.clone(),
                })),
                other => Err(unknown(other)),
            }
        })
    }

    pub fn remove(&self, region: &RegionName) -> io::Result<Result<RegionName, RemoveFailure>> {
        let mut argument = abi::Remove::zeroed();
        argument.region = region.encode();
        // SAFETY: the argument is the struct this ioctl takes, and lives through the call.
        unsafe { abi::remove(self.0.as_raw_fd(), &mut *argument) }?;
        let region = region.clone();
        Ok(match argument.failure {
            abi::NONE => Ok(region),
            abi::NO_SUCH_REGION => Err(RemoveFailure::NoSuchRegion(NoSuchRegion { region })),
            abi::REGION_IN_USE => Err(RemoveFailure::RegionInUse(RegionInUse { region })),
            other => return Err(unknown(other)),
        })
    }

    pub fn forget(
        &self,
        layer: &MemoryLayerName,
    ) -> io::Result<Result<MemoryLayerName, ForgetFailure>> {
        let mut argument = abi::Forget::zeroed();
        argument.layer = layer.encode();
        // SAFETY: the argument is the struct this ioctl takes, and lives through the call.
        unsafe { abi::forget(self.0.as_raw_fd(), &mut *argument) }?;
        let layer = layer.clone();
        Ok(match argument.failure {
            abi::NONE => Ok(layer),
            abi::NO_SUCH_LAYER => Err(ForgetFailure::NoSuchLayer(NoSuchLayer { layer })),
            abi::LAYER_IN_USE => Err(ForgetFailure::LayerInUse(LayerInUse { layer })),
            other => return Err(unknown(other)),
        })
    }

    /// Puts pages away into `into` beyond `keep`, or turns putting away off
    /// (no file); a file on a file system that keeps its files in memory, and
    /// a keep under two pages, are refused, and the put-away is left as it
    /// was.
    pub fn put_away(
        &self,
        into: Option<&HostFile>,
        keep: Option<Bytes>,
    ) -> Result<Result<Keeping, PutAwayFailure>, Error<Unencodable>> {
        let mut argument = abi::PutAway::zeroed();
        if let Some(file) = into {
            argument.into = path(file).map_err(Error::Failed)?;
        }
        argument.keep = keep.map_or(u64::MAX, |keep| keep.0);
        // SAFETY: the argument is the struct this ioctl takes, and lives through the call.
        unsafe { abi::put_away(self.0.as_raw_fd(), &mut *argument) }.map_err(io::Error::from)?;
        Ok(match argument.failure {
            abi::NONE => Ok(Keeping {
                keeping: (argument.keeping != u64::MAX).then_some(Bytes(argument.keeping)),
                room: Bytes(argument.room),
            }),
            abi::IN_MEMORY if let Some(file) = into => Err(InMemory { file: file.clone() }.into()),
            abi::KEEP_TOO_SMALL if let Some(keep) = keep => Err(KeepTooSmall { keep }.into()),
            other => return Err(unknown(other).into()),
        })
    }

    pub fn held(&self) -> io::Result<Held> {
        let mut argument = abi::Held::zeroed();
        // SAFETY: the argument is the struct this ioctl takes, and lives through the call.
        unsafe { abi::held(self.0.as_raw_fd(), &mut *argument) }?;
        Ok(Held {
            in_memory: Bytes(argument.in_memory),
            put_away: Bytes(argument.put_away),
            room: Bytes(argument.room),
            layers: argument.layers,
            regions: argument.regions,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Keeping {
    pub keeping: Option<Bytes>,
    pub room: Bytes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Held {
    pub in_memory: Bytes,
    pub put_away: Bytes,
    pub room: Bytes,
    pub layers: u64,
    pub regions: u64,
}

/// One region the module has: its name, its own layer, the memory it lies
/// in, if any, its size, its own layer's pages in memory and put away, and
/// whether its memory is taken (by a vmm or a worker, which remove refuses)
/// and whether any mapping of that memory exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    pub region: RegionName,
    pub own: MemoryLayerName,
    pub memory: Option<MemoryName>,
    pub size: Bytes,
    pub held: Bytes,
    pub away: Bytes,
    pub taken: bool,
    pub mapped: bool,
}
