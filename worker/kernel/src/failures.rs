use std::io;

use virtax_machine::{Bytes, HostFile};

use crate::names::{BadName, MemoryLayerName, MemoryName, RegionName};

pub(crate) fn unknown(failure: u32) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("the host module answered an unknown failure {failure}"),
    )
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("no such layer of memory")]
pub struct NoSuchLayer {
    pub layer: MemoryLayerName,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("no such region")]
pub struct NoSuchRegion {
    pub region: RegionName,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("a layer of memory has this name already")]
pub struct LayerExists {
    pub layer: MemoryLayerName,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("only a shared layer can be written out")]
pub struct NotShared {
    pub layer: MemoryLayerName,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("regions still have the layer under them")]
pub struct LayerInUse {
    pub layer: MemoryLayerName,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("a vmm still has the memory the region is part of")]
pub struct RegionInUse {
    pub region: RegionName,
}

/// The module waited its bound for room to put pages away and found none:
/// its file is full. What was laid before it is kept.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("no room to put pages away: the host module's file is full ({} bytes laid)", laid.0)]
pub struct NoRoom {
    pub region: RegionName,
    pub laid: Bytes,
}

/// The module refuses to put pages away into a file on a file system that
/// keeps its files in memory (tmpfs, ramfs, hugetlbfs, or an overlayfs whose
/// file is on one): nothing put away into it would ever leave memory. It
/// tells them by their superblock only, so a file system the kernel shows as
/// on a disk is taken as one, even where that disk is memory itself (a loop
/// device over a file on tmpfs, a brd ram disk, zram).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the host module refuses to put memory away into {}: its file system (tmpfs, ramfs or hugetlbfs) keeps its files in memory, so nothing put away into it would ever leave memory; it must be on the worker's disk", file.as_path().display())]
pub struct InMemory {
    pub file: HostFile,
}

/// The module refuses a keep under two pages: one touch may take two (a page
/// brought back and the copy a write makes of it), and under that no putting
/// away ever makes room for it, so every fault would wait for ever.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the host module refuses a keep of {} bytes: one touch of a machine's memory may take two pages ({} bytes), so a keep under that would leave every fault waiting for room for ever", keep.0, 2 * crate::PAGE)]
pub struct KeepTooSmall {
    pub keep: Bytes,
}

/// Why the module did not take an order to put pages away.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PutAwayFailure {
    #[error(transparent)]
    InMemory(#[from] InMemory),
    #[error(transparent)]
    KeepTooSmall(#[from] KeepTooSmall),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("no such memory")]
pub struct NoSuchMemory {
    pub memory: MemoryName,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the layer's pages are not all there yet")]
pub struct LayerIncomplete {
    pub layer: MemoryLayerName,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ExportFailure {
    #[error(transparent)]
    NoSuchLayer(NoSuchLayer),
    #[error(transparent)]
    NotShared(NotShared),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CreateFailure {
    #[error(transparent)]
    NoSuchLayer(NoSuchLayer),
    #[error(transparent)]
    LayerIncomplete(LayerIncomplete),
    #[error(transparent)]
    LayerExists(LayerExists),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FreezeFailure {
    #[error(transparent)]
    NoSuchRegion(NoSuchRegion),
    #[error(transparent)]
    LayerExists(LayerExists),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the layers do not lie one on the other in the region's chain")]
pub struct NotTogether {
    pub region: RegionName,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MergeFailure {
    #[error(transparent)]
    NoSuchRegion(NoSuchRegion),
    #[error(transparent)]
    NoSuchLayer(NoSuchLayer),
    #[error(transparent)]
    LayerExists(LayerExists),
    #[error(transparent)]
    NotTogether(NotTogether),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RemoveFailure {
    #[error(transparent)]
    NoSuchRegion(NoSuchRegion),
    #[error(transparent)]
    RegionInUse(RegionInUse),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WriteFailure {
    #[error(transparent)]
    NoSuchRegion(NoSuchRegion),
    #[error(transparent)]
    RegionInUse(RegionInUse),
    #[error(transparent)]
    NoRoom(NoRoom),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ForgetFailure {
    #[error(transparent)]
    NoSuchLayer(NoSuchLayer),
    #[error(transparent)]
    LayerInUse(LayerInUse),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OutgoingFailure {
    #[error(transparent)]
    NoSuchLayer(NoSuchLayer),
    #[error(transparent)]
    NotShared(NotShared),
}

#[derive(Debug, thiserror::Error)]
pub enum Unencodable {
    #[error(transparent)]
    Name(#[from] BadName),
    #[error("a path of the host module is under 4096 bytes: {0}")]
    Path(HostFile),
    #[error("a region has at most 15 layers under it")]
    Deep,
}

#[derive(Debug, thiserror::Error)]
pub enum Error<F> {
    #[error(transparent)]
    Failed(F),
    #[error("the host module refused: {0}")]
    Host(#[from] io::Error),
}
