use virtio_queue::desc::split::Descriptor;
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};

use super::Block;

pub const SECTOR: u64 = 512;
pub const ID_BYTES: usize = 20;
pub const LARGEST: u64 = 32 << 20;
const HEADER: u64 = 16;
const RANGE: u64 = 16;
const UNMAP: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    In,
    Out,
    Flush,
    Id,
    Discard,
    WriteZeroes,
    Other,
}

impl From<u32> for Kind {
    fn from(kind: u32) -> Self {
        match kind {
            0 => Self::In,
            1 => Self::Out,
            4 => Self::Flush,
            8 => Self::Id,
            11 => Self::Discard,
            13 => Self::WriteZeroes,
            _ => Self::Other,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Status {
    Done = 0,
    Failed = 1,
    Unsupported = 2,
    /// Given up unwritten as its session ended: never said to the guest.
    GivenUp = 0xff,
}

#[derive(Debug, Clone, Copy)]
struct Run {
    at: u64,
    len: u64,
}

#[derive(Debug, Clone, Default)]
struct Runs(Vec<Run>);

impl Runs {
    fn len(&self) -> u64 {
        self.0.iter().map(|run| run.len).sum()
    }

    fn split_at(&self, at: u64) -> (Runs, Runs) {
        let mut before = Vec::new();
        let mut after = Vec::new();
        let mut seen = 0u64;
        for run in &self.0 {
            let end = seen + run.len;
            match (end <= at, seen >= at) {
                (true, _) => before.push(*run),
                (_, true) => after.push(*run),
                _ => {
                    let cut = at - seen;
                    before.push(Run {
                        at: run.at,
                        len: cut,
                    });
                    after.push(Run {
                        at: run.at + cut,
                        len: run.len - cut,
                    });
                }
            }
            seen = end;
        }
        (Runs(before), Runs(after))
    }

    fn gather(&self, memory: &GuestMemoryMmap, into: &mut [u8]) -> Result<(), Status> {
        let mut done = 0usize;
        for run in &self.0 {
            let len = usize::try_from(run.len).map_err(|_| Status::Failed)?;
            let part = into.get_mut(done..done + len).ok_or(Status::Failed)?;
            memory
                .read_slice(part, GuestAddress(run.at))
                .map_err(|_| Status::Failed)?;
            done += len;
        }
        Ok(())
    }

    fn scatter(&self, memory: &GuestMemoryMmap, from: &[u8]) -> Result<(), Status> {
        let mut done = 0usize;
        for run in &self.0 {
            let len = usize::try_from(run.len).map_err(|_| Status::Failed)?;
            let part = from.get(done..done + len).ok_or(Status::Failed)?;
            memory
                .write_slice(part, GuestAddress(run.at))
                .map_err(|_| Status::Failed)?;
            done += len;
        }
        Ok(())
    }
}

#[cfg(test)]
mod once_tests;

#[cfg(test)]
mod answer_tests;

#[cfg(test)]
mod read_tests;

pub struct Answer {
    pub written: u32,
    /// The request was given up unwritten (see `engine::serving`): it is not
    /// answered, and stays in flight.
    pub given_up: bool,
}

/// Whether a request may wait for room, and whether it is a flush.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Order {
    Goes,
    Changes { flush: bool },
}

/// A request's header, read from guest memory once, when the request is
/// taken: what decides whether it waits for room is what it is served as,
/// whatever the guest writes into the header after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Asked(Result<(Kind, u64), Status>);

impl Asked {
    /// Whether the request may wait for room: one that changes the disk, a
    /// flush among them, may; a read never does.
    pub fn order(self) -> Order {
        match self.0 {
            Ok((Kind::Out | Kind::WriteZeroes | Kind::Discard, _)) => {
                Order::Changes { flush: false }
            }
            Ok((Kind::Flush, _)) => Order::Changes { flush: true },
            _ => Order::Goes,
        }
    }
}

/// Reads what a request asks for, from its header.
pub fn asked(memory: &GuestMemoryMmap, descriptors: &[Descriptor]) -> Asked {
    let readable = Runs(
        descriptors
            .iter()
            .filter(|descriptor| !descriptor.is_write_only())
            .map(|descriptor| Run {
                at: descriptor.addr().0,
                len: u64::from(descriptor.len()),
            })
            .collect(),
    );
    let (header, _) = readable.split_at(HEADER);
    Asked(read_header(memory, &header))
}

/// Serves a request as `asked` says, the header read when it was taken: the
/// header is not read again.
pub fn handle<B: Block>(
    memory: &GuestMemoryMmap,
    mapped: &super::Mapped,
    disk: &B,
    id: &[u8; ID_BYTES],
    descriptors: &[Descriptor],
    asked: Asked,
) -> Answer {
    let mut readable = Runs::default();
    let mut writable = Runs::default();
    for descriptor in descriptors {
        let run = Run {
            at: descriptor.addr().0,
            len: u64::from(descriptor.len()),
        };
        match descriptor.is_write_only() {
            true => writable.0.push(run),
            false => readable.0.push(run),
        }
    }
    let Some(status_at) = writable.len().checked_sub(1) else {
        return Answer {
            written: 0,
            given_up: false,
        };
    };
    let (data_in, status) = writable.split_at(status_at);
    let (_, data_out) = readable.split_at(HEADER);
    let (outcome, written) = match asked.0 {
        Ok((kind, sector)) => serve(
            memory,
            mapped,
            disk,
            id,
            Asking {
                kind,
                sector,
                data_out: &data_out,
                data_in: &data_in,
            },
        ),
        Err(status) => (Err(status), 0),
    };
    let code = match outcome {
        Ok(()) => Status::Done,
        Err(Status::GivenUp) => {
            return Answer {
                written: 0,
                given_up: true,
            };
        }
        Err(status) => status,
    };
    if status.scatter(memory, &[code as u8]).is_err() {
        return Answer {
            written: 0,
            given_up: false,
        };
    }
    Answer {
        written: u32::try_from(written + 1).unwrap_or(u32::MAX),
        given_up: false,
    }
}

fn read_header(memory: &GuestMemoryMmap, header: &Runs) -> Result<(Kind, u64), Status> {
    if header.len() != HEADER {
        return Err(Status::Failed);
    }
    let mut bytes = [0u8; HEADER as usize];
    header.gather(memory, &mut bytes)?;
    let (kind, rest) = bytes.split_at(4);
    let kind = u32::from_le_bytes(kind.try_into().map_err(|_| Status::Failed)?);
    let sector = u64::from_le_bytes(rest[4..].try_into().map_err(|_| Status::Failed)?);
    Ok((Kind::from(kind), sector))
}

fn place<B: Block>(disk: &B, sector: u64, len: u64) -> Result<u64, Status> {
    let at = sector.checked_mul(SECTOR).ok_or(Status::Failed)?;
    match at.checked_add(len) {
        Some(end) if end <= disk.size() => Ok(at),
        _ => Err(Status::Failed),
    }
}

fn failed(error: &impl std::fmt::Display) -> Status {
    tracing::warn!(%error, "a block request failed");
    Status::Failed
}

/// As [`failed`], but a change given up unwritten is not a failure.
fn changed_not<B: Block>(error: &B::Error) -> Status {
    match B::given_up(error) {
        true => Status::GivenUp,
        false => failed(error),
    }
}

/// What a request asks of the disk: its kind, its sector, and the runs of
/// the machine's memory it reads from and writes to.
struct Asking<'a> {
    kind: Kind,
    sector: u64,
    data_out: &'a Runs,
    data_in: &'a Runs,
}

fn serve<B: Block>(
    memory: &GuestMemoryMmap,
    mapped: &super::Mapped,
    disk: &B,
    id: &[u8; ID_BYTES],
    asking: Asking<'_>,
) -> (Result<(), Status>, u64) {
    let Asking {
        kind,
        sector,
        data_out,
        data_in,
    } = asking;
    match kind {
        // What a failed request wrote is never said written.
        Kind::In => {
            let read = read(memory, disk, sector, data_in);
            let len = if read.is_ok() { data_in.len() } else { 0 };
            (read, len)
        }
        Kind::Out => (write(memory, mapped, disk, sector, data_out), 0),
        Kind::Flush => (disk.flush().map_err(|error| changed_not::<B>(&error)), 0),
        Kind::Id => {
            let len = data_in.len().min(ID_BYTES as u64);
            let (target, _) = data_in.split_at(len);
            let scattered = target.scatter(memory, &id[..len as usize]);
            let len = if scattered.is_ok() { len } else { 0 };
            (scattered, len)
        }
        Kind::Discard => (ranges(memory, mapped, disk, data_out, Kind::Discard), 0),
        Kind::WriteZeroes => (ranges(memory, mapped, disk, data_out, Kind::WriteZeroes), 0),
        Kind::Other => (Err(Status::Unsupported), 0),
    }
}

fn read<B: Block>(
    memory: &GuestMemoryMmap,
    disk: &B,
    sector: u64,
    data: &Runs,
) -> Result<(), Status> {
    let len = data.len();
    if len > LARGEST || !len.is_multiple_of(SECTOR) {
        return Err(Status::Failed);
    }
    let at = place(disk, sector, len)?;
    // Read into the storage server's own buffer, then copied into the
    // machine's memory: no `&mut` is ever made over memory the machine
    // shares, which its vCPUs, or another request over the same bytes, may
    // touch while the disk reads.
    let mut buffer = vec![0u8; usize::try_from(len).map_err(|_| Status::Failed)?];
    disk.read(at, &mut buffer).map_err(|error| failed(&error))?;
    data.scatter(memory, &buffer)
}

/// Writes what the machine's memory holds at `data`, copied only while that
/// memory is mapped: a write whose session has ended writes nothing. The
/// disk is given the copy, outside the mapping's lock, so a write that waits
/// in the disk (for room, or behind the log's bound) never keeps the
/// machine's memory from being let go.
fn write<B: Block>(
    memory: &GuestMemoryMmap,
    mapped: &super::Mapped,
    disk: &B,
    sector: u64,
    data: &Runs,
) -> Result<(), Status> {
    let len = data.len();
    if len > LARGEST || !len.is_multiple_of(SECTOR) {
        return Err(Status::Failed);
    }
    let at = place(disk, sector, len)?;
    let mut buffer = vec![0u8; usize::try_from(len).map_err(|_| Status::Failed)?];
    let (copied, landed) = mapped
        .copy_for_disk(|| data.gather(memory, &mut buffer))
        .ok_or(Status::Failed)?;
    copied?;
    let written = disk
        .write(at, &buffer)
        .map_err(|error| changed_not::<B>(&error));
    drop(landed);
    written
}

fn ranges<B: Block>(
    memory: &GuestMemoryMmap,
    mapped: &super::Mapped,
    disk: &B,
    data: &Runs,
    kind: Kind,
) -> Result<(), Status> {
    let len = data.len();
    if len == 0 || !len.is_multiple_of(RANGE) || len > RANGE * 16 {
        return Err(Status::Failed);
    }
    let mut bytes = vec![0u8; usize::try_from(len).map_err(|_| Status::Failed)?];
    let (copied, _landed) = mapped
        .copy_for_disk(|| data.gather(memory, &mut bytes))
        .ok_or(Status::Failed)?;
    copied?;
    for range in bytes.as_chunks::<{ RANGE as usize }>().0 {
        let sector = u64::from_le_bytes(range[0..8].try_into().map_err(|_| Status::Failed)?);
        let sectors = u32::from_le_bytes(range[8..12].try_into().map_err(|_| Status::Failed)?);
        let flags = u32::from_le_bytes(range[12..16].try_into().map_err(|_| Status::Failed)?);
        let size = u64::from(sectors) * SECTOR;
        let at = place(disk, sector, size)?;
        match kind {
            Kind::Discard if flags != 0 => return Err(Status::Unsupported),
            Kind::Discard => disk.discard(at, size),
            _ if flags & !UNMAP != 0 => return Err(Status::Unsupported),
            _ => disk.write_zeroes(at, size),
        }
        .map_err(|error| changed_not::<B>(&error))?;
    }
    Ok(())
}
