//! What a request's answer says it wrote: only what was written.

use virtio_queue::desc::split::Descriptor;
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap, GuestRegionMmap, MmapRegion};

use super::{Block, ID_BYTES, asked, handle};

const WRITE_ONLY: u16 = 2;
const HEADER_AT: u64 = 0x1000;
const DATA_AT: u64 = 0x2000;
const STATUS_AT: u64 = 0x3000;
const MEMORY: u64 = 0x10000;

#[derive(Debug)]
enum Failure {
    GivenUp,
    Failed,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{self:?}")
    }
}

/// A disk whose every read fails, and whose flush is given up as its
/// session ends.
struct Failing;

impl Block for Failing {
    type Error = Failure;

    fn size(&self) -> u64 {
        1 << 20
    }

    fn read(&self, _: u64, _: &mut [u8]) -> Result<(), Failure> {
        Err(Failure::Failed)
    }

    fn write(&self, _: u64, _: &[u8]) -> Result<(), Failure> {
        Ok(())
    }

    fn write_zeroes(&self, _: u64, _: u64) -> Result<(), Failure> {
        Ok(())
    }

    fn discard(&self, _: u64, _: u64) -> Result<(), Failure> {
        Ok(())
    }

    fn flush(&self) -> Result<(), Failure> {
        Err(Failure::GivenUp)
    }

    fn given_up(error: &Failure) -> bool {
        matches!(error, Failure::GivenUp)
    }
}

fn memory() -> GuestMemoryMmap {
    let region = MmapRegion::new(MEMORY as usize).unwrap();
    GuestMemoryMmap::from_regions(vec![GuestRegionMmap::new(region, GuestAddress(0)).unwrap()])
        .unwrap()
}

fn header(memory: &GuestMemoryMmap, kind: u32) {
    let mut bytes = [0u8; 16];
    bytes[..4].copy_from_slice(&kind.to_le_bytes());
    memory.write_slice(&bytes, GuestAddress(HEADER_AT)).unwrap();
}

fn status(memory: &GuestMemoryMmap) -> u8 {
    let mut byte = [0xffu8];
    memory
        .read_slice(&mut byte, GuestAddress(STATUS_AT))
        .unwrap();
    byte[0]
}

fn answered(memory: &GuestMemoryMmap, descriptors: &[Descriptor]) -> super::Answer {
    let taken = asked(memory, descriptors);
    handle(
        memory,
        &super::super::Mapped::default(),
        &Failing,
        &[7; ID_BYTES],
        descriptors,
        taken,
    )
}

/// A read the disk fails is answered failed, and says it wrote its status
/// byte alone: none of the data it was to read.
#[test]
fn a_read_that_fails_says_it_wrote_its_status_alone() {
    let memory = memory();
    header(&memory, 0);
    let answer = answered(
        &memory,
        &[
            Descriptor::new(HEADER_AT, 16, 0, 0),
            Descriptor::new(DATA_AT, 4096, WRITE_ONLY, 0),
            Descriptor::new(STATUS_AT, 1, WRITE_ONLY, 0),
        ],
    );
    assert_eq!(status(&memory), 1, "failed");
    assert_eq!(answer.written, 1, "the status byte alone");
    assert!(!answer.given_up);
}

/// An id that cannot be written into the machine's memory is answered
/// failed, and says it wrote its status byte alone.
#[test]
fn an_id_that_cannot_be_written_says_it_wrote_its_status_alone() {
    let memory = memory();
    header(&memory, 8);
    let answer = answered(
        &memory,
        &[
            Descriptor::new(HEADER_AT, 16, 0, 0),
            Descriptor::new(MEMORY + 0x1000, ID_BYTES as u32, WRITE_ONLY, 0),
            Descriptor::new(STATUS_AT, 1, WRITE_ONLY, 0),
        ],
    );
    assert_eq!(status(&memory), 1, "failed");
    assert_eq!(answer.written, 1, "the status byte alone");
}

/// A flush given up as its session ends is not answered, as a write given
/// up is not: the next session carries it out.
#[test]
fn a_flush_given_up_is_not_answered() {
    let memory = memory();
    header(&memory, 4);
    memory
        .write_slice(&[0xee], GuestAddress(STATUS_AT))
        .unwrap();
    let answer = answered(
        &memory,
        &[
            Descriptor::new(HEADER_AT, 16, 0, 0),
            Descriptor::new(STATUS_AT, 1, WRITE_ONLY, 0),
        ],
    );
    assert!(answer.given_up, "given up");
    assert_eq!(answer.written, 0);
    assert_eq!(status(&memory), 0xee, "no status written");
}
