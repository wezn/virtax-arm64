//! Where a read is read into: the storage server's own memory, never the
//! machine's.

use std::sync::Mutex;

use virtio_queue::desc::split::Descriptor;
use vm_memory::{
    Bytes, GuestAddress, GuestMemoryBackend, GuestMemoryMmap, GuestMemoryRegion, GuestRegionMmap,
    MemoryRegionAddress, MmapRegion,
};

use super::{Block, ID_BYTES, asked, handle};

const WRITE_ONLY: u16 = 2;
const HEADER_AT: u64 = 0x1000;
const DATA_AT: u64 = 0x2000;
const STATUS_AT: u64 = 0x3000;
const MEMORY: u64 = 0x10000;
const LEN: usize = 4096;

/// A disk that fills each read with 0x5a, and keeps where each buffer it
/// was handed lies in this process.
#[derive(Default)]
struct Reading {
    into: Mutex<Vec<(usize, usize)>>,
}

impl Block for Reading {
    type Error = std::convert::Infallible;

    fn size(&self) -> u64 {
        1 << 20
    }

    fn read(&self, _: u64, into: &mut [u8]) -> Result<(), Self::Error> {
        self.into
            .lock()
            .unwrap()
            .push((into.as_ptr() as usize, into.len()));
        into.fill(0x5a);
        Ok(())
    }

    fn write(&self, _: u64, _: &[u8]) -> Result<(), Self::Error> {
        Ok(())
    }

    fn write_zeroes(&self, _: u64, _: u64) -> Result<(), Self::Error> {
        Ok(())
    }

    fn discard(&self, _: u64, _: u64) -> Result<(), Self::Error> {
        Ok(())
    }

    fn flush(&self) -> Result<(), Self::Error> {
        Ok(())
    }
}

/// A read into one run of the machine's memory hands the disk a buffer of
/// the storage server's own, outside every region of the machine's memory,
/// and what the disk read reaches the machine's memory all the same.
#[test]
fn a_read_is_read_into_the_servers_own_memory_and_copied_into_the_machines() {
    let region = MmapRegion::new(MEMORY as usize).unwrap();
    let memory =
        GuestMemoryMmap::from_regions(vec![GuestRegionMmap::new(region, GuestAddress(0)).unwrap()])
            .unwrap();
    memory
        .write_slice(&[0u8; 16], GuestAddress(HEADER_AT))
        .unwrap();
    let descriptors = [
        Descriptor::new(HEADER_AT, 16, 0, 0),
        Descriptor::new(DATA_AT, LEN as u32, WRITE_ONLY, 0),
        Descriptor::new(STATUS_AT, 1, WRITE_ONLY, 0),
    ];
    let disk = Reading::default();
    let taken = asked(&memory, &descriptors);
    let answer = handle(
        &memory,
        &super::super::Mapped::default(),
        &disk,
        &[7; ID_BYTES],
        &descriptors,
        taken,
    );
    assert_eq!(answer.written, LEN as u32 + 1, "the data and its status");
    let into = disk.into.lock().unwrap().clone();
    assert_eq!(into.len(), 1, "one read");
    let (at, len) = into[0];
    for region in memory.iter() {
        let start = region.get_host_address(MemoryRegionAddress(0)).unwrap() as usize;
        let end = start + region.len() as usize;
        assert!(
            at + len <= start || end <= at,
            "the disk was handed the machine's own memory ({at:#x}+{len:#x} in {start:#x}..{end:#x})"
        );
    }
    let mut back = vec![0u8; LEN];
    memory.read_slice(&mut back, GuestAddress(DATA_AT)).unwrap();
    assert!(
        back.iter().all(|byte| *byte == 0x5a),
        "what was read is in the machine's memory"
    );
}
