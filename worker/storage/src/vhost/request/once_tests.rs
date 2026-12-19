//! A request's header is read once, when the request is taken: what decides
//! whether it waits for room is what it is served as, whatever the guest
//! writes into the header between.

use std::sync::Mutex;

use virtio_queue::desc::split::Descriptor;
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap, GuestRegionMmap, MmapRegion};

use super::{Block, ID_BYTES, Order, asked, handle};

const WRITE_ONLY: u16 = 2;
const HEADER_AT: u64 = 0x1000;
const DATA_AT: u64 = 0x2000;
const STATUS_AT: u64 = 0x3000;
const IN: u32 = 0;
const OUT: u32 = 1;
const WRITE_ZEROES: u32 = 13;

#[derive(Default)]
struct Noted {
    asked: Mutex<Vec<&'static str>>,
}

impl Noted {
    fn note(&self, what: &'static str) {
        self.asked.lock().unwrap().push(what);
    }

    fn asked(&self) -> Vec<&'static str> {
        self.asked.lock().unwrap().clone()
    }
}

impl Block for Noted {
    type Error = std::io::Error;

    fn size(&self) -> u64 {
        1 << 20
    }

    fn read(&self, _: u64, into: &mut [u8]) -> Result<(), Self::Error> {
        self.note("read");
        into.fill(0);
        Ok(())
    }

    fn write(&self, _: u64, _: &[u8]) -> Result<(), Self::Error> {
        self.note("write");
        Ok(())
    }

    fn write_zeroes(&self, _: u64, _: u64) -> Result<(), Self::Error> {
        self.note("write zeroes");
        Ok(())
    }

    fn discard(&self, _: u64, _: u64) -> Result<(), Self::Error> {
        self.note("discard");
        Ok(())
    }

    fn flush(&self) -> Result<(), Self::Error> {
        self.note("flush");
        Ok(())
    }
}

fn memory() -> GuestMemoryMmap {
    let region = MmapRegion::new(0x10000).unwrap();
    GuestMemoryMmap::from_regions(vec![GuestRegionMmap::new(region, GuestAddress(0)).unwrap()])
        .unwrap()
}

fn header(memory: &GuestMemoryMmap, kind: u32) {
    let mut bytes = [0u8; 16];
    bytes[..4].copy_from_slice(&kind.to_le_bytes());
    memory.write_slice(&bytes, GuestAddress(HEADER_AT)).unwrap();
}

/// A chain shaped as a write: the header, a sector of data the device
/// reads, and the status byte it writes.
fn shaped_as_a_write() -> Vec<Descriptor> {
    vec![
        Descriptor::new(HEADER_AT, 16, 0, 0),
        Descriptor::new(DATA_AT, 512, 0, 0),
        Descriptor::new(STATUS_AT, 1, WRITE_ONLY, 0),
    ]
}

fn status(memory: &GuestMemoryMmap) -> u8 {
    let mut byte = [0xffu8];
    memory
        .read_slice(&mut byte, GuestAddress(STATUS_AT))
        .unwrap();
    byte[0]
}

/// A header that says it reads, which never waits for room, changed by the
/// guest into a write or a write of zeroes once the request is taken: it is
/// served as the read it was taken as, and the disk is never written.
#[test]
fn a_header_changed_after_the_request_is_taken_cannot_get_a_write_past_the_room_gate() {
    for changed_to in [OUT, WRITE_ZEROES] {
        let memory = memory();
        let descriptors = shaped_as_a_write();
        header(&memory, IN);
        let taken = asked(&memory, &descriptors);
        assert_eq!(taken.order(), Order::Goes, "a read does not wait for room");
        header(&memory, changed_to);
        let disk = Noted::default();
        let _ = handle(
            &memory,
            &super::super::Mapped::default(),
            &disk,
            &[0; ID_BYTES],
            &descriptors,
            taken,
        );
        assert!(
            !disk
                .asked()
                .iter()
                .any(|what| *what == "write" || *what == "write zeroes"),
            "changed to {changed_to}: the disk was asked {:?}",
            disk.asked()
        );
    }
}

/// A write taken as a write, and so held for room, is served as a write
/// though the guest changes its header into a read meanwhile.
#[test]
fn a_write_held_for_room_is_served_as_the_write_it_was_taken_as() {
    let memory = memory();
    let descriptors = shaped_as_a_write();
    header(&memory, OUT);
    let taken = asked(&memory, &descriptors);
    assert_eq!(taken.order(), Order::Changes { flush: false });
    header(&memory, IN);
    let disk = Noted::default();
    let answer = handle(
        &memory,
        &super::super::Mapped::default(),
        &disk,
        &[0; ID_BYTES],
        &descriptors,
        taken,
    );
    assert_eq!(disk.asked(), ["write"]);
    assert_eq!(status(&memory), 0, "done");
    assert_eq!(answer.written, 1, "the status byte alone");
}

/// A header left as it was is served as before: a write written, a flush
/// flushed and held for room, each answered done.
#[test]
fn a_header_left_alone_is_served_as_it_says() {
    for (kind, order, served) in [
        (OUT, Order::Changes { flush: false }, "write"),
        (4, Order::Changes { flush: true }, "flush"),
    ] {
        let memory = memory();
        let descriptors = shaped_as_a_write();
        header(&memory, kind);
        let taken = asked(&memory, &descriptors);
        assert_eq!(taken.order(), order);
        let disk = Noted::default();
        let _ = handle(
            &memory,
            &super::super::Mapped::default(),
            &disk,
            &[0; ID_BYTES],
            &descriptors,
            taken,
        );
        assert_eq!(disk.asked(), [served]);
        assert_eq!(status(&memory), 0);
    }
}

/// A write carried out once its session's memory is let go writes nothing to
/// the disk: what that memory holds is the storage server's own, not the
/// machine's.
#[test]
fn a_write_whose_memory_is_let_go_writes_nothing() {
    let memory = memory();
    let descriptors = shaped_as_a_write();
    header(&memory, OUT);
    let taken = asked(&memory, &descriptors);
    let mapped = super::super::Mapped::default();
    mapped.let_go();
    let disk = Noted::default();
    let _ = handle(&memory, &mapped, &disk, &[0; ID_BYTES], &descriptors, taken);
    assert!(
        !disk.asked().contains(&"write"),
        "the disk was asked {:?}",
        disk.asked()
    );
}
