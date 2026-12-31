//! A request of the file-backed block is served only through a chain whose
//! header the device reads, whose status it writes, and whose data goes the
//! way the request does; nothing is written into the machine otherwise.

use std::io::Write as _;
use std::os::unix::fs::{FileExt, MetadataExt, PermissionsExt};

use virtio_bindings::bindings::virtio_ring::VRING_DESC_F_WRITE;
use virtio_queue::desc::split::Descriptor;
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};

use super::*;

const WRITES: u16 = VRING_DESC_F_WRITE as u16;
const HEADER_AT: u64 = 0x100;
const DATA_AT: u64 = 0x1000;
const STATUS_AT: u64 = 0x2000;

fn memory() -> GuestMemoryMmap {
    GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 0x10000)]).expect("memory")
}

/// A disk of eight sectors, each filled with its number.
fn disk() -> (tempfile::NamedTempFile, Disk) {
    let mut written = tempfile::NamedTempFile::new().expect("a file");
    for sector in 0..8u8 {
        written
            .write_all(&[sector; SECTOR as usize])
            .expect("written");
    }
    let file = written.reopen().expect("reopened");
    (written, Disk::File(file))
}

fn read_request(memory: &GuestMemoryMmap, sector: u64) {
    memory.write_obj(0u32, GuestAddress(HEADER_AT)).unwrap();
    memory
        .write_obj(sector, GuestAddress(HEADER_AT + 8))
        .unwrap();
    memory.write_obj(0xffu8, GuestAddress(STATUS_AT)).unwrap();
}

fn status(memory: &GuestMemoryMmap) -> u8 {
    memory.read_obj(GuestAddress(STATUS_AT)).unwrap()
}

fn chain(header: Descriptor, data: Descriptor, status: Descriptor) -> [Descriptor; 3] {
    [header, data, status]
}

fn game_disk() -> (tempfile::NamedTempFile, File) {
    let base = tempfile::NamedTempFile::new().unwrap();
    base.as_file().write_all(&[0x33; 8192]).unwrap();
    base.as_file()
        .set_permissions(std::fs::Permissions::from_mode(0o400))
        .unwrap();
    let info = base.as_file().metadata().unwrap();
    let mut ticket = tempfile::tempfile().unwrap();
    writeln!(
        ticket,
        "VIRTAX-GAMECAST-1\n{}:{}:8192:{}:{}",
        info.dev(),
        info.ino(),
        info.mtime(),
        info.mtime_nsec()
    )
    .unwrap();
    ticket.set_len(SECTOR).unwrap();
    (base, ticket)
}

#[test]
fn a_game_disk_is_shared_by_its_queues_and_private_to_one_vm() {
    let (base, ticket) = game_disk();
    let boot = BlockName::from("boot");
    let open = || Block::new(&boot, ticket.try_clone().unwrap(), 2, Some(base.path())).unwrap();
    let mut first = open();
    let second = open();
    assert!(first.volatile_disk());
    assert_eq!(first.sectors, 16);
    let memory = memory();
    // One request split into two unaligned chunks across a page boundary.
    let request = |disk: &Block, kind, sector, flags| {
        read_request(&memory, sector);
        memory
            .write_obj::<u32>(kind, GuestAddress(HEADER_AT))
            .unwrap();
        handle(
            &memory,
            &disk.disk,
            disk.sectors,
            &disk.id,
            &[
                Descriptor::new(HEADER_AT, 16, 0, 0),
                Descriptor::new(DATA_AT, 37, flags, 0),
                Descriptor::new(DATA_AT + 37, 987, flags, 0),
                Descriptor::new(STATUS_AT, 1, WRITES, 0),
            ],
        );
        status(&memory)
    };
    let check = |disk: &Block, want| {
        memory
            .write_slice(&[0; 1024], GuestAddress(DATA_AT))
            .unwrap();
        assert_eq!(request(disk, 0, 7, WRITES), Status::Done as u8);
        let mut bytes = [0; 1024];
        memory
            .read_slice(&mut bytes, GuestAddress(DATA_AT))
            .unwrap();
        assert_eq!(bytes, [want; 1024]);
    };
    check(&first, 0x33);
    memory
        .write_slice(&[0x55; 1024], GuestAddress(DATA_AT))
        .unwrap();
    assert_eq!(request(&first, 1, 15, 0), Status::Failed as u8);
    assert_eq!(request(&first, 1, 7, 0), Status::Done as u8);
    assert_eq!(request(&first, 4, 0, 0), Status::Done as u8);
    first.quiesce().unwrap();
    first.reset().end();
    check(&first, 0x55);
    check(&second, 0x33);
    drop(first);
    check(&open(), 0x33);
    let mut bytes = [0; 8192];
    base.as_file().read_exact_at(&mut bytes, 0).unwrap();
    assert_eq!(bytes, [0x33; 8192]);
}

#[test]
fn a_game_ticket_never_redirects_a_regular_or_data_disk() {
    let (base, ticket) = game_disk();
    let boot = BlockName::from("boot");
    let ordinary = Block::new(&boot, ticket.try_clone().unwrap(), 1, None).unwrap();
    assert!(!ordinary.volatile_disk());
    assert_eq!(ordinary.sectors, 1);
    let data = Block::new(
        &BlockName::from("data"),
        ticket.try_clone().unwrap(),
        1,
        Some(base.path()),
    )
    .unwrap();
    assert!(!data.volatile_disk());
    let open = |file, path: &Path| Block::new(&boot, file, 1, Some(path));
    assert!(open(File::open(base.path()).unwrap(), base.path()).is_err());
    let (other, _) = game_disk();
    assert!(open(ticket.try_clone().unwrap(), other.path()).is_err());
    let folder = tempfile::tempdir().unwrap();
    let link = folder.path().join("link");
    std::os::unix::fs::symlink(base.path(), &link).unwrap();
    assert!(open(ticket.try_clone().unwrap(), &link).is_err());
    ticket.write_all_at(&[1], SECTOR - 1).unwrap();
    assert!(open(ticket.try_clone().unwrap(), base.path()).is_err());
    ticket.write_all_at(&[0], SECTOR - 1).unwrap();
    base.as_file()
        .set_permissions(std::fs::Permissions::from_mode(0o600))
        .unwrap();
    assert!(open(ticket, base.path()).is_err());
}

#[test]
fn a_well_made_read_is_answered_with_its_sector_and_its_status() {
    let memory = memory();
    let (_kept, file) = disk();
    read_request(&memory, 3);
    let used = handle(
        &memory,
        &file,
        8,
        &[0; ID_BYTES],
        &chain(
            Descriptor::new(HEADER_AT, 16, 0, 0),
            Descriptor::new(DATA_AT, SECTOR as u32, WRITES, 0),
            Descriptor::new(STATUS_AT, 1, WRITES, 0),
        ),
    );
    assert_eq!(used, SECTOR as u32 + 1);
    assert_eq!(status(&memory), Status::Done as u8);
    assert_eq!(memory.read_obj::<u8>(GuestAddress(DATA_AT)).unwrap(), 3);
}

#[test]
fn a_chain_whose_header_or_status_is_not_as_the_device_needs_is_left_unanswered() {
    let memory = memory();
    let (_kept, file) = disk();
    for (name, header, status_descriptor) in [
        (
            "a header too short",
            Descriptor::new(HEADER_AT, 12, 0, 0),
            Descriptor::new(STATUS_AT, 1, WRITES, 0),
        ),
        (
            "a header the device would write",
            Descriptor::new(HEADER_AT, 16, WRITES, 0),
            Descriptor::new(STATUS_AT, 1, WRITES, 0),
        ),
        (
            "an empty status",
            Descriptor::new(HEADER_AT, 16, 0, 0),
            Descriptor::new(STATUS_AT, 0, WRITES, 0),
        ),
        (
            "a status the device would only read",
            Descriptor::new(HEADER_AT, 16, 0, 0),
            Descriptor::new(STATUS_AT, 1, 0, 0),
        ),
        (
            "a header at the top of the addresses",
            Descriptor::new(u64::MAX - 7, 16, 0, 0),
            Descriptor::new(STATUS_AT, 1, WRITES, 0),
        ),
        (
            "a status past the top of the addresses",
            Descriptor::new(HEADER_AT, 16, 0, 0),
            Descriptor::new(u64::MAX, 2, WRITES, 0),
        ),
    ] {
        read_request(&memory, 3);
        memory.write_obj(0u8, GuestAddress(DATA_AT)).unwrap();
        let used = handle(
            &memory,
            &file,
            8,
            &[0; ID_BYTES],
            &chain(
                header,
                Descriptor::new(DATA_AT, SECTOR as u32, WRITES, 0),
                status_descriptor,
            ),
        );
        assert_eq!(used, 0, "{name}");
        assert_eq!(status(&memory), 0xff, "{name}: no status written");
        assert_eq!(
            memory.read_obj::<u8>(GuestAddress(DATA_AT)).unwrap(),
            0,
            "{name}: nothing read into the machine"
        );
    }
}

#[test]
fn data_that_goes_against_its_request_fails_it_and_moves_nothing() {
    let memory = memory();
    let (_kept, file) = disk();
    read_request(&memory, 3);
    memory.write_obj(0u8, GuestAddress(DATA_AT)).unwrap();
    let used = handle(
        &memory,
        &file,
        8,
        &[0; ID_BYTES],
        &chain(
            Descriptor::new(HEADER_AT, 16, 0, 0),
            Descriptor::new(DATA_AT, SECTOR as u32, 0, 0),
            Descriptor::new(STATUS_AT, 1, WRITES, 0),
        ),
    );
    assert_eq!(used, 1, "only the status");
    assert_eq!(status(&memory), Status::Failed as u8);
    assert_eq!(memory.read_obj::<u8>(GuestAddress(DATA_AT)).unwrap(), 0);
    memory.write_obj(1u32, GuestAddress(HEADER_AT)).unwrap();
    let used = handle(
        &memory,
        &file,
        8,
        &[0; ID_BYTES],
        &chain(
            Descriptor::new(HEADER_AT, 16, 0, 0),
            Descriptor::new(DATA_AT, SECTOR as u32, WRITES, 0),
            Descriptor::new(STATUS_AT, 1, WRITES, 0),
        ),
    );
    assert_eq!(used, 1);
    assert_eq!(
        status(&memory),
        Status::Failed as u8,
        "a write from a descriptor the device writes"
    );
}
