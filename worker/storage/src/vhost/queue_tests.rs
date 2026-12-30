use std::cell::RefCell;

use virtio_queue::{Queue, QueueT};
use vm_memory::{Bytes as _, GuestAddress, GuestMemoryMmap};

use super::{Broken, CHAIN_MOST, chain_at, pass};

/// The ring the vmm gives a disk.
const SIZE: u16 = 256;
const TABLE: u64 = 0x0;
const AVAILABLE: u64 = 0x1000;
const USED: u64 = 0x2000;
const INDIRECT: u64 = 0x10000;
const BUFFERS: u64 = 0x30000;
const NEXT: u16 = 1;
const WRITE: u16 = 2;
const REFERS: u16 = 4;

thread_local! {
    static POPPED: RefCell<Option<Box<dyn FnMut()>>> = const { RefCell::new(None) };
}

/// Called by a pass after each request it takes: the guest's hand, for a
/// test that writes the ring while a pass runs.
pub(super) fn popped() {
    POPPED.with(|popped| {
        if let Some(hand) = popped.borrow_mut().as_mut() {
            hand();
        }
    });
}

fn memory() -> GuestMemoryMmap {
    GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 0x40000)]).expect("memory")
}

fn queue() -> Queue {
    let mut queue = Queue::new(SIZE).expect("a queue");
    queue.set_size(SIZE);
    queue.set_desc_table_address(Some(TABLE as u32), Some(0));
    queue.set_avail_ring_address(Some(AVAILABLE as u32), Some(0));
    queue.set_used_ring_address(Some(USED as u32), Some(0));
    queue.set_ready(true);
    queue
}

fn descriptor(memory: &GuestMemoryMmap, at: u64, addr: u64, len: u32, flags: u16, next: u16) {
    memory.write_obj(addr, GuestAddress(at)).expect("written");
    memory
        .write_obj(len, GuestAddress(at + 8))
        .expect("written");
    memory
        .write_obj(flags, GuestAddress(at + 12))
        .expect("written");
    memory
        .write_obj(next, GuestAddress(at + 14))
        .expect("written");
}

/// Offers head `head` as the guest's `index`th request and says so.
fn offer(memory: &GuestMemoryMmap, index: u16, head: u16) {
    let slot = AVAILABLE + 4 + u64::from(index % SIZE) * 2;
    memory.write_obj(head, GuestAddress(slot)).expect("written");
    memory
        .write_obj(index.wrapping_add(1), GuestAddress(AVAILABLE + 2))
        .expect("written");
}

/// A guest that goes on offering requests as fast as a pass takes them,
/// never more than a ring ahead of it, is carried out a ring's worth at a
/// time: a pass takes at most the ring's size and says more wait.
#[test]
fn a_pass_takes_at_most_a_ring_s_worth_whatever_the_guest_goes_on_writing() {
    let memory = memory();
    for head in 0..SIZE {
        let at = TABLE + u64::from(head) * 16;
        descriptor(&memory, at, BUFFERS + u64::from(head) * 512, 512, WRITE, 0);
    }
    for index in 0..SIZE {
        offer(&memory, index, index);
    }
    let mut queue = queue();
    let hand = memory.clone();
    let mut offered = SIZE;
    POPPED.with(|popped| {
        *popped.borrow_mut() = Some(Box::new(move || {
            if offered < 10 * SIZE {
                offer(&hand, offered, offered % SIZE);
                offered += 1;
            }
        }));
    });
    let (taken, more) = pass(&mut queue, &memory).expect("a pass");
    POPPED.with(|popped| *popped.borrow_mut() = None);
    assert_eq!(taken.len(), usize::from(SIZE), "a ring's worth in a pass");
    assert!(more, "and more said to wait");
}

/// Writes at head 0 an indirect table of `entries` descriptors, the first
/// `chained` of them one chain.
fn indirect(memory: &GuestMemoryMmap, entries: u16, chained: u16) {
    descriptor(memory, TABLE, INDIRECT, u32::from(entries) * 16, REFERS, 0);
    for at in 0..entries {
        let flags = match at + 1 < chained {
            true => WRITE | NEXT,
            false => WRITE,
        };
        descriptor(
            memory,
            INDIRECT + u64::from(at) * 16,
            BUFFERS + u64::from(at % 16) * 512,
            512,
            flags,
            at + 1,
        );
    }
}

/// A request through an indirect table may be as long as the device says it
/// takes (its segments, header and status: 1,024), whatever the ring's size:
/// taken whole. One longer than that is one no guest may write: the queue is
/// broken, and nothing of it is collected past that length.
#[test]
fn a_chain_as_long_as_the_device_takes_is_taken_and_a_longer_one_breaks_the_queue() {
    let most = u16::try_from(CHAIN_MOST).expect("a u16");
    let memory = memory();
    indirect(&memory, most, most);
    offer(&memory, 0, 0);
    let mut queue = queue();
    let (taken, _) = pass(&mut queue, &memory).expect("a pass");
    assert_eq!(taken.len(), 1);
    assert_eq!(taken[0].1.len(), CHAIN_MOST, "the whole chain");
    let memory = self::memory();
    indirect(&memory, most + 1, most + 1);
    offer(&memory, 0, 0);
    let mut queue = self::queue();
    match pass(&mut queue, &memory) {
        Err(Broken::Chain { head: 0, most }) if most == CHAIN_MOST => {}
        other => panic!(
            "the queue is broken: {:?}",
            other.map(|(taken, more)| (taken.len(), more))
        ),
    }
}

/// A request taken again from the vmm's region is held to the same length:
/// a chain as long as the device takes, in an indirect table larger still,
/// is taken again; one longer is not.
#[test]
fn a_chain_taken_again_is_held_to_what_the_device_takes() {
    let most = u16::try_from(CHAIN_MOST).expect("a u16");
    let memory = memory();
    indirect(&memory, most + 1, most + 1);
    assert!(
        chain_at(&memory, TABLE, SIZE, 0).is_none(),
        "longer than the device takes"
    );
    indirect(&memory, most + 1, most);
    assert_eq!(
        chain_at(&memory, TABLE, SIZE, 0).map(|chain| chain.len()),
        Some(CHAIN_MOST),
        "as long as the device takes, in a larger table"
    );
}

/// A shape of chain, by its name and what writes it.
type Shape = (&'static str, fn(&GuestMemoryMmap));

/// What the ring's own iterator gives at a head, as its first take sees it.
fn ring_gives(memory: &GuestMemoryMmap) -> Vec<(u64, u32, u16, u16)> {
    offer(memory, 0, 0);
    let mut queue = queue();
    let chain = queue
        .pop_descriptor_chain(memory)
        .expect("the head is offered");
    chain.map(described).collect()
}

fn described(descriptor: virtio_queue::desc::split::Descriptor) -> (u64, u32, u16, u16) {
    (
        descriptor.addr().0,
        descriptor.len(),
        descriptor.flags(),
        descriptor.next(),
    )
}

/// A request taken again from the vmm's region is the chain the ring's
/// iterator gave when it was first taken, whatever its shape: an indirect
/// head with a next, a table of no entries or of a length not of whole
/// entries, a second indirect table inside one, a next past its table, and
/// a chain that loops in the ring until its steps run out.
#[test]
fn a_chain_taken_again_is_the_chain_the_ring_gave() {
    let shapes: [Shape; 8] = [
        ("an indirect table of whole entries", |memory| {
            indirect(memory, 2, 2)
        }),
        ("an indirect head with a next", |memory| {
            indirect(memory, 2, 2);
            descriptor(memory, TABLE, INDIRECT, 32, REFERS | NEXT, 1);
        }),
        ("a table of no entries", |memory| {
            indirect(memory, 2, 2);
            descriptor(memory, TABLE, INDIRECT, 0, REFERS, 0);
        }),
        ("a table not of whole entries", |memory| {
            indirect(memory, 2, 2);
            descriptor(memory, TABLE, INDIRECT, 24, REFERS, 0);
        }),
        ("a second indirect table inside one", |memory| {
            indirect(memory, 3, 3);
            descriptor(memory, INDIRECT + 16, INDIRECT, 32, REFERS | NEXT, 2);
        }),
        ("a next past its table", |memory| {
            indirect(memory, 2, 2);
            descriptor(memory, INDIRECT + 16, BUFFERS, 512, WRITE | NEXT, 7);
        }),
        ("a chain of one in the ring", |memory| {
            descriptor(memory, TABLE, BUFFERS, 512, WRITE, 0);
        }),
        ("a chain that loops in the ring", |memory| {
            descriptor(memory, TABLE, BUFFERS, 512, WRITE | NEXT, 1);
            descriptor(memory, TABLE + 16, BUFFERS, 512, WRITE | NEXT, 0);
        }),
    ];
    for (shape, write) in shapes {
        let memory = memory();
        write(&memory);
        let given = ring_gives(&memory);
        let again = chain_at(&memory, TABLE, SIZE, 0)
            .map(|chain| chain.into_iter().map(described).collect::<Vec<_>>());
        assert_eq!(again, Some(given), "{shape}");
    }
}
