//! How fast the vmm's own device threads serve a full ring, and how long a
//! device takes to go quiet once its machine stops giving it requests: a
//! measurement, run by hand as root, printing one line per figure.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use virtio_queue::{Queue, QueueT};
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};
use vmm_sys_util::eventfd::EventFd;

use super::{Activated, Activation, Active, Backend, Interrupt, VERSION_1};

const SIZE: u16 = 256;
const TABLE: u64 = 0x1000;
const AVAILABLE: u64 = 0x3000;
const USED: u64 = 0x4000;
const BUFFERS: u64 = 0x10_0000;

/// The time the device's thread named `virtax-{name}` has run, in
/// nanoseconds, as the kernel counts it.
fn thread_ran(name: &str) -> impl Fn() -> u64 {
    let wanted = format!("virtax-{name}");
    let task = std::fs::read_dir("/proc/self/task")
        .unwrap()
        .flatten()
        .find(|task| {
            std::fs::read_to_string(task.path().join("comm"))
                .is_ok_and(|comm| comm.trim() == wanted)
        })
        .expect("the device's thread")
        .path();
    move || {
        std::fs::read_to_string(task.join("schedstat"))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap()
    }
}

/// A ring of `chains` requests of `parts` descriptors each, the first
/// readable and the rest written by the device, `lens` long each.
fn ring(memory: &GuestMemoryMmap, chains: u16, lens: &[u32], first: &dyn Fn(u64)) -> Queue {
    let parts = u16::try_from(lens.len()).unwrap();
    for chain in 0..chains {
        for (part, len) in lens.iter().enumerate() {
            let index = u64::from(chain * parts) + part as u64;
            let at = BUFFERS + index * 0x1000;
            let last = part + 1 == lens.len();
            let flags = if last { 0 } else { 1 } | if part == 0 { 0 } else { 2 };
            let place = GuestAddress(TABLE + index * 16);
            memory.write_obj(at, place).unwrap();
            memory.write_obj(*len, GuestAddress(place.0 + 8)).unwrap();
            memory
                .write_obj(flags as u16, GuestAddress(place.0 + 12))
                .unwrap();
            memory
                .write_obj(
                    u16::try_from(index + 1).unwrap(),
                    GuestAddress(place.0 + 14),
                )
                .unwrap();
            if part == 0 {
                first(at);
            }
        }
    }
    let mut queue = Queue::new(SIZE).unwrap();
    queue.set_desc_table_address(Some(TABLE as u32), Some(0));
    queue.set_avail_ring_address(Some(AVAILABLE as u32), Some(0));
    queue.set_used_ring_address(Some(USED as u32), Some(0));
    queue.set_ready(true);
    queue
}

/// Serves `device` with `chains` requests always waiting for `run`, then
/// stops giving it requests and has it go quiet: requests a second, and how
/// long the quiet took, with the ring full and idle.
fn measure(
    name: &str,
    mut device: Box<dyn Backend>,
    memory: GuestMemoryMmap,
    queue: Queue,
    chains: u16,
    parts: u16,
    run: Duration,
) {
    let vm = crate::vm::arch::machine_for_tests();
    let routes = Arc::new(
        crate::vm::interrupts::Routes::new(Arc::new(vm), Default::default()).expect("routes"),
    );
    let msix = Arc::new(crate::vm::interrupts::Msix::new(routes, 2, 0).expect("MSI-X"));
    let kick = EventFd::new(0).unwrap();
    let kicking = kick.try_clone().unwrap();
    device
        .activate(Activation {
            activated: Activated::ByDriver,
            memory: memory.clone(),
            features: VERSION_1,
            queues: vec![Some(Active {
                queue,
                kick,
                interrupt: Interrupt {
                    msix: msix.clone(),
                    vector: 0,
                },
            })],
        })
        .expect("activated");
    let feeding = Arc::new(AtomicBool::new(true));
    let feeder = std::thread::spawn({
        let (memory, feeding) = (memory.clone(), feeding.clone());
        move || {
            let mut given = 0u16;
            while feeding.load(Ordering::SeqCst) {
                let used: u16 = memory.read_obj(GuestAddress(USED + 2)).unwrap();
                if given.wrapping_sub(used) < chains {
                    while given.wrapping_sub(used) < chains {
                        let head = (given % chains) * parts;
                        memory
                            .write_obj(
                                head,
                                GuestAddress(AVAILABLE + 4 + u64::from(given % SIZE) * 2),
                            )
                            .unwrap();
                        given = given.wrapping_add(1);
                    }
                    memory
                        .write_obj(given, GuestAddress(AVAILABLE + 2))
                        .unwrap();
                    let _ = kicking.write(1);
                }
                std::hint::spin_loop();
            }
        }
    });
    let used = |memory: &GuestMemoryMmap| memory.read_obj::<u16>(GuestAddress(USED + 2)).unwrap();
    std::thread::sleep(Duration::from_millis(200));
    let ran = thread_ran(name);
    let ran_before = ran();
    let (start, mut last, mut served) = (Instant::now(), used(&memory), 0u64);
    while start.elapsed() < run {
        let now = used(&memory);
        served += u64::from(now.wrapping_sub(last));
        last = now;
        std::thread::sleep(Duration::from_micros(200));
    }
    let per_second = served as f64 / start.elapsed().as_secs_f64();
    let per_request = (ran() - ran_before) as f64 / served as f64;
    println!("CPU {name}: {per_request:.1} ns of the device's thread per request");
    let stopping = Instant::now();
    feeding.store(false, Ordering::SeqCst);
    feeder.join().unwrap();
    let joined = stopping.elapsed();
    let given: u16 = memory.read_obj(GuestAddress(AVAILABLE + 2)).unwrap();
    let waiting = given.wrapping_sub(used(&memory));
    let quieting = Instant::now();
    device.quiesce().expect("quiet");
    let busy = quieting.elapsed();
    println!(
        "PARTS {name}: feeder ended {} us, {waiting} requests waiting, quiet {} us, {} left unserved",
        joined.as_micros(),
        busy.as_micros(),
        given.wrapping_sub(used(&memory))
    );
    device
        .activate(Activation {
            activated: Activated::AfterPause,
            memory: memory.clone(),
            features: VERSION_1,
            queues: vec![None],
        })
        .expect("activated again");
    let quieting = Instant::now();
    device.quiesce().expect("quiet");
    let idle = quieting.elapsed();
    // The machine outlives its devices, as in a vmm: its interrupts, and
    // the virtual machine they hold, are let go of only now.
    drop(msix);
    println!(
        "BENCH {name}: {per_second:.0} requests/s; quiet after a full ring {} us, idle {} us",
        busy.as_micros(),
        idle.as_micros()
    );
}

#[test]
#[ignore = "a measurement: needs /dev/kvm, run as root by hand"]
fn how_fast_the_vmm_s_block_serves_a_full_ring() {
    let memory = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x80_0000)]).unwrap();
    let file = vmm_sys_util::tempfile::TempFile::new().unwrap().into_file();
    file.set_len(64 << 20).unwrap();
    let chains = 64;
    let queue = ring(&memory, chains, &[16, 4096, 1], &|header| {
        memory.write_obj(0u32, GuestAddress(header)).unwrap();
        memory.write_obj(0u64, GuestAddress(header + 8)).unwrap();
    });
    let block =
        super::block::Block::new(&virtax_machine::BlockName::from("bench"), file, 1, None).unwrap();
    measure(
        "block",
        Box::new(block),
        memory,
        queue,
        chains,
        3,
        Duration::from_secs(2),
    );
}

#[test]
#[ignore = "a measurement: needs /dev/kvm, run as root by hand"]
fn how_fast_the_vmm_s_pmem_serves_a_full_ring() {
    let memory = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), 0x80_0000)]).unwrap();
    let chains = 128;
    let queue = ring(&memory, chains, &[4, 4], &|request| {
        memory.write_obj(0u32, GuestAddress(request)).unwrap();
    });
    measure(
        "pmem",
        Box::new(super::pmem::Pmem::new(0, 0)),
        memory,
        queue,
        chains,
        2,
        Duration::from_secs(2),
    );
}
