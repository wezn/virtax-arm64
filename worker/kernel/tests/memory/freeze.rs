use std::time::{Duration, Instant};

use virtax_host_module::{PAGE, Storage};

use crate::common::{
    Base, forgotten, freeze, frozen_layer, mapped, pages, read_out, removed, stamped, striped,
    threads,
};

#[test]
#[ignore = "needs root and the host module loaded"]
fn freeze_and_written_hold_while_threads_write() {
    const BUSY: u64 = 4096;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let base = Base::imported(&control, "busy", BUSY);
    let threads = threads();
    let (region, mapping) = mapped(
        &control,
        BUSY,
        std::slice::from_ref(&base.layer),
        &format!("busy-{run}"),
    );
    let stop = std::sync::atomic::AtomicBool::new(false);
    let mut frozen = Vec::new();
    let mut reported = std::collections::BTreeSet::new();
    let passes: Vec<u8> = std::thread::scope(|scope| {
        let writers: Vec<_> = (0..threads)
            .map(|thread| {
                let memory = mapping.address();
                let stop = &stop;
                scope.spawn(move || {
                    let length = BUSY.div_ceil(threads as u64);
                    let pages = thread as u64 * length..((thread as u64 + 1) * length).min(BUSY);
                    let mut pass = 0u8;
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                        pass = pass.wrapping_add(1);
                        for index in pages.clone() {
                            memory.write(index, pass);
                        }
                    }
                    pass
                })
            })
            .collect();
        for _ in 0..3 {
            std::thread::sleep(std::time::Duration::from_millis(30));
            for run in control.written(&region.name, region.size).unwrap().unwrap() {
                reported.extend(run.from.0 / PAGE..(run.from.0 + run.size.0) / PAGE);
            }
            let shared = frozen_layer(&freeze(&control, &region));
            let first = read_out(&storage, &shared);
            let held = control.holds(&shared).unwrap().unwrap();
            frozen.push((shared, first, held));
        }
        std::thread::sleep(std::time::Duration::from_millis(30));
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        writers
            .into_iter()
            .map(|writer| writer.join().unwrap())
            .collect()
    });
    for (shared, first, held) in &frozen {
        assert!(!first.is_empty());
        assert_eq!(
            &read_out(&storage, shared),
            first,
            "{shared} never changes once frozen"
        );
        assert_eq!(&control.holds(shared).unwrap().unwrap(), held);
    }
    println!(
        "virtax-try: froze 3 times while {threads} threads wrote; each frozen layer read out the same before and after the writes went on"
    );
    for run in control.written(&region.name, region.size).unwrap().unwrap() {
        reported.extend(run.from.0 / PAGE..(run.from.0 + run.size.0) / PAGE);
    }
    assert_eq!(
        reported.len() as u64,
        BUSY,
        "every page written was reported"
    );
    let length = BUSY.div_ceil(threads as u64);
    for index in 0..BUSY {
        let pass = passes[usize::try_from(index / length).unwrap()];
        assert_eq!(mapping.page(index), stamped(index, pass), "page {index}");
    }
    assert_eq!(
        control.written(&region.name, region.size).unwrap().unwrap(),
        vec![]
    );
    for index in 0..BUSY {
        mapping.write(index, 0x11);
    }
    assert_eq!(
        pages(&control.written(&region.name, region.size).unwrap().unwrap()),
        vec![(0, BUSY)],
        "no page was left writable unseen"
    );
    println!(
        "virtax-try: written saw every page while they were written, and afterwards none was left writable unseen"
    );
    let last = freeze(&control, &region);
    assert_eq!(last.chain.under.len(), 5);
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&frozen_layer(&last)]);
    forgotten(&control, frozen.iter().map(|(shared, _, _)| shared));
    base.forgotten(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn freeze_holds_a_running_machine_briefly() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let threads = threads();
    let sizes: Vec<u64> = std::env::var("VIRTAX_TRY_FREEZE_MIB")
        .ok()
        .filter(|sizes| !sizes.is_empty())
        .unwrap_or_else(|| "512".into())
        .split(',')
        .map(|mib| mib.parse().unwrap())
        .collect();
    for mib in sizes {
        let total = mib << 8;
        let (region, mapping) = mapped(&control, total, &[], &format!("brief-{mib}-{run}"));
        let written = |index: u64| index % 512 < 128 || index.is_multiple_of(97);
        striped(threads, &[&mapping], total, |memory, index| {
            if written(index) {
                memory.write(index, 0x5e);
            } else {
                let _ = memory.read(index);
            }
        });
        let started = std::time::Instant::now();
        let frozen = freeze(&control, &region);
        let first = started.elapsed();
        let shared = frozen_layer(&frozen);
        let held = control.holds(&shared).unwrap().unwrap();
        striped(threads, &[&mapping], total, |memory, index| {
            if index.is_multiple_of(4096) {
                memory.write(index, 0x6f);
            }
        });
        let started = std::time::Instant::now();
        let again = freeze(&control, &region);
        let second = started.elapsed();
        println!(
            "virtax-try: freeze of {mib} MiB with every page mapped and {} MiB written took {:.2} ms; frozen again after {} more pages were written, {:.2} ms",
            held.iter().map(|run| run.size.0).sum::<u64>() >> 20,
            first.as_secs_f64() * 1000.0,
            total / 4096,
            second.as_secs_f64() * 1000.0
        );
        for index in [0, 1, 200, 511, 97 * 3, 4096 + 1] {
            mapping.write(index, 0x7a);
        }
        assert_eq!(
            pages(&control.holds(&again.chain.own).unwrap().unwrap()),
            vec![(0, 2), (200, 1), (97 * 3, 1), (511, 1), (4096 + 1, 1)],
            "after a freeze the next write to any page copies into the new own layer"
        );
        assert_eq!(control.holds(&shared).unwrap().unwrap(), held);
        let outgoing = storage.outgoing(&shared).unwrap().unwrap();
        let mut page = vec![0; PAGE as usize];
        outgoing.read(PAGE, &mut page).unwrap();
        assert_eq!(
            page[100], 0x5e,
            "the frozen layer keeps what was written before the freeze"
        );
        drop(outgoing);
        let second_shared = frozen_layer(&again);
        removed(&control, vec![(again, mapping)]);
        forgotten(&control, [&second_shared, &shared]);
    }
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_region_is_frozen_forty_times_and_reads_every_page_from_the_layer_it_was_written_in() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (mut region, mapping) = mapped(&control, 64, &[], &format!("deep-{run}"));
    let mut shared = Vec::new();
    for round in 0..40u8 {
        mapping.write(u64::from(round), round + 1);
        region = freeze(&control, &region);
        shared.push(frozen_layer(&region));
    }
    for round in 0..40u8 {
        assert_eq!(
            mapping.page(u64::from(round))[100],
            round + 1,
            "a page written before freeze {round} reads through every layer above it"
        );
    }
    println!(
        "virtax-try: a region frozen 40 times reads each page from the layer it was written in"
    );
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, shared.iter().rev());
}

fn minor_faults() -> i64 {
    // SAFETY: getrusage fills the struct it is given.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: RUSAGE_SELF and a valid struct to fill.
    assert_eq!(unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) }, 0);
    usage.ru_minflt
}

/// What a freeze costs a machine that has most of its memory mapped read
/// only: the freeze's time, and the faults taken when every page is read
/// again after it.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_freeze_of_a_region_mapped_mostly_read_only_is_brief_and_costs_few_faults_after() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let mib: u64 = std::env::var("VIRTAX_TRY_FREEZE_MIB")
        .ok()
        .and_then(|sizes| sizes.split(',').next().and_then(|mib| mib.parse().ok()))
        .unwrap_or(512);
    let total = mib << 8;
    let (region, mapping) = mapped(&control, total, &[], &format!("refault-{mib}-{run}"));
    let threads = threads();
    striped(threads, &[&mapping], total, |memory, index| {
        if index.is_multiple_of(10) {
            memory.write(index, 0x5e);
        } else {
            let _ = memory.read(index);
        }
    });
    let started = std::time::Instant::now();
    let frozen = freeze(&control, &region);
    let took = started.elapsed();
    let before = minor_faults();
    let address = mapping.address();
    for index in 0..total {
        let _ = address.read(index);
    }
    let after = minor_faults() - before;
    println!(
        "virtax-try: freeze of {mib} MiB mapped, a tenth written and the rest read: {:.2} ms; {after} faults reading every page again after it",
        took.as_secs_f64() * 1000.0
    );
    let shared = frozen_layer(&frozen);
    removed(&control, vec![(frozen, mapping)]);
    forgotten(&control, [&shared]);
}

/// Sets the test hook `name` to hold the next written() streak that comes to
/// its point, and says whether one is held there within `within`.
fn hold_written(name: &str, within: Duration) -> bool {
    std::fs::write(crate::away::hook(name), "1\n").expect("the module takes the test's hold");
    held_written(name, within)
}

/// Whether a written() streak is held at the hook `name`, set already,
/// within `within`.
fn held_written(name: &str, within: Duration) -> bool {
    let path = crate::away::hook(name);
    let deadline = Instant::now() + within;
    loop {
        if std::fs::read_to_string(&path)
            .expect("the hook reads")
            .trim()
            == "2"
        {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn let_go(name: &str) {
    std::fs::write(crate::away::hook(name), "0\n").expect("the module lets the hold go");
}

/// Two written() calls on one region at once never leave a page writable
/// that a freeze then takes for read only: the second call took the marks
/// of a write the first call's protect had let fault in, and the first then
/// cleared that page's writable bit while its PTE was still writable. A
/// freeze in between skipped the page, and the machine's next write went
/// into the layer just frozen. Whatever order the module lets two calls run
/// in, the frozen layer reads as it was frozen.
#[test]
#[ignore = "needs root and the host module loaded"]
fn two_written_calls_at_once_never_let_a_write_into_the_layer_a_freeze_froze() {
    crate::away::test_hooks();
    const SIZE: u64 = 64;
    const PAGE_AT: u64 = 5;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (region, mapping) = mapped(&control, SIZE, &[], &format!("written-twice-{run}"));
    mapping.write(PAGE_AT, 0x11);
    let name = region.name.clone();
    let size = region.size;
    let list = {
        let name = name.clone();
        move || {
            let control = crate::common::open().unwrap();
            control.written(&name, size).unwrap().unwrap()
        }
    };

    // The first call holds with the page protected and its writable bit not
    // yet cleared; the machine writes the page again, which faults it
    // writable and marks it.
    let first = std::thread::spawn(list.clone());
    assert!(
        hold_written("hold_written_protected", Duration::from_secs(30)),
        "the first written() call protects the page and holds"
    );
    mapping.write(PAGE_AT, 0x22);
    // A second call takes that mark and holds before its own protect, if the
    // module lets it run beside the first at all.
    let second = std::thread::spawn(list);
    let beside = hold_written("hold_written_taken", Duration::from_secs(1));
    let_go("hold_written_protected");
    first.join().expect("the first written() call ends");
    let frozen = freeze(&control, &region);
    let shared = frozen_layer(&frozen);
    // The machine writes the page after the freeze: it must fault and copy
    // up, never land in the layer just frozen.
    mapping.write(PAGE_AT, 0x33);
    if !beside {
        assert!(
            held_written("hold_written_taken", Duration::from_secs(30)),
            "the second written() call runs once the first has ended"
        );
    }
    let_go("hold_written_taken");
    second.join().expect("the second written() call ends");
    assert_eq!(
        mapping.page(PAGE_AT)[100],
        0x33,
        "the machine reads its own write"
    );

    let (over, reader) = mapped(
        &control,
        SIZE,
        std::slice::from_ref(&shared),
        &format!("written-twice-reader-{run}"),
    );
    let in_frozen = reader.page(PAGE_AT)[100];
    println!(
        "virtax-try: two written() calls at once ({}): the frozen layer reads {in_frozen:#x} where 0x22 was frozen",
        if beside {
            "the second ran beside the first"
        } else {
            "the second waited for the first"
        }
    );
    assert_eq!(
        in_frozen, 0x22,
        "the frozen layer holds what was written before the freeze, not the write after it"
    );
    removed(&control, vec![(over, reader), (frozen, mapping)]);
    forgotten(&control, [&shared]);
}

fn hold_state(name: &str) -> u32 {
    std::fs::read_to_string(crate::away::hook(name))
        .expect("the module says how its hook holds")
        .trim()
        .parse()
        .expect("a number")
}

fn held_within(name: &str, within: Duration) -> bool {
    let until = Instant::now() + within;
    while hold_state(name) != 2 {
        if Instant::now() >= until {
            return false;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    true
}

/// A freeze puts its new own layer on top and is held before it protects the
/// region's pages, so that one mapping of the memory still writes the page
/// now frozen in place. A write through a second mapping copies the page up,
/// and is held once it has copied. A write through the first mapping then
/// lands in the page the machine sees from now on, whichever moment it
/// comes at: what the first mapping wrote reads back through both.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_page_is_unmapped_everywhere_before_it_is_copied_up() {
    crate::away::test_hooks();
    const REGION: u64 = 64;
    const FIRST: usize = 2048;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (region, mapping) = mapped(&control, REGION, &[], &format!("copied-{run}"));
    let first = mapping.address();
    for index in 0..REGION {
        mapping.write(index, 0x11);
    }
    // SAFETY: a byte of the live, writable mapping.
    unsafe { first.0.add(FIRST).write_volatile(0x11) };
    // SAFETY: a second shared mapping of the same memory's descriptor, unmapped below.
    let second = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            mapping.size,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            std::os::fd::AsRawFd::as_raw_fd(mapping.memory.file()),
            0,
        )
    };
    assert_ne!(
        second,
        libc::MAP_FAILED,
        "{}",
        std::io::Error::last_os_error()
    );
    let second = crate::mapping::Address(second.cast());
    let first_mapped = crate::mapping::Address(first.0);
    let (second_at, first_at) = (&second, &first_mapped);
    std::fs::write(crate::away::hook("hold_freeze_protect"), "1\n")
        .expect("the module holds the next freeze");
    let release = |name: &str| {
        std::fs::write(crate::away::hook(name), "0\n").expect("the module lets its hook go");
    };
    let (frozen, held, copied) = std::thread::scope(|scope| {
        let freezing = scope.spawn(|| freeze(&control, &region));
        let held = held_within("hold_freeze_protect", Duration::from_secs(10));
        let mut copied = false;
        if held {
            std::fs::write(crate::away::hook("hold_copied"), "1\n")
                .expect("the module holds the next copy");
            let copying = scope.spawn(|| {
                // SAFETY: the first byte of the second, live, writable mapping.
                unsafe { second_at.0.write_volatile(0x22) };
            });
            copied = held_within("hold_copied", Duration::from_secs(10));
            let writing = scope.spawn(|| {
                // SAFETY: a byte of the first, live, writable mapping.
                unsafe { first_at.0.add(FIRST).write_volatile(0x33) };
            });
            std::thread::sleep(Duration::from_millis(200));
            release("hold_copied");
            copying.join().expect("the copying write ends");
            writing.join().expect("the first mapping's write ends");
        }
        release("hold_copied");
        release("hold_freeze_protect");
        (freezing.join().expect("the freeze ends"), held, copied)
    });
    assert!(
        held,
        "the freeze was held before it protected the region's pages"
    );
    assert!(
        copied,
        "the second mapping's write copied the page up and was held there"
    );
    // SAFETY: bytes of the two live mappings.
    let (through_first, through_second, copying) = unsafe {
        (
            first.0.add(FIRST).read_volatile(),
            second.0.add(FIRST).read_volatile(),
            second.0.read_volatile(),
        )
    };
    // SAFETY: the second mapping, made above with this size.
    unsafe { libc::munmap(second.0.cast(), mapping.size) };
    assert_eq!(copying, 0x22, "the copying write reads back");
    assert_eq!(
        (through_first, through_second),
        (0x33, 0x33),
        "what the first mapping wrote while the page was copied up reads back through both mappings"
    );
    println!(
        "virtax-try: a page is unmapped everywhere before it is copied up: what another mapping wrote meanwhile reads back through both"
    );
    let layer = frozen_layer(&frozen);
    removed(&control, vec![(frozen, mapping)]);
    forgotten(&control, [&layer]);
}

/// Whether a write of the page at `word` unmaps the page anywhere first: the test hook holds the next zap of a range
/// holding the address, and the write waits for it while it is held.
fn write_unmaps(word: *mut u64, value: u64) -> bool {
    use crate::away::{hold_zap_flush, hook};
    std::fs::write(hook("hold_zap_at"), format!("{}\n", word as usize))
        .expect("the module watches this process's zaps");
    std::fs::write(hook("hold_zap_flush"), "1\n").expect("the module holds the next zap");
    let at = word as usize;
    let writing = std::thread::spawn(move || {
        // SAFETY: a word of a live, writable mapping, which outlives the thread.
        unsafe { (at as *mut u64).write_volatile(value) };
    });
    let until = Instant::now() + Duration::from_secs(2);
    let mut unmapped = false;
    while Instant::now() < until && !writing.is_finished() {
        if hold_zap_flush() == 2 {
            unmapped = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    std::fs::write(hook("hold_zap_flush"), "0\n").expect("the module lets the zap go");
    writing.join().expect("the write is done");
    std::fs::write(hook("hold_zap_at"), "0\n").expect("the module lets this process go");
    unmapped
}

/// A region started from a point whose pages another region maps too (the machine the point was taken of, or another
/// started from it): its write to a page it never mapped copies it up and unmaps nothing, as the page is mapped in no
/// mapping of this region; its write to a page it read first unmaps that page first, as the copy-up's order asks.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_copy_up_unmaps_the_page_below_only_where_its_own_region_maps_it() {
    crate::away::test_hooks();
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (source, source_mapping) = mapped(&control, 16, &[], &format!("zap-source-{run}"));
    for index in 0..16 {
        source_mapping.write(index, 0x11);
    }
    let source = freeze(&control, &source);
    let point = frozen_layer(&source);
    for index in 0..16 {
        assert_eq!(
            source_mapping.page(index)[100],
            0x11,
            "the source maps the point's pages"
        );
    }
    let (started, mapping) = mapped(
        &control,
        16,
        std::slice::from_ref(&point),
        &format!("zap-started-{run}"),
    );
    let word = |index: u64| {
        mapping
            .address()
            .0
            .wrapping_add((index * PAGE) as usize)
            .cast::<u64>()
    };
    assert!(
        !write_unmaps(word(3), 0x22),
        "a write to a page this region never mapped unmaps nothing, though the source maps it"
    );
    assert_eq!(mapping.page(3)[0], 0x22);
    assert_eq!(mapping.page(4)[100], 0x11, "a read maps the point's page");
    assert!(
        write_unmaps(word(4), 0x33),
        "a write to a page this region read first unmaps it before it is copied up"
    );
    assert_eq!(mapping.page(4)[0], 0x33);
    assert_eq!(
        pages(&control.holds(&started.chain.own).unwrap().unwrap()),
        vec![(3, 2)],
        "both writes copied their page up"
    );
    assert_eq!(
        source_mapping.page(3)[100],
        0x11,
        "the source still reads the point's page"
    );
    println!("virtax-try: a copy-up unmapped the page below only where its own region mapped it");
    removed(&control, vec![(started, mapping), (source, source_mapping)]);
    forgotten(&control, [&point]);
}

/// A second shared mapping of the same memory as `mapping`, as the storage server has of a machine's memory through the
/// descriptor its vhost-user disk hands it: a disk read lands in the machine's pages through it. Unmapped by `unmap`.
pub(crate) fn mapped_again(mapping: &crate::mapping::Mapping) -> crate::mapping::Address {
    // SAFETY: a new shared mapping of the memory's descriptor, of its size, unmapped by `unmap`.
    let again = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            mapping.size,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            std::os::fd::AsRawFd::as_raw_fd(mapping.memory.file()),
            0,
        )
    };
    assert_ne!(
        again,
        libc::MAP_FAILED,
        "{}",
        std::io::Error::last_os_error()
    );
    crate::mapping::Address(again.cast())
}

pub(crate) fn unmap(again: crate::mapping::Address, mapping: &crate::mapping::Mapping) {
    // SAFETY: a mapping made by `mapped_again` with this size, used no more.
    unsafe { libc::munmap(again.0.cast(), mapping.size) };
}

/// Byte 100 of page `index` at `address` (where `Mapping::write` writes), read.
fn byte_at(address: &crate::mapping::Address, index: u64) -> u8 {
    // SAFETY: a byte of a live mapping of at least `index + 1` pages.
    unsafe { address.0.add((index * PAGE) as usize + 100).read_volatile() }
}

/// Byte 100 of page `index` at `address` (where `Mapping::write` writes), written.
fn write_byte_at(address: &crate::mapping::Address, index: u64, value: u8) {
    // SAFETY: a byte of a live, writable mapping of at least `index + 1` pages.
    unsafe {
        address
            .0
            .add((index * PAGE) as usize + 100)
            .write_volatile(value)
    };
}

/// A write fault that copies a page up into the own layer before a freeze, and is held there while the freeze puts its
/// new layer on top: its page is below once the fault ends, still mapped where the fault mapped it, read only once the
/// freeze protects it. A write to that page through another mapping of the same memory then unmaps it there before it
/// copies it up again, so the first mapping reads what was written through the other.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_copy_up_held_across_a_freeze_keeps_its_page_unmapped_before_a_write_through_another_mapping() {
    crate::away::test_hooks();
    const PAGES: u64 = 16;
    const AT: u64 = 5;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (region, mapping) = mapped(&control, PAGES, &[], &format!("held-across-{run}"));
    for index in 0..PAGES {
        mapping.write(index, 0x11);
    }
    let region = freeze(&control, &region);
    let first_frozen = frozen_layer(&region);
    let first = mapping.address();
    assert_eq!(
        byte_at(&first, AT),
        0x11,
        "the first mapping maps the frozen page"
    );
    let release = |name: &str| {
        std::fs::write(crate::away::hook(name), "0\n").expect("the module lets its hook go");
    };
    std::fs::write(crate::away::hook("hold_copied"), "1\n")
        .expect("the module holds the next copy-up");
    let (region, copied, held) = std::thread::scope(|scope| {
        let writing = scope.spawn(|| write_byte_at(&first, AT, 0x22));
        let copied = held_within("hold_copied", Duration::from_secs(10));
        std::fs::write(crate::away::hook("hold_freeze_faults"), "1\n")
            .expect("the module holds the next freeze");
        let freezing = scope.spawn(|| freeze(&control, &region));
        let held = copied && held_within("hold_freeze_faults", Duration::from_secs(10));
        release("hold_copied");
        writing.join().expect("the copying write ends");
        release("hold_freeze_faults");
        (freezing.join().expect("the freeze ends"), copied, held)
    });
    assert!(
        copied,
        "the first mapping's write copied its page up and was held there"
    );
    assert!(
        held,
        "the freeze put its new layer on top while that copy-up was held"
    );
    assert_eq!(
        byte_at(&first, AT),
        0x22,
        "the first mapping reads its write"
    );
    let again = mapped_again(&mapping);
    write_byte_at(&again, AT, 0x33);
    let (through_first, through_again) = (byte_at(&first, AT), byte_at(&again, AT));
    unmap(again, &mapping);
    assert_eq!(
        (through_first, through_again),
        (0x33, 0x33),
        "a write through another mapping to the page copied up across the freeze reads back through both"
    );
    println!(
        "virtax-try: a page copied up while a freeze put its layer on top is unmapped before a write through another mapping copies it up again"
    );
    let second_frozen = frozen_layer(&region);
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&first_frozen, &second_frozen]);
}

/// A page a read maps from the layer below, and a page the region's own layer held when it was frozen, are each
/// unmapped where they are mapped before a write through another mapping of the same memory copies them up: the first
/// mapping reads what the other wrote.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_page_read_or_frozen_under_one_mapping_is_unmapped_there_before_a_write_through_another() {
    const PAGES: u64 = 16;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (source, source_mapping) =
        mapped(&control, PAGES, &[], &format!("read-under-source-{run}"));
    for index in 0..PAGES {
        source_mapping.write(index, 0x11);
    }
    let source = freeze(&control, &source);
    let point = frozen_layer(&source);
    let (region, mapping) = mapped(
        &control,
        PAGES,
        std::slice::from_ref(&point),
        &format!("read-under-{run}"),
    );
    let first = mapping.address();
    let again = mapped_again(&mapping);
    assert_eq!(byte_at(&first, 2), 0x11, "a read maps the point's page");
    write_byte_at(&again, 2, 0x22);
    let read_then_written = byte_at(&first, 2);
    assert_eq!(byte_at(&first, 7), 0x11, "a read maps the point's page");
    write_byte_at(&first, 9, 0x44);
    let region = freeze(&control, &region);
    let frozen = frozen_layer(&region);
    write_byte_at(&again, 7, 0x33);
    write_byte_at(&again, 9, 0x55);
    let (read_frozen_written, own_frozen_written) = (byte_at(&first, 7), byte_at(&first, 9));
    unmap(again, &mapping);
    assert_eq!(
        read_then_written, 0x22,
        "a page read through one mapping reads a write through another"
    );
    assert_eq!(
        read_frozen_written, 0x33,
        "a page read through one mapping, then frozen under it, reads a write through another"
    );
    assert_eq!(
        own_frozen_written, 0x55,
        "an own page frozen under one mapping reads a write through another"
    );
    println!(
        "virtax-try: pages read, or frozen, under one mapping read what another mapping wrote to them"
    );
    removed(&control, vec![(region, mapping), (source, source_mapping)]);
    forgotten(&control, [&frozen, &point]);
}
