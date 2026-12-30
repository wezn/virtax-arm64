//! A machine's first write to a page no layer has takes nothing out of any
//! region's sight; one to a page its own layer held as zeros still takes the
//! zero page out of every mapping that may show it.

use virtax_host_module::{Memory, PAGE};
use virtax_machine::Bytes;

use crate::common::{mapped, memory, own, removed};
use crate::mapping::Mapping;

/// Where in its page `Mapping::write` writes its byte.
const WRITTEN_AT: usize = 100;

/// How many times the module took pages of a region out of its mappings.
fn zaps() -> u64 {
    std::fs::read_to_string(crate::away::hook("zaps"))
        .expect("the module says it")
        .trim()
        .parse()
        .expect("a number")
}

/// A second mapping of the memory `name`, as another process of the vmm's
/// (or KVM's own view of it) has: what one writes the other must read.
fn again(name: &str) -> Mapping {
    Mapping::of(
        Memory::take(&memory(name))
            .expect("the test machine can do this")
            .expect("the memory is there"),
    )
}

/// One region reads a page nobody wrote, so that the zero page is mapped on
/// the host; another writes 4,096 pages no layer has, each for the first
/// time: none of those writes takes anything out of sight. Each fresh page
/// read before its write through a second mapping is read there as written
/// afterwards: the read marked it, and its write took the zero page out.
#[test]
#[ignore = "needs root and the host module loaded"]
fn first_writes_to_pages_no_layer_has_take_nothing_out_of_sight() {
    crate::away::test_hooks();
    const FRESH: u64 = 4096;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (reader, reading) = mapped(&control, 16, &[], &format!("fresh-reader-{run}"));
    assert_eq!(
        reading.page(3)[WRITTEN_AT],
        0,
        "a page nobody wrote reads as zeros"
    );
    let name = format!("fresh-writer-{run}");
    let (writer, writing) = mapped(&control, FRESH + 1, &[], &name);
    let before = zaps();
    for index in 0..FRESH {
        writing.write(index, 0x5a);
    }
    let fresh_zaps = zaps() - before;
    // A page read through another mapping before it is first written.
    let other = again(&name);
    assert_eq!(
        other.page(FRESH)[WRITTEN_AT],
        0,
        "a page nobody wrote reads as zeros"
    );
    writing.write(FRESH, 0x77);
    assert_eq!(
        other.page(FRESH)[WRITTEN_AT],
        0x77,
        "the other mapping reads the page as written, not the zero page it read"
    );
    println!(
        "virtax-try: {FRESH} first writes to pages no layer has took {fresh_zaps} pages out of sight"
    );
    drop(other);
    removed(&control, vec![(reader, reading), (writer, writing)]);
    assert_eq!(
        fresh_zaps, 0,
        "a first write to a page no layer has takes nothing out of sight"
    );
}

/// A page the own layer holds as the zero page (laid as zeros before the
/// region is mapped), read through one mapping and then written through another: the
/// first mapping reads it as written, the zero page taken out of it.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_first_write_to_a_page_held_as_zeros_takes_the_zero_page_out_of_every_mapping() {
    const PAGES: u64 = 16;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let region = control
        .create(Bytes(PAGES * PAGE), &[], &own())
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    control
        .write_zeros(
            &region.name,
            virtax_host_module::Pages {
                from: Bytes(0),
                size: Bytes(PAGES * PAGE),
            },
        )
        .expect("the module answers")
        .expect("the zero page is laid");
    let name = format!("held-zeros-{run}");
    control
        .map(&region.name, &memory(&name), Bytes(0))
        .expect("the test machine can do this")
        .expect("the region is there");
    let first = again(&name);
    let second = again(&name);
    for index in 0..PAGES {
        assert_eq!(first.page(index)[WRITTEN_AT], 0, "laid as zeros");
    }
    for index in 0..PAGES {
        second.write(index, 0x33);
    }
    for index in 0..PAGES {
        assert_eq!(
            first.page(index)[WRITTEN_AT],
            0x33,
            "page {index} reads as written through the other mapping"
        );
    }
    drop(second);
    removed(&control, vec![(region, first)]);
}
