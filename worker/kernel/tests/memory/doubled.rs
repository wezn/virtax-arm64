use virtax_host_module::{Control, PAGE};

use crate::common::{forgotten, freeze, frozen_layer, mapped, removed};

const PAGES: u64 = 65536;

fn held(control: &Control) -> u64 {
    control
        .held()
        .expect("the test machine can do this")
        .in_memory
        .0
}

/// A machine of 256 MiB that wrote all of its memory, captured and removed,
/// and a machine started from its point that writes all of its memory again:
/// each page it writes is copied up into its own layer, and the point's page
/// under it is kept too, so the host holds twice its memory for it while
/// the point's layer is kept.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_machine_started_from_a_point_that_writes_all_its_memory_holds_it_twice() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let before = held(&control);
    let (region, mapping) = mapped(&control, PAGES, &[], &format!("first-{run}"));
    for index in 0..PAGES {
        mapping.write(index, 1);
    }
    let captured = freeze(&control, &region);
    let point = frozen_layer(&captured);
    removed(&control, vec![(captured, mapping)]);
    assert_eq!(
        held(&control) - before,
        PAGES * PAGE,
        "the point holds the machine's memory"
    );
    let (fork, mapping) = mapped(
        &control,
        PAGES,
        std::slice::from_ref(&point),
        &format!("fork-{run}"),
    );
    assert_eq!(
        held(&control) - before,
        PAGES * PAGE,
        "a start takes nothing yet"
    );
    for index in 0..PAGES {
        mapping.write(index, 2);
    }
    assert_eq!(
        held(&control) - before,
        2 * PAGES * PAGE,
        "every page written is held twice: the machine's own and the point's under it"
    );
    assert_eq!(mapping.page(7)[100], 2);
    removed(&control, vec![(fork, mapping)]);
    assert_eq!(
        held(&control) - before,
        PAGES * PAGE,
        "the machine's own pages go with it, and the point's stay"
    );
    forgotten(&control, [&point]);
    assert_eq!(held(&control), before, "and go with the point's layer");
}
