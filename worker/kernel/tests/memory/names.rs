use virtax_host_module::{PAGE, RegionName};
use virtax_machine::Bytes;

use crate::common::own;

/// The load and the count of a region's name, `region-<load>-<count>`.
fn parts(name: &RegionName) -> (String, u64) {
    let rest = name
        .as_str()
        .strip_prefix("region-")
        .unwrap_or_else(|| panic!("{name} is a region's name"));
    let (load, count) = rest
        .split_once('-')
        .unwrap_or_else(|| panic!("{name} names its load"));
    assert_eq!(load.len(), 16, "{name}'s load is 16 digits");
    assert!(
        load.bytes()
            .all(|digit| digit.is_ascii_hexdigit() && !digit.is_ascii_uppercase()),
        "{name}'s load is hexadecimal"
    );
    (
        load.to_owned(),
        count
            .parse()
            .unwrap_or_else(|_| panic!("{name} ends in its count")),
    )
}

/// Every region's name holds what names the module's load: two regions of
/// one load share it, and their counts differ.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_region_s_name_holds_the_module_s_load_and_two_of_one_load_share_it() {
    let control = crate::common::open().unwrap();
    let first = control
        .create(Bytes(4 * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let second = control
        .create(Bytes(4 * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let (first_load, first_count) = parts(&first.name);
    let (second_load, second_count) = parts(&second.name);
    assert_eq!(first_load, second_load, "one load");
    assert!(
        second_count > first_count,
        "{} after {}",
        second.name,
        first.name
    );
    assert!(
        first.name.as_str().len() <= 44,
        "{} fits a name",
        first.name
    );
    control.remove(&first.name).unwrap().unwrap();
    control.remove(&second.name).unwrap().unwrap();
}

/// A region's name is one region's for good: after the module is loaded
/// anew (here, a module that names its next region as if it were, at the
/// count of a region of the load before), no region it makes has that
/// region's name, which a worker may have kept for the machine it was made
/// for.
#[test]
#[ignore = "needs root and the host module loaded"]
fn no_region_after_a_new_load_is_given_the_name_of_one_from_the_load_before() {
    crate::away::test_hooks();
    let control = crate::common::open().unwrap();
    let before = control
        .create(Bytes(4 * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    let (before_load, count) = parts(&before.name);
    control.remove(&before.name).unwrap().unwrap();
    let anew = crate::away::hook("as_loaded_anew");
    std::fs::write(&anew, format!("{count}\n")).expect("the module takes the test's hook");
    let after = control
        .create(Bytes(4 * PAGE), &[], &own())
        .unwrap()
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(&anew).unwrap().trim(),
        "0",
        "the module named a region as loaded anew"
    );
    let (after_load, after_count) = parts(&after.name);
    assert_eq!(
        after_count, count,
        "the count of the region of the load before"
    );
    assert_ne!(
        after.name, before.name,
        "the name of a region of the load before"
    );
    assert_ne!(after_load, before_load, "a load drawn anew");
    control.remove(&after.name).unwrap().unwrap();
}
