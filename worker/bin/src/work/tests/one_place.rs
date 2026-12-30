//! A point that lists two regions at one place (a run that ended unseen
//! left one beside the next, or public 2966's borrowed one): a start or a
//! wake from it makes one region for that place, the point's own machine's
//! made last; never another machine's.

use super::super::one_per_place;
use crate::names::{MachineId, MemoryLayerName};
use crate::state::Region;

const GIB: u64 = 1 << 30;

fn region(at: u64, layers: &[&str]) -> Region {
    Region {
        at,
        size: GIB,
        layers: layers
            .iter()
            .map(|layer| MemoryLayerName::from(*layer))
            .collect(),
    }
}

fn newest(regions: &[Region]) -> Vec<&str> {
    regions
        .iter()
        .map(|region| region.layers.last().map_or("", |layer| layer.0.as_str()))
        .collect()
}

/// Two regions at 0, both the machine's own: the one made last is made.
#[test]
fn of_two_own_regions_at_one_place_the_one_made_last_is_made() {
    let (kept, said) = one_per_place(
        &MachineId::from("m"),
        vec![region(0, &["base", "m.18ed02"]), region(0, &["m.18ed05"])],
    )
    .expect("started");
    assert_eq!(newest(&kept), ["m.18ed05"]);
    assert_eq!(said.len(), 1, "{said:?}");
}

/// The machine's own region and another machine's at one place: only the
/// machine's own is made, whatever the other's stamp.
#[test]
fn of_an_own_region_and_another_machine_s_at_one_place_only_the_own_is_made() {
    let (kept, said) = one_per_place(
        &MachineId::from("m"),
        vec![region(0, &["m.18ed01"]), region(0, &["other.ffffff"])],
    )
    .expect("started");
    assert_eq!(newest(&kept), ["m.18ed01"]);
    assert!(
        said.iter().any(|said| said.contains("another machine's")),
        "{said:?}"
    );
}

/// A place whose regions are all another machine's refuses the start, in
/// words.
#[test]
fn a_place_of_only_another_machine_s_regions_refuses_the_start() {
    let refused = one_per_place(
        &MachineId::from("m"),
        vec![region(0, &["other.18ed01"]), region(0, &["other.18ed02"])],
    )
    .expect_err("refused");
    assert!(
        refused.contains("no region of the machine's own"),
        "{refused}"
    );
}

/// A copy started from such a point takes the rule by the POINT's machine:
/// the source's own regions, never by the copy's id.
#[test]
fn a_copy_takes_the_rule_by_the_point_s_machine() {
    let (kept, _) = one_per_place(
        &MachineId::from("src"),
        vec![
            region(0, &["src.10"]),
            region(0, &["src.20"]),
            region(GIB, &["src.30"]),
        ],
    )
    .expect("started");
    assert_eq!(newest(&kept), ["src.20", "src.30"]);
}

/// A sound point, its regions apart, is made as it is.
#[test]
fn a_sound_point_is_made_as_it_is() {
    let regions = vec![region(0, &["base", "m.18ed01"]), region(GIB, &["m.18ed02"])];
    let (kept, said) = one_per_place(&MachineId::from("m"), regions.clone()).expect("started");
    assert_eq!(kept, regions);
    assert!(said.is_empty());
}
