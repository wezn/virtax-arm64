use super::*;
use virtax_cluster::proto::{MemoryRegion, Placed, PointTaken, Taken as Took};
use virtax_machine::proto::Phase;

const A: &str = "mch_0123456789abcdef0123";
const B: &str = "mch_fedcba9876543210fedc";
const GIB: u64 = 1 << 30;

/// The point `point` of machine `machine`, its regions each where it starts
/// and its layers bottom to top.
fn taken(state: &mut State, point: &str, machine: &str, regions: &[(u64, &[&str])]) {
    let Ok(_) = state.put::<Taken>(PointTaken {
        point: point.to_owned(),
        machine: machine.to_owned(),
        taken: Some(Took {
            memory: regions
                .iter()
                .map(|(at, layers)| MemoryRegion {
                    at: *at,
                    size: GIB,
                    layers: layers.iter().map(|layer| (*layer).to_owned()).collect(),
                })
                .collect(),
            disks: Vec::new(),
        }),
        kept: false,
    });
}

fn own(machine: &str, stamp: &str) -> String {
    format!("{machine}.{stamp}")
}

/// `machine` hibernated, from its point `point`.
fn hibernated(state: &mut State, machine: &str, point: &str) {
    let mut placed = Placed {
        id: machine.to_owned(),
        from: Some(point.to_owned()),
        ..Default::default()
    };
    placed.set_wanted(Phase::Hibernated);
    placed.set_phase(Phase::Hibernated);
    let Ok(_) = state.put::<Machines>(placed);
}

fn said(state: &State, point: &str) -> Option<Borrowed> {
    borrowed(state)
        .into_iter()
        .find(|found| found.point == point)
}

/// The first point taken on a borrowed region has the other machine's live
/// layer newest in it: said, as certain, with both machines.
#[test]
fn the_first_point_taken_on_a_borrowed_region_is_said_with_both_machines() {
    let mut state = State::default();
    let (mine, theirs, under) = (own(A, "a1"), own(B, "b2"), own(B, "b0"));
    taken(
        &mut state,
        "pnt_1",
        A,
        &[(0, &[&mine]), (GIB, &[&under, &theirs])],
    );
    assert_eq!(
        said(&state, "pnt_1"),
        Some(Borrowed {
            point: String::from("pnt_1"),
            machine: String::from(A),
            other: String::from(B),
            sure: Sure::Certain,
            hibernation: false,
        })
    );
}

/// A second capture on a borrowed region has the machine's own layer newest
/// over the other's; the borrowed region still lies where the machine's own
/// does: said, as certain.
#[test]
fn a_second_capture_on_a_borrowed_region_is_said() {
    let mut state = State::default();
    let (a1, a2, a3, b0, b1) = (
        own(A, "a1"),
        own(A, "a2"),
        own(A, "a3"),
        own(B, "b0"),
        own(B, "b1"),
    );
    taken(
        &mut state,
        "pnt_2",
        A,
        &[(0, &[&a1, &a2]), (0, &[&b0, &b1, &a3])],
    );
    let found = said(&state, "pnt_2").expect("said");
    assert_eq!(found.sure, Sure::Certain);
    assert_eq!(found.other, B);
}

/// A hibernation taken after a capture on a borrowed region is said as one
/// not to wake.
#[test]
fn a_hibernation_after_a_capture_on_a_borrowed_region_is_said_as_not_to_wake() {
    let mut state = State::default();
    let (a1, a2, b1, a3) = (own(A, "a1"), own(A, "a2"), own(B, "b1"), own(A, "a3"));
    taken(
        &mut state,
        "pnt_h",
        A,
        &[(0, &[&a1, &a2]), (0, &[&b1, &a3])],
    );
    hibernated(&mut state, A, "pnt_h");
    let found = said(&state, "pnt_h").expect("said");
    assert_eq!((found.sure, found.hibernation), (Sure::Certain, true));
}

/// A machine started from another machine's point that is still there lies
/// on that point's layers, its own newest, in no other region's place: not
/// said.
#[test]
fn a_copy_of_a_point_that_is_still_there_is_not_said() {
    let mut state = State::default();
    let (theirs, mine) = (own(B, "b1"), own(A, "a1"));
    taken(&mut state, "pnt_b", B, &[(0, &["base", &theirs])]);
    taken(&mut state, "pnt_a", A, &[(0, &["base", &theirs, &mine])]);
    assert_eq!(said(&state, "pnt_a"), None);
    assert_eq!(said(&state, "pnt_b"), None);
}

/// A copy of a point removed since lies on a layer of the other machine's
/// that no point of it lists, as a borrowed region does: said only as "may
/// be", and never as a hibernation not to wake.
#[test]
fn a_copy_of_a_point_removed_since_is_said_only_as_may_be() {
    let mut state = State::default();
    let (theirs, mine) = (own(B, "b1"), own(A, "a1"));
    taken(&mut state, "pnt_a", A, &[(0, &["base", &theirs, &mine])]);
    hibernated(&mut state, A, "pnt_a");
    let found = said(&state, "pnt_a").expect("said as may be");
    assert_eq!(found.sure, Sure::MayBe);
    assert_eq!(found.other, B);
}

/// A layer whose name is not one the worker gives an own layer (a provided
/// layer, or any other) names no machine: nothing is said.
#[test]
fn a_layer_not_named_as_an_own_layer_names_no_machine() {
    let mut state = State::default();
    taken(
        &mut state,
        "pnt_3",
        A,
        &[
            (0, &["lyr_base"]),
            (GIB, &["mch_short.18ed"]),
            (2 * GIB, &[&format!("{B}.notHex")]),
        ],
    );
    assert_eq!(borrowed(&state), Vec::new());
}

/// Each point is said once when first found, and again only after
/// SAID_AGAIN while it is there; one gone is forgotten.
#[test]
fn each_point_is_said_once_and_again_only_after_a_while() {
    let found = vec![Borrowed {
        point: String::from("pnt_1"),
        machine: String::from(A),
        other: String::from(B),
        sure: Sure::Certain,
        hibernation: false,
    }];
    let mut said = BTreeMap::new();
    let now = Instant::now();
    say(&mut said, &found, now);
    let first = said["pnt_1"];
    say(&mut said, &found, now + std::time::Duration::from_secs(60));
    assert_eq!(said["pnt_1"], first, "not said again within SAID_AGAIN");
    let later = now + virtax_cluster::proposer::SAID_AGAIN;
    say(&mut said, &found, later);
    assert_eq!(said["pnt_1"], later, "said again after it");
    say(&mut said, &[], later);
    assert!(said.is_empty(), "a point gone is forgotten");
}

/// Two regions of a point that overlap with only the machine's own layers in
/// them are not another machine's memory: nothing is said of it here.
#[test]
fn an_overlap_of_only_the_machine_s_own_layers_is_not_said() {
    let mut state = State::default();
    let (a1, a2) = (own(A, "a1"), own(A, "a2"));
    taken(&mut state, "pnt_o", A, &[(0, &[&a1]), (0, &[&a2])]);
    assert_eq!(said(&state, "pnt_o"), None);
}
