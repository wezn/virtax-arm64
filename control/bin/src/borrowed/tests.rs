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

/// `machine`'s current region `ordinal`, its layers oldest first.
fn region(state: &mut State, machine: &str, ordinal: u64, layers: &[&str]) {
    let Ok(_) = state.put::<Regions>(virtax_cluster::state::Region {
        ordinal,
        region: virtax_cluster::proto::MachineRegion {
            machine: machine.to_owned(),
            at: ordinal * GIB,
            size: GIB,
            layers: layers.iter().map(|layer| (*layer).to_owned()).collect(),
        },
    });
}

fn runs(state: &State, machine: &str) -> Option<(Vec<String>, Role)> {
    running_over(state)
        .into_iter()
        .find(|found| found.machine == machine)
        .map(|found| (found.others, found.role))
}

fn of(machines: &[&str]) -> Vec<String> {
    machines
        .iter()
        .map(|machine| (*machine).to_owned())
        .collect()
}

const C: &str = "mch_00000000000000000c0c";

/// The report's three machines after their three captures and 0.1.27's
/// pick: B runs on its region, whose live layer A's freeze named for A; A on
/// a region made from its point over B's frozen layers; C on A's region.
/// No machine's chain holds a layer another runs on now, and whose layer
/// lies above whose own is no sign (a merge before this release could leave
/// a sound copy's so): none is said.
#[test]
fn the_report_s_three_machines_after_the_pick_are_not_said_without_a_live_layer_under_another() {
    let mut state = State::default();
    let (b0, a_s, a_s0, a_new) = (own(B, "b0"), own(A, "a5"), own(A, "a1"), own(A, "a7"));
    let (a0, a2, c3, c_s3) = (own(A, "a0"), own(A, "a2"), own(C, "c3"), own(C, "c6"));
    region(&mut state, B, 0, &[&b0, &a_s]);
    region(&mut state, A, 0, &[&b0, &a_s0, &a_new]);
    region(&mut state, C, 0, &[&a0, &c_s3]);
    taken(
        &mut state,
        "pnt_a1",
        A,
        &[(0, &[&b0, &a_s0]), (0, &[&a0, &a2, &c3])],
    );
    assert_eq!(running_over(&state), Vec::new());
}

/// A machine on a layer another runs on now: said to run on the other's
/// memory, the other to run on its own.
#[test]
fn a_machine_on_a_layer_another_runs_on_is_said_with_both_machines() {
    let mut state = State::default();
    let (b0, b1, a1) = (own(B, "b0"), own(B, "b1"), own(A, "a1"));
    region(&mut state, B, 0, &[&b0, &b1]);
    region(&mut state, A, 0, &[&b0, &b1, &a1]);
    assert_eq!(runs(&state, A), Some((of(&[B]), Role::RunsOnOthers)));
    assert_eq!(runs(&state, B), Some((of(&[A]), Role::Copied)));
}

/// A copy over its source's point, the source running on past it: silent.
#[test]
fn a_copy_over_its_running_source_s_point_is_not_said() {
    let mut state = State::default();
    let (b0, b2, a1) = (own(B, "b0"), own(B, "b2"), own(A, "a1"));
    taken(&mut state, "pnt_b", B, &[(0, &[&b0])]);
    region(&mut state, B, 0, &[&b0, &b2]);
    region(&mut state, A, 0, &[&b0, &a1]);
    taken(&mut state, "pnt_a", A, &[(0, &[&b0, &a1])]);
    assert_eq!(running_over(&state), Vec::new());
}

/// A copy of a copy, on the point of the copy it was made from, whose own
/// base is its source's, all three running: silent.
#[test]
fn a_copy_of_a_copy_is_not_said() {
    let mut state = State::default();
    let (s0, s1, a1, a2, c1) = (
        own(B, "b0"),
        own(B, "b1"),
        own(A, "a1"),
        own(A, "a2"),
        own(C, "c1"),
    );
    taken(&mut state, "pnt_b", B, &[(0, &[&s0])]);
    taken(&mut state, "pnt_a", A, &[(0, &[&s0, &a1])]);
    region(&mut state, B, 0, &[&s0, &s1]);
    region(&mut state, A, 0, &[&s0, &a1, &a2]);
    region(&mut state, C, 0, &[&s0, &a1, &c1]);
    assert_eq!(running_over(&state), Vec::new());
}

/// A line of copies whose earlier machines are gone: silent.
#[test]
fn a_line_of_copies_whose_ancestors_are_gone_is_not_said() {
    let mut state = State::default();
    let (c0, b0, a1) = (own(C, "c0"), own(B, "b0"), own(A, "a1"));
    region(&mut state, A, 0, &[&c0, &b0, &a1]);
    assert_eq!(running_over(&state), Vec::new());
}

/// A machine after its own merge, a move and a wake: its own layers only,
/// its points listing them: silent.
#[test]
fn a_machine_after_its_own_merge_a_move_and_a_wake_is_not_said() {
    let mut state = State::default();
    let (merged, a3, a4) = (own(A, "a2"), own(A, "a3"), own(A, "a4"));
    taken(&mut state, "pnt_a", A, &[(0, &[&merged, &a3])]);
    region(&mut state, A, 0, &[&merged, &a3, &a4]);
    region(&mut state, A, 1, &[&own(A, "a5")]);
    assert_eq!(running_over(&state), Vec::new());
}

/// Layers named otherwise than a machine's own: a layer another machine
/// runs on now is found by its name whatever the name; the signs read from
/// whose a layer is say nothing of such layers.
#[test]
fn a_layer_another_runs_on_is_found_whatever_its_name_and_the_others_need_own_names() {
    let mut state = State::default();
    region(&mut state, "m-b", 0, &["b0", "b1"]);
    region(&mut state, A, 0, &["b0", "b1", &own(A, "a1")]);
    assert_eq!(runs(&state, A), Some((of(&["m-b"]), Role::RunsOnOthers)));
    let mut state = State::default();
    region(&mut state, A, 0, &[&own(A, "a0"), "b-old", "b-newest"]);
    assert_eq!(running_over(&state), Vec::new());
}

/// The rows of the worker's own test of the report's three captures (a: rb,
/// ra; c: ra, rc; a: rb, ra), before any start from them: A runs on B's
/// memory (B's region, which B runs on, under A's) and on C's (C's live
/// layer under A's newest): A is told so with both. B, whose row is its own
/// alone, runs on its own. C, on A's layers itself, is not said: what lies
/// above whose own is no sign.
#[test]
fn the_worker_s_three_captures_say_a_on_b_s_and_c_s_live_layers_and_c_no_longer() {
    let mut state = State::default();
    let (b_made, a_made, c_made) = (own(B, "01"), own(A, "02"), own(C, "03"));
    let (a_1, a_2, c_3, c_4, a_5, a_6) = (
        own(A, "04"),
        own(A, "05"),
        own(C, "06"),
        own(C, "07"),
        own(A, "08"),
        own(A, "09"),
    );
    taken(&mut state, "pnt_a1", A, &[(0, &[&b_made]), (0, &[&a_made])]);
    taken(
        &mut state,
        "pnt_c",
        C,
        &[(0, &[&a_made, &a_2]), (0, &[&c_made])],
    );
    taken(
        &mut state,
        "pnt_a2",
        A,
        &[(0, &[&b_made, &a_1]), (0, &[&a_made, &a_2, &c_3])],
    );
    region(&mut state, A, 0, &[&b_made, &a_1, &a_5]);
    region(&mut state, A, 1, &[&a_made, &a_2, &c_3, &a_6]);
    region(&mut state, B, 0, &[&b_made]);
    region(&mut state, C, 0, &[&a_made, &a_2, &c_3]);
    region(&mut state, C, 1, &[&c_made, &c_4]);
    let mut both = of(&[B, C]);
    both.sort();
    assert_eq!(runs(&state, A), Some((both, Role::RunsOnOthers)));
    assert_eq!(runs(&state, C), None);
    assert_eq!(runs(&state, B), Some((of(&[A]), Role::Copied)));
}

/// A machine copied from a point of its source before the source's row
/// shows its new live layer: the point's newest is the source's row's
/// newest still, but the point lists it as frozen, which is all a copy lies
/// on. Silent.
#[test]
fn a_copy_made_before_its_source_s_row_moves_on_is_not_said() {
    let mut state = State::default();
    let (b0, b1, a1) = (own(B, "b0"), own(B, "b1"), own(A, "a1"));
    taken(&mut state, "pnt_b", B, &[(0, &[&b0, &b1])]);
    region(&mut state, B, 0, &[&b0, &b1]);
    region(&mut state, A, 0, &[&b0, &b1, &a1]);
    assert_eq!(running_over(&state), Vec::new());
}

/// A machine on two others' memory is said with both.
#[test]
fn every_other_machine_is_said() {
    let mut state = State::default();
    let (b0, c0, a1, a2) = (own(B, "b0"), own(C, "c0"), own(A, "a1"), own(A, "a2"));
    region(&mut state, B, 0, &[&b0]);
    region(&mut state, C, 0, &[&c0]);
    region(&mut state, A, 0, &[&b0, &a1]);
    region(&mut state, A, 1, &[&c0, &a2]);
    let mut both = of(&[B, C]);
    both.sort();
    assert_eq!(runs(&state, A), Some((both, Role::RunsOnOthers)));
}

/// A worker of an older build keeps the lender's live region in the
/// borrower's row beside its own: one newest layer in two machines' rows,
/// whatever it is named. Neither is told to stop or to run on its own: both
/// are said to share it, each naming the other.
#[test]
fn one_newest_layer_two_machines_rows_have_is_said_as_shared() {
    for live in [own(B, "b1"), own(A, "a9")] {
        let mut state = State::default();
        let b0 = own(B, "b0");
        region(&mut state, A, 0, &[&own(A, "a0"), &own(A, "a1")]);
        region(&mut state, A, 1, &[&b0, &live]);
        region(&mut state, B, 0, &[&b0, &live]);
        assert_eq!(runs(&state, A), Some((of(&[B]), Role::Shares)), "{live}");
        assert_eq!(runs(&state, B), Some((of(&[A]), Role::Shares)), "{live}");
    }
}

/// A deep line of copies whose parent point held the upper base, merged by a
/// build before this release: the merged layer named for the copy lies
/// under its source's layers, [copy.M, src.top, copy.x]. Sound, whether the
/// source runs on past it or is gone: not said.
#[test]
fn a_sound_merged_deep_line_of_copies_is_not_said() {
    let (merged, top, x) = (own(A, "a0"), own(B, "b5"), own(A, "a7"));
    let mut state = State::default();
    taken(&mut state, "pnt_parent", C, &[(0, &[&merged, &top])]);
    region(&mut state, A, 0, &[&merged, &top, &x]);
    assert_eq!(running_over(&state), Vec::new(), "the source gone");
    region(&mut state, B, 0, &[&own(B, "b0"), &top, &own(B, "b6")]);
    assert_eq!(
        running_over(&state),
        Vec::new(),
        "the source running past it"
    );
}
