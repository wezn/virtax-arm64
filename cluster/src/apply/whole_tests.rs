//! A whole that names its places, under the fourth rules beside the third:
//! the record is made to agree with the layer when the places fit it, and a
//! whole whose places do not fit frees nothing, seals as before and is never
//! refused.

#![allow(deprecated, reason = "tests build and read agreed states whole")]

use super::*;
use proto::segment::Use;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn ruled(rules: u32, mut state: State) -> State {
    state.set_rules(rules);
    state
}

const LAYER: &str = "l0";

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn place(at: u64, used: Option<Use>) -> proto::Segment {
    proto::Segment {
        on: String::from("pool"),
        at,
        r#use: used,
    }
}

fn held(by: &str, layer: &str) -> Option<Use> {
    Some(Use::Held(proto::segment::Held {
        by: String::from(by),
        layer: Some(disk_layer(layer)),
        ..Default::default()
    }))
}

fn sealed(layer: &str) -> Option<Use> {
    Some(Use::Sealed(proto::segment::Sealed {
        layer: Some(disk_layer(layer)),
    }))
}

fn free() -> Option<Use> {
    Some(Use::Free(proto::segment::Free {}))
}

/// Disk d1 whose frozen layer l0 has the places `segments`, and its live
/// layer l1, open on `open`.
fn with(open: &str, segments: Vec<proto::Segment>) -> State {
    crate::apply::state_of(
        State::from_ordered(
            proto::State {
                ..Default::default()
            },
            segments,
        ),
        vec![proto::Volume {
            lost: None,
            captures: Vec::new(),
            name: String::from("d1"),
            size: 1 << 30,
            chain: vec![chain_layer(LAYER, Is::Frozen), chain_layer("l1", Is::Live)],
            open: Some(String::from(open)),
            held: Some(String::from(open)),
            left: None,
        }],
        vec![proto::StoredLayer {
            layer: Some(disk_layer(LAYER)),
            ..Default::default()
        }],
    )
}

fn whole(by: &str, of: Option<&[u64]>) -> proto::Change {
    change(Change::Reported(proto::Reported {
        reported: Some(Reported::Whole(disk_layer(LAYER))),
        by: String::from(by),
        incarnation: 1,
        sequence: 1,
        made_of: of.map(|places| proto::Places {
            places: places
                .iter()
                .map(|at| proto::SegmentAt {
                    on: String::from("pool"),
                    at: *at,
                })
                .collect(),
        }),
    }))
}

fn uses(state: &State) -> Vec<(u64, Option<Use>)> {
    let mut uses: Vec<_> = state
        .segments()
        .iter()
        .map(|segment| (segment.at, segment.r#use.clone()))
        .collect();
    uses.sort_by_key(|(at, _)| *at);
    uses
}

fn is_whole(state: &State) -> bool {
    crate::apply::listed_layers(state)
        .into_iter()
        .any(|known| known.whole && known.layer == Some(disk_layer(LAYER)))
}

/// Applies `report` at the fifth rules, done and the layer whole, and
/// answers the state.
fn at_five(state: &State, report: &proto::Change) -> State {
    let mut fourth = ruled(5, state.clone());
    let outcome = apply(&mut fourth, report.clone());
    assert!(
        matches!(outcome, Outcome::Done(_)),
        "never refused: {outcome:?}"
    );
    assert!(is_whole(&fourth));
    fourth
}

#[test]
fn places_held_by_the_reporter_and_not_named_are_free_again() {
    let state = with(
        "w1",
        vec![
            place(1, held("w1", LAYER)),
            place(2, held("w1", LAYER)),
            place(3, held("w1", LAYER)),
        ],
    );
    let fourth = at_five(&state, &whole("w1", Some(&[1, 2])));
    assert_eq!(
        uses(&fourth),
        [(1, sealed(LAYER)), (2, sealed(LAYER)), (3, free())],
        "a place handed out for the layer and never written is not held for good"
    );
}

#[test]
fn a_layer_frozen_on_one_worker_and_told_whole_by_another_seals_the_first_ones_places() {
    let state = with(
        "w2",
        vec![
            place(1, held("w1", LAYER)),
            place(2, held("w1", LAYER)),
            place(3, held("w1", LAYER)),
            place(4, held("w2", LAYER)),
        ],
    );
    let fourth = at_five(&state, &whole("w2", Some(&[1, 2])));
    assert_eq!(
        uses(&fourth),
        [
            (1, sealed(LAYER)),
            (2, sealed(LAYER)),
            (3, held("w1", LAYER)),
            (4, free()),
        ],
        "named places are sealed whoever held them; w1's unnamed one is left; w2's is free"
    );
}

#[test]
fn a_named_place_the_cluster_has_as_free_is_sealed_and_the_report_frees_nothing() {
    let state = with(
        "w1",
        vec![
            place(1, held("w1", LAYER)),
            place(2, free()),
            place(3, held("w1", LAYER)),
        ],
    );
    let fourth = at_five(&state, &whole("w1", Some(&[1, 2, 9])));
    assert_eq!(
        uses(&fourth),
        [
            (1, sealed(LAYER)),
            (2, sealed(LAYER)),
            (3, sealed(LAYER)),
            (9, sealed(LAYER)),
        ],
        "the free places named are sealed for it, whether the record had them or not, and nothing is freed"
    );
}

#[test]
fn a_named_place_of_another_layer_stays_that_layers_and_the_report_frees_nothing() {
    let state = with(
        "w1",
        vec![
            place(1, held("w1", LAYER)),
            place(2, sealed("other")),
            place(3, held("w1", "another")),
            place(4, held("w1", LAYER)),
        ],
    );
    let mut state = state;
    assert!(
        state
            .put::<crate::state::Volumes>(proto::Volume {
                lost: None,
                captures: Vec::new(),
                name: String::from("d2"),
                size: 1 << 30,
                chain: vec![
                    chain_layer("other", Is::Frozen),
                    chain_layer("another", Is::Live),
                ],
                open: Some(String::from("w1")),
                held: Some(String::from("w1")),
                left: None,
            })
            .is_ok_and(|before| before.is_none())
    );
    let fourth = at_five(&state, &whole("w1", Some(&[1, 2, 3])));
    assert_eq!(
        uses(&fourth),
        [
            (1, sealed(LAYER)),
            (2, sealed("other")),
            (3, held("w1", "another")),
            (4, sealed(LAYER)),
        ]
    );
}

#[test]
fn no_places_named_or_none_said_or_no_reporter_seal_as_before() {
    let state = with(
        "w1",
        vec![place(1, held("w1", LAYER)), place(2, held("w1", LAYER))],
    );
    for report in [
        whole("w1", None),
        whole("w1", Some(&[])),
        whole("", Some(&[1])),
    ] {
        let fourth = at_five(&state, &report);
        assert_eq!(uses(&fourth), [(1, sealed(LAYER)), (2, sealed(LAYER))]);
    }
}

#[test]
fn a_whole_told_twice_frees_only_what_was_granted_since_and_unnamed() {
    let state = with(
        "w1",
        vec![place(1, held("w1", LAYER)), place(2, held("w1", LAYER))],
    );
    let mut fourth = ruled(5, state);
    apply(&mut fourth, whole("w1", Some(&[1, 2])));
    fourth.list_place(place(3, held("w1", LAYER)));
    let again = change(Change::Reported(proto::Reported {
        sequence: 2,
        ..match whole("w1", Some(&[1, 2])).change {
            Some(Change::Reported(reported)) => reported,
            _ => unreachable!(),
        }
    }));
    assert!(matches!(apply(&mut fourth, again), Outcome::Done(_)));
    assert_eq!(
        uses(&fourth),
        [(1, sealed(LAYER)), (2, sealed(LAYER)), (3, free())],
        "the second finds its places sealed; a grant agreed after the list was gathered is unused and freed"
    );
}

#[test]
fn a_live_layer_written_by_two_workers_in_turn_is_sealed_whole_when_the_second_names_every_place() {
    let mut state = crate::apply::state_of(
        State::from_ordered(
            proto::State {
                rules: 5,
                ..Default::default()
            },
            vec![place(1, held("w1", LAYER)), place(2, held("w1", LAYER))],
        ),
        vec![proto::Volume {
            lost: None,
            captures: Vec::new(),
            name: String::from("d1"),
            size: 1 << 30,
            chain: vec![chain_layer(LAYER, Is::Live)],
            open: Some(String::from("w1")),
            held: Some(String::from("w1")),
            left: None,
        }],
        vec![proto::StoredLayer {
            layer: Some(disk_layer(LAYER)),
            ..Default::default()
        }],
    );
    let mut moved = crate::apply::listed_volumes(&state)[0].clone();
    moved.open = Some(String::from("w2"));
    moved.held = Some(String::from("w2"));
    assert!(state.put::<crate::state::Volumes>(moved).is_ok());
    for position in 0..state.segments().len() {
        state.use_place(position, held("w2", LAYER));
    }
    state.list_place(place(3, held("w2", LAYER)));
    done_whole(&mut state, "w2", "d1-next");
    assert!(matches!(
        apply(&mut state, whole("w2", Some(&[1, 2, 3]))),
        Outcome::Done(_)
    ));
    assert_eq!(
        uses(&state),
        [(1, sealed(LAYER)), (2, sealed(LAYER)), (3, sealed(LAYER))]
    );
}

fn done_whole(state: &mut State, by: &str, live: &str) {
    let frozen = change(Change::Reported(proto::Reported {
        reported: Some(Reported::Frozen(proto::reported::Frozen {
            frozen: String::from("d1"),
            live: String::from(live),
        })),
        by: String::from(by),
        incarnation: 1,
        sequence: 0,
        made_of: None,
    }));
    assert!(matches!(apply(state, frozen), Outcome::Done(_)));
}

#[test]
fn a_memory_layer_told_whole_with_its_places_frees_the_reporters_unwritten_ones() {
    let layer = memory_layer("m1.0");
    let mut state = crate::apply::state_of(
        State::from_ordered(
            proto::State {
                rules: 5,
                ..Default::default()
            },
            vec![
                proto::Segment {
                    on: String::from("pool"),
                    at: 1,
                    r#use: Some(Use::Held(proto::segment::Held {
                        by: String::from("w1"),
                        layer: Some(layer.clone()),
                        ..Default::default()
                    })),
                },
                proto::Segment {
                    on: String::from("pool"),
                    at: 2,
                    r#use: Some(Use::Held(proto::segment::Held {
                        by: String::from("w1"),
                        layer: Some(layer.clone()),
                        ..Default::default()
                    })),
                },
            ],
        ),
        Vec::new(),
        vec![proto::StoredLayer {
            layer: Some(layer.clone()),
            ..Default::default()
        }],
    );
    state.put_regions([proto::MachineRegion {
        machine: String::from("m1"),
        layers: vec![String::from("m1.0")],
        ..Default::default()
    }]);
    let report = change(Change::Reported(proto::Reported {
        reported: Some(Reported::Whole(layer.clone())),
        by: String::from("w1"),
        incarnation: 1,
        sequence: 1,
        made_of: Some(proto::Places {
            places: vec![proto::SegmentAt {
                on: String::from("pool"),
                at: 1,
            }],
        }),
    }));
    assert!(matches!(apply(&mut state, report), Outcome::Done(_)));
    assert_eq!(
        uses(&state),
        [
            (
                1,
                Some(Use::Sealed(proto::segment::Sealed { layer: Some(layer) }))
            ),
            (2, free()),
        ]
    );
}

fn state_layer() -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::State(String::from("p1"))),
    }
}

fn of_state(by: &str, used: Option<Use>, at: u64) -> proto::Segment {
    let used = match used {
        Some(Use::Held(held)) if held.by == by => Some(Use::Held(proto::segment::Held {
            layer: Some(state_layer()),
            ..held
        })),
        other => other,
    };
    place(at, used)
}

fn kept_state(of: Option<&[u64]>) -> proto::Change {
    change(Change::Reported(proto::Reported {
        reported: Some(Reported::Kept(String::from("p1"))),
        by: String::from("w1"),
        incarnation: 1,
        sequence: 1,
        made_of: of.map(|places| proto::Places {
            places: places
                .iter()
                .map(|at| proto::SegmentAt {
                    on: String::from("pool"),
                    at: *at,
                })
                .collect(),
        }),
    }))
}

fn sealed_state() -> Option<Use> {
    Some(Use::Sealed(proto::segment::Sealed {
        layer: Some(state_layer()),
    }))
}

/// Point p1 whose state has the places `segments`.
fn point_with(segments: Vec<proto::Segment>) -> State {
    let point = model::Point {
        id: String::from("p1"),
        ..Default::default()
    };
    crate::apply::state_of(
        crate::state::points::holding(proto::State::default(), [point], []).with_places(segments),
        vec![proto::Volume {
            lost: None,
            captures: Vec::new(),
            name: String::from("d2"),
            size: 1 << 30,
            chain: vec![chain_layer("other", Is::Live)],
            open: Some(String::from("w1")),
            held: Some(String::from("w1")),
            left: None,
        }],
        Vec::new(),
    )
}

fn kept_at_five(state: &State, report: &proto::Change) -> State {
    let mut fourth = ruled(5, state.clone());
    let outcome = apply(&mut fourth, report.clone());
    assert!(
        matches!(outcome, Outcome::Done(_)),
        "never refused: {outcome:?}"
    );
    assert!(
        fourth.table::<Points>().in_order().next().unwrap().ready,
        "the point is kept"
    );
    fourth
}

#[test]
fn a_points_kept_state_names_its_places_as_a_whole_layer_does() {
    let held = || held("w1", "unused");
    let agree = point_with(vec![of_state("w1", held(), 1), of_state("w1", held(), 2)]);
    let fourth = kept_at_five(&agree, &kept_state(Some(&[1, 2])));
    assert_eq!(uses(&fourth), [(1, sealed_state()), (2, sealed_state())]);

    let unwritten = point_with(vec![
        of_state("w1", held(), 1),
        of_state("w1", held(), 2),
        of_state("w1", held(), 3),
    ]);
    let fourth = kept_at_five(&unwritten, &kept_state(Some(&[1, 2])));
    assert_eq!(
        uses(&fourth),
        [(1, sealed_state()), (2, sealed_state()), (3, free())],
        "a grant the state was never written to is free again"
    );

    let free_named = point_with(vec![
        of_state("w1", held(), 1),
        of_state("w1", free(), 2),
        of_state("w1", held(), 3),
    ]);
    let fourth = kept_at_five(&free_named, &kept_state(Some(&[1, 2])));
    assert_eq!(
        uses(&fourth),
        [
            (1, sealed_state()),
            (2, sealed_state()),
            (3, sealed_state())
        ],
        "a free place named is sealed for the state, and nothing is freed"
    );

    let others = point_with(vec![
        of_state("w1", held(), 1),
        of_state("w1", sealed("other"), 2),
        of_state("w1", held(), 3),
    ]);
    let fourth = kept_at_five(&others, &kept_state(Some(&[1, 2])));
    assert_eq!(
        uses(&fourth),
        [
            (1, sealed_state()),
            (2, sealed("other")),
            (3, sealed_state())
        ],
        "another layer's place stays that layer's, and nothing is freed"
    );

    let fourth = kept_at_five(&unwritten, &kept_state(None));
    assert_eq!(
        uses(&fourth),
        [
            (1, sealed_state()),
            (2, sealed_state()),
            (3, sealed_state())
        ],
        "none named, as after a restart: sealed as before"
    );
}

/// A pool of a few thousand segments and a whole that names hundreds of
/// them: the places are found once per report, and the outcome is the same
/// as for a small one, when they fit and when a free one is named.
#[test]
fn a_whole_naming_hundreds_of_places_among_thousands_of_segments_seals_as_a_small_one_does() {
    const SEGMENTS: u64 = 6000;
    const WRITTEN: u64 = 400;
    let segments = |state: &mut State| {
        state.list_places_anew((0..SEGMENTS).map(|at| match at {
            at if at < WRITTEN => place(at, held("w1", LAYER)),
            at if at < WRITTEN + 20 => place(at, held("w1", LAYER)),
            at if at.is_multiple_of(2) => place(at, sealed("other")),
            at => place(at, free()),
        }));
    };
    let mut state = with("w1", Vec::new());
    assert!(
        state
            .put::<crate::state::Volumes>(proto::Volume {
                lost: None,
                captures: Vec::new(),
                name: String::from("d2"),
                size: 1 << 30,
                chain: vec![chain_layer("other", Is::Live)],
                open: Some(String::from("w2")),
                held: Some(String::from("w2")),
                left: None,
            })
            .is_ok_and(|before| before.is_none())
    );
    segments(&mut state);
    let written: Vec<u64> = (0..WRITTEN).rev().collect();
    let fits = at_five(&state, &whole("w1", Some(&written)));
    let expected = |at: u64, freed: bool| match at {
        at if at < WRITTEN => sealed(LAYER),
        at if at < WRITTEN + 20 && freed => free(),
        at if at < WRITTEN + 20 => sealed(LAYER),
        at if at.is_multiple_of(2) => sealed("other"),
        _ => free(),
    };
    assert!(
        uses(&fits)
            .into_iter()
            .all(|(at, used)| used == expected(at, true)),
        "named places sealed, the reporter's twenty unnamed ones freed, the rest untouched"
    );
    let mut named = written.clone();
    named.extend([WRITTEN + 21, WRITTEN + 23, SEGMENTS + 5]);
    let misfit = at_five(&state, &whole("w1", Some(&named)));
    assert!(
        uses(&misfit).into_iter().all(|(at, used)| used
            == match at {
                at if at == WRITTEN + 21 || at == WRITTEN + 23 || at == SEGMENTS + 5 => {
                    sealed(LAYER)
                }
                at => expected(at, false),
            }),
        "free places named are sealed for the layer, the unknown one added, and nothing is freed"
    );
    assert_eq!(misfit.segments().len(), SEGMENTS + 1);
}

/// From the fifth rules a whole naming a place another layer holds leaves
/// every disk and point that shares the layer doubtful, and such a disk is
/// not copied; below them nothing is said.
#[test]
fn a_whole_naming_another_layers_place_leaves_its_disks_and_points_doubtful_from_the_fifth_rules() {
    let mut state = with(
        "w1",
        vec![place(1, held("w1", LAYER)), place(2, sealed("other"))],
    );
    for id in ["d1", "d2"] {
        let _ = state.put::<crate::state::Disks>(model::Disk {
            id: String::from(id),
            ready: true,
            ..Default::default()
        });
    }
    let _ = state.put::<crate::state::Points>(model::Point {
        id: String::from("p1"),
        disks: vec![model::PointDisk {
            name: String::from("boot"),
            disk: String::from("d1"),
        }],
        ..Default::default()
    });
    let doubtful = |state: &State| {
        (
            state
                .table::<crate::state::Disks>()
                .get(&String::from("d1"))
                .and_then(|disk| disk.doubtful.clone()),
            state
                .table::<crate::state::Disks>()
                .get(&String::from("d2"))
                .and_then(|disk| disk.doubtful.clone()),
            state
                .table::<crate::state::Points>()
                .get(&String::from("p1"))
                .and_then(|point| point.doubtful.clone()),
        )
    };
    let report = whole("w1", Some(&[1, 2]));
    let mut fifth = ruled(5, state);
    assert!(matches!(apply(&mut fifth, report), Outcome::Done(_)));
    let (d1, d2, p1) = doubtful(&fifth);
    assert!(d1.is_some(), "d1 stands on {LAYER}");
    assert_eq!(d2, None, "d2 has no volume on it");
    assert_eq!(p1, d1, "the point of d1 says the same");
    let refusal = crate::apply::copy_refused(&fifth, "d1").expect("refused");
    assert_eq!(
        refusal.decode::<proto::DiskInDoubt>().ok(),
        Some(proto::DiskInDoubt {
            disk: String::from("d1")
        })
    );
}
