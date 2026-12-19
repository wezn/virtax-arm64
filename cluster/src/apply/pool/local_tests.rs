#![allow(deprecated, reason = "tests build and read agreed states whole")]
use super::super::{Outcome, apply_to};
use super::*;
use proto::change::Change;
use proto::reported::Reported;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn report(by: &str, sequence: u64, reported: Reported) -> proto::Change {
    change(Change::Reported(proto::Reported {
        reported: Some(reported),
        by: String::from(by),
        incarnation: 1,
        sequence,
        made_of: None,
    }))
}

fn memory(name: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(Name::Memory(String::from(name))),
    }
}

fn point_state(point: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(Name::State(String::from(point))),
    }
}

fn disk(name: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(Name::Disk(String::from(name))),
    }
}

fn held(at: u64, by: &str, layer: proto::StoredLayerName) -> proto::Segment {
    proto::Segment {
        on: String::from("pool"),
        at,
        r#use: Some(Use::Held(proto::segment::Held {
            by: String::from(by),
            layer: Some(layer),
            ..Default::default()
        })),
    }
}

/// Two workers; w1 holds places of a half-saved memory layer, of a half-saved
/// point's state, and of a volume's disk layer; w2 holds one of the same
/// memory layer.
fn state() -> State {
    let mut state = State::default();
    for (name, at) in [("w1", "10.0.0.1"), ("w2", "10.0.0.2")] {
        let joined = apply(
            &mut state,
            change(Change::Join(proto::JoinNode {
                name: String::from(name),
                at: String::from(at),
                kind: proto::NodeKind::Worker as i32,
                applies: None,
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            })),
        );
        assert!(matches!(joined, Outcome::Done(_)), "{joined:?}");
    }
    assert!(
        state
            .put::<crate::state::Volumes>(proto::Volume {
                name: String::from("v"),
                chain: vec![proto::ChainLayer {
                    layer: String::from("d-live"),
                    ..Default::default()
                }],
                ..Default::default()
            })
            .is_ok_and(|before| before.is_none())
    );
    state.list_places_anew(vec![
        held(1, "w1", memory("m-half")),
        held(2, "w1", memory("m-half")),
        held(3, "w1", point_state("p-half")),
        held(4, "w1", disk("d-live")),
        held(5, "w2", memory("m-half")),
    ]);
    state
}

fn holders(state: &State) -> Vec<u64> {
    state
        .segments()
        .iter()
        .filter(|segment| matches!(segment.r#use, Some(Use::Held(_))))
        .map(|segment| segment.at)
        .collect()
}

fn local(state: &mut State, kept: &[proto::StoredLayerName]) -> Outcome {
    apply(
        state,
        report(
            "w1",
            10,
            Reported::Local(proto::reported::Local {
                layers: kept.to_vec(),
                incarnation: 1,
                sequence: 9,
                ..Default::default()
            }),
        ),
    )
}

#[test]
fn a_memory_layer_s_place_is_given_back_by_the_worker_that_holds_it_and_only_by_it() {
    let mut state = state();
    let given = |by: &str, at: u64| {
        report(
            by,
            at,
            Reported::GivenBack(proto::reported::GivenBack {
                runs: Vec::new(),
                layer: Some(memory("m-half")),
                segments: vec![proto::SegmentAt {
                    on: String::from("pool"),
                    at,
                }],
                node: String::from(by),
            }),
        )
    };
    assert!(matches!(
        apply(&mut state, given("w1", 1)),
        Outcome::Done(_)
    ));
    assert!(matches!(
        apply(&mut state, given("w1", 5)),
        Outcome::Done(_)
    ));
    assert_eq!(
        holders(&state),
        [2, 3, 4, 5],
        "w2's place of the layer stays its own"
    );
}

#[test]
fn a_half_saved_layer_its_worker_no_longer_keeps_is_let_go_after_its_restart() {
    let mut state = state();
    assert!(matches!(local(&mut state, &[]), Outcome::Done(_)));
    assert_eq!(
        holders(&state),
        [4, 5],
        "w1's memory and state places go; its disk layer's and w2's stay"
    );
}

#[test]
fn a_layer_its_worker_still_keeps_stays_held() {
    let mut state = state();
    assert!(matches!(
        local(&mut state, &[memory("m-half"), point_state("p-half")]),
        Outcome::Done(_)
    ));
    assert_eq!(holders(&state), [1, 2, 3, 4, 5]);
}

#[test]
fn a_layer_a_taken_entry_a_region_or_a_point_names_is_never_let_go() {
    let mut taken = state();
    let Ok(_) = taken.put::<Taken>(proto::PointTaken {
        point: String::from("p-other"),
        taken: Some(proto::Taken {
            memory: vec![proto::MemoryRegion {
                layers: vec![String::from("m-half")],
                ..Default::default()
            }],
            ..Default::default()
        }),
        kept: false,
        machine: String::new(),
    });
    let mut region = state();
    let Ok(_) = region.put::<crate::state::Regions>(crate::state::Region {
        ordinal: 0,
        region: proto::MachineRegion {
            machine: String::from("x"),
            layers: vec![String::from("m-half")],
            ..Default::default()
        },
    });
    let mut point = state();
    let Ok(_) = point.put::<Points>(virtax_machine::proto::Point {
        id: String::from("p-half"),
        ready: true,
        ..Default::default()
    });
    for (case, mut state, kept) in [
        ("a taken entry", taken, vec![1, 2, 4, 5]),
        ("a region", region, vec![1, 2, 4, 5]),
        ("a point", point, vec![3, 4, 5]),
    ] {
        assert!(matches!(local(&mut state, &[]), Outcome::Done(_)), "{case}");
        assert_eq!(holders(&state), kept, "{case}");
    }
}

#[test]
fn a_local_report_names_its_worker() {
    let mut state = state();
    let outcome = apply(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Local(proto::reported::Local {
                layers: Vec::new(),
                ..Default::default()
            })),
            ..Default::default()
        })),
    );
    assert!(matches!(outcome, Outcome::Refused(_)), "{outcome:?}");
    assert_eq!(holders(&state), [1, 2, 3, 4, 5]);
}

fn granted(reporter: &str, sequence: u64, at: u64, to: proto::StoredLayerName) -> proto::Change {
    report(
        reporter,
        sequence,
        Reported::Granted(proto::reported::Granted {
            runs: Vec::new(),
            granted: Some(proto::Segment {
                on: String::from("pool"),
                at,
                r#use: None,
            }),
            to: Some(to),
            by: String::from("w1"),
            also: Vec::new(),
        }),
    )
}

fn local_at(sequence: u64, agreed: u64, kept: &[proto::StoredLayerName]) -> proto::Change {
    report(
        "w1",
        sequence,
        Reported::Local(proto::reported::Local {
            layers: kept.to_vec(),
            incarnation: 1,
            sequence: agreed,
            ..Default::default()
        }),
    )
}

#[test]
fn a_grant_keeps_where_it_stands_among_its_worker_s_reports() {
    let mut state = state();
    let outcome = apply(&mut state, granted("w1", 20, 6, memory("m-new")));
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    let held = state
        .segments()
        .iter()
        .find_map(|segment| match &segment.r#use {
            Some(Use::Held(held)) if segment.at == 6 => Some(held.clone()),
            _ => None,
        })
        .expect("the place is held");
    assert_eq!((held.incarnation, held.sequence), (1, 20));
}

#[test]
fn a_place_granted_after_the_reports_a_local_was_told_at_stays_held_whatever_the_local_names() {
    let mut state = state();
    let outcome = apply(&mut state, granted("w1", 20, 6, memory("m-new")));
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    let outcome = apply(&mut state, local_at(21, 19, &[]));
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    assert_eq!(
        holders(&state),
        [4, 5, 6],
        "the grant agreed after the storage told what it keeps stays held, the older half-saved places of w1 are let go"
    );
    let outcome = apply(&mut state, local_at(22, 21, &[]));
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    assert_eq!(
        holders(&state),
        [4, 5],
        "a later Local that does not name the layer lets the place go"
    );
}

#[test]
fn a_grant_another_node_reported_for_a_worker_is_never_let_go_by_its_local() {
    let mut state = state();
    let outcome = apply(&mut state, granted("ctl", 1, 6, memory("m-other")));
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    let outcome = apply(&mut state, local_at(30, 29, &[]));
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    assert_eq!(holders(&state), [4, 5, 6]);
}
