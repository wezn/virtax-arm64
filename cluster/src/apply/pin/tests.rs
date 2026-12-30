#![allow(deprecated, reason = "tests build agreed states whole")]

use super::*;
use crate::apply::{Outcome, apply_to};
use crate::proto::change::Change;
use crate::state::PinsHeld;
use crate::state::maps::Pool;
use prost::Message;
use virtax_machine::proto::Has;

const SEGMENT: u64 = 64 << 20;

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn at(rules: u32) -> State {
    State::from(proto::State {
        rules,
        ..Default::default()
    })
}

fn done<M: Message + Default>(outcome: &Outcome) -> M {
    match outcome {
        Outcome::Done(answer) => answer.decode().expect("the answer reads"),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn refused(outcome: &Outcome) -> Refusal {
    match outcome {
        Outcome::Refused(refusal) => refusal.clone(),
        Outcome::Done(_) => panic!("done: {outcome:?}"),
    }
}

/// A worker of `architecture` whose own disk is `disk` bytes, when said,
/// with the pool's record a worker first handed a piece has: one that says
/// no segment.
fn worker(state: &mut State, name: &str, architecture: Architecture, disk: Option<u64>) {
    done::<proto::Member>(&apply_to(
        state,
        change(Change::Join(proto::JoinNode {
            name: String::from(name),
            at: String::from("10.0.0.9"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::APPLIES),
            has: Some(Has {
                architecture: architecture as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    ));
    let Ok(_) = state.put::<Pools>(Pool::new(
        String::from(name),
        proto::WorkerPool {
            stretches: Vec::new(),
            segment: 0,
        },
    ));
    let _ = state.update::<Members, _>(&String::from(name), |member| member.disk = disk);
}

/// A ready disk whose frozen base layer is `{id}-base` and live one
/// `{id}-live`.
fn disk(state: &mut State, id: &str) {
    done::<model::Disk>(&apply_to(
        state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from(id),
            size: 1 << 30,
            live: format!("{id}-live"),
            base: format!("{id}-base"),
            ..Default::default()
        })),
    ));
    let _ = state.update::<Disks, _>(&String::from(id), |disk| disk.ready = true);
}

fn layer(name: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(Name::Disk(String::from(name))),
    }
}

/// The pool's places, `count` sealed for each layer named.
fn places(state: &mut State, layers: &[(&str, u64)]) {
    let mut at = 0;
    let mut listed = Vec::new();
    for (name, count) in layers {
        for _ in 0..*count {
            listed.push(proto::Segment {
                on: String::from("pool"),
                at,
                r#use: Some(proto::segment::Use::Sealed(proto::segment::Sealed {
                    layer: Some(layer(name)),
                })),
            });
            at += SEGMENT;
        }
    }
    state.list_places_anew(listed);
}

fn pin_disk(state: &mut State, id: &str, pinned: bool) -> Outcome {
    apply_to(
        state,
        change(Change::Pin(proto::Pin {
            thing: Some(proto::pin::Thing::Disk(String::from(id))),
            pinned,
            to: Vec::new(),
        })),
    )
}

fn pin_point(state: &mut State, id: &str, pinned: bool) -> Outcome {
    apply_to(
        state,
        change(Change::Pin(proto::Pin {
            thing: Some(proto::pin::Thing::Point(String::from(id))),
            pinned,
            to: Vec::new(),
        })),
    )
}

fn pin_disk_to(state: &mut State, id: &str, to: &[&str]) -> Outcome {
    apply_to(
        state,
        change(Change::Pin(proto::Pin {
            thing: Some(proto::pin::Thing::Disk(String::from(id))),
            pinned: true,
            to: to.iter().map(|name| String::from(*name)).collect(),
        })),
    )
}

fn is_pinned(state: &State, id: &str) -> bool {
    pin_of(state, Thing::Disk(id)).is_some()
}

fn member(state: &State, name: &str) -> proto::Member {
    state
        .table::<Members>()
        .get(&String::from(name))
        .cloned()
        .expect("a member")
}

fn of_architecture(state: &mut State, id: &str, architecture: Architecture) {
    let _ = state.update::<Disks, _>(&String::from(id), |disk| {
        disk.architecture = Some(architecture as i32);
    });
}

fn keys(names: &[&str]) -> BTreeSet<LayerKey> {
    names
        .iter()
        .map(|name| LayerKey::Disk(String::from(*name)))
        .collect()
}

#[test]
fn a_ready_disk_is_pinned_and_unpinned_and_each_again_leaves_it_as_it_is() {
    let mut state = at(9);
    worker(&mut state, "w1", Architecture::X8664, Some(10 * SEGMENT));
    disk(&mut state, "d1");
    places(&mut state, &[("d1-base", 2)]);
    for (pinned, again) in [(true, true), (false, false)] {
        let answered: model::Disk = done(&pin_disk(&mut state, "d1", pinned));
        assert_eq!(answered.pinned.is_some(), pinned);
        assert_eq!(is_pinned(&state, "d1"), pinned);
        let answered: model::Disk = done(&pin_disk(&mut state, "d1", again));
        assert_eq!(answered.pinned.is_some(), again);
        assert_eq!(is_pinned(&state, "d1"), again);
    }
}

#[test]
fn below_the_ninth_rules_a_pin_is_refused_as_an_empty_change_and_nothing_is_pinned() {
    let mut state = at(8);
    worker(&mut state, "w1", Architecture::X8664, Some(10 * SEGMENT));
    disk(&mut state, "d1");
    let refusal = refused(&pin_disk(&mut state, "d1", true));
    assert_eq!(refusal, super::super::malformed("the change is empty"));
    assert!(!is_pinned(&state, "d1"));
}

#[test]
fn a_pin_of_what_is_not_there_or_not_ready_is_refused() {
    let mut state = at(9);
    worker(&mut state, "w1", Architecture::X8664, Some(10 * SEGMENT));
    assert_eq!(
        refused(&pin_disk(&mut state, "none", true)).detail_type,
        "virtax.machine.NoSuchDisk"
    );
    assert_eq!(
        refused(&pin_point(&mut state, "none", true)).detail_type,
        "virtax.machine.NoSuchPoint"
    );
    disk(&mut state, "d1");
    let _ = state.update::<Disks, _>(&String::from("d1"), |disk| disk.ready = false);
    assert_eq!(
        refused(&pin_disk(&mut state, "d1", true)).detail_type,
        "virtax.machine.NotReady"
    );
    done::<model::Disk>(&pin_disk(&mut state, "d1", false));
}

#[test]
fn a_pin_that_a_worker_has_not_the_room_for_is_refused_whole_naming_it_and_what_it_lacks() {
    let mut state = at(9);
    worker(&mut state, "w1", Architecture::X8664, Some(10 * SEGMENT));
    worker(&mut state, "w2", Architecture::X8664, Some(2 * SEGMENT));
    worker(&mut state, "w3", Architecture::X8664, Some(SEGMENT));
    disk(&mut state, "d1");
    places(&mut state, &[("d1-base", 3), ("d1-live", 5)]);
    let refusal = refused(&pin_disk(&mut state, "d1", true));
    assert_eq!(refusal.detail_type, "virtax.machine.NoRoomToPin");
    assert_eq!(
        model::NoRoomToPin::decode(refusal.detail.as_slice()).expect("the detail reads"),
        model::NoRoomToPin {
            worker: String::from("w2"),
            lacks: SEGMENT,
        },
        "the first worker short of room, by the order they joined; the live layer is not kept"
    );
    assert!(!is_pinned(&state, "d1"));
}

#[test]
fn what_is_pinned_already_counts_once_against_a_worker_s_room_and_a_shared_layer_once() {
    let mut state = at(9);
    worker(&mut state, "w1", Architecture::X8664, Some(3 * SEGMENT));
    disk(&mut state, "d1");
    disk(&mut state, "d2");
    disk(&mut state, "d3");
    let _ = state.update::<Volumes, _>(&String::from("d3"), |volume| {
        volume.chain.insert(
            0,
            proto::ChainLayer {
                layer: String::from("d1-base"),
                is: Is::Frozen as i32,
            },
        );
    });
    places(
        &mut state,
        &[("d1-base", 2), ("d2-base", 2), ("d3-base", 1)],
    );
    done::<model::Disk>(&pin_disk(&mut state, "d1", true));
    let refusal = refused(&pin_disk(&mut state, "d2", true));
    assert_eq!(
        model::NoRoomToPin::decode(refusal.detail.as_slice()).expect("the detail reads"),
        model::NoRoomToPin {
            worker: String::from("w1"),
            lacks: SEGMENT,
        }
    );
    done::<model::Disk>(&pin_disk(&mut state, "d3", true));
    assert_eq!(
        pinned_layers(&state, &member(&state, "w1")),
        keys(&["d1-base", "d3-base"])
    );
}

#[test]
fn only_the_workers_of_its_architecture_that_said_their_disk_judge_the_room() {
    let mut state = at(9);
    worker(&mut state, "w-arm", Architecture::Arm64, Some(0));
    worker(&mut state, "w-quiet", Architecture::X8664, None);
    worker(&mut state, "w-x86", Architecture::X8664, Some(2 * SEGMENT));
    disk(&mut state, "d1");
    of_architecture(&mut state, "d1", Architecture::X8664);
    places(&mut state, &[("d1-base", 2)]);
    done::<model::Disk>(&pin_disk(&mut state, "d1", true));
    assert!(pinned_layers(&state, &member(&state, "w-arm")).is_empty());
    assert_eq!(
        pinned_layers(&state, &member(&state, "w-quiet")),
        keys(&["d1-base"])
    );
}

#[test]
fn a_disk_of_no_architecture_is_kept_on_every_worker_and_each_judges_the_room() {
    let mut state = at(9);
    worker(&mut state, "w-x86", Architecture::X8664, Some(4 * SEGMENT));
    worker(&mut state, "w-arm", Architecture::Arm64, Some(SEGMENT));
    disk(&mut state, "d1");
    places(&mut state, &[("d1-base", 2)]);
    let refusal = refused(&pin_disk(&mut state, "d1", true));
    assert_eq!(
        model::NoRoomToPin::decode(refusal.detail.as_slice()).expect("the detail reads"),
        model::NoRoomToPin {
            worker: String::from("w-arm"),
            lacks: SEGMENT,
        }
    );
    done::<model::Disk>(&pin_disk_to(&mut state, "d1", &["w-x86"]));
    assert_eq!(
        pinned_layers(&state, &member(&state, "w-x86")),
        keys(&["d1-base"])
    );
    assert!(pinned_layers(&state, &member(&state, "w-arm")).is_empty());
}

#[test]
fn a_pin_to_named_workers_keeps_it_on_them_alone_and_a_pin_again_moves_it() {
    let mut state = at(9);
    for name in ["w1", "w2", "w3"] {
        worker(&mut state, name, Architecture::X8664, Some(10 * SEGMENT));
    }
    disk(&mut state, "d1");
    of_architecture(&mut state, "d1", Architecture::X8664);
    let answered: model::Disk = done(&pin_disk_to(&mut state, "d1", &["w3", "w1", "w3"]));
    assert_eq!(
        answered.pinned.map(|pinned| pinned.to),
        Some(vec![String::from("w1"), String::from("w3")]),
        "the workers named, each once, in order"
    );
    let keeping = |state: &State| -> Vec<bool> {
        ["w1", "w2", "w3"]
            .iter()
            .map(|name| !pinned_layers(state, &member(state, name)).is_empty())
            .collect()
    };
    assert_eq!(keeping(&state), [true, false, true]);
    done::<model::Disk>(&pin_disk_to(&mut state, "d1", &["w2"]));
    assert_eq!(keeping(&state), [false, true, false]);
    done::<model::Disk>(&pin_disk(&mut state, "d1", true));
    assert_eq!(keeping(&state), [true, true, true], "pinned again to all");
}

#[test]
fn a_pin_to_a_node_that_is_no_worker_of_its_architecture_is_refused_and_changes_nothing() {
    let mut state = at(9);
    worker(&mut state, "w-x86", Architecture::X8664, Some(10 * SEGMENT));
    worker(&mut state, "w-arm", Architecture::Arm64, Some(10 * SEGMENT));
    done::<proto::Member>(&apply_to(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("in-1"),
            at: String::from("10.0.0.8"),
            kind: proto::NodeKind::Ingress as i32,
            applies: Some(crate::APPLIES),
            has: None,
        })),
    ));
    disk(&mut state, "d1");
    of_architecture(&mut state, "d1", Architecture::X8664);
    for (to, refused_as) in [
        ("nobody", "virtax.cluster.NoSuchNode"),
        ("in-1", "virtax.cluster.NotWorker"),
        ("w-arm", "virtax.machine.WorkerOtherArchitecture"),
    ] {
        let refusal = refused(&pin_disk_to(&mut state, "d1", &["w-x86", to]));
        assert_eq!(refusal.detail_type, refused_as, "{to}");
        assert!(!is_pinned(&state, "d1"), "{to}");
    }
    let refusal = refused(&pin_disk_to(&mut state, "d1", &["w-arm"]));
    assert_eq!(
        model::WorkerOtherArchitecture::decode(refusal.detail.as_slice()).expect("it reads"),
        model::WorkerOtherArchitecture {
            worker: String::from("w-arm"),
            architecture: Architecture::Arm64 as i32,
            pinned: Architecture::X8664 as i32,
        }
    );
}

#[test]
fn a_named_worker_that_leaves_drops_out_of_the_pin_and_the_last_takes_it_away() {
    let mut state = at(9);
    for name in ["w1", "w2"] {
        worker(&mut state, name, Architecture::X8664, Some(10 * SEGMENT));
    }
    disk(&mut state, "d1");
    disk(&mut state, "d2");
    done::<model::Disk>(&pin_disk_to(&mut state, "d1", &["w1", "w2"]));
    done::<model::Disk>(&pin_disk(&mut state, "d2", true));
    let leave = |state: &mut State, name: &str| {
        for change in [
            Change::Drain(proto::DrainNode {
                node: String::from(name),
            }),
            Change::Leave(proto::LeaveNode {
                node: String::from(name),
            }),
        ] {
            let _ = apply_to(state, self::change(change));
        }
        assert!(state.table::<Members>().get(&String::from(name)).is_none());
    };
    leave(&mut state, "w1");
    assert_eq!(
        pin_of(&state, Thing::Disk("d1")).map(|pinned| pinned.to.clone()),
        Some(vec![String::from("w2")])
    );
    leave(&mut state, "w2");
    assert!(
        !is_pinned(&state, "d1"),
        "pinned to nobody, it is pinned no longer"
    );
    assert!(is_pinned(&state, "d2"), "a pin to all stays");
    worker(&mut state, "w3", Architecture::X8664, Some(10 * SEGMENT));
    assert_eq!(
        pinned_to(&state, "w3"),
        [PinnedTo::Disk(String::from("d2"))],
        "d1 never becomes pinned to every worker for it"
    );
}

#[test]
fn a_removed_disk_is_pinned_no_longer_and_its_layers_are_kept_for_nothing() {
    let mut state = at(9);
    worker(&mut state, "w1", Architecture::X8664, Some(10 * SEGMENT));
    disk(&mut state, "d1");
    done::<model::Disk>(&pin_disk(&mut state, "d1", true));
    done::<proto::Removed>(&apply_to(
        &mut state,
        change(Change::RemoveDisk(proto::RemoveDisk {
            disk: String::from("d1"),
        })),
    ));
    assert!(!is_pinned(&state, "d1"));
    assert!(pinned_layers(&state, &member(&state, "w1")).is_empty());
}

#[test]
fn a_point_keeps_its_disks_frozen_layers_its_memory_and_its_state() {
    let mut state = at(9);
    disk(&mut state, "pd");
    let _ = state.update::<Volumes, _>(&String::from("pd"), |volume| {
        volume.chain.retain(|layer| layer.is() == Is::Frozen);
    });
    let Ok(_) = state.put::<Points>(model::Point {
        id: String::from("p1"),
        ready: true,
        disks: vec![model::PointDisk {
            name: String::from("boot"),
            disk: String::from("pd"),
        }],
        ..Default::default()
    });
    let Ok(_) = state.put::<Taken>(proto::PointTaken {
        point: String::from("p1"),
        taken: Some(proto::Taken {
            memory: vec![proto::MemoryRegion {
                at: 0,
                size: 1 << 30,
                layers: vec![String::from("m1"), String::from("m2")],
            }],
            ..Default::default()
        }),
        ..Default::default()
    });
    assert_eq!(
        layers_of(&state, Thing::Point("p1")),
        BTreeSet::from([
            LayerKey::Disk(String::from("pd-base")),
            LayerKey::Memory(String::from("m1")),
            LayerKey::Memory(String::from("m2")),
            LayerKey::State(String::from("p1")),
        ])
    );
    let answered: model::Point = done(&pin_point(&mut state, "p1", true));
    assert!(answered.pinned.is_some());
}

/// A point captured from a hibernated machine carries the hidden point its
/// hibernation took: from the fourteenth rules a pin of it keeps that
/// point's memory and state, with its own disks; below them it names its
/// own state, which never is, and no memory.
#[test]
fn from_the_fourteenth_rules_a_carried_point_keeps_the_memory_and_state_it_carries() {
    for (rules, memory, state_of) in [(13, false, "p1"), (14, true, "h1")] {
        let mut state = at(rules);
        disk(&mut state, "pd");
        let _ = state.update::<Volumes, _>(&String::from("pd"), |volume| {
            volume.chain.retain(|layer| layer.is() == Is::Frozen);
        });
        let Ok(_) = state.put::<Points>(model::Point {
            id: String::from("p1"),
            ready: true,
            disks: vec![model::PointDisk {
                name: String::from("boot"),
                disk: String::from("pd"),
            }],
            ..Default::default()
        });
        let Ok(_) = state.put::<crate::state::Carried>(crate::state::CarriedPoint::new(
            String::from("p1"),
            String::from("h1"),
        ));
        let Ok(_) = state.put::<Taken>(proto::PointTaken {
            point: String::from("h1"),
            taken: Some(proto::Taken {
                memory: vec![proto::MemoryRegion {
                    at: 0,
                    size: 1 << 30,
                    layers: vec![String::from("m1")],
                }],
                ..Default::default()
            }),
            ..Default::default()
        });
        let mut wanted = BTreeSet::from([
            LayerKey::Disk(String::from("pd-base")),
            LayerKey::State(String::from(state_of)),
        ]);
        if memory {
            wanted.insert(LayerKey::Memory(String::from("m1")));
        }
        assert_eq!(
            layers_of(&state, Thing::Point("p1")),
            wanted,
            "at rules {rules}"
        );
        // A machine made from p1 is placed from then on as coming from h1,
        // the point it carries: from the fourteenth rules it reads h1's
        // state and memory there too.
        let mut from_hidden = BTreeSet::from([LayerKey::Memory(String::from("m1"))]);
        if memory {
            from_hidden.insert(LayerKey::State(String::from("h1")));
        }
        assert_eq!(
            layers_of(&state, Thing::Point("h1")),
            from_hidden,
            "at rules {rules}: as the hidden point"
        );
    }
}

fn said(state: &mut State, node: &str, whole: &[&str], lacking: &[(&str, u64)]) -> Outcome {
    apply_to(
        state,
        change(Change::PinnedSaid(proto::PinnedSaid {
            node: String::from(node),
            whole: whole.iter().map(|name| layer(name)).collect(),
            lacking: lacking
                .iter()
                .map(|(name, lacks)| proto::PinLacking {
                    layer: Some(layer(name)),
                    lacks: Some(*lacks),
                })
                .collect(),
        })),
    )
}

#[test]
fn what_a_worker_says_it_has_of_its_pins_is_recorded_from_the_ninth_rules() {
    let mut state = at(9);
    worker(&mut state, "w1", Architecture::X8664, Some(10 * SEGMENT));
    done::<proto::Noted>(&said(&mut state, "w1", &["d1-base"], &[]));
    assert_eq!(
        state
            .table::<PinsHeld>()
            .get(&String::from("w1"))
            .map(|held| held.whole.len()),
        Some(1)
    );
    done::<proto::Noted>(&said(&mut state, "w1", &[], &[]));
    assert!(state.table::<PinsHeld>().get(&String::from("w1")).is_none());
    assert_eq!(
        refused(&said(&mut state, "nobody", &["d1-base"], &[])).detail_type,
        "virtax.cluster.NoSuchNode"
    );
    let mut below = at(8);
    worker(&mut below, "w1", Architecture::X8664, Some(10 * SEGMENT));
    assert_eq!(
        refused(&said(&mut below, "w1", &["d1-base"], &[])),
        super::super::malformed("the change is empty")
    );
}

#[test]
fn a_pin_is_answered_with_the_workers_that_have_all_of_it_and_why_one_has_not() {
    let mut state = at(9);
    for name in ["w1", "w2"] {
        worker(&mut state, name, Architecture::X8664, Some(10 * SEGMENT));
    }
    disk(&mut state, "d1");
    assert_eq!(answered(&state, Thing::Disk("d1")), None, "not pinned");
    done::<model::Disk>(&pin_disk(&mut state, "d1", true));
    let pinned = |state: &State| answered(state, Thing::Disk("d1")).expect("pinned");
    assert_eq!(
        pinned(&state),
        model::Pinned {
            on: Vec::new(),
            workers: 2,
            waiting: Some(String::from("2 workers are fetching it, w1 among them")),
            to: Vec::new(),
        }
    );
    done::<proto::Noted>(&said(&mut state, "w1", &["d1-base"], &[]));
    done::<proto::Noted>(&said(&mut state, "w2", &[], &[("d1-base", 3 << 29)]));
    assert_eq!(
        pinned(&state),
        model::Pinned {
            on: vec![String::from("w1")],
            workers: 2,
            waiting: Some(String::from(
                "w2's own disk has no room for all of it: 1.5 GiB short"
            )),
            to: Vec::new(),
        }
    );
    done::<proto::Noted>(&said(&mut state, "w2", &["d1-base"], &[]));
    assert_eq!(
        pinned(&state),
        model::Pinned {
            on: vec![String::from("w1"), String::from("w2")],
            workers: 2,
            waiting: None,
            to: Vec::new(),
        }
    );
    done::<model::Disk>(&pin_disk_to(&mut state, "d1", &["w2"]));
    assert_eq!(
        pinned(&state),
        model::Pinned {
            on: vec![String::from("w2")],
            workers: 1,
            waiting: None,
            to: vec![String::from("w2")],
        }
    );
}

#[test]
fn what_a_worker_that_leaves_had_of_its_pins_goes_with_it() {
    let mut state = at(9);
    worker(&mut state, "w1", Architecture::X8664, Some(10 * SEGMENT));
    done::<proto::Noted>(&said(&mut state, "w1", &["d1-base"], &[]));
    for change in [
        Change::Drain(proto::DrainNode {
            node: String::from("w1"),
        }),
        Change::Leave(proto::LeaveNode {
            node: String::from("w1"),
        }),
    ] {
        let _ = apply_to(&mut state, self::change(change));
    }
    assert!(state.table::<PinsHeld>().get(&String::from("w1")).is_none());
}

/// What each worker lacks, and the one line the pin is answered with.
type Case<'a> = (&'a [(&'a str, Lacking)], Option<&'a str>);

#[test]
fn waiting_is_one_line_the_worst_reason_its_first_worker_and_how_many_share_it() {
    let gib = 1 << 30;
    let cases: [Case<'_>; 7] = [
        (&[], None),
        (&[("w1", Lacking::Fetching)], Some("w1 is fetching it")),
        (
            &[("w1", Lacking::Fetching), ("w2", Lacking::Fetching)],
            Some("2 workers are fetching it, w1 among them"),
        ),
        (
            &[("w1", Lacking::Fetching), ("w2", Lacking::RoomUnsaid)],
            Some("w2 has not said its room"),
        ),
        (
            &[("w1", Lacking::RoomUnsaid), ("w3", Lacking::RoomUnsaid)],
            Some("2 workers have not said their room, w1 among them"),
        ),
        (
            &[
                ("w1", Lacking::RoomUnsaid),
                ("w2", Lacking::Short(3 * gib / 2)),
            ],
            Some("w2's own disk has no room for all of it: 1.5 GiB short"),
        ),
        (
            &[
                ("w1", Lacking::Short(gib)),
                ("w2", Lacking::Short(5 << 20)),
                ("w3", Lacking::Fetching),
            ],
            Some("2 workers' own disks have no room for all of it, w1's by 1.0 GiB"),
        ),
    ];
    for (lacking, said) in cases {
        let words = waiting(lacking);
        assert_eq!(words.as_deref(), said, "{lacking:?}");
        assert!(words.is_none_or(|words| words.len() < 100), "{lacking:?}");
    }
}

#[test]
fn a_worker_that_has_not_said_its_room_is_said_to_have_not() {
    let mut state = at(9);
    worker(&mut state, "w1", Architecture::X8664, None);
    disk(&mut state, "d1");
    done::<model::Disk>(&pin_disk(&mut state, "d1", true));
    assert_eq!(
        answered(&state, Thing::Disk("d1")).and_then(|pinned| pinned.waiting),
        Some(String::from("w1 has not said its room"))
    );
}

#[test]
fn what_is_pinned_to_a_worker_is_what_names_it_and_what_is_pinned_to_all_of_its_kind() {
    let mut state = at(9);
    worker(&mut state, "w-x86", Architecture::X8664, Some(10 * SEGMENT));
    worker(&mut state, "w-arm", Architecture::Arm64, Some(10 * SEGMENT));
    for id in ["d-any", "d-x86", "d-named"] {
        disk(&mut state, id);
    }
    of_architecture(&mut state, "d-x86", Architecture::X8664);
    done::<model::Disk>(&pin_disk(&mut state, "d-any", true));
    done::<model::Disk>(&pin_disk(&mut state, "d-x86", true));
    done::<model::Disk>(&pin_disk_to(&mut state, "d-named", &["w-arm"]));
    let disks = |names: &[&str]| -> Vec<PinnedTo> {
        names
            .iter()
            .map(|name| PinnedTo::Disk(String::from(*name)))
            .collect()
    };
    assert_eq!(pinned_to(&state, "w-x86"), disks(&["d-any", "d-x86"]));
    assert_eq!(pinned_to(&state, "w-arm"), disks(&["d-any", "d-named"]));
    assert!(pinned_to(&state, "nobody").is_empty());
}

fn sized(state: &mut State, name: &str, memory_total: u64) {
    done::<proto::Member>(&apply_to(
        state,
        change(Change::Capacity(proto::Capacity {
            node: String::from(name),
            cpus: 8,
            memory_total,
            ..Default::default()
        })),
    ));
}

fn need(memory: u64) -> super::super::place::Need {
    super::super::place::Need {
        cpus: 1,
        memory,
        ..Default::default()
    }
}

fn picked(state: &State, memory: u64, disks: &[String]) -> Option<String> {
    super::super::place::pick(
        state,
        &need(memory),
        None,
        super::super::place::MadeFrom { point: None, disks },
    )
    .ok()
}

#[test]
fn placement_takes_a_worker_that_has_all_of_what_is_pinned_of_the_machine_when_it_can() {
    let mut state = at(9);
    for name in ["w1", "w2"] {
        worker(&mut state, name, Architecture::X8664, Some(10 * SEGMENT));
    }
    sized(&mut state, "w1", 16 << 30);
    sized(&mut state, "w2", 4 << 30);
    disk(&mut state, "d1");
    let disks = [String::from("d1")];
    assert_eq!(
        picked(&state, 1 << 30, &disks).as_deref(),
        Some("w1"),
        "nothing pinned"
    );
    done::<model::Disk>(&pin_disk(&mut state, "d1", true));
    assert_eq!(
        picked(&state, 1 << 30, &disks).as_deref(),
        Some("w1"),
        "pinned, but no worker has it yet"
    );
    done::<proto::Noted>(&said(&mut state, "w2", &["d1-base"], &[]));
    assert_eq!(picked(&state, 1 << 30, &disks).as_deref(), Some("w2"));
    assert_eq!(
        picked(&state, 8 << 30, &disks).as_deref(),
        Some("w1"),
        "the pin never keeps a machine from a worker that can take it"
    );
    assert_eq!(
        picked(&state, 1 << 30, &[]).as_deref(),
        Some("w1"),
        "a machine made of nothing pinned"
    );
}

/// A machine asked for on no worker, of a new disk `{id}-d` whose chain
/// holds `disk`'s base layer as a copy's does, as the apply places it: the
/// worker it is placed on.
fn placed(state: &mut State, id: &str, disk: &str) -> Option<String> {
    let copy = format!("{id}-d");
    self::disk(state, &copy);
    let _ = state.update::<Volumes, _>(&copy, |volume| {
        volume.chain.insert(
            0,
            proto::ChainLayer {
                layer: format!("{disk}-base"),
                is: Is::Frozen as i32,
            },
        );
    });
    let placed = done::<proto::Placed>(&apply_to(
        state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from(id),
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    architecture: None,
                    disk: copy.clone(),
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 1 << 30,
                        most: None,
                    }),
                })),
            }),
            ..Default::default()
        })),
    ));
    placed.on
}

#[test]
fn a_worker_a_narrowed_pin_names_no_longer_stops_holding_it_at_the_narrowing() {
    let mut state = at(9);
    for name in ["w1", "w2"] {
        worker(&mut state, name, Architecture::X8664, Some(10 * SEGMENT));
    }
    sized(&mut state, "w1", 16 << 30);
    sized(&mut state, "w2", 4 << 30);
    disk(&mut state, "d1");
    done::<model::Disk>(&pin_disk_to(&mut state, "d1", &["w1", "w2"]));
    for name in ["w1", "w2"] {
        done::<proto::Noted>(&said(&mut state, name, &["d1-base"], &[]));
    }
    assert_eq!(placed(&mut state, "m1", "d1").as_deref(), Some("w1"));
    assert_eq!(
        placed(&mut state, "m2", "d1").as_deref(),
        Some("w2"),
        "both have it whole: the one with the least of its room given"
    );
    done::<model::Disk>(&pin_disk_to(&mut state, "d1", &["w2"]));
    assert!(
        state.table::<PinsHeld>().get(&String::from("w1")).is_some(),
        "no word from w1 since the narrowing: the record still has it whole there"
    );
    assert_eq!(
        placed(&mut state, "m3", "d1").as_deref(),
        Some("w2"),
        "the next machine, in the same breath, goes to the one the pin still names, though w1 has the least of its room given"
    );
}

#[test]
fn a_worker_a_pin_names_newly_holds_it_only_once_it_says_whole() {
    let mut state = at(9);
    for name in ["w1", "w2"] {
        worker(&mut state, name, Architecture::X8664, Some(10 * SEGMENT));
    }
    sized(&mut state, "w1", 4 << 30);
    sized(&mut state, "w2", 16 << 30);
    disk(&mut state, "d1");
    done::<model::Disk>(&pin_disk_to(&mut state, "d1", &["w1"]));
    done::<proto::Noted>(&said(&mut state, "w1", &["d1-base"], &[]));
    assert_eq!(placed(&mut state, "m1", "d1").as_deref(), Some("w1"));
    done::<model::Disk>(&pin_disk_to(&mut state, "d1", &["w1", "w2"]));
    assert_eq!(
        placed(&mut state, "m2", "d1").as_deref(),
        Some("w1"),
        "w2 is named but has not said it has it whole"
    );
    done::<proto::Noted>(&said(&mut state, "w2", &["d1-base"], &[]));
    assert_eq!(
        placed(&mut state, "m3", "d1").as_deref(),
        Some("w2"),
        "both have it whole: the one with the least of its room given"
    );
}

#[test]
fn what_is_pinned_of_a_machine_is_every_pinned_layer_its_disks_and_point_read() {
    let mut state = at(9);
    disk(&mut state, "d1");
    disk(&mut state, "d2");
    let _ = state.update::<Volumes, _>(&String::from("d2"), |volume| {
        volume.chain.insert(
            0,
            proto::ChainLayer {
                layer: String::from("d1-base"),
                is: Is::Frozen as i32,
            },
        );
    });
    let d2 = [String::from("d2")];
    assert!(pinned_read_by(&state, None, &d2).is_empty());
    done::<model::Disk>(&pin_disk(&mut state, "d1", true));
    assert_eq!(pinned_read_by(&state, None, &d2), keys(&["d1-base"]));
    assert!(pinned_read_by(&at(8), None, &d2).is_empty());
}

#[test]
fn a_worker_whose_pool_record_says_no_segment_or_who_has_none_judges_the_room_all_the_same() {
    assert_eq!(
        SEGMENT,
        super::super::SEGMENT,
        "the segment the pool counts by"
    );
    for record in ["none", "no segment"] {
        let mut state = at(9);
        worker(&mut state, "w1", Architecture::X8664, Some(SEGMENT));
        if record == "none" {
            state.delete::<Pools>(&String::from("w1"));
        }
        disk(&mut state, "d1");
        places(&mut state, &[("d1-base", 3)]);
        let refusal = refused(&pin_disk(&mut state, "d1", true));
        assert_eq!(
            model::NoRoomToPin::decode(refusal.detail.as_slice()).expect("the detail reads"),
            model::NoRoomToPin {
                worker: String::from("w1"),
                lacks: 2 * SEGMENT,
            },
            "{record}"
        );
        assert!(!is_pinned(&state, "d1"), "{record}");
    }
}
