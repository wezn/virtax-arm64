//! What the raise to the eleventh rules puts right.

use super::super::{Members, Phase, Taken, dropped, held, model, moved, transitioned};
use super::*;
use crate::proto;

/// A machine on `on` in `phase`, wanted `wanted`, with `disk` as its block.
fn on_with(id: &str, on: &str, phase: Phase, wanted: Phase, disk: &str) -> proto::Placed {
    proto::Placed {
        id: String::from(id),
        on: Some(String::from(on)),
        phase: phase as i32,
        wanted: wanted as i32,
        shape: Some(model::Shape {
            devices: vec![model::Device {
                kind: Some(model::device::Kind::Block(model::BlockDevice {
                    name: String::from("boot"),
                    disk: String::from(disk),
                    mount_at: None,
                })),
            }],
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn volume_of(state: &State, name: &str) -> (Option<String>, Option<String>) {
    let volume = state
        .table::<Volumes>()
        .get(&String::from(name))
        .expect("the volume is there");
    (volume.open.clone(), volume.held.clone())
}

fn at_the_tenth_held(machine: proto::Placed, disk: &str, on: &str) -> State {
    let mut state = held::with(
        proto::State {
            rules: 10,
            ..Default::default()
        },
        [machine],
    );
    let Ok(_) = state.put::<Volumes>(proto::Volume {
        name: String::from(disk),
        open: Some(String::from(on)),
        held: Some(String::from(on)),
        ..Default::default()
    });
    state
}

fn let_go(state: &mut State, disk: &str, by: &str) {
    dropped(
        state,
        &proto::reported::Dropped {
            node: String::from(by),
            volumes: vec![String::from(disk)],
        },
    )
    .expect("the let-go is applied");
}

fn some(text: &str) -> Option<String> {
    Some(String::from(text))
}

#[test]
fn a_disk_in_use_where_it_is_open_and_held_by_none_is_held_by_it_again() {
    let mut state = held::with(
        proto::State {
            rules: 10,
            ..Default::default()
        },
        [
            on_with(
                "m-runs",
                "w1",
                Phase::Running,
                Phase::Running,
                "d-open-unheld",
            ),
            on_with(
                "m-paused",
                "w1",
                Phase::Paused,
                Phase::Paused,
                "d-paused-unheld",
            ),
            on_with(
                "m-held",
                "w1",
                Phase::Running,
                Phase::Running,
                "d-open-held",
            ),
            on_with(
                "m-elsewhere",
                "w2",
                Phase::Running,
                Phase::Running,
                "d-open-elsewhere",
            ),
            on_with(
                "m-hibernates",
                "w1",
                Phase::Running,
                Phase::Hibernated,
                "d-hibernating",
            ),
            on_with(
                "m-stops",
                "w1",
                Phase::Running,
                Phase::Stopped,
                "d-stopping",
            ),
        ],
    );
    for (name, open, held) in [
        ("d-open-unheld", Some("w1"), None),
        ("d-paused-unheld", Some("w1"), None),
        ("d-open-held", Some("w1"), Some("w1")),
        ("d-open-elsewhere", Some("w1"), None),
        ("d-hibernating", Some("w1"), None),
        ("d-stopping", Some("w1"), None),
        ("d-no-machine", Some("w1"), None),
        ("d-closed-held", None, Some("w2")),
        ("d-closed-unheld", None, None),
    ] {
        let Ok(_) = state.put::<Volumes>(proto::Volume {
            name: String::from(name),
            open: open.map(String::from),
            held: held.map(String::from),
            ..Default::default()
        });
    }
    at_the_raise(
        &mut state,
        &crate::proto::RaiseRules {
            controls: Vec::new(),
            to: 11,
            judged: Vec::new(),
        },
    );
    let held = |name: &str| volume_of(&state, name).1;
    assert_eq!(held("d-open-unheld"), some("w1"));
    assert_eq!(held("d-paused-unheld"), some("w1"));
    assert_eq!(held("d-open-held"), some("w1"));
    assert_eq!(held("d-closed-held"), some("w2"));
    for name in [
        "d-open-elsewhere",
        "d-hibernating",
        "d-stopping",
        "d-no-machine",
        "d-closed-unheld",
    ] {
        assert_eq!(held(name), None, "{name} is left as it is");
    }
}

#[test]
fn a_disk_let_go_for_a_hibernation_is_held_by_none_once_the_machine_hibernates() {
    let mut state = at_the_tenth_held(
        on_with("m1", "w1", Phase::Running, Phase::Hibernated, "d1"),
        "d1",
        "w1",
    );
    let_go(&mut state, "d1", "w1");
    assert_eq!(volume_of(&state, "d1"), (some("w1"), None));
    at_the_raise(
        &mut state,
        &crate::proto::RaiseRules {
            controls: Vec::new(),
            to: 11,
            judged: Vec::new(),
        },
    );
    assert_eq!(
        volume_of(&state, "d1"),
        (some("w1"), None),
        "the raise leaves it"
    );
    transitioned(
        &mut state,
        proto::Transition {
            machine: String::from("m1"),
            to: Phase::Hibernated as i32,
            on: String::from("w1"),
        },
    )
    .expect("the transition is applied");
    assert_eq!(
        volume_of(&state, "d1"),
        (None, None),
        "the worker that let it go does not hold it"
    );
}

#[test]
fn a_disk_let_go_for_a_move_is_held_by_the_worker_it_moved_to() {
    let mut moving = on_with("m1", "w1", Phase::Running, Phase::Running, "d1");
    moving.moving = some("w2");
    let mut state = at_the_tenth_held(moving, "d1", "w1");
    let Ok(_) = state.put::<Members>(proto::Member {
        node: Some(proto::Learner {
            kind: Some(proto::learner::Kind::Worker(proto::Worker {
                name: String::from("w2"),
                at: String::from("10.0.0.2"),
            })),
        }),
        ..Default::default()
    });
    let Ok(_) = state.put::<Taken>(proto::PointTaken {
        point: String::from("m1.move.1"),
        machine: String::from("m1"),
        ..Default::default()
    });
    let_go(&mut state, "d1", "w1");
    at_the_raise(
        &mut state,
        &crate::proto::RaiseRules {
            controls: Vec::new(),
            to: 11,
            judged: Vec::new(),
        },
    );
    assert_eq!(
        volume_of(&state, "d1"),
        (some("w1"), None),
        "the raise leaves it"
    );
    moved(
        &mut state,
        proto::reported::Moved {
            machine: String::from("m1"),
            to: String::from("w2"),
            from: String::from("m1.move.1"),
        },
    )
    .expect("the move is applied");
    assert_eq!(volume_of(&state, "d1"), (some("w2"), some("w2")));
}
