//! From the [`crate::rules::DOUBT_HELD`] rules a disk in doubt is put to no
//! new use: no machine is made with it or from a point in doubt, it is
//! plugged into none, and no machine that has it is captured. A machine that
//! has it already is woken as before. Below them each is applied as a build
//! before them applies it.

use super::*;
use prost::Message;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn done<M: Message + Default>(outcome: Outcome) -> M {
    match outcome {
        Outcome::Done(answer) => answer.decode().unwrap(),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn report(state: &mut State, reported: Reported) -> Outcome {
    apply(
        state,
        change(Change::Reported(proto::Reported {
            reported: Some(reported),
            ..Default::default()
        })),
    )
}

fn transition(state: &mut State, machine: &str, to: Phase) {
    done::<proto::Placed>(report(
        state,
        Reported::Transition(proto::Transition {
            machine: String::from(machine),
            to: to as i32,
            on: String::from("w1"),
        }),
    ));
}

fn cluster() -> State {
    let mut state = State::default();
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w1"),
            at: String::from("10.0.0.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    ));
    done::<model::Network>(apply(
        &mut state,
        change(Change::CreateNetwork(proto::CreateNetwork {
            extern_: None,
            own: None,
            id: String::from("n1"),
            made: None,
            described: None,
            range: None,
        })),
    ));
    state
}

fn efi_machine(id: &str, disk: &str, address: &str) -> proto::Change {
    change(Change::CreateMachine(proto::CreateMachine {
        id: String::from(id),
        made: None,
        start: Some(model::Start {
            from: Some(model::start::From::Efi(model::FromEfi {
                architecture: None,
                disk: String::from(disk),
                size: Some(model::Size {
                    cpus: 2,
                    memory: 1 << 30,
                    most: None,
                }),
            })),
        }),
        described: None,
        devices: vec![proto::NewDevice {
            kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                name: String::from("eth0"),
                network: String::from("n1"),
                address: String::from(address),
                egress: None,
                names: Vec::new(),
                ..Default::default()
            })),
        }],
        on: String::from("w1"),
    }))
}

fn disk(state: &mut State, id: &str) {
    done::<model::Disk>(apply(
        state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from(id),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{id}-live"),
            base: format!("{id}-base"),
        })),
    ));
    done::<model::Disk>(report(
        state,
        Reported::Ready(proto::ReadyDisk {
            layer: String::new(),
            disk: String::from(id),
            size: 0,
            says: None,
        }),
    ));
}

fn capture(state: &mut State, point: &str) -> model::Point {
    done(apply(
        state,
        change(Change::CaptureMachine(proto::CaptureMachine {
            machine: String::from("m1"),
            point: String::from(point),
            made: None,
            described: None,
            disks: vec![proto::CapturedDisk {
                name: String::from("boot"),
                disk: format!("{point}-disk"),
                live: format!("{point}-live"),
            }],
        })),
    ))
}

fn from_point(id: &str, point: &str, disk: &str, address: &str) -> proto::Change {
    change(Change::CreateMachine(proto::CreateMachine {
        id: String::from(id),
        start: Some(model::Start {
            from: Some(model::start::From::Point(model::FromPoint {
                point: String::from(point),
                disk: String::from(disk),
            })),
        }),
        devices: vec![proto::NewDevice {
            kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                name: String::from("eth0"),
                network: String::from("n1"),
                address: String::from(address),
                ..Default::default()
            })),
        }],
        on: String::from("w1"),
        ..Default::default()
    }))
}

fn ran() -> model::Inside {
    model::Inside {
        run: Some(model::Run {
            command: vec![String::from("/usr/bin/setup-done")],
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn template() -> State {
    let mut state = cluster();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    held::change(&mut state, 0, |machine| machine.inside = Some(ran()));
    transition(&mut state, "m1", Phase::Running);
    let point = capture(&mut state, "p1");
    assert_eq!(
        point.inside,
        Some(ran()),
        "the point keeps what its machine ran"
    );
    done::<proto::Noted>(report(
        &mut state,
        Reported::Taken(proto::TakenHere {
            point: String::from("p1"),
            of: Some(proto::Taken::default()),
            machine: String::new(),
        }),
    ));
    done::<proto::Noted>(report(
        &mut state,
        Reported::Granted(proto::reported::Granted {
            runs: Vec::new(),
            granted: Some(proto::Segment {
                on: String::from("pool-a"),
                at: 0,
                r#use: None,
            }),
            to: Some(proto::StoredLayerName {
                name: Some(proto::stored_layer_name::Name::State(String::from("p1"))),
            }),
            by: String::from("w1"),
            also: Vec::new(),
        }),
    ));
    done::<proto::Noted>(report(&mut state, Reported::Kept(String::from("p1"))));
    disk(&mut state, "d2");
    disk(&mut state, "d3");
    state
}

const WHY: &str = "l0 was told whole naming a place in the pool that another layer holds";

/// The template at `rules`, with `disks` in doubt and, when `point` is set,
/// the point p1 in doubt.
fn doubted(rules: u32, disks: &[&str], point: bool) -> State {
    let mut state = template();
    for disk in disks {
        let _ = state.update::<crate::state::Disks, _>(&String::from(*disk), |known| {
            known.doubtful = Some(String::from(WHY));
        });
    }
    if point {
        let _ = state.update::<Points, _>(&String::from("p1"), |known| {
            known.doubtful = Some(String::from(WHY));
        });
    }
    state.set_rules(rules);
    state
}

fn refused_in_doubt(outcome: Outcome, disk: &str) {
    match outcome {
        Outcome::Refused(refusal) => assert_eq!(
            refusal.decode::<proto::DiskInDoubt>().ok(),
            Some(proto::DiskInDoubt {
                disk: String::from(disk),
            }),
            "{refusal:?}"
        ),
        Outcome::Done(_) => panic!("applied over a disk in doubt"),
    }
}

/// The change is applied, as a build before the rules applies it.
fn applied(outcome: Outcome) {
    if let Outcome::Refused(refusal) = outcome {
        panic!("refused where it is applied: {refusal:?}");
    }
}

fn plugged(disk: &str) -> proto::Change {
    change(Change::PlugDevice(proto::PlugDevice {
        machine: String::from("m1"),
        device: Some(proto::NewDevice {
            kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
                name: String::from("data"),
                disk: String::from(disk),
                mount_at: None,
            })),
        }),
    }))
}

fn captured(point: &str) -> proto::Change {
    change(Change::CaptureMachine(proto::CaptureMachine {
        machine: String::from("m1"),
        point: String::from(point),
        made: None,
        described: None,
        disks: vec![proto::CapturedDisk {
            name: String::from("boot"),
            disk: format!("{point}-disk"),
            live: format!("{point}-live"),
        }],
    }))
}

fn woken() -> proto::Change {
    change(Change::WakeMachine(proto::WakeMachine {
        machine: String::from("m1"),
        on: String::new(),
    }))
}

/// m1 hibernated over d1.
fn hibernated(state: &mut State) {
    done::<proto::Wanted>(apply(
        state,
        change(Change::HibernateMachine(proto::HibernateMachine {
            machine: String::from("m1"),
        })),
    ));
    transition(state, "m1", Phase::Hibernated);
}

const AT: u32 = crate::rules::DOUBT_HELD;

#[test]
fn from_the_rules_a_disk_in_doubt_is_neither_a_new_machine_s_boot_disk_nor_its_block() {
    refused_in_doubt(
        apply(
            &mut doubted(AT, &["d2"], false),
            efi_machine("m2", "d2", "10.1.0.3"),
        ),
        "d2",
    );
    applied(apply(
        &mut doubted(AT - 1, &["d2"], false),
        efi_machine("m2", "d2", "10.1.0.3"),
    ));
}

#[test]
fn from_the_rules_a_disk_in_doubt_is_not_plugged() {
    refused_in_doubt(apply(&mut doubted(AT, &["d2"], false), plugged("d2")), "d2");
    applied(apply(&mut doubted(AT - 1, &["d2"], false), plugged("d2")));
}

#[test]
fn from_the_rules_a_machine_over_a_disk_in_doubt_is_not_captured() {
    let mut at = doubted(AT, &["d1"], false);
    refused_in_doubt(apply(&mut at, captured("p2")), "d1");
    assert!(
        crate::apply::capture_refused(&at, "m1").is_some(),
        "control's API is refused the same"
    );
    applied(apply(&mut doubted(AT - 1, &["d1"], false), captured("p2")));
}

/// A machine that has a disk in doubt already is not touched by the rules:
/// hibernated over it, it is woken at them as below them.
#[test]
fn a_machine_hibernated_over_a_disk_in_doubt_is_woken_at_the_rules_as_below_them() {
    let at = |rules: u32| {
        let mut state = template();
        hibernated(&mut state);
        let _ = state.update::<crate::state::Disks, _>(&String::from("d1"), |known| {
            known.doubtful = Some(String::from(WHY));
        });
        state.set_rules(rules);
        state
    };
    applied(apply(&mut at(AT), woken()));
    applied(apply(&mut at(AT - 1), woken()));
}

#[test]
fn from_the_rules_no_machine_is_made_from_a_point_in_doubt() {
    refused_in_doubt(
        apply(
            &mut doubted(AT, &[], true),
            from_point("m2", "p1", "d3", "10.1.0.3"),
        ),
        "p1-disk",
    );
    refused_in_doubt(
        apply(
            &mut doubted(AT, &["p1-disk"], false),
            from_point("m2", "p1", "d3", "10.1.0.3"),
        ),
        "p1-disk",
    );
    applied(apply(
        &mut doubted(AT - 1, &[], true),
        from_point("m2", "p1", "d3", "10.1.0.3"),
    ));
}

/// A machine that runs over a disk in doubt when the rules come is not
/// touched by them: it runs on, is hibernated and woken, and moves.
#[test]
fn at_the_rules_a_machine_over_a_disk_in_doubt_runs_on_hibernates_wakes_and_moves() {
    // w2 joins before the rules come, as a worker of this build does.
    let mut state = template();
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w2"),
            at: String::from("10.0.0.2"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    ));
    let _ = state.update::<crate::state::Disks, _>(&String::from("d1"), |known| {
        known.doubtful = Some(String::from(WHY));
    });
    state.set_rules(AT);
    let running = |state: &State| {
        let machine = machine_of(state, "m1").expect("m1");
        (machine.phase(), machine.wanted())
    };
    assert_eq!(
        running(&state),
        (Phase::Running, Phase::Running),
        "it runs on"
    );
    hibernated(&mut state);
    applied(apply(&mut state, woken()));
    transition(&mut state, "m1", Phase::Running);
    assert_eq!(running(&state), (Phase::Running, Phase::Running));
    applied(apply(
        &mut state,
        change(Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m1"),
            to: String::from("w2"),
            ..Default::default()
        })),
    ));
    assert_eq!(
        machine_of(&state, "m1").and_then(|machine| machine.moving.clone()),
        Some(String::from("w2"))
    );
}
