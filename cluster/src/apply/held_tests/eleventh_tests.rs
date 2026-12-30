//! From the eleventh rules the change itself refuses a disk a worker still
//! holds for the machine it was taken from, to a plug, a machine's create
//! and the disk's removal, as control does before proposing; below them the
//! change takes it, as every build before did. And a worker's word that it
//! let a disk go leaves the hold of one it has open again.

use super::*;

/// A cluster at `rules`, its worker w1 applying every rules this build does.
fn at(rules: u32) -> State {
    let mut state = State::from(proto::State {
        rules,
        ..Default::default()
    });
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w1"),
            at: String::from("10.0.0.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::APPLIES),
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    ));
    done::<model::Network>(apply(
        &mut state,
        change(Change::CreateNetwork(proto::CreateNetwork {
            id: String::from("n1"),
            ..Default::default()
        })),
    ));
    state
}

fn block(machine: &str, disk: &str) -> proto::Change {
    change(Change::PlugDevice(proto::PlugDevice {
        machine: String::from(machine),
        device: Some(proto::NewDevice {
            kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
                name: String::from("data"),
                disk: String::from(disk),
                mount_at: None,
            })),
        }),
    }))
}

/// At `rules`: m1 and m2 running on w1 over d1 and d3, d2 plugged into m1
/// as `data` and unplugged, which w1 has not let go.
fn unplugged_at(rules: u32) -> State {
    let mut state = at(rules);
    for id in ["d1", "d2", "d3"] {
        disk(&mut state, id);
    }
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    done::<proto::Placed>(apply(&mut state, efi_machine("m2", "d3", "10.1.0.3")));
    transition(&mut state, "m1", Phase::Running);
    transition(&mut state, "m2", Phase::Running);
    done::<proto::Placed>(apply(&mut state, block("m1", "d2")));
    done::<proto::Placed>(apply(
        &mut state,
        change(Change::UnplugDevice(proto::UnplugDevice {
            machine: String::from("m1"),
            name: String::from("data"),
        })),
    ));
    state
}

fn not_let_go() -> Refusal {
    model::DiskNotLetGo {
        disk: String::from("d2"),
        worker: String::from("w1"),
    }
    .into()
}

fn refused(outcome: Outcome) -> Refusal {
    match outcome {
        Outcome::Refused(refusal) => refusal,
        Outcome::Done(_) => panic!("applied"),
    }
}

#[test]
fn from_the_eleventh_rules_a_disk_still_held_is_plugged_into_no_other_machine() {
    let mut tenth = unplugged_at(10);
    done::<proto::Placed>(apply(&mut tenth, block("m2", "d2")));
    let mut eleventh = unplugged_at(11);
    let refusal = refused(apply(&mut eleventh, block("m2", "d2")));
    assert_eq!(refusal, not_let_go());
    assert_eq!(refusal.reason, "a worker has not let the disk go yet");
}

#[test]
fn from_the_eleventh_rules_no_machine_is_made_over_a_disk_still_held() {
    let mut tenth = unplugged_at(10);
    done::<proto::Placed>(apply(&mut tenth, efi_machine("m3", "d2", "10.1.0.4")));
    let mut eleventh = unplugged_at(11);
    assert_eq!(
        refused(apply(&mut eleventh, efi_machine("m3", "d2", "10.1.0.4"))),
        not_let_go()
    );
}

#[test]
fn from_the_eleventh_rules_a_disk_still_held_is_not_removed() {
    let remove = || {
        change(Change::RemoveDisk(proto::RemoveDisk {
            disk: String::from("d2"),
        }))
    };
    let mut tenth = unplugged_at(10);
    done::<proto::Removed>(apply(&mut tenth, remove()));
    let mut eleventh = unplugged_at(11);
    assert_eq!(refused(apply(&mut eleventh, remove())), not_let_go());
    dropped(&mut eleventh, "w1", "d2");
    done::<proto::Removed>(apply(&mut eleventh, remove()));
}

#[test]
fn from_the_eleventh_rules_a_let_go_leaves_the_hold_of_a_disk_open_again() {
    for (rules, held_after) in [(10, None), (11, Some("w1"))] {
        let mut state = at(rules);
        disk(&mut state, "d1");
        done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        transition(&mut state, "m1", Phase::Running);
        dropped(&mut state, "w1", "d1");
        assert_eq!(
            held(&state, "d1").as_deref(),
            held_after,
            "at rules {rules}: w1 has d1 open for m1"
        );
    }
}

/// A let-go before or after each transition of `machine` that closes its
/// disk: what holds `disk` after both, at rules 10 and 11.
fn held_after_both(
    made: impl Fn(u32) -> State,
    closing: impl Fn(&mut State),
    disk: &str,
    held_after: Option<&str>,
) {
    for rules in [10, 11] {
        for let_go_first in [true, false] {
            let mut state = made(rules);
            if let_go_first {
                dropped(&mut state, "w1", disk);
                closing(&mut state);
            } else {
                closing(&mut state);
                dropped(&mut state, "w1", disk);
            }
            assert_eq!(
                held(&state, disk).as_deref(),
                held_after,
                "at rules {rules}, the let-go {}",
                if let_go_first { "first" } else { "after" }
            );
        }
    }
}

/// m1 running on w1 over d1, w2 there too, at `rules`.
fn running_at(rules: u32) -> State {
    let mut state = at(rules);
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w2"),
            at: String::from("10.0.0.2"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::APPLIES),
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    ));
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    state
}

fn asked(state: &mut State, asked: Change) {
    let outcome = apply(state, change(asked));
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
}

#[test]
fn a_let_go_of_a_hibernating_machine_s_disk_is_taken_in_either_order() {
    held_after_both(
        |rules| {
            let mut state = running_at(rules);
            asked(
                &mut state,
                Change::HibernateMachine(proto::HibernateMachine {
                    machine: String::from("m1"),
                }),
            );
            state
        },
        |state| transition(state, "m1", Phase::Hibernated),
        "d1",
        None,
    );
}

#[test]
fn a_let_go_of_a_stopping_machine_s_disk_is_taken_in_either_order() {
    held_after_both(
        |rules| {
            let mut state = running_at(rules);
            asked(
                &mut state,
                Change::StopMachine(proto::StopMachine {
                    machine: String::from("m1"),
                    force: false,
                    grace: 10,
                }),
            );
            state
        },
        |state| transition(state, "m1", Phase::Stopped),
        "d1",
        None,
    );
}

#[test]
fn a_let_go_by_the_worker_a_machine_moves_from_is_taken_in_either_order() {
    held_after_both(
        |rules| {
            let mut state = running_at(rules);
            asked(
                &mut state,
                Change::MoveMachine(proto::MoveMachine {
                    machine: String::from("m1"),
                    to: String::from("w2"),
                    held_still_at_most: None,
                    draining: String::new(),
                }),
            );
            done::<proto::Noted>(report(
                &mut state,
                Reported::Taken(proto::TakenHere {
                    point: String::from("m1.move.1"),
                    of: Some(proto::Taken::default()),
                    machine: String::from("m1"),
                }),
            ));
            state
        },
        |state| {
            done::<proto::Placed>(report(
                state,
                Reported::Moved(proto::reported::Moved {
                    machine: String::from("m1"),
                    to: String::from("w2"),
                    from: String::from("m1.move.1"),
                }),
            ));
        },
        "d1",
        Some("w2"),
    );
}

/// An unplug closes the disk at the change itself, and its worker lets the
/// disk go only once the unplug is agreed: its let-go is taken. A let-go
/// before it is of a disk still plugged into a machine that runs there,
/// as a stale one is, and is left at the eleventh rules.
#[test]
fn a_let_go_of_an_unplugged_disk_is_taken() {
    for rules in [10, 11] {
        let mut state = unplugged_at(rules);
        dropped(&mut state, "w1", "d2");
        assert_eq!(held(&state, "d2"), None, "at rules {rules}");
    }
}

/// A let-go of a stop before, applied after the machine was started and
/// runs again on the same worker, is a stale one: from the eleventh rules
/// it leaves the hold of the disk the machine has open.
#[test]
fn a_stale_let_go_after_the_machine_runs_again_there_leaves_its_hold() {
    for (rules, held_after) in [(10, None), (11, Some("w1"))] {
        let mut state = running_at(rules);
        asked(
            &mut state,
            Change::StopMachine(proto::StopMachine {
                machine: String::from("m1"),
                force: false,
                grace: 10,
            }),
        );
        transition(&mut state, "m1", Phase::Stopped);
        asked(
            &mut state,
            Change::StartMachine(proto::StartMachine {
                machine: String::from("m1"),
                on: String::from("w1"),
            }),
        );
        transition(&mut state, "m1", Phase::Running);
        dropped(&mut state, "w1", "d1");
        assert_eq!(
            held(&state, "d1").as_deref(),
            held_after,
            "at rules {rules}"
        );
    }
}

/// A disk plugged into a machine that runs, let go by its worker while it
/// is still a block there and then unplugged: from the eleventh rules the
/// let-go is left, so the disk stays its worker's after the unplug, goes to
/// no machine and is not removed until the worker lets it go again, which
/// is taken. Below the eleventh the first let-go is taken.
#[test]
fn a_disk_let_go_while_plugged_in_stays_held_after_its_unplug_until_let_go_again() {
    for (rules, held_after) in [(10, None), (11, Some("w1"))] {
        let mut state = running_at(rules);
        disk(&mut state, "d2");
        done::<proto::Placed>(apply(&mut state, block("m1", "d2")));
        assert_eq!(
            held(&state, "d2").as_deref(),
            Some("w1"),
            "at rules {rules}"
        );
        dropped(&mut state, "w1", "d2");
        asked(
            &mut state,
            Change::UnplugDevice(proto::UnplugDevice {
                machine: String::from("m1"),
                name: String::from("data"),
            }),
        );
        assert_eq!(
            held(&state, "d2").as_deref(),
            held_after,
            "at rules {rules}"
        );
        if rules == 11 {
            assert_eq!(
                refused(apply(&mut state, block("m1", "d2"))),
                not_let_go(),
                "plugged in nowhere while w1 holds it"
            );
            dropped(&mut state, "w1", "d2");
            assert_eq!(held(&state, "d2"), None, "the let-go again is taken");
        }
        done::<proto::Placed>(apply(&mut state, block("m1", "d2")));
    }
}
