//! From the fourteenth rules a draining worker is drained only once it holds
//! no disk it has not let go and no machine that moved from it is on its
//! way; a worker that holds a disk does not leave and is told which, and a
//! dead one leaves with its disks said lost by it. Below them a worker is
//! drained once no machine is on it, and its leave lets its disks go.

use super::*;

/// A cluster at `rules` with workers w1 and w2, each applying every rules
/// this build does, and `rules` when they are newer (a raise this build
/// declares before it applies them).
fn at(rules: u32) -> State {
    let mut state = State::from(proto::State {
        rules,
        ..Default::default()
    });
    for (name, at) in [("w1", "10.0.0.1"), ("w2", "10.0.0.2")] {
        done::<proto::Member>(apply(
            &mut state,
            change(Change::Join(proto::JoinNode {
                name: String::from(name),
                at: String::from(at),
                kind: proto::NodeKind::Worker as i32,
                applies: Some(proto::Applies {
                    to: crate::APPLIES.to.max(rules),
                    ..crate::APPLIES
                }),
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            })),
        ));
    }
    done::<model::Network>(apply(
        &mut state,
        change(Change::CreateNetwork(proto::CreateNetwork {
            id: String::from("n1"),
            ..Default::default()
        })),
    ));
    state
}

/// m1 on w1 over disk d1, run and then stopped there: w1 still holds d1.
fn stopped_on_w1(rules: u32) -> State {
    let mut state = at(rules);
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    let on = held::machine(&state, 0).on.clone();
    assert_eq!(on.as_deref(), Some("w1"), "at rules {rules}");
    transition(&mut state, "m1", Phase::Running);
    stop(&mut state, "m1");
    transition(&mut state, "m1", Phase::Stopped);
    assert_eq!(
        held(&state, "d1").as_deref(),
        Some("w1"),
        "at rules {rules}"
    );
    state
}

fn membership(state: &State, node: &str) -> proto::Membership {
    state
        .table::<Members>()
        .get(&String::from(node))
        .expect("a member")
        .membership()
}

fn drain(state: &mut State, node: &str) {
    done::<proto::Member>(apply(
        state,
        change(Change::Drain(proto::DrainNode {
            node: String::from(node),
        })),
    ));
}

fn leave(state: &mut State, node: &str) -> Outcome {
    apply(
        state,
        change(Change::Leave(proto::LeaveNode {
            node: String::from(node),
        })),
    )
}

fn not_drained(outcome: Outcome) -> proto::NotDrained {
    match outcome {
        Outcome::Refused(refusal) => {
            assert_eq!(refusal.detail_type, "virtax.cluster.NotDrained");
            refusal.decode().expect("a NotDrained")
        }
        Outcome::Done(_) => panic!("the worker left"),
    }
}

#[test]
fn from_the_fourteenth_rules_a_worker_is_drained_only_once_it_has_let_its_disks_go() {
    let mut state = stopped_on_w1(13);
    drain(&mut state, "w1");
    assert_eq!(membership(&state, "w1"), proto::Membership::Drained);
    done::<proto::Left>(leave(&mut state, "w1"));
    assert_eq!(held(&state, "d1"), None, "below them its leave lets d1 go");

    let mut state = stopped_on_w1(14);
    drain(&mut state, "w1");
    assert_eq!(
        membership(&state, "w1"),
        proto::Membership::Draining,
        "w1 still holds d1"
    );
    let refused = not_drained(leave(&mut state, "w1"));
    assert_eq!(refused.node, "w1");
    assert_eq!(refused.disks, ["d1"], "told the disk it waits for");
    dropped(&mut state, "w1", "d1");
    assert_eq!(membership(&state, "w1"), proto::Membership::Drained);
    done::<proto::Left>(leave(&mut state, "w1"));
    assert_eq!(held(&state, "d1"), None);
}

#[test]
fn from_the_fourteenth_rules_a_worker_that_holds_a_disk_does_not_leave_and_is_told_which() {
    let mut state = stopped_on_w1(14);
    // Drained as the thirteenth rules had it, before the raise: it stays
    // drained, and does not leave while it holds d1.
    state.update::<Members, _>(&String::from("w1"), |member| {
        member.set_membership(proto::Membership::Drained);
    });
    let refused = not_drained(leave(&mut state, "w1"));
    assert_eq!(refused.disks, ["d1"]);
    assert_eq!(held(&state, "d1").as_deref(), Some("w1"));
    dropped(&mut state, "w1", "d1");
    done::<proto::Left>(leave(&mut state, "w1"));
}

#[test]
fn from_the_fourteenth_rules_a_dead_worker_leaves_with_its_disks_said_lost_by_it() {
    for rules in [13, 14] {
        let mut state = stopped_on_w1(rules);
        done::<proto::Member>(apply(
            &mut state,
            change(Change::Health(proto::FoundHealth {
                node: String::from("w1"),
                found: proto::Found::Dead as i32,
            })),
        ));
        drain(&mut state, "w1");
        assert_eq!(
            membership(&state, "w1"),
            proto::Membership::Drained,
            "at rules {rules}"
        );
        done::<proto::Left>(leave(&mut state, "w1"));
        let start = apply(
            &mut state,
            change(Change::StartMachine(proto::StartMachine {
                machine: String::from("m1"),
                on: String::new(),
            })),
        );
        match rules {
            13 => {
                assert_eq!(held(&state, "d1"), None);
                assert!(matches!(start, Outcome::Done(_)), "{start:?}");
                assert_eq!(held::machine(&state, 0).on.as_deref(), Some("w2"));
            }
            _ => {
                assert_eq!(
                    held(&state, "d1").as_deref(),
                    Some("w1"),
                    "held by it for good"
                );
                let lost = lost::lost(&state, "d1").expect("said lost");
                assert_eq!(lost.worker, "w1");
                let Outcome::Refused(refusal) = start else {
                    panic!("a machine over a lost disk started: {start:?}");
                };
                assert_eq!(refusal.detail_type, "virtax.machine.DiskLost");
                assert_eq!(held::machine(&state, 0).on, None);
            }
        }
    }
}

#[test]
fn from_the_fourteenth_rules_a_worker_is_drained_only_once_no_machine_that_moved_from_it_is_on_its_way()
 {
    for (rules, at_once) in [(13, true), (14, false)] {
        let mut state = at(rules);
        disk(&mut state, "d1");
        done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        // Switched from w1 to w2, and not yet run there.
        state.update::<Machines, _>(&String::from("m1"), |machine| {
            machine.on = Some(String::from("w2"));
            machine.arriving = Some(proto::Arriving {
                from: String::from("w1"),
            });
        });
        state.update::<Volumes, _>(&String::from("d1"), |volume| {
            volume.open = Some(String::from("w2"));
            volume.held = Some(String::from("w2"));
        });
        drain(&mut state, "w1");
        assert_eq!(
            membership(&state, "w1") == proto::Membership::Drained,
            at_once,
            "at rules {rules}"
        );
        done::<proto::Placed>(report(
            &mut state,
            Reported::Transition(proto::Transition {
                machine: String::from("m1"),
                to: Phase::Running as i32,
                on: String::from("w2"),
            }),
        ));
        assert_eq!(held::machine(&state, 0).arriving, None, "at rules {rules}");
        assert_eq!(
            membership(&state, "w1"),
            proto::Membership::Drained,
            "at rules {rules}: once the machine runs where it went"
        );
    }
}

/// From the fourteenth rules a draining worker that holds a disk, found dead
/// while it drains, is drained at once: nothing else need change for it.
#[test]
fn from_the_fourteenth_rules_a_draining_worker_found_dead_is_drained_at_once() {
    let mut state = stopped_on_w1(14);
    drain(&mut state, "w1");
    assert_eq!(membership(&state, "w1"), proto::Membership::Draining);
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Health(proto::FoundHealth {
            node: String::from("w1"),
            found: proto::Found::Dead as i32,
        })),
    ));
    assert_eq!(membership(&state, "w1"), proto::Membership::Drained);
    done::<proto::Left>(leave(&mut state, "w1"));
    assert_eq!(held(&state, "d1").as_deref(), Some("w1"));
    assert_eq!(
        lost::lost(&state, "d1").map(|lost| lost.worker).as_deref(),
        Some("w1")
    );
}

/// From the fourteenth rules a worker machines are still on, not drained,
/// is refused its leave with no disks named: its machines alone keep it.
#[test]
fn from_the_fourteenth_rules_a_worker_machines_are_on_is_told_no_disks() {
    let mut state = at(14);
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    assert_eq!(held::machine(&state, 0).on.as_deref(), Some("w1"));
    transition(&mut state, "m1", Phase::Running);
    drain(&mut state, "w1");
    let refused = not_drained(leave(&mut state, "w1"));
    assert_eq!(refused.node, "w1");
    assert!(refused.disks.is_empty(), "{refused:?}");
}

/// From the fourteenth rules a disk its worker said lost does not hold the
/// worker's drain, which can never let it go: the worker is drained with the
/// disk held, and its leave is refused naming the disk while it is alive.
#[test]
fn from_the_fourteenth_rules_a_disk_its_worker_said_lost_does_not_hold_its_drain() {
    for rules in [13, 14] {
        let mut state = stopped_on_w1(rules);
        lost::mark(&mut state, "d1", Some(String::from("w1")));
        drain(&mut state, "w1");
        assert_eq!(
            membership(&state, "w1"),
            proto::Membership::Drained,
            "at rules {rules}"
        );
        if rules == 14 {
            let refused = not_drained(leave(&mut state, "w1"));
            assert_eq!(refused.disks, ["d1"]);
            assert_eq!(held(&state, "d1").as_deref(), Some("w1"));
        }
    }
}

/// From the fourteenth rules a draining worker says what its drain still
/// waits for: the disks it holds, but one it said lost, and the machines
/// moved from it still on their way; nothing once it is drained, nor below
/// the fourteenth rules.
#[test]
fn from_the_fourteenth_rules_a_draining_worker_says_what_it_still_holds() {
    let mut state = stopped_on_w1(13);
    drain(&mut state, "w1");
    assert_eq!(
        crate::apply::holding(&state, "w1"),
        None,
        "below them nothing"
    );

    let mut state = stopped_on_w1(14);
    drain(&mut state, "w1");
    assert_eq!(
        crate::apply::holding(&state, "w1"),
        Some(proto::Holding {
            disks: vec![String::from("d1")],
            arriving: Vec::new(),
        })
    );
    dropped(&mut state, "w1", "d1");
    assert_eq!(membership(&state, "w1"), proto::Membership::Drained);
    assert_eq!(crate::apply::holding(&state, "w1"), None, "drained");

    let mut state = at(14);
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    state.update::<Machines, _>(&String::from("m1"), |machine| {
        machine.on = Some(String::from("w2"));
        machine.arriving = Some(proto::Arriving {
            from: String::from("w1"),
        });
    });
    state.update::<Volumes, _>(&String::from("d1"), |volume| {
        volume.open = Some(String::from("w2"));
        volume.held = Some(String::from("w2"));
    });
    drain(&mut state, "w1");
    assert_eq!(
        crate::apply::holding(&state, "w1"),
        Some(proto::Holding {
            disks: Vec::new(),
            arriving: vec![String::from("m1")],
        })
    );
    state.update::<Volumes, _>(&String::from("d1"), |volume| {
        volume.held = Some(String::from("w1"));
        volume.lost = Some(String::from("w1"));
    });
    assert_eq!(
        crate::apply::holding(&state, "w1").map(|holding| holding.disks),
        Some(Vec::new()),
        "a disk it said lost holds nothing"
    );
}

/// A machine placed on w1 and never run there, w1 draining for it: from the
/// fourteenth rules w1 is drained as soon as the machine leaves it, however
/// it leaves; below them it stays draining until something else settles
/// the drain (public issue 2853).
fn never_run_on_draining_w1(rules: u32) -> State {
    let mut state = at(rules);
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    assert_eq!(held::machine(&state, 0).on.as_deref(), Some("w1"));
    drain(&mut state, "w1");
    assert_eq!(
        membership(&state, "w1"),
        proto::Membership::Draining,
        "m1 is on it"
    );
    state
}

#[test]
fn from_the_fourteenth_rules_a_worker_is_drained_once_a_machine_never_run_there_is_stopped() {
    for (rules, drained) in [(13, false), (14, true)] {
        let mut state = never_run_on_draining_w1(rules);
        stop(&mut state, "m1");
        assert_eq!(held::machine(&state, 0).on, None, "at rules {rules}");
        assert_eq!(
            membership(&state, "w1") == proto::Membership::Drained,
            drained,
            "at rules {rules}"
        );
    }
}

#[test]
fn from_the_fourteenth_rules_a_worker_is_drained_once_the_start_on_it_is_given_up() {
    for (rules, drained) in [(13, false), (14, true)] {
        let mut state = never_run_on_draining_w1(rules);
        done::<proto::Placed>(report(
            &mut state,
            Reported::Stayed(proto::reported::Stayed {
                machine: String::from("m1"),
                doing: proto::Doing::Start as i32,
                why: String::from("its vmm ended as it started, 5 times in a row"),
                at: None,
                point: String::new(),
            }),
        ));
        assert_eq!(held::machine(&state, 0).on, None, "at rules {rules}");
        assert_eq!(
            membership(&state, "w1") == proto::Membership::Drained,
            drained,
            "at rules {rules}"
        );
    }
}

#[test]
fn from_the_fourteenth_rules_a_worker_is_drained_once_a_machine_on_it_is_stopped_for_its_point() {
    for (rules, drained) in [(13, false), (14, true)] {
        let mut state = never_run_on_draining_w1(rules);
        state.update::<Machines, _>(&String::from("m1"), |machine| {
            machine.from = Some(String::from("pnt_gone"));
        });
        done::<proto::Noted>(apply(
            &mut state,
            change(Change::LeaderElected(proto::LeaderElected::default())),
        ));
        let machine = held::machine(&state, 0);
        assert_eq!(
            (machine.wanted(), machine.on.as_deref()),
            (Phase::Stopped, None),
            "at rules {rules}: stopped, its point gone"
        );
        assert_eq!(
            membership(&state, "w1") == proto::Membership::Drained,
            drained,
            "at rules {rules}"
        );
    }
}

/// From the fourteenth rules a worker a move is undone off is drained once
/// the machine is back where it came from: w2 drains while m1 arrives on it
/// from w1, and the move is undone.
#[test]
fn from_the_fourteenth_rules_a_worker_a_move_is_undone_off_is_drained() {
    for (rules, drained) in [(13, false), (14, true)] {
        let mut state = at(rules);
        disk(&mut state, "d1");
        done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        state.update::<Machines, _>(&String::from("m1"), |machine| {
            machine.on = Some(String::from("w2"));
            machine.arriving = Some(proto::Arriving {
                from: String::from("w1"),
            });
        });
        drain(&mut state, "w2");
        assert_eq!(
            membership(&state, "w2"),
            proto::Membership::Draining,
            "m1 is on it"
        );
        done::<proto::Placed>(apply(
            &mut state,
            change(Change::BringBack(proto::BringBack {
                machine: String::from("m1"),
                from: String::from("w1"),
                to: String::from("w2"),
            })),
        ));
        assert_eq!(held::machine(&state, 0).on.as_deref(), Some("w1"));
        assert_eq!(
            membership(&state, "w2") == proto::Membership::Drained,
            drained,
            "at rules {rules}"
        );
    }
}

/// The new paths do not skip what the fourteenth rules wait for: a machine
/// stopped on a draining worker whose disk the worker still holds leaves it
/// Draining, saying the disk, until the worker lets it go.
#[test]
fn from_the_fourteenth_rules_a_stop_on_a_draining_worker_still_waits_for_its_disk() {
    let mut state = at(14);
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    drain(&mut state, "w1");
    state.update::<Volumes, _>(&String::from("d1"), |volume| {
        volume.held = Some(String::from("w1"));
    });
    stop(&mut state, "m1");
    transition(&mut state, "m1", Phase::Stopped);
    assert_eq!(held::machine(&state, 0).on, None);
    assert_eq!(membership(&state, "w1"), proto::Membership::Draining);
    assert_eq!(
        crate::apply::holding(&state, "w1").map(|holding| holding.disks),
        Some(vec![String::from("d1")]),
        "it says the disk it still holds"
    );
    dropped(&mut state, "w1", "d1");
    assert_eq!(membership(&state, "w1"), proto::Membership::Drained);
}

/// From the fourteenth rules a draining worker whose last held disk it says
/// lost is drained once the word is taken: the lost disk does not hold its
/// drain, and nothing else will settle it (public issue 2915). Below them
/// the word changes nothing of the drain.
#[test]
fn from_the_fourteenth_rules_a_draining_worker_is_drained_once_its_last_disk_is_said_lost() {
    for (rules, drained) in [(13, false), (14, true)] {
        let mut state = stopped_on_w1(rules);
        drain(&mut state, "w1");
        if rules == 13 {
            // Below the fourteenth a stopped machine's disk holds no drain.
            assert_eq!(membership(&state, "w1"), proto::Membership::Drained);
            continue;
        }
        assert_eq!(
            membership(&state, "w1"),
            proto::Membership::Draining,
            "d1 is held"
        );
        let live = state
            .table::<Volumes>()
            .get(&String::from("d1"))
            .and_then(|volume| volume.chain.last())
            .map(|top| top.layer.clone())
            .expect("d1's live layer");
        done::<proto::Noted>(apply(
            &mut state,
            change(Change::Reported(proto::Reported {
                by: String::from("w1"),
                incarnation: 1,
                sequence: 1,
                reported: Some(Reported::Lost(proto::reported::Lost {
                    volume: String::from("d1"),
                    live,
                })),
                ..Default::default()
            })),
        ));
        assert_eq!(
            state
                .table::<Volumes>()
                .get(&String::from("d1"))
                .and_then(|volume| volume.lost.clone())
                .as_deref(),
            Some("w1"),
            "the word is taken"
        );
        assert_eq!(
            membership(&state, "w1") == proto::Membership::Drained,
            drained,
            "at rules {rules}"
        );
    }
}

/// m1 on w2, still arriving from draining w1 after its start there was given
/// up (`wanted` and its phase as the give-up leaves them, on no worker): w1's
/// drain waits for that arrival.
fn given_up_arriving_from_w1(rules: u32, wanted: Phase) -> State {
    let mut state = at(rules);
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    state.update::<Machines, _>(&String::from("m1"), |machine| {
        machine.on = None;
        machine.set_wanted(wanted);
        machine.set_phase(wanted);
        machine.arriving = Some(proto::Arriving {
            from: String::from("w1"),
        });
    });
    state.update::<Volumes, _>(&String::from("d1"), |volume| {
        volume.open = None;
        volume.held = None;
    });
    drain(&mut state, "w1");
    assert_eq!(
        membership(&state, "w1"),
        proto::Membership::Draining,
        "at rules {rules}: the arrival holds its drain"
    );
    state
}

/// From the fifteenth rules a start that ends an arrival from a draining
/// worker drains it, in the same change; below them it waits for the next
/// change that settles drains.
#[test]
fn from_the_fifteenth_rules_a_start_that_ends_the_arrival_a_drain_waits_for_drains_it() {
    for (rules, drained) in [(14, false), (15, true)] {
        let mut state = given_up_arriving_from_w1(rules, Phase::Stopped);
        done::<proto::Wanted>(apply(
            &mut state,
            change(Change::StartMachine(proto::StartMachine {
                machine: String::from("m1"),
                on: String::new(),
            })),
        ));
        assert_eq!(held::machine(&state, 0).arriving, None, "at rules {rules}");
        assert_eq!(
            membership(&state, "w1") == proto::Membership::Drained,
            drained,
            "at rules {rules}"
        );
    }
}

/// From the fifteenth rules a wake that ends an arrival from a draining
/// worker drains it, in the same change.
#[test]
fn from_the_fifteenth_rules_a_wake_that_ends_the_arrival_a_drain_waits_for_drains_it() {
    for (rules, drained) in [(14, false), (15, true)] {
        let mut state = given_up_arriving_from_w1(rules, Phase::Hibernated);
        done::<proto::Wanted>(apply(
            &mut state,
            change(Change::WakeMachine(proto::WakeMachine {
                machine: String::from("m1"),
                on: String::new(),
            })),
        ));
        assert_eq!(held::machine(&state, 0).arriving, None, "at rules {rules}");
        assert_eq!(
            membership(&state, "w1") == proto::Membership::Drained,
            drained,
            "at rules {rules}"
        );
    }
}

/// From the fifteenth rules a machine carried on elsewhere from a point,
/// which takes its disk with it, drains the worker it left, in the same
/// change: nothing is on it and it holds nothing back.
#[test]
fn from_the_fifteenth_rules_a_machine_carried_on_elsewhere_from_a_point_drains_the_worker_it_left()
{
    for (rules, drained) in [(14, false), (15, true)] {
        let mut state = at(rules);
        disk(&mut state, "d1");
        done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        transition(&mut state, "m1", Phase::Running);
        let moving: proto::Placed = done(apply(
            &mut state,
            change(Change::MoveMachine(proto::MoveMachine {
                machine: String::from("m1"),
                to: String::from("w2"),
                held_still_at_most: None,
                draining: String::new(),
            })),
        ));
        assert_eq!(moving.moving.as_deref(), Some("w2"));
        drain(&mut state, "w1");
        assert_eq!(membership(&state, "w1"), proto::Membership::Draining);
        done::<proto::Noted>(report(
            &mut state,
            Reported::Taken(proto::TakenHere {
                point: String::from("m1.move.1"),
                of: Some(proto::Taken {
                    memory: vec![proto::MemoryRegion {
                        at: 0,
                        size: 1 << 20,
                        layers: vec![String::from("m1.a")],
                    }],
                    disks: Vec::new(),
                }),
                machine: String::from("m1"),
            }),
        ));
        done::<proto::Placed>(report(
            &mut state,
            Reported::Moved(proto::reported::Moved {
                machine: String::from("m1"),
                to: String::from("w2"),
                from: String::from("m1.move.1"),
            }),
        ));
        assert_eq!(held::machine(&state, 0).on.as_deref(), Some("w2"));
        assert_eq!(held(&state, "d1").as_deref(), Some("w2"));
        assert_eq!(
            membership(&state, "w1") == proto::Membership::Drained,
            drained,
            "at rules {rules}"
        );
    }
}

/// From the fifteenth rules a start given up where a machine arrived ends
/// its arrival, so the draining worker it came from is drained by the
/// give-up; below them it still waits, for someone to start, wake or stop the
/// machine.
#[test]
fn from_the_fifteenth_rules_a_start_given_up_ends_the_arrival_a_drain_waits_for() {
    for (rules, drained) in [(14, false), (15, true)] {
        let mut state = at(rules);
        disk(&mut state, "d1");
        done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        state.update::<Machines, _>(&String::from("m1"), |machine| {
            machine.on = Some(String::from("w2"));
            machine.arriving = Some(proto::Arriving {
                from: String::from("w1"),
            });
        });
        state.update::<Volumes, _>(&String::from("d1"), |volume| {
            volume.open = Some(String::from("w2"));
            volume.held = Some(String::from("w2"));
        });
        drain(&mut state, "w1");
        assert_eq!(membership(&state, "w1"), proto::Membership::Draining);
        done::<proto::Placed>(report(
            &mut state,
            Reported::Stayed(proto::reported::Stayed {
                machine: String::from("m1"),
                doing: proto::Doing::Start as i32,
                why: String::from("its vmm ended as it started, 5 times in a row"),
                at: None,
                point: String::new(),
            }),
        ));
        assert_eq!(held::machine(&state, 0).on, None, "at rules {rules}");
        assert_eq!(
            held::machine(&state, 0).arriving.is_none(),
            drained,
            "at rules {rules}"
        );
        assert_eq!(
            membership(&state, "w1") == proto::Membership::Drained,
            drained,
            "at rules {rules}"
        );
    }
}
