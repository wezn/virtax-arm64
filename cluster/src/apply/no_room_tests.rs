//! From the thirteenth rules the record says why a machine has no room from
//! the reckoning a refusal is made from: a machine that waits because no
//! worker can take it says in its waiting which workers are short and of
//! what, and a drain says the same of a machine it cannot move; no figure
//! that moves as machines run. Below them both say only that no worker has
//! room.

use super::*;

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn done(outcome: Outcome) -> Answer {
    match outcome {
        Outcome::Done(answer) => answer,
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

const GIB: u64 = 1 << 30;

fn capacity(state: &mut State, worker: &str, total: u64) {
    done(apply_to(
        state,
        change(Change::Capacity(proto::Capacity {
            node: String::from(worker),
            cpus: 64,
            memory_total: total,
            memory_in_use: Some(0),
            ..Default::default()
        })),
    ));
}

/// A cluster at `rules` with `workers`, joined in that order, alive, each
/// with 8 GiB, and a machine m1 of 4 GiB running on the first.
pub(super) fn at(rules: u32, workers: &[&str]) -> State {
    let mut state = State::from(proto::State {
        rules,
        ..Default::default()
    });
    for (at, worker) in workers.iter().enumerate() {
        done(apply_to(
            &mut state,
            change(Change::Join(proto::JoinNode {
                name: String::from(*worker),
                at: format!("10.0.0.{}", at + 1),
                kind: proto::NodeKind::Worker as i32,
                applies: Some(crate::APPLIES),
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            })),
        ));
        done(apply_to(
            &mut state,
            change(Change::Health(proto::FoundHealth {
                node: String::from(*worker),
                found: proto::Found::Alive as i32,
            })),
        ));
        capacity(&mut state, worker, 8 * GIB);
    }
    done(apply_to(
        &mut state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from("d1"),
            made: None,
            size: GIB,
            described: None,
            live: String::from("d1-live"),
            base: String::from("d1-base"),
        })),
    ));
    done(apply_to(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Ready(proto::ReadyDisk {
                layer: String::new(),
                disk: String::from("d1"),
                size: 0,
                says: None,
            })),
            ..Default::default()
        })),
    ));
    done(apply_to(
        &mut state,
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from("m1"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    architecture: None,
                    disk: String::from("d1"),
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 4 * GIB,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: Vec::new(),
            on: String::from(workers[0]),
        })),
    ));
    done(apply_to(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Transition(proto::Transition {
                machine: String::from("m1"),
                to: Phase::Running as i32,
                on: String::from(workers[0]),
            })),
            by: String::from(workers[0]),
            incarnation: 1,
            sequence: 1,
            made_of: None,
        })),
    ));
    state
}

fn waiting(state: &State) -> Option<String> {
    state
        .table::<Machines>()
        .get(&String::from("m1"))
        .and_then(|machine| machine.waiting.clone())
}

/// Every worker down to 2 GiB, then m1 off its worker, its disk let go and
/// wanted running: at the next change it waits for room.
pub(super) fn waits_for_room(state: &mut State, workers: &[&str], named: Option<&str>) {
    for worker in workers {
        capacity(state, worker, 2 * GIB);
    }
    held::change_of(state, "m1", |machine| machine.on = None);
    state.update::<Volumes, _>(&String::from("d1"), |volume| {
        volume.open = None;
        volume.held = None;
    });
    if let Some(named) = named {
        let Ok(_) = state.put::<AskedOn>(AskOn::new(String::from("m1"), String::from(named)));
    }
    capacity(state, workers[0], 2 * GIB);
}

#[test]
fn from_the_thirteenth_a_machine_waiting_for_room_says_what_each_worker_is_short_of() {
    let workers = ["w-b", "w-a"];
    for (rules, said) in [
        (12, "no worker has room for it"),
        (
            13,
            "no worker has room for it: w-a and w-b lack free memory",
        ),
    ] {
        let mut state = at(rules, &workers);
        waits_for_room(&mut state, &workers, None);
        assert_eq!(waiting(&state).as_deref(), Some(said), "at rules {rules}");
    }
}

#[test]
fn from_the_thirteenth_a_machine_waiting_for_the_worker_it_named_says_what_that_one_is_short_of() {
    let workers = ["w-a", "w-b"];
    for (rules, said) in [
        (12, "w-b has no room for it"),
        (13, "w-b has no room for it: it lacks free memory"),
    ] {
        let mut state = at(rules, &workers);
        waits_for_room(&mut state, &workers, Some("w-b"));
        assert_eq!(waiting(&state).as_deref(), Some(said), "at rules {rules}");
    }
}

#[test]
fn the_words_name_the_first_workers_by_name_and_how_many_more_whatever_order_they_joined() {
    let workers = ["w-e", "w-c", "w-a", "w-d", "w-b"];
    let mut state = at(13, &workers);
    waits_for_room(&mut state, &workers, None);
    assert_eq!(
        waiting(&state).as_deref(),
        Some("no worker has room for it: w-a, w-b and w-c lack free memory, and 2 more")
    );
    assert_eq!(SHORTS_NAMED, 3);
    let clause = |worker: &str| {
        format!("{worker} has 2.0 GiB free of 2.0 GiB and the machine needs 4.0 GiB")
    };
    assert_eq!(
        why_short(
            &state,
            None,
            None,
            1,
            4 * GIB,
            &place::Under::Machine(String::from("m1"))
        ),
        Some(format!(
            "every worker lacks free memory: {}",
            ["w-a", "w-b", "w-c", "w-d", "w-e"].map(clause).join("; ")
        )),
        "a refusal, reckoned the same way, names every worker with its figures"
    );
}

#[test]
fn from_the_thirteenth_a_drain_says_what_each_worker_it_could_move_to_is_short_of() {
    let workers = ["w-a", "w-b", "w-c"];
    for rules in [12, 13] {
        let mut state = at(rules, &workers);
        done(apply_to(
            &mut state,
            change(Change::Drain(proto::DrainNode {
                node: String::from("w-a"),
            })),
        ));
        for worker in &workers[1..] {
            capacity(&mut state, worker, 2 * GIB);
        }
        let moved = apply_to(
            &mut state,
            change(Change::MoveMachine(proto::MoveMachine {
                machine: String::from("m1"),
                to: String::new(),
                held_still_at_most: None,
                draining: String::from("w-a"),
            })),
        );
        match rules {
            12 => {
                let Outcome::Refused(refusal) = moved else {
                    panic!("below the thirteenth a plain NoRoom is the drain's answer");
                };
                assert_eq!(refusal.detail_type, "virtax.machine.NoRoom");
                assert_eq!(waiting(&state), None);
            }
            _ => {
                done(moved);
                assert_eq!(
                    waiting(&state),
                    Some(format!(
                        "{DRAIN_STAYS}no worker has room for it: w-b and w-c lack free memory"
                    ))
                );
            }
        }
    }
}

/// The record's line moves with what a worker is short of, never with its
/// figures: a report of more memory in use that leaves every worker short of
/// the same writes nothing; one that leaves a worker short of something else
/// changes the line.
#[test]
fn the_line_changes_with_what_a_worker_is_short_of_not_with_its_figures() {
    let workers = ["w-a", "w-b"];
    let mut state = at(13, &workers);
    waits_for_room(&mut state, &workers, None);
    let before = state
        .table::<Machines>()
        .get(&String::from("m1"))
        .cloned()
        .expect("m1");
    done(apply_to(
        &mut state,
        change(Change::Capacity(proto::Capacity {
            node: String::from("w-a"),
            cpus: 64,
            memory_total: 2 * GIB,
            memory_in_use: Some(GIB),
            ..Default::default()
        })),
    ));
    assert_eq!(
        state.table::<Machines>().get(&String::from("m1")),
        Some(&before),
        "the row is as it was"
    );
    done(apply_to(
        &mut state,
        change(Change::Capacity(proto::Capacity {
            node: String::from("w-a"),
            cpus: 64,
            memory_total: 8 * GIB,
            memory_in_use: Some(0),
            overcommit: Some(proto::Overcommit {
                most: Some(proto::overcommit::Most::Times(0.25)),
            }),
            ..Default::default()
        })),
    ));
    assert_eq!(
        waiting(&state).as_deref(),
        Some(
            "no worker has room for it: w-a lacks memory it may still give, w-b lacks free memory"
        ),
        "a worker short of something else changes the line"
    );
}
