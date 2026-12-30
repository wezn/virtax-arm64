//! From the eleventh rules a worker calls off a start that keeps failing,
//! and the machine is wanted stopped; and says that a machine that ran
//! ended by a fault. Below them neither is anything.

use super::*;

fn machine(rules: u32, phase: Phase, wanted: Phase) -> State {
    held::with(
        proto::State {
            rules,
            ..Default::default()
        },
        vec![proto::Placed {
            id: String::from("mch_g"),
            phase: phase as i32,
            wanted: wanted as i32,
            on: Some(String::from("w1")),
            ..Default::default()
        }],
    )
}

fn called_off(state: &mut State, doing: proto::Doing, why: &str) -> proto::Placed {
    let outcome = apply_to(
        state,
        proto::Change {
            change: Some(Change::Reported(proto::Reported {
                reported: Some(proto::reported::Reported::Stayed(proto::reported::Stayed {
                    machine: String::from("mch_g"),
                    doing: doing as i32,
                    why: String::from(why),
                    at: None,
                    point: String::new(),
                })),
                by: String::from("w1"),
                ..Default::default()
            })),
        },
    );
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    held::machine(state, 0)
}

#[test]
fn from_the_eleventh_rules_a_start_called_off_leaves_the_machine_wanted_stopped_and_says_why() {
    let mut state = machine(crate::rules::ELEVENTH, Phase::Stopped, Phase::Running);
    let why = "its vmm ended as it started, 5 times in a row: the host had no memory for the machine: cannot run a processor: Cannot allocate memory (os error 12)";
    let placed = called_off(&mut state, proto::Doing::Start, why);
    assert_eq!(placed.wanted(), Phase::Stopped);
    assert_eq!(placed.on, None);
    let off = placed.called_off.expect("the machine says it");
    assert_eq!((off.doing(), off.why.as_str()), (proto::Doing::Start, why));
    assert!(
        state
            .table::<CallsOff>()
            .get(&String::from("mch_g"))
            .is_some()
    );
}

#[test]
fn from_the_eleventh_rules_a_run_ended_by_a_fault_is_said_on_the_stopped_machine() {
    let mut state = machine(crate::rules::ELEVENTH, Phase::Stopped, Phase::Stopped);
    let placed = called_off(
        &mut state,
        proto::Doing::Run,
        "a processor of the machine faulted: system event 7",
    );
    assert_eq!(placed.wanted(), Phase::Stopped);
    let off = placed.called_off.expect("the machine says it");
    assert_eq!(off.doing(), proto::Doing::Run);
}

#[test]
fn a_start_is_not_called_off_once_the_machine_runs() {
    let mut state = machine(crate::rules::ELEVENTH, Phase::Running, Phase::Running);
    let placed = called_off(&mut state, proto::Doing::Start, "late");
    assert_eq!((placed.wanted(), placed.called_off), (Phase::Running, None));
}

#[test]
fn below_the_eleventh_rules_a_start_or_a_run_called_off_is_nothing() {
    for doing in [proto::Doing::Start, proto::Doing::Run] {
        let mut state = machine(10, Phase::Stopped, Phase::Running);
        let placed = called_off(&mut state, doing, "as before");
        assert_eq!((placed.wanted(), placed.called_off), (Phase::Running, None));
    }
}

/// From the fourteenth rules a wake its worker gives up leaves the machine
/// as it was before the wake: wanted hibernated, from the same point, on no
/// worker, saying why. Below them the word is nothing, and the wake waits.
#[test]
fn from_the_fourteenth_rules_a_wake_given_up_leaves_the_machine_wanted_hibernated_again() {
    let why = "its vmm ended as it started, 5 times in a row: cannot run a processor";
    for rules in [13, 14] {
        let mut state = machine(rules, Phase::Hibernated, Phase::Running);
        state.update::<Machines, _>(&String::from("mch_g"), |machine| {
            machine.from = Some(String::from("pnt_g"));
        });
        let placed = called_off(&mut state, proto::Doing::Start, why);
        if rules == 13 {
            assert_eq!((placed.wanted(), placed.called_off), (Phase::Running, None));
            continue;
        }
        assert_eq!(placed.wanted(), Phase::Hibernated);
        assert_eq!(placed.phase(), Phase::Hibernated);
        assert_eq!(placed.from.as_deref(), Some("pnt_g"), "from the same point");
        assert_eq!(placed.on, None);
        let off = placed.called_off.expect("the machine says it");
        assert_eq!((off.doing(), off.why.as_str()), (proto::Doing::Start, why));
        let woken = apply_to(
            &mut state,
            proto::Change {
                change: Some(Change::WakeMachine(proto::WakeMachine {
                    machine: String::from("mch_g"),
                    ..Default::default()
                })),
            },
        );
        // A later wake is taken as a wake: here it finds no worker with room,
        // as a wake of any hibernated machine would, and is not refused as
        // of a machine in the wrong phase.
        let Outcome::Refused(refusal) = woken else {
            panic!("no worker here has room: {woken:?}");
        };
        assert_eq!(refusal.detail_type, "virtax.machine.NoRoom", "{refusal:?}");
    }
}

/// A start's word is taken only from the worker the machine is on: one sent
/// again late by the worker that gave a wake up, once a new wake placed the
/// machine on another, is refused as not its worker's, and gives nothing up.
#[test]
fn a_late_give_up_from_another_worker_is_refused_as_not_its_workers() {
    let mut state = machine(14, Phase::Hibernated, Phase::Running);
    state.update::<Machines, _>(&String::from("mch_g"), |machine| {
        machine.from = Some(String::from("pnt_g"));
        machine.on = Some(String::from("w2"));
    });
    let outcome = apply_to(
        &mut state,
        proto::Change {
            change: Some(Change::Reported(proto::Reported {
                reported: Some(proto::reported::Reported::Stayed(proto::reported::Stayed {
                    machine: String::from("mch_g"),
                    doing: proto::Doing::Start as i32,
                    why: String::from("late, from w1"),
                    at: None,
                    point: String::new(),
                })),
                by: String::from("w1"),
                ..Default::default()
            })),
        },
    );
    let Outcome::Refused(refusal) = outcome else {
        panic!("taken from a worker the machine is not on: {outcome:?}");
    };
    assert_eq!(refusal.detail_type, "virtax.cluster.NotItsWorker");
    let placed = held::machine(&state, 0);
    assert_eq!(
        (placed.wanted(), placed.called_off, placed.on.as_deref()),
        (Phase::Running, None, Some("w2")),
        "the new wake on w2 goes on"
    );
}
