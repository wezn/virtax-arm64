//! From the fourteenth rules the worker a machine arrives from says why the
//! machine waits, as the worker it is on does: the later word of the two is
//! the machine's, and once the machine arrives no more neither stands.
//! Below them the worker it arrives from is not the machine's worker.

use super::*;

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
                applies: Some(crate::APPLIES),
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
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    // Switched from w1 to w2, and not yet run there.
    state.update::<Machines, _>(&String::from("m1"), |machine| {
        machine.on = Some(String::from("w2"));
        machine.arriving = Some(proto::Arriving {
            from: String::from("w1"),
        });
    });
    state
}

/// The words `why` on m1, as `by` reports them, its `sequence`-th report.
fn waits(state: &mut State, by: &str, sequence: u64, why: &str) -> Outcome {
    apply(
        state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Waiting(proto::reported::Waiting {
                machine: String::from("m1"),
                why: Some(String::from(why)),
            })),
            by: String::from(by),
            incarnation: 1,
            sequence,
            made_of: None,
        })),
    )
}

fn waiting(state: &State) -> Option<String> {
    held::machine(state, 0).waiting.clone()
}

#[test]
fn from_the_fourteenth_rules_the_worker_a_machine_arrives_from_says_why_it_waits() {
    let mut state = at(13);
    let Outcome::Refused(refusal) = waits(&mut state, "w1", 1, "sent again") else {
        panic!("taken below the fourteenth");
    };
    assert_eq!(refusal.detail_type, "virtax.cluster.NotItsWorker");
    assert_eq!(waiting(&state), None);

    let mut state = at(14);
    done::<proto::Placed>(waits(&mut state, "w1", 1, "held still, sent again"));
    assert_eq!(waiting(&state).as_deref(), Some("held still, sent again"));
    done::<proto::Placed>(waits(&mut state, "w2", 1, "taking it over"));
    assert_eq!(
        waiting(&state).as_deref(),
        Some("taking it over"),
        "the later word of the two"
    );
    done::<proto::Placed>(waits(&mut state, "w1", 2, "held still, asked back"));
    assert_eq!(waiting(&state).as_deref(), Some("held still, asked back"));
    done::<proto::Placed>(report(
        &mut state,
        Reported::Transition(proto::Transition {
            machine: String::from("m1"),
            to: Phase::Running as i32,
            on: String::from("w2"),
        }),
    ));
    assert_eq!(held::machine(&state, 0).arriving, None);
    assert_eq!(
        waiting(&state),
        None,
        "once it arrives no more, neither stands"
    );
    let Outcome::Refused(refusal) = waits(&mut state, "w1", 3, "late") else {
        panic!("a word of the worker it no longer arrives from was taken");
    };
    assert_eq!(refusal.detail_type, "virtax.cluster.NotItsWorker");
}

/// From the fourteenth rules, while the machine arrives, a worker that says
/// nothing more takes out its own words alone: the other's stand.
#[test]
fn from_the_fourteenth_rules_a_worker_that_says_nothing_more_takes_out_only_its_own_words() {
    let mut state = at(14);
    done::<proto::Placed>(waits(&mut state, "w2", 1, "taking it over"));
    done::<proto::Placed>(waits(&mut state, "w1", 1, ""));
    assert_eq!(
        waiting(&state).as_deref(),
        Some("taking it over"),
        "the worker it arrives from said nothing of the other's words"
    );
    done::<proto::Placed>(waits(&mut state, "w1", 2, "held still"));
    assert_eq!(waiting(&state).as_deref(), Some("held still"));
    done::<proto::Placed>(waits(&mut state, "w1", 3, ""));
    assert_eq!(waiting(&state).as_deref(), Some("taking it over"));
    done::<proto::Placed>(waits(&mut state, "w2", 2, ""));
    assert_eq!(waiting(&state), None);
    done::<proto::Placed>(waits(&mut state, "w2", 3, "taking it over"));
    let answered = done::<proto::Placed>(apply(
        &mut state,
        change(Change::BringBack(proto::BringBack {
            machine: String::from("m1"),
            from: String::from("w1"),
            to: String::from("w2"),
        })),
    ));
    assert_eq!(
        answered.waiting, None,
        "the answer is the record's once it is back"
    );
    assert_eq!(waiting(&state), None);
    assert!(
        state
            .table::<crate::state::WaitingSaid>()
            .get(&String::from("m1"))
            .is_none(),
        "once it arrives no more, who said what goes"
    );
}

/// Words that stood before either worker said any since the machine began to
/// arrive are the worker's it came from: the worker it is on saying nothing
/// leaves them.
#[test]
fn from_the_fourteenth_rules_words_from_before_the_switch_are_the_worker_s_it_came_from() {
    let mut state = at(14);
    state.update::<Machines, _>(&String::from("m1"), |machine| {
        machine.waiting = Some(String::from("held still for the switch"));
    });
    done::<proto::Placed>(waits(&mut state, "w2", 1, ""));
    assert_eq!(
        waiting(&state).as_deref(),
        Some("held still for the switch")
    );
    done::<proto::Placed>(waits(&mut state, "w1", 1, ""));
    assert_eq!(waiting(&state), None);
}

/// From the fourteenth rules a worker that leaves, dead, while a machine
/// arrives from it says no more why the machine waits: its words go, and
/// they do not come back when the other worker says none.
#[test]
fn from_the_fourteenth_rules_the_words_of_a_worker_that_leaves_go_with_it() {
    let mut state = at(14);
    done::<proto::Placed>(waits(&mut state, "w2", 1, "taking it over"));
    done::<proto::Placed>(waits(&mut state, "w1", 1, "held still"));
    assert_eq!(waiting(&state).as_deref(), Some("held still"));
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Health(proto::FoundHealth {
            node: String::from("w1"),
            found: proto::Found::Dead as i32,
        })),
    ));
    done::<proto::Member>(apply(
        &mut state,
        change(Change::Drain(proto::DrainNode {
            node: String::from("w1"),
        })),
    ));
    done::<proto::Left>(apply(
        &mut state,
        change(Change::Leave(proto::LeaveNode {
            node: String::from("w1"),
        })),
    ));
    assert_eq!(
        waiting(&state).as_deref(),
        Some("taking it over"),
        "the words of the worker that left go"
    );
    done::<proto::Placed>(waits(&mut state, "w2", 2, ""));
    assert_eq!(waiting(&state), None, "and they do not come back");
}
