//! From the eleventh rules the change itself refuses what control refuses
//! before proposing: a machine made from a point over a disk that is not the
//! point's, a machine made from a point whose secret or store is gone, a
//! secret or a store a point names removed, and a machine started whose
//! secret or store is gone. Below them the change takes each, as every
//! build before did. Each state is built at the ninth rules and raised.

use super::*;

/// A cluster at the ninth rules whose worker w1 runs a build that applies
/// every rules this one does, so that it can be raised.
fn at_nine() -> State {
    let mut state = State::from(proto::State {
        rules: 9,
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
    done::<proto::Noted>(apply(
        &mut state,
        change(Change::Health(proto::FoundHealth {
            node: String::from("w1"),
            found: proto::Found::Alive as i32,
        })),
    ));
    done::<proto::Noted>(apply(
        &mut state,
        change(Change::Built(proto::Built {
            node: String::from("w1"),
            build: String::from("b1"),
            applies: Some(crate::APPLIES),
            size: None,
            of_itself: false,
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

fn raised(state: &mut State, to: u32) {
    done::<proto::Noted>(apply(
        state,
        change(Change::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to,
            judged: Vec::new(),
        })),
    ));
    assert_eq!(crate::rules_of(state), to);
}

/// m1 running on w1 over d1, captured as p1, ready; raised to `rules`.
fn ready_point_at(rules: u32) -> State {
    let mut state = at_nine();
    disk(&mut state, "d1");
    done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
    transition(&mut state, "m1", Phase::Running);
    grant(&mut state, 9, Name::Disk(String::from("d1-base")));
    whole(&mut state, Name::Disk(String::from("d1-base")));
    grant(&mut state, 0, Name::Disk(String::from("d1-live")));
    capture(&mut state, "p1");
    taken(&mut state, "p1", "m1", "m1.a");
    grant(&mut state, 1, Name::State(String::from("p1")));
    grant(&mut state, 2, Name::Memory(String::from("m1.a")));
    whole(&mut state, Name::Memory(String::from("m1.a")));
    whole(&mut state, Name::Disk(String::from("d1-live")));
    done::<proto::Noted>(report(&mut state, Reported::Kept(String::from("p1"))));
    raised(&mut state, rules);
    state
}

fn refused(outcome: Outcome) -> Refusal {
    match outcome {
        Outcome::Refused(refusal) => refusal,
        Outcome::Done(_) => panic!("applied"),
    }
}

#[test]
fn from_the_eleventh_rules_a_machine_is_made_from_a_point_only_over_its_own_disks() {
    let mut tenth = ready_point_at(10);
    disk(&mut tenth, "d9");
    done::<proto::Placed>(apply(&mut tenth, point_machine("m2", "p1", "d9")));
    let mut eleventh = ready_point_at(11);
    disk(&mut eleventh, "d9");
    assert_eq!(
        refused(apply(&mut eleventh, point_machine("m2", "p1", "d9"))),
        model::Mismatch {
            device: String::from("boot"),
        }
        .into()
    );
}

/// The store s1 holding `token`, and a stopped machine m5 whose environment
/// takes from it, the store then gone: as a cluster before the eleventh
/// rules could leave it.
fn store_gone_at(rules: u32) -> State {
    let mut state = ready_point_at(rules);
    let Ok(_) = state.put::<Machines>(proto::Placed {
        id: String::from("m5"),
        inside: Some(model::Inside {
            environment: Some(model::Environment {
                env_from: vec![String::from("s-gone")],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    });
    state
}

#[test]
fn from_the_eleventh_rules_a_machine_whose_store_is_gone_is_not_started() {
    let start = || {
        change(Change::StartMachine(proto::StartMachine {
            machine: String::from("m5"),
            on: String::new(),
        }))
    };
    let mut tenth = store_gone_at(10);
    let at_ten = apply(&mut tenth, start());
    assert!(
        !matches!(&at_ten, Outcome::Refused(refusal) if refusal.detail_type == "virtax.machine.NoSuchStore"),
        "below the eleventh the start is not refused for its store: {at_ten:?}"
    );
    let mut eleventh = store_gone_at(11);
    assert_eq!(
        refused(apply(&mut eleventh, start())).detail_type,
        "virtax.machine.NoSuchStore"
    );
}

#[test]
fn from_the_eleventh_rules_a_secret_a_point_names_is_not_removed_and_a_machine_from_it_needs_it() {
    for (rules, kept) in [(10, false), (11, true)] {
        let mut state = ready_point_at(rules);
        done::<model::SecretStore>(apply(
            &mut state,
            change(Change::CreateStore(proto::CreateStore {
                id: String::from("s1"),
                sealed: [(String::from("token"), vec![1])].into_iter().collect(),
                ..Default::default()
            })),
        ));
        state.update::<Points, _>(&String::from("p1"), |point| {
            point.inside = Some(model::Inside {
                environment: Some(model::Environment {
                    env_from: vec![String::from("s1")],
                    ..Default::default()
                }),
                ..Default::default()
            });
        });
        let removed = apply(
            &mut state,
            change(Change::RemoveStore(proto::RemoveStore {
                store: String::from("s1"),
            })),
        );
        assert_eq!(
            matches!(&removed, Outcome::Refused(refusal) if refusal.detail_type == "virtax.machine.StoreInUse"),
            kept,
            "at rules {rules}: {removed:?}"
        );
        if !kept {
            disk(&mut state, "c1");
            let made = apply(&mut state, point_machine("m2", "p1", "c1"));
            assert!(
                !matches!(&made, Outcome::Refused(refusal) if refusal.detail_type == "virtax.machine.NoSuchStore"),
                "below the eleventh a machine from it is not refused for its store: {made:?}"
            );
        }
    }
}
