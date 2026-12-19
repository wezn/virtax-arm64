//! What the second rules brought, as a state at rules 5 applies it.

use super::*;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn reported(reported: Reported) -> proto::Change {
    proto::Change {
        change: Some(Change::Reported(proto::Reported {
            reported: Some(reported),
            ..Default::default()
        })),
    }
}

fn held_volume(rules: u32) -> State {
    crate::apply::state_of(
        State::from(proto::State {
            rules,
            ..Default::default()
        }),
        vec![proto::Volume {
            name: String::from("d1"),
            chain: vec![
                chain_layer("never-written", Is::Frozen),
                chain_layer("d1-live", Is::Live),
            ],
            open: None,
            held: Some(String::from("w1")),
            ..Default::default()
        }],
        Vec::new(),
    )
}

#[test]
fn a_layer_of_a_volume_a_worker_still_holds_is_recorded_empty_under_the_first_rules_only() {
    let empty = || reported(Reported::Empty(String::from("never-written")));
    let mut second = held_volume(5);
    let before = second.clone();
    let outcome = apply(&mut second, empty());
    assert!(
        matches!(&outcome, Outcome::Refused(refusal) if String::from_utf8_lossy(&refusal.detail).contains("still holds")),
        "{outcome:?}"
    );
    assert!(second == before, "a refused empty changes nothing");
}

fn host_pointing(rules: u32) -> State {
    let mut state = State::from(proto::State {
        rules,
        ..Default::default()
    });
    state
        .put::<crate::state::Hosts>(proto::Host {
            id: String::from("hst_1"),
            hostname: String::from("app.example.com"),
            to: Some(proto::HostTarget {
                machine: String::from("m1"),
                port: 80,
            }),
            ..Default::default()
        })
        .unwrap();
    state
}

#[test]
fn a_host_is_pointed_nowhere_under_the_second_rules_only() {
    let nowhere = || proto::Change {
        change: Some(Change::PointHost(proto::PointHost {
            host: String::from("hst_1"),
            to: None,
        })),
    };
    let mut second = host_pointing(5);
    assert!(matches!(apply(&mut second, nowhere()), Outcome::Done(_)));
    assert_eq!(
        second
            .table::<crate::state::Hosts>()
            .get(&String::from("hst_1"))
            .map(|host| host.to.clone()),
        Some(None),
        "it points at nothing"
    );
}

#[test]
fn a_node_whose_build_cannot_apply_the_agreed_rules_is_let_in_under_the_first_rules_only() {
    let join = |name: &str, applies: Option<(u32, u32)>| proto::Change {
        change: Some(Change::Join(proto::JoinNode {
            name: String::from(name),
            at: String::from("10.0.0.9"),
            kind: proto::NodeKind::Worker as i32,
            applies: applies.map(|(from, to)| proto::Applies { from, to }),
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    };
    let mut second = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    let before = second.clone();
    let outcome = apply(&mut second, join("w1", None));
    assert!(
        matches!(&outcome, Outcome::Refused(refusal) if refusal.detail_type == "virtax.cluster.CannotFollow"),
        "a node that says nothing is taken to apply the first rules only: {outcome:?}"
    );
    assert!(second == before);
    assert!(matches!(
        apply(&mut second, join("w2", Some((5, 5)))),
        Outcome::Done(_)
    ));
}

#[test]
fn a_member_held_up_is_recorded_and_takes_no_machines_under_the_second_rules_only() {
    let joined = |rules: u32| {
        let mut state = State::from(proto::State {
            rules,
            ..Default::default()
        });
        assert!(matches!(
            apply(
                &mut state,
                proto::Change {
                    change: Some(Change::Join(proto::JoinNode {
                        name: String::from("w1"),
                        at: String::from("10.0.0.1"),
                        kind: proto::NodeKind::Worker as i32,
                        applies: Some(proto::Applies { from: 5, to: 5 }),
                        has: Some(virtax_machine::proto::Has {
                            architecture: virtax_machine::proto::Architecture::X8664 as i32,
                            interrupt_controllers: Vec::new()
                        }),
                    })),
                },
            ),
            Outcome::Done(_)
        ));
        state
    };
    let held = || proto::Change {
        change: Some(Change::NodeHeld(proto::NodeHeld {
            node: String::from("w1"),
            held: Some(String::from("its build cannot apply rules 3")),
        })),
    };
    let mut second = joined(5);
    assert!(place::takes_machines(crate::state::members::member_at(
        &second, 0
    )));
    assert!(matches!(apply(&mut second, held()), Outcome::Done(_)));
    assert!(crate::state::members::member_at(&second, 0).held.is_some());
    assert!(
        !place::takes_machines(crate::state::members::member_at(&second, 0)),
        "nothing is placed on a member held up"
    );
}
