use super::*;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn built(node: &str, build: &str) -> proto::Change {
    proto::Change {
        change: Some(Change::Built(proto::Built {
            node: String::from(node),
            build: String::from(build),
            applies: None,
            size: None,
            of_itself: false,
        })),
    }
}

#[test]
fn a_node_s_build_is_kept_on_its_member_or_with_the_control_nodes() {
    let mut state = State::default();
    apply(
        &mut state,
        proto::Change {
            change: Some(Change::Join(proto::JoinNode {
                name: String::from("w1"),
                at: String::from("10.0.0.1"),
                kind: proto::NodeKind::Worker as i32,
                applies: None,
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            })),
        },
    );
    apply(&mut state, built("w1", "abc"));
    apply(&mut state, built("ctl-0", "def"));
    assert_eq!(
        crate::state::members::member_at(&state, 0).build.as_deref(),
        Some("abc")
    );
    assert_eq!(
        state
            .table::<ControlBuilds>()
            .get(&String::from("ctl-0"))
            .map(|row| row.build.as_str()),
        Some("def")
    );
    apply(&mut state, built("w1", "ghi"));
    assert_eq!(
        crate::state::members::member_at(&state, 0).build.as_deref(),
        Some("ghi")
    );
}

fn telling(node: &str, from: u32, to: u32) -> proto::Change {
    proto::Change {
        change: Some(Change::Built(proto::Built {
            node: String::from(node),
            build: String::from("b"),
            applies: Some(proto::Applies { from, to }),
            size: None,
            of_itself: false,
        })),
    }
}

#[test]
fn what_a_node_s_build_applies_is_kept_beside_its_build() {
    let mut state = State::default();
    apply(
        &mut state,
        proto::Change {
            change: Some(Change::Join(proto::JoinNode {
                name: String::from("w1"),
                at: String::from("10.0.0.1"),
                kind: proto::NodeKind::Worker as i32,
                applies: None,
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            })),
        },
    );
    apply(&mut state, telling("w1", 1, 2));
    apply(&mut state, telling("ctl-0", 1, 3));
    assert_eq!(
        crate::state::members::member_at(&state, 0).applies,
        Some(proto::Applies { from: 1, to: 2 })
    );
    assert_eq!(
        state
            .table::<ControlApplies>()
            .get(&String::from("ctl-0"))
            .map(ControlApplied::applies),
        Some(&proto::Applies { from: 1, to: 3 })
    );
    assert_eq!(
        crate::rules_of(&state),
        1,
        "a state that names no rules is at the first"
    );
}

#[test]
fn a_node_given_another_build_that_says_nothing_of_rules_applies_nothing_known() {
    let mut state = State::default();
    apply(
        &mut state,
        proto::Change {
            change: Some(Change::Join(proto::JoinNode {
                name: String::from("w1"),
                at: String::from("10.0.0.1"),
                kind: proto::NodeKind::Worker as i32,
                applies: None,
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            })),
        },
    );
    apply(&mut state, telling("w1", 1, 2));
    apply(&mut state, telling("ctl-0", 1, 2));
    apply(&mut state, built("w1", "b"));
    assert_eq!(
        crate::state::members::member_at(&state, 0).applies,
        Some(proto::Applies { from: 1, to: 2 }),
        "the same build saying nothing more leaves what it said"
    );
    apply(&mut state, built("w1", "older"));
    apply(&mut state, built("ctl-0", "older"));
    assert_eq!(
        crate::state::members::member_at(&state, 0).applies,
        None,
        "another build that says nothing applies nothing known"
    );
    assert_eq!(
        state.table::<ControlApplies>().get(&String::from("ctl-0")),
        None
    );
}

fn told(node: &str, build: &str, to: u32, of_itself: bool) -> proto::Change {
    proto::Change {
        change: Some(Change::Built(proto::Built {
            node: String::from(node),
            build: String::from(build),
            applies: Some(proto::Applies { from: 5, to }),
            size: None,
            of_itself,
        })),
    }
}

fn joined(state: &mut State, name: &str, to: u32) -> Outcome {
    apply(
        state,
        proto::Change {
            change: Some(Change::Join(proto::JoinNode {
                name: String::from(name),
                at: String::from("10.0.0.5"),
                kind: proto::NodeKind::Ingress as i32,
                applies: Some(proto::Applies { from: 5, to }),
                has: None,
            })),
        },
    )
}

/// The issue's own order: a member's build, proposed while it was one, is
/// agreed after its Leave. At the fourteenth rules it is kept as a control
/// node's, so the name may not join again; from the fifteenth it is noted
/// and keeps nothing, and the name joins again.
#[test]
fn from_the_fifteenth_rules_a_member_s_build_agreed_after_it_left_keeps_nothing() {
    for (rules, kept) in [(14, true), (15, false)] {
        let mut state = State::from(proto::State {
            rules,
            ..Default::default()
        });
        apply(&mut state, told("ctl-0", "b15", 15, true));
        let joined_first = joined(&mut state, "ing-1", rules);
        assert!(matches!(joined_first, Outcome::Done(_)), "{joined_first:?}");
        let crossing = crate::proposer::built_told(
            &state,
            "ing-1",
            "b14",
            Some(proto::Applies { from: 5, to: rules }),
            None,
        )
        .expect("ing-1 is a member whose build is not recorded");
        assert!(
            !crossing.of_itself,
            "a member's build is told by the leader"
        );
        let left = apply(
            &mut state,
            proto::Change {
                change: Some(Change::Leave(proto::LeaveNode {
                    node: String::from("ing-1"),
                })),
            },
        );
        assert!(matches!(left, Outcome::Done(_)), "{left:?}");
        let noted = apply(
            &mut state,
            proto::Change {
                change: Some(Change::Built(crossing)),
            },
        );
        assert!(matches!(noted, Outcome::Done(_)), "{noted:?}");
        assert_eq!(
            state
                .table::<ControlBuilds>()
                .get(&String::from("ing-1"))
                .is_some(),
            kept,
            "at rules {rules}: the departed member's build as a control node's"
        );
        assert_eq!(
            state
                .table::<ControlApplies>()
                .get(&String::from("ing-1"))
                .is_some(),
            kept,
            "at rules {rules}: the rules it said, as a control node's"
        );
        let again = joined(&mut state, "ing-1", rules);
        assert_eq!(
            matches!(again, Outcome::Done(_)),
            !kept,
            "at rules {rules}: the name joins again: {again:?}"
        );
    }
}

/// From the fifteenth rules a control node's own build, told of itself, is
/// kept as before, its first one included; and a member's is kept on it.
#[test]
fn from_the_fifteenth_rules_a_control_node_s_own_build_and_a_member_s_are_kept() {
    let mut state = State::from(proto::State {
        rules: 15,
        ..Default::default()
    });
    apply(&mut state, told("ctl-1", "b15", 15, true));
    assert_eq!(
        state
            .table::<ControlBuilds>()
            .get(&String::from("ctl-1"))
            .map(|row| row.build.as_str()),
        Some("b15")
    );
    assert!(matches!(joined(&mut state, "ing-2", 15), Outcome::Done(_)));
    apply(&mut state, told("ing-2", "b15", 15, false));
    assert_eq!(
        crate::state::members::member_at(&state, 0).build.as_deref(),
        Some("b15")
    );
    assert!(
        state
            .table::<ControlBuilds>()
            .get(&String::from("ing-2"))
            .is_none()
    );
}
