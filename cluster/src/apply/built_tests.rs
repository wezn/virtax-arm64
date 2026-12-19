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
