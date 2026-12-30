use super::*;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn raise(to: u32) -> proto::Change {
    proto::Change {
        change: Some(Change::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to,
            judged: Vec::new(),
        })),
    }
}

#[test]
fn the_rules_are_raised_from_the_change_on_and_never_lowered_or_raised_to_what_is_agreed() {
    let mut state = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    let _ = state.put::<ControlBuilds>(ControlBuild::new(String::from("ctl-0"), String::from("b")));
    let _ = state.put::<ControlApplies>(ControlApplied::new(
        String::from("ctl-0"),
        proto::Applies { from: 5, to: 9 },
    ));
    assert_eq!(crate::rules_of(&state), 5);
    let refused = |state: &mut State, to: u32| {
        let before = state.clone();
        let outcome = apply(state, raise(to));
        assert!(
            matches!(outcome, Outcome::Refused(_)),
            "a raise to {to}: {outcome:?}"
        );
        assert!(*state == before, "a refused raise changes nothing");
    };
    refused(&mut state, 5);
    refused(&mut state, 0);
    assert!(matches!(apply(&mut state, raise(7)), Outcome::Done(_)));
    assert_eq!(crate::rules_of(&state), 7);
    refused(&mut state, 7);
    refused(&mut state, 6);
    assert!(matches!(apply(&mut state, raise(8)), Outcome::Done(_)));
    assert_eq!(state.rules(), 8);
}

#[test]
fn a_raise_past_a_node_the_state_knows_cannot_follow_is_refused_as_it_is_applied() {
    let mut state = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    let _ = state.put::<ControlBuilds>(ControlBuild::new(String::from("ctl-0"), String::from("b")));
    let _ = state.put::<ControlApplies>(ControlApplied::new(
        String::from("ctl-0"),
        proto::Applies { from: 5, to: 6 },
    ));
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
                    interrupt_controllers: Vec::new(),
                }),
            })),
        },
    );
    let before = state.clone();
    let outcome = apply(&mut state, raise(6));
    assert!(
        matches!(outcome, Outcome::Refused(_)),
        "a member that joined in the instant before, and cannot apply them, is not passed: {outcome:?}"
    );
    assert!(state == before);
    crate::state::members::edit_member(&mut state, 0, |member| {
        member.applies = Some(proto::Applies { from: 5, to: 6 })
    });
    assert!(matches!(apply(&mut state, raise(6)), Outcome::Done(_)));
    assert_eq!(crate::rules_of(&state), 6);
}
