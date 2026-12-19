use super::*;
use crate::state::{ControlBuild, ControlBuilds, Members, State};
use virtax_machine::proto::{Architecture, Has};

const ARM: Has = Has {
    architecture: Architecture::Arm64 as i32,
    interrupt_controllers: Vec::new(),
};

fn state(rules: u32) -> State {
    let mut state = State::from(crate::proto::State {
        rules,
        ..Default::default()
    });
    let Ok(_) = state.put::<Members>(crate::proto::Member {
        node: Some(crate::proto::Learner {
            kind: Some(crate::proto::learner::Kind::Worker(crate::proto::Worker {
                name: String::from("w-1"),
                at: String::from("10.0.0.9"),
            })),
        }),
        ..Default::default()
    });
    let Ok(_) =
        state.put::<ControlBuilds>(ControlBuild::new(String::from("ctl-0"), String::from("b")));
    state
}

#[test]
fn what_a_node_has_is_told_from_the_eighth_rules_and_only_when_it_differs() {
    let agreed = state(8);
    assert_eq!(
        has_told(&agreed, "w-1", Some(ARM)),
        Some(crate::proto::HasSaid {
            node: String::from("w-1"),
            has: Some(ARM),
        })
    );
    assert!(
        has_told(&agreed, "ctl-0", Some(ARM)).is_some(),
        "a control node's too"
    );
    assert_eq!(
        has_told(&agreed, "w-9", Some(ARM)),
        None,
        "nobody the cluster knows"
    );
    assert_eq!(
        has_told(&agreed, "w-1", None),
        None,
        "a node that says nothing"
    );
    assert_eq!(
        has_told(&state(7), "w-1", Some(ARM)),
        None,
        "below the eighth rules"
    );
    let mut known = agreed;
    let _ = known.update::<Members, ()>(&String::from("w-1"), |member| {
        member.has = Some(ARM);
    });
    assert_eq!(has_told(&known, "w-1", Some(ARM)), None, "said already");
}

#[test]
fn an_arm64_worker_says_it_is_held_up_until_the_cluster_applies_the_eighth_rules() {
    assert_eq!(
        crate::held_for_architecture(&state(7), "w-1", ARM).as_deref(),
        Some("this worker is arm64, and takes machines once the cluster applies rules 8")
    );
    assert_eq!(
        crate::held_for_architecture(
            &state(7),
            "w-1",
            Has {
                architecture: Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }
        ),
        None
    );
}

/// The window after the raise: the arm64 worker's first report there must
/// not clear its hold before its has is agreed, or a machine of x86-64 is
/// placed on it as on a worker of x86-64, which the state takes it for.
#[test]
fn at_the_eighth_rules_an_arm64_worker_is_held_until_the_state_records_what_its_host_has() {
    let mut agreed = state(8);
    assert_eq!(
        crate::held_for_architecture(&agreed, "w-1", ARM).as_deref(),
        Some(
            "this worker is arm64, and takes machines once the cluster has recorded what its host has"
        )
    );
    let _ = agreed.update::<Members, ()>(&String::from("w-1"), |member| {
        member.has = Some(ARM);
    });
    assert_eq!(crate::held_for_architecture(&agreed, "w-1", ARM), None);
    assert_eq!(
        crate::held_for_architecture(
            &state(8),
            "w-1",
            Has {
                architecture: Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }
        ),
        None,
        "an x86-64 worker is what the state takes it for already"
    );
}

#[test]
fn this_host_has_the_architecture_its_program_was_built_for() {
    let expected = match cfg!(target_arch = "aarch64") {
        true => Architecture::Arm64,
        false => Architecture::X8664,
    };
    assert_eq!(crate::host_has().architecture, expected as i32);
}
