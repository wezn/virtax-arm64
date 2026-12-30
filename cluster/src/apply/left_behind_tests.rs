use super::*;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn join(state: &mut State, name: &str) -> Outcome {
    apply(
        state,
        change(Change::Join(proto::JoinNode {
            name: String::from(name),
            at: String::from("10.0.0.5"),
            kind: proto::NodeKind::Ingress as i32,
            applies: Some(proto::Applies { from: 5, to: 15 }),
            has: None,
        })),
    )
}

/// A node's build: a control node's (`ctl-…`) as it says it of itself, any
/// other's as the leader tells a member's.
fn built(node: &str, build: &str, to: u32) -> proto::Change {
    change(Change::Built(proto::Built {
        node: String::from(node),
        build: String::from(build),
        applies: Some(proto::Applies { from: 5, to }),
        size: None,
        of_itself: node.starts_with("ctl-"),
    }))
}

fn kept(state: &State, node: &str) -> Option<String> {
    state
        .table::<ControlBuilds>()
        .get(&String::from(node))
        .map(|row| row.build.clone())
}

fn said(state: &State, node: &str) -> Option<proto::Applies> {
    state
        .table::<ControlApplies>()
        .get(&String::from(node))
        .map(|row| *row.applies())
}

fn raise(to: u32, controls: &[&str]) -> proto::Change {
    change(Change::RaiseRules(proto::RaiseRules {
        to,
        judged: Vec::new(),
        controls: controls.iter().map(|name| String::from(*name)).collect(),
    }))
}

/// The record at the fourteenth rules with a build left behind: `ing-1`'s,
/// a member's told after it left, which applies no newer rules; and two
/// control nodes that apply the fifteenth.
fn left_behind_at_the_fourteenth() -> State {
    let mut state = State::from(proto::State {
        rules: 14,
        ..Default::default()
    });
    apply(&mut state, built("ctl-0", "b15", 15));
    apply(&mut state, built("ctl-1", "b15", 15));
    apply(&mut state, built("ing-1", "b14", 14));
    state
}

/// The raise to the fifteenth rules does not count the build the record
/// keeps of a name that is neither a member nor a control node its leader's
/// configuration names, and forgets it and the rules it said; a control node
/// it names keeps its own, and the name may join again.
#[test]
fn the_raise_to_the_fifteenth_rules_forgets_a_build_left_behind() {
    let mut state = left_behind_at_the_fourteenth();
    assert!(matches!(
        apply(&mut state, raise(15, &["ctl-0", "ctl-1"])),
        Outcome::Done(_)
    ));
    assert_eq!(crate::rules_of(&state), 15);
    assert_eq!(
        kept(&state, "ing-1"),
        None,
        "the build left behind is forgotten"
    );
    assert_eq!(said(&state, "ing-1"), None, "and the rules it said");
    assert_eq!(kept(&state, "ctl-0").as_deref(), Some("b15"));
    assert_eq!(kept(&state, "ctl-1").as_deref(), Some("b15"));
    assert!(
        matches!(join(&mut state, "ing-1"), Outcome::Done(_)),
        "the name joins again"
    );
}

/// The leader judges as the apply does: nothing holds the raise to the
/// fifteenth rules back but the build left behind, so nothing waits.
#[test]
fn a_build_left_behind_holds_no_raise_to_the_fifteenth_rules_back() {
    let state = left_behind_at_the_fourteenth();
    let controls = [String::from("ctl-0"), String::from("ctl-1")];
    assert_eq!(
        crate::rules::left_behind(&state, &controls),
        vec![(String::from("ing-1"), String::from("b14"))]
    );
    assert_eq!(crate::rules::raise(&state, &controls), None);
    assert!(crate::rules::all_can_raising(&state, 15, Some(&controls)));
    assert!(
        !crate::rules::all_can(&state, 15),
        "a raise that names no control nodes counts it, as below the fifteenth rules"
    );
}

/// Only a name both unconfigured and no member is not counted: a control
/// node the configuration names, of a build that applies no newer rules,
/// still holds the raise back, and so does a member's.
#[test]
fn a_configured_control_node_of_an_old_build_still_holds_the_raise_to_the_fifteenth_back() {
    let mut state = left_behind_at_the_fourteenth();
    apply(&mut state, built("ctl-1", "b14", 14));
    let controls = [String::from("ctl-0"), String::from("ctl-1")];
    assert_eq!(
        crate::rules::raise(&state, &controls).map(|raise| raise.waits_for),
        Some(vec![crate::rules::Waiting {
            node: String::from("ctl-1"),
            applies: Some(proto::Applies { from: 5, to: 14 }),
        }])
    );
    let before = state.clone();
    assert!(
        matches!(
            apply(&mut state, raise(15, &["ctl-0", "ctl-1"])),
            Outcome::Refused(_)
        ),
        "the raise past it is refused as it is applied"
    );
    assert!(state == before);
}

/// A control node that its leader's configuration leaves out, as when the
/// configuration lags behind a new control node, loses its build at the
/// raise to the fifteenth rules as one left behind does; it says its own
/// build again, as it does whenever the record lacks it, and has it kept.
#[test]
fn a_control_node_whose_build_the_raise_forgot_has_it_again_once_it_says_it() {
    let mut state = left_behind_at_the_fourteenth();
    assert!(matches!(
        apply(&mut state, raise(15, &["ctl-0"])),
        Outcome::Done(_)
    ));
    assert_eq!(kept(&state, "ctl-1"), None, "left out, it is forgotten");
    apply(&mut state, built("ctl-1", "b15", 15));
    assert_eq!(kept(&state, "ctl-1").as_deref(), Some("b15"));
    assert_eq!(said(&state, "ctl-1").map(|said| said.to), Some(15));
}

fn ids(names: &[&str]) -> std::collections::BTreeSet<u64> {
    names
        .iter()
        .map(|name| crate::raft::id(&crate::NodeName::from(String::from(*name))))
        .collect()
}

/// The voters of a raft membership of `voters` and `learners`, as the
/// leader reads them.
fn membership(voters: &[&str], learners: &[&str]) -> std::collections::BTreeSet<u64> {
    crate::raft::voters(&openraft::Membership::new_with_defaults(
        vec![ids(voters)],
        ids(learners),
    ))
}

/// A control node that runs, and so is in the cluster's raft membership,
/// but that the raising leader's configuration does not name yet (one file
/// given it before another): the leader names it all the same, so the raise
/// to the fifteenth rules counts its build and keeps it; only the build
/// left behind, of a name in no membership, is forgotten.
#[test]
fn a_control_node_in_the_membership_that_the_leader_s_configuration_lacks_keeps_its_build() {
    let mut state = left_behind_at_the_fourteenth();
    let controls = crate::rules::controls_at_the_raise(
        &state,
        &[String::from("ctl-0")],
        &membership(&["ctl-0", "ctl-1"], &["w1"]),
    );
    assert_eq!(controls, [String::from("ctl-0"), String::from("ctl-1")]);
    let named: Vec<&str> = controls.iter().map(String::as_str).collect();
    assert!(matches!(
        apply(&mut state, raise(15, &named)),
        Outcome::Done(_)
    ));
    assert_eq!(kept(&state, "ctl-1").as_deref(), Some("b15"));
    assert_eq!(said(&state, "ctl-1").map(|said| said.to), Some(15));
    assert_eq!(
        kept(&state, "ing-1"),
        None,
        "the build left behind is forgotten"
    );
}

/// Such a control node of a build that applies no newer rules holds the
/// raise to the fifteenth back, as a configured one does: the leader waits
/// for it rather than raise past a node that cannot follow.
#[test]
fn a_control_node_in_the_membership_of_an_old_build_holds_the_raise_to_the_fifteenth_back() {
    let mut state = left_behind_at_the_fourteenth();
    apply(&mut state, built("ctl-1", "b14", 14));
    let controls = crate::rules::controls_at_the_raise(
        &state,
        &[String::from("ctl-0")],
        &membership(&["ctl-0", "ctl-1"], &[]),
    );
    assert_eq!(
        crate::rules::raise(&state, &controls).map(|raise| raise.waits_for),
        Some(vec![crate::rules::Waiting {
            node: String::from("ctl-1"),
            applies: Some(proto::Applies { from: 5, to: 14 }),
        }])
    );
}

/// A member that left and whose removal from the raft failed is still a
/// learner of it: its build agreed after it left is a build left behind all
/// the same. The leader counts the raft's voters alone, so the raise to the
/// fifteenth rules does not count it, and forgets it.
#[test]
fn a_build_left_behind_of_a_name_still_a_raft_learner_is_not_counted_at_the_raise() {
    let mut state = left_behind_at_the_fourteenth();
    let controls = crate::rules::controls_at_the_raise(
        &state,
        &[String::from("ctl-0"), String::from("ctl-1")],
        &membership(&["ctl-0", "ctl-1"], &["ing-1", "w1"]),
    );
    assert_eq!(controls, [String::from("ctl-0"), String::from("ctl-1")]);
    assert_eq!(
        crate::rules::raise(&state, &controls),
        None,
        "nothing waits"
    );
    let named: Vec<&str> = controls.iter().map(String::as_str).collect();
    assert!(matches!(
        apply(&mut state, raise(15, &named)),
        Outcome::Done(_)
    ));
    assert_eq!(
        kept(&state, "ing-1"),
        None,
        "the build left behind is forgotten"
    );
}
