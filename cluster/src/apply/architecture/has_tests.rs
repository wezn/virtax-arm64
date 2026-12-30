//! What a worker has, from the moment it joins: a member the state knows
//! nothing of is taken for x86-64, so an arm64 worker must never take a
//! machine before its has is agreed.

use super::*;

fn join(state: &mut State, name: &str, has: Option<i32>) -> proto::Member {
    let member: proto::Member = done(&apply_to(
        state,
        change(Change::Join(proto::JoinNode {
            name: String::from(name),
            at: String::from("10.0.0.9"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::APPLIES),
            has: has.map(|architecture| Has {
                architecture,
                interrupt_controllers: Vec::new(),
            }),
        })),
    ));
    done::<proto::Member>(&apply_to(
        state,
        change(Change::Capacity(proto::Capacity {
            node: String::from(name),
            cpus: 8,
            memory_total: 16 << 30,
            ..Default::default()
        })),
    ));
    member
}

/// Where a new machine made from `disk` goes: the worker it is placed on,
/// or none when it is refused or waits.
fn lands(state: &mut State, id: &str, disk: &str) -> Option<String> {
    match oci(state, id, disk, "") {
        Outcome::Done(answer) => {
            let placed: proto::Placed = answer.decode().expect("the answer reads");
            placed.on
        }
        Outcome::Refused(_) => None,
    }
}

#[test]
fn a_worker_that_joins_without_saying_what_it_has_takes_no_machine_until_it_has() {
    let mut state = at(8);
    let member = join(&mut state, "w-arm", None);
    assert_eq!(member.has, None);
    assert_eq!(member.held.as_deref(), Some(crate::HAS_UNSAID));
    image_disk(&mut state, "dsk-x86", None);
    assert_eq!(
        lands(&mut state, "m-1", "dsk-x86"),
        None,
        "an x86-64 machine is not placed on a worker that has said nothing"
    );
    done::<proto::Noted>(&has(&mut state, "w-arm", ARM));
    let member = state
        .table::<Members>()
        .get(&String::from("w-arm"))
        .cloned()
        .expect("a member");
    assert_eq!(member.held, None, "its has agreed, nothing holds it up");
    assert_eq!(lands(&mut state, "m-2", "dsk-x86"), None, "it is arm64");
    image_disk(&mut state, "dsk-arm", Some(ARM));
    assert_eq!(
        lands(&mut state, "m-3", "dsk-arm").as_deref(),
        Some("w-arm")
    );
}

#[test]
fn a_worker_that_joins_with_what_it_has_is_placed_by_it_at_once() {
    let mut state = at(8);
    let member = join(&mut state, "w-arm", Some(ARM));
    assert_eq!(member.has.map(|has| has.architecture), Some(ARM));
    assert_eq!(member.held, None);
    image_disk(&mut state, "dsk-x86", None);
    assert_eq!(lands(&mut state, "m-1", "dsk-x86"), None);
    join(&mut state, "w-x86", Some(X86));
    assert_eq!(
        lands(&mut state, "m-2", "dsk-x86").as_deref(),
        Some("w-x86")
    );
}

#[test]
fn below_the_eighth_rules_a_join_keeps_no_has_and_holds_nothing_as_before() {
    let mut state = at(7);
    let member = join(&mut state, "w-1", Some(ARM));
    assert_eq!(member.has, None);
    assert_eq!(member.held, None);
}

#[test]
fn at_the_eighth_rules_a_join_under_a_control_node_s_name_is_refused() {
    let control = |state: &mut State| {
        let _ = apply_to(
            state,
            change(Change::Built(proto::Built {
                node: String::from("ctl-0"),
                build: String::from("b"),
                applies: Some(crate::APPLIES),
                size: None,
                of_itself: false,
            })),
        );
    };
    let joining = || {
        change(Change::Join(proto::JoinNode {
            name: String::from("ctl-0"),
            at: String::from("10.0.0.9"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::APPLIES),
            has: None,
        }))
    };
    let mut eighth = at(8);
    control(&mut eighth);
    let refused = apply_to(&mut eighth, joining());
    let refusal = refused_of(&refused);
    assert_eq!(refusal.detail_type, "virtax.cluster.NodeNameTaken");
    assert_eq!(
        refusal.reason,
        "a control node of the cluster has this name"
    );

    let mut seventh = at(7);
    control(&mut seventh);
    done::<proto::Member>(&apply_to(&mut seventh, joining()));
}

fn refused_of(outcome: &Outcome) -> &Refusal {
    refused(outcome)
}

#[test]
fn an_architecture_no_build_knows_is_covered_by_nothing() {
    let unknown = 7;
    let has = |architecture| Has {
        architecture,
        interrupt_controllers: Vec::new(),
    };
    let needs = |architecture| Needs {
        architecture,
        interrupt_controller: None,
    };
    assert_eq!(covers(&has(unknown), needs(unknown)).len(), 1);
    assert_eq!(covers(&has(X86), needs(unknown)).len(), 1);
    assert_eq!(covers(&has(unknown), needs(X86)).len(), 1);
    assert!(covers(&has(X86), needs(X86)).is_empty());
}
