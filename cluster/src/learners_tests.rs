use std::collections::{BTreeMap, BTreeSet};

use openraft::{BasicNode, Membership};

use super::{Learners, NodeName, learners_wanted, proto, raft, state};

fn id(name: &str) -> u64 {
    raft::id(&NodeName::from(name.to_owned()))
}

fn worker(state: &mut state::State, name: &str, at: &str) {
    let Ok(_) = state.put::<state::Members>(proto::Member {
        node: Some(proto::Learner {
            kind: Some(proto::learner::Kind::Worker(proto::Worker {
                name: name.to_owned(),
                at: at.to_owned(),
            })),
        }),
        ..Default::default()
    });
}

/// Control nodes ctl-0 and ctl-1 are the voters; `learners` the raft's
/// learners, by name and address.
fn membership(learners: &[(&str, &str)]) -> Membership<u64, BasicNode> {
    let voters: BTreeSet<u64> = [id("ctl-0"), id("ctl-1")].into();
    let mut nodes: BTreeMap<u64, BasicNode> = voters
        .iter()
        .map(|voter| (*voter, BasicNode::new("10.0.0.1")))
        .collect();
    for (name, at) in learners {
        nodes.insert(id(name), BasicNode::new(*at));
    }
    Membership::new(vec![voters], nodes).expect("a membership")
}

/// The learners are set to the members: a learner that is no member is
/// taken out, a member that is no learner is put in, and one whose learner
/// is at another address is set at its member's.
#[test]
fn the_learners_wanted_are_the_members_at_their_addresses() {
    let mut state = state::State::default();
    worker(&mut state, "w-kept", "10.0.1.1");
    worker(&mut state, "w-new", "10.0.1.2");
    worker(&mut state, "w-moved", "10.0.1.3");
    let learners = learners_wanted(
        &state,
        &membership(&[
            ("w-kept", "10.0.1.1"),
            ("w-moved", "10.0.9.9"),
            ("w-left", "10.0.1.4"),
        ]),
    );
    assert_eq!(
        learners,
        Learners {
            out: [id("w-left")].into(),
            in_: [(id("w-new"), BasicNode::new("10.0.1.2"))].into(),
            moved: [(id("w-moved"), BasicNode::new("10.0.1.3"))].into(),
            shared: BTreeMap::new(),
        }
    );
}

/// A voter, a control node, is never taken out, put in or moved, whatever
/// the members are; and nothing is wanted when the learners are the members.
#[test]
fn a_voter_is_never_touched_and_nothing_is_wanted_when_all_agree() {
    let mut state = state::State::default();
    worker(&mut state, "w-0", "10.0.1.1");
    // A member under a control node's name is no learner to make.
    worker(&mut state, "ctl-1", "10.0.1.9");
    let learners = learners_wanted(&state, &membership(&[("w-0", "10.0.1.1")]));
    assert!(learners.is_empty(), "{learners:?}");
}

/// Two members whose names have one raft id (an id is a hash of the name,
/// and a name can be made to meet another's): nothing is changed of that
/// id's learner, wherever it is, and the two are said as sharing it. Another
/// member is reckoned as ever.
#[test]
fn two_members_with_one_raft_id_leave_that_learner_as_it_is() {
    let mut state = state::State::default();
    worker(&mut state, "w-live", "10.0.1.1");
    worker(&mut state, "w-made-up", "10.6.6.6");
    worker(&mut state, "w-other", "10.0.1.2");
    let one = 4242;
    let id_of = |name: &str| match name {
        "w-live" | "w-made-up" => one,
        other => id(other),
    };
    let voters: BTreeSet<u64> = [id("ctl-0")].into();
    let nodes: BTreeMap<u64, BasicNode> = [
        (id("ctl-0"), BasicNode::new("10.0.0.1")),
        (one, BasicNode::new("10.0.1.1")),
    ]
    .into();
    let membership = Membership::new(vec![voters], nodes).expect("a membership");
    let learners = super::learners_wanted_by(&state, &membership, id_of);
    assert_eq!(
        learners,
        Learners {
            out: BTreeSet::new(),
            in_: [(id("w-other"), BasicNode::new("10.0.1.2"))].into(),
            moved: BTreeMap::new(),
            shared: [(one, vec![String::from("w-live"), String::from("w-made-up")])].into(),
        }
    );
}

/// The leader's state can lag its membership, which is the newest entry
/// appended: a learner put in after its member's Join, read with a state
/// that has not applied that Join, is no learner to take out. So nothing is
/// set while the applied position is below the membership's own; once it is
/// there, the learner that is no member goes.
#[test]
fn a_learner_whose_join_the_state_read_has_not_applied_is_not_touched() {
    let state = state::State::default();
    let membership = membership(&[("w-joined", "10.0.1.1")]);
    assert!(
        super::learners_settled(&state, 9, &membership, Some(10)).is_none(),
        "the state read is below the membership: nothing is set"
    );
    assert_eq!(
        super::learners_settled(&state, 10, &membership, Some(10))
            .expect("the state read holds all the membership came after")
            .out,
        BTreeSet::from([id("w-joined")])
    );
}

/// A member with no address (an older build's row, or a join that gave
/// none) moves no learner to "" nor puts one in there.
#[test]
fn a_member_with_no_address_moves_and_puts_in_no_learner() {
    let mut state = state::State::default();
    worker(&mut state, "w-live", "");
    worker(&mut state, "w-new", "");
    let learners = learners_wanted(&state, &membership(&[("w-live", "10.0.1.1")]));
    assert!(learners.is_empty(), "{learners:?}");
}
