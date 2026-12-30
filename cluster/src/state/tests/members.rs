//! The members as a table, through the changes that write them: after every
//! change the index by membership agrees with a scan, what the change touched
//! turns a copy of the rows before into the rows after, a copy taken before
//! the change is left as it was, and a member is found by its name as the
//! walk of the list found it.

use std::collections::BTreeMap;

use prost::Message;

use super::{State, Untaken, prost_whole_with};
use crate::apply::Outcome;
use crate::proto;
use crate::proto::change::Change;
use crate::state::kinds::Unreadable;
use crate::state::table::{Field, Index, Kind, Table};
use crate::state::{
    MemberByMembership, MemberTakingMachines, Members, Rows, Touched, is_worker, member_name,
    takes_machines,
};

pub(super) fn worker(name: &str) -> proto::Member {
    proto::Member {
        node: Some(proto::Learner {
            kind: Some(proto::learner::Kind::Worker(proto::Worker {
                name: name.into(),
                at: format!("10.0.0.{}", name.len()),
            })),
        }),
        ..Default::default()
    }
}

fn ingress(name: &str) -> proto::Member {
    proto::Member {
        node: Some(proto::Learner {
            kind: Some(proto::learner::Kind::Ingress(proto::Ingress {
                name: name.into(),
                at: String::from("10.0.1.1"),
            })),
        }),
        ..Default::default()
    }
}

/// The index by membership as a scan of every row works it out.
fn scanned(table: &Table<Members>) -> Vec<(proto::Membership, Vec<String>)> {
    let mut by: BTreeMap<proto::Membership, Vec<String>> = BTreeMap::new();
    for row in table.scan(..) {
        for value in MemberByMembership::values(row) {
            by.entry(value).or_default().push(Members::key(row));
        }
    }
    by.into_iter().collect()
}

fn agrees(state: &State, what: &str) {
    let table = state.table::<Members>();
    assert_eq!(
        table.entries::<MemberByMembership>(),
        scanned(table),
        "{what}: the index by membership against a scan"
    );
}

/// The members by key: every table stands by key from the fifth rules,
/// and has no places.
fn placed(state: &State) -> BTreeMap<String, proto::Member> {
    state
        .table::<Members>()
        .in_order()
        .map(|row| (Members::key(row), row.clone()))
        .collect()
}

/// A copy of `before`'s members, kept by key, with what `touched` says
/// of them applied and nothing else, is `after`'s members.
fn follows(before: &State, after: &State, touched: &Touched, what: &str) {
    assert_eq!(
        touched.kinds().any(|kind| kind == Members::FIELD),
        placed(before) != placed(after),
        "{what}: members are listed as touched exactly when their rows changed"
    );
    let mut kept = placed(before);
    match touched.of::<Members>() {
        None => {}
        Some(Rows::Whole) => panic!("{what}: a change never takes the members in whole"),
        Some(Rows::Changed(changed)) => {
            for (key, wrote) in changed {
                match &wrote.after {
                    Some(made) => {
                        kept.insert(key.clone(), made.row.clone());
                    }
                    None => {
                        kept.remove(key);
                    }
                }
            }
        }
    }
    assert_eq!(kept, placed(after), "{what}: followed by what it touched");
}

/// The member of `name` as a walk of the list found it: the first whose
/// node has that name, whatever its kind.
fn walked<'a>(state: &'a State, name: &str) -> Option<&'a proto::Member> {
    state
        .table::<Members>()
        .in_order()
        .find(|member| member_name(member) == Some(name))
}

/// `change` applied as a node applies it, held to every check after it.
fn applied(state: &mut State, change: Change) -> Outcome {
    let _ = state.take_touched();
    let before = state.clone();
    let kept = before.encode();
    let noted = crate::apply::apply_noting(
        state,
        proto::Change {
            change: Some(change),
        },
    );
    let what = format!("{noted_outcome:?}", noted_outcome = noted.outcome);
    agrees(state, &what);
    follows(&before, state, &noted.touched, &what);
    assert_eq!(
        before.encode(),
        kept,
        "a copy taken before is left as it was"
    );
    for name in ["w1", "w2", "w3", "i1", "nobody"] {
        assert_eq!(
            state.table::<Members>().get(&name.to_owned()),
            walked(state, name),
            "{what}: {name} by its name"
        );
    }
    noted.outcome
}

fn done(outcome: &Outcome) {
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
}

fn join(name: &str, kind: proto::NodeKind) -> Change {
    Change::Join(proto::JoinNode {
        name: name.into(),
        at: String::from("10.0.0.9"),
        kind: kind as i32,
        applies: None,
        has: Some(virtax_machine::proto::Has {
            architecture: virtax_machine::proto::Architecture::X8664 as i32,
            interrupt_controllers: Vec::new(),
        }),
    })
}

fn node(name: &str) -> String {
    name.into()
}

fn order(state: &State) -> Vec<String> {
    state
        .table::<Members>()
        .in_order()
        .filter_map(member_name)
        .map(String::from)
        .collect()
}

fn membership(state: &State, name: &str) -> proto::Membership {
    state
        .table::<Members>()
        .get(&name.to_owned())
        .map(proto::Member::membership)
        .expect("a member")
}

#[test]
fn every_write_of_a_member_keeps_its_place_and_a_rejoin_goes_last() {
    let mut state = State::default();
    for (name, kind) in [
        ("w2", proto::NodeKind::Worker),
        ("i1", proto::NodeKind::Ingress),
        ("w1", proto::NodeKind::Worker),
        ("w3", proto::NodeKind::Worker),
    ] {
        done(&applied(&mut state, join(name, kind)));
    }
    assert_eq!(order(&state), ["w2", "i1", "w1", "w3"], "join order");
    done(&applied(&mut state, join("w2", proto::NodeKind::Worker)));
    assert_eq!(
        order(&state),
        ["w2", "i1", "w1", "w3"],
        "a join again changes nothing"
    );
    let writes = [
        Change::Drain(proto::DrainNode { node: node("w2") }),
        Change::Exclude(proto::ExcludeNode { node: node("w1") }),
        Change::Include(proto::IncludeNode { node: node("w1") }),
        Change::Health(proto::FoundHealth {
            node: node("i1"),
            found: proto::Found::Dead as i32,
        }),
        Change::Built(proto::Built {
            node: node("w1"),
            build: String::from("b"),
            applies: Some(proto::Applies { from: 1, to: 4 }),
            size: None,
            of_itself: false,
        }),
        Change::Capacity(proto::Capacity {
            node: node("w2"),
            cpus: 8,
            memory_total: 1 << 34,
            ..Default::default()
        }),
        Change::Undrain(proto::UndrainNode { node: node("w2") }),
        Change::Drain(proto::DrainNode { node: node("w3") }),
    ];
    for write in writes {
        done(&applied(&mut state, write));
        assert_eq!(
            order(&state),
            ["w2", "i1", "w1", "w3"],
            "a write in place keeps the order"
        );
    }
    assert_eq!(
        membership(&state, "w3"),
        proto::Membership::Drained,
        "a worker with nothing on it drains at once"
    );
    done(&applied(
        &mut state,
        Change::Leave(proto::LeaveNode { node: node("w3") }),
    ));
    done(&applied(
        &mut state,
        Change::Leave(proto::LeaveNode { node: node("i1") }),
    ));
    assert_eq!(order(&state), ["w2", "w1"]);
    done(&applied(&mut state, join("i1", proto::NodeKind::Ingress)));
    done(&applied(&mut state, join("w3", proto::NodeKind::Worker)));
    assert_eq!(
        order(&state),
        ["w2", "w1", "i1", "w3"],
        "a node that left and joined again goes last"
    );
}

#[test]
fn a_refused_write_of_a_member_changes_nothing() {
    let mut state = State::default();
    done(&applied(&mut state, join("w1", proto::NodeKind::Worker)));
    done(&applied(&mut state, join("i1", proto::NodeKind::Ingress)));
    let before = state.clone();
    for refused in [
        Change::Drain(proto::DrainNode { node: node("i1") }),
        Change::Drain(proto::DrainNode {
            node: node("nobody"),
        }),
        Change::Leave(proto::LeaveNode { node: node("w1") }),
        Change::Health(proto::FoundHealth {
            node: node("nobody"),
            found: proto::Found::Dead as i32,
        }),
    ] {
        let outcome = applied(&mut state, refused);
        assert!(matches!(outcome, Outcome::Refused(_)), "{outcome:?}");
        assert!(state == before, "a refusal changes nothing");
    }
}

#[test]
fn draining_members_are_found_by_their_membership_and_settle_alone() {
    let mut state = State::default();
    for name in ["w1", "w2", "w3"] {
        done(&applied(&mut state, join(name, proto::NodeKind::Worker)));
    }
    let draining = proto::Membership::Draining;
    let count = |state: &State| {
        state
            .table::<Members>()
            .count::<MemberByMembership>(&draining)
    };
    assert_eq!(count(&state), 0);
    done(&applied(
        &mut state,
        Change::Drain(proto::DrainNode { node: node("w2") }),
    ));
    assert_eq!(count(&state), 0, "w2 has nothing on it: drained at once");
    assert_eq!(membership(&state, "w2"), proto::Membership::Drained);
    assert_eq!(
        state
            .table::<Members>()
            .count::<MemberByMembership>(&proto::Membership::Serving),
        2
    );
}

#[test]
fn members_are_written_byte_for_byte_as_prost_writes_them_and_read_in_their_order() {
    let rows = [ingress("i1"), worker("w1"), worker("w2")];
    let mut rest = proto::State {
        rules: 5,
        ..Default::default()
    };
    rest.image_names = 3;
    let reference = prost_whole_with(
        &rest,
        &[],
        &[
            (
                "members",
                rows.iter().map(prost::Message::encode_to_vec).collect(),
            ),
            (
                "volumes",
                vec![prost::Message::encode_to_vec(&proto::Volume::default())],
            ),
        ],
    );
    let state = State::decode(&reference).expect("taken in");
    assert_eq!(state.encode(), reference, "byte for byte");
    assert_eq!(state.encoded_len(), reference.len());
    assert_eq!(order(&state), ["i1", "w1", "w2"], "in key order");
    assert_eq!(state.rest(), rest);
    agrees(&state, "taken in");
    let copy = state.clone();
    assert!(copy == state, "a copy holds the same members");
    assert_eq!(copy.encode(), reference);
}

fn taken_in(rows: &[proto::Member]) -> Result<State, Unreadable> {
    let mut whole = proto::State::default().encode_to_vec();
    for row in rows {
        prost::encoding::message::encode(1, row, &mut whole);
    }
    State::decode(&whole)
}

#[test]
fn a_member_without_its_node_is_refused_at_load_in_words() {
    for (what, row) in [
        ("no node", proto::Member::default()),
        (
            "a node of no kind",
            proto::Member {
                node: Some(proto::Learner { kind: None }),
                ..Default::default()
            },
        ),
    ] {
        match taken_in(&[worker("w1"), row]) {
            Err(Unreadable::Rows(untaken @ Untaken::NoKey { field: "members" })) => assert_eq!(
                Unreadable::Rows(untaken).to_string(),
                "the state lists rows no table holds: members: a row without a key",
                "{what}"
            ),
            other => panic!("{what}: {other:?}"),
        }
    }
}

#[test]
fn two_members_of_one_name_are_refused_at_load_whatever_their_kinds() {
    for rows in [
        vec![worker("w1"), worker("w1")],
        vec![worker("n1"), ingress("n1")],
    ] {
        assert!(
            matches!(
                taken_in(&rows),
                Err(Unreadable::Rows(Untaken::SameKey {
                    field: "members",
                    ..
                }))
            ),
            "{rows:?}"
        );
    }
    let state = taken_in(&[worker("w1"), ingress("i1")]).expect("taken in");
    assert_eq!(order(&state), ["i1", "w1"]);
}

#[test]
fn a_state_taken_in_says_its_members_were_taken_in_whole() {
    let mut state = taken_in(&[worker("w1")]).expect("taken in");
    assert!(matches!(
        state.take_touched().of::<Members>(),
        Some(Rows::Whole)
    ));
}

#[test]
fn a_member_that_is_dead_drains_as_one_that_is_alive() {
    let mut state = State::default();
    for name in ["w1", "w2"] {
        done(&applied(&mut state, join(name, proto::NodeKind::Worker)));
    }
    done(&applied(
        &mut state,
        Change::Health(proto::FoundHealth {
            node: node("w1"),
            found: proto::Found::Dead as i32,
        }),
    ));
    done(&applied(
        &mut state,
        Change::Drain(proto::DrainNode { node: node("w1") }),
    ));
    assert_eq!(
        membership(&state, "w1"),
        proto::Membership::Drained,
        "a dead worker with nothing on it drains at once"
    );
}

/// The member a change answers with, as written by it.
fn answered(outcome: Outcome) -> proto::Member {
    match outcome {
        Outcome::Done(answer) => answer.decode().expect("a member"),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

#[test]
fn a_member_written_in_place_is_answered_as_the_write_left_it() {
    let mut state = State::from(proto::State {
        rules: 5,
        ..Default::default()
    });
    done(&applied(
        &mut state,
        Change::Join(proto::JoinNode {
            name: node("w1"),
            at: String::from("10.0.0.9"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(proto::Applies { from: 1, to: 5 }),
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        }),
    ));
    let dead = answered(applied(
        &mut state,
        Change::Health(proto::FoundHealth {
            node: node("w1"),
            found: proto::Found::Dead as i32,
        }),
    ));
    assert_eq!(dead.health(), proto::Health::Dead);
    let excluded = answered(applied(
        &mut state,
        Change::Exclude(proto::ExcludeNode { node: node("w1") }),
    ));
    assert_eq!(excluded.placement(), proto::Placement::Excluded);
    let sized = answered(applied(
        &mut state,
        Change::Capacity(proto::Capacity {
            node: node("w1"),
            cpus: 12,
            memory_total: 1 << 34,
            ..Default::default()
        }),
    ));
    assert_eq!(sized.cpus, Some(12));
    let held = answered(applied(
        &mut state,
        Change::NodeHeld(proto::NodeHeld {
            node: node("w1"),
            held: Some(String::from("a newer change")),
        }),
    ));
    assert_eq!(held.held.as_deref(), Some("a newer change"));
    let included = answered(applied(
        &mut state,
        Change::Include(proto::IncludeNode { node: node("w1") }),
    ));
    assert_eq!(included.placement(), proto::Placement::Included);
    let drained = answered(applied(
        &mut state,
        Change::Drain(proto::DrainNode { node: node("w1") }),
    ));
    assert_eq!(drained.membership(), proto::Membership::Drained);
    let serving = answered(applied(
        &mut state,
        Change::Undrain(proto::UndrainNode { node: node("w1") }),
    ));
    assert_eq!(serving.membership(), proto::Membership::Serving);
    assert_eq!(
        state.table::<Members>().get(&node("w1")),
        Some(&serving),
        "the answer is the row the state holds"
    );
}

/// The workers that take machines as a walk of every member in blob order
/// finds them, against the index placement reads.
fn taking_by_walk(state: &State) -> Vec<String> {
    state
        .table::<Members>()
        .in_order()
        .filter(|member| is_worker(member) && takes_machines(member))
        .filter_map(|member| member_name(member).map(String::from))
        .collect()
}

fn taking_by_index(state: &State) -> Vec<String> {
    state
        .table::<Members>()
        .by_in_order::<MemberTakingMachines>(true..=true)
        .filter_map(|member| member_name(member).map(String::from))
        .collect()
}

#[test]
fn the_workers_that_take_machines_are_found_by_their_index_as_a_walk_of_every_member_found_them() {
    let mut state = State::default();
    for name in ["w3", "w1", "w2"] {
        done(&applied(&mut state, join(name, proto::NodeKind::Worker)));
    }
    done(&applied(&mut state, join("i1", proto::NodeKind::Ingress)));
    let agree = |state: &State, what: &str| {
        assert_eq!(taking_by_index(state), taking_by_walk(state), "{what}");
    };
    agree(&state, "joined");
    let _ = applied(
        &mut state,
        Change::Exclude(proto::ExcludeNode { node: node("w1") }),
    );
    agree(&state, "one excluded");
    let _ = applied(
        &mut state,
        Change::Health(proto::FoundHealth {
            node: node("w2"),
            found: proto::Found::Dead as i32,
        }),
    );
    agree(&state, "one found dead");
    let _ = applied(
        &mut state,
        Change::Include(proto::IncludeNode { node: node("w1") }),
    );
    agree(&state, "included again");
    let _ = applied(
        &mut state,
        Change::Drain(proto::DrainNode { node: node("w3") }),
    );
    agree(&state, "one drained");
    let _ = applied(
        &mut state,
        Change::Leave(proto::LeaveNode { node: node("w2") }),
    );
    agree(&state, "one left");
    done(&applied(&mut state, join("w2", proto::NodeKind::Worker)));
    agree(&state, "rejoined, last");
    assert!(
        !taking_by_index(&state).contains(&String::from("i1")),
        "an ingress node takes no machine"
    );
}
