#![allow(deprecated, reason = "tests build and read agreed states whole")]
use super::*;
use crate::state::{PoolSize, PoolSizes};
use prost::Message;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

const GIB: u64 = 1 << 30;

fn run(state: &mut State, change: Change) -> Outcome {
    apply(
        state,
        proto::Change {
            change: Some(change),
        },
    )
}

fn done<M: Message + Default>(outcome: Outcome) -> M {
    match outcome {
        Outcome::Done(answer) => answer.decode().unwrap(),
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

fn refused(outcome: Outcome) -> String {
    match outcome {
        Outcome::Refused(refusal) => refusal.detail_type,
        Outcome::Done(answer) => panic!("done: {answer:?}"),
    }
}

fn report(reported: Reported) -> Change {
    Change::Reported(proto::Reported {
        reported: Some(reported),
        ..Default::default()
    })
}

fn want(state: &mut State, node: &str) -> Outcome {
    run(
        state,
        report(Reported::RoomWanted(proto::reported::RoomWanted {
            node: String::from(node),
        })),
    )
}

fn piece(state: &mut State, node: &str) -> (u64, u64) {
    let handed: proto::RoomHanded = done(want(state, node));
    let piece = handed.piece.unwrap();
    (piece.from / GIB, piece.to / GIB)
}

fn give(state: &mut State, node: &str, from: u64, to: u64) -> Outcome {
    run(
        state,
        report(Reported::RoomGiven(proto::reported::RoomGiven {
            node: String::from(node),
            piece: Some(proto::PoolStretch {
                pool: String::from("pool-a"),
                from: from * GIB,
                to: to * GIB,
            }),
        })),
    )
}

fn cluster(size: u64) -> State {
    let mut state = State::default();
    for name in ["w1", "w2"] {
        done::<proto::Member>(run(
            &mut state,
            Change::Join(proto::JoinNode {
                name: String::from(name),
                at: String::from("10.0.0.1"),
                kind: proto::NodeKind::Worker as i32,
                applies: None,
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            }),
        ));
    }
    let _ = state.put::<PoolSizes>(PoolSize::new(String::from("pool-a"), size * GIB));
    state
}

#[test]
fn a_worker_that_writes_is_handed_piece_after_piece_while_the_other_is_idle_until_the_pool_is_full()
{
    let mut state = cluster(256);
    assert_eq!(piece(&mut state, "w1"), (0, 64));
    assert_eq!(piece(&mut state, "w1"), (64, 128));
    assert_eq!(piece(&mut state, "w1"), (128, 192));
    assert_eq!(piece(&mut state, "w1"), (192, 256));
    assert_eq!(refused(want(&mut state, "w1")), "virtax.cluster.PoolFull");
    assert_eq!(refused(want(&mut state, "w2")), "virtax.cluster.PoolFull");
}

#[test]
fn two_workers_asking_at_once_are_handed_different_places() {
    let mut state = cluster(256);
    let one = piece(&mut state, "w1");
    let other = piece(&mut state, "w2");
    assert_ne!(one, other);
}

#[test]
fn a_piece_given_back_is_handed_to_the_other_and_one_in_use_is_not_taken_back() {
    let mut state = cluster(128);
    assert_eq!(piece(&mut state, "w1"), (0, 64));
    assert_eq!(piece(&mut state, "w1"), (64, 128));
    state.list_place(proto::Segment {
        on: String::from("pool-a"),
        at: GIB,
        r#use: Some(proto::segment::Use::Sealed(Default::default())),
    });
    assert_eq!(
        refused(give(&mut state, "w1", 0, 64)),
        "virtax.cluster.Malformed"
    );
    done::<proto::Noted>(give(&mut state, "w1", 64, 128));
    assert_eq!(piece(&mut state, "w2"), (64, 128));
    assert_eq!(
        refused(give(&mut state, "w1", 64, 128)),
        "virtax.cluster.Malformed",
        "not the giver's any more"
    );
}

#[test]
fn a_volume_made_larger_has_more_to_hand_out() {
    let mut state = cluster(64);
    assert_eq!(piece(&mut state, "w1"), (0, 64));
    assert_eq!(refused(want(&mut state, "w2")), "virtax.cluster.PoolFull");
    done::<proto::Member>(run(
        &mut state,
        Change::Capacity(proto::Capacity {
            node: String::from("w2"),
            volumes: vec![proto::PoolSeen {
                pool: String::from("pool-a"),
                size: 128 * GIB,
            }],
            ..Default::default()
        }),
    ));
    assert_eq!(piece(&mut state, "w2"), (64, 128));
}

#[test]
fn the_stretches_a_worker_named_are_carried_over_once_and_given_back_when_it_leaves() {
    let mut state = cluster(256);
    let named = |from: u64, to: u64| proto::Capacity {
        node: String::from("w1"),
        pool: vec![proto::PoolStretch {
            pool: String::from("pool-a"),
            from: from * GIB,
            to: to * GIB,
        }],
        segment: 64 << 20,
        ..Default::default()
    };
    done::<proto::Member>(run(&mut state, Change::Capacity(named(0, 256))));
    done::<proto::Member>(run(&mut state, Change::Capacity(named(0, 64))));
    assert_eq!(
        state
            .table::<Pools>()
            .get(&String::from("w1"))
            .expect("its row")
            .pool()
            .stretches[0]
            .to,
        256 * GIB,
        "carried over once, never moved"
    );
    assert_eq!(refused(want(&mut state, "w2")), "virtax.cluster.PoolFull");
    done::<proto::Noted>(give(&mut state, "w1", 128, 192));
    assert_eq!(piece(&mut state, "w2"), (128, 192));
    done::<proto::Member>(run(
        &mut state,
        Change::Drain(proto::DrainNode {
            node: String::from("w1"),
        }),
    ));
    done::<proto::Left>(run(
        &mut state,
        Change::Leave(proto::LeaveNode {
            node: String::from("w1"),
        }),
    ));
    assert!(!state.table::<Pools>().get(&String::from("w1")).is_some());
    assert_eq!(
        piece(&mut state, "w2"),
        (0, 64),
        "what the worker that left had is handed out again"
    );
}

#[test]
fn an_ask_for_room_sent_again_after_no_answer_hands_a_second_piece_that_can_be_given_back() {
    let mut state = cluster(256);
    assert_eq!(piece(&mut state, "w1"), (0, 64));
    assert_eq!(
        piece(&mut state, "w1"),
        (64, 128),
        "an ask for room is not stamped: sent again, it is a second ask"
    );
    done::<proto::Noted>(give(&mut state, "w1", 64, 128));
    assert_eq!(
        piece(&mut state, "w2"),
        (64, 128),
        "the spare given back is handed to the next that asks"
    );
}

#[test]
fn room_given_back_sent_again_after_no_answer_is_refused_and_changes_nothing() {
    let mut state = cluster(256);
    assert_eq!(piece(&mut state, "w1"), (0, 64));
    done::<proto::Noted>(give(&mut state, "w1", 0, 64));
    let before = state.clone();
    assert_eq!(
        refused(give(&mut state, "w1", 0, 64)),
        "virtax.cluster.Malformed"
    );
    assert!(state == before, "the second giving back changes nothing");
}
