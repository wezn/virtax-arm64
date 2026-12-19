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

fn cluster() -> State {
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
    let _ = state.put::<PoolSizes>(PoolSize::new(String::from("p0"), 256 * GIB));
    state
}

fn tells(state: &mut State, node: &str, from: u64, to: u64) {
    done::<proto::Member>(run(
        state,
        Change::Capacity(proto::Capacity {
            node: String::from(node),
            pool: vec![proto::PoolStretch {
                pool: String::from("p0"),
                from: from * GIB,
                to: to * GIB,
            }],
            segment: 64 << 20,
            ..Default::default()
        }),
    ));
}

fn held(state: &State, node: &str) -> Vec<(u64, u64)> {
    state
        .table::<Pools>()
        .get(&String::from(node))
        .expect("its pool")
        .pool()
        .stretches
        .iter()
        .map(|stretch| (stretch.from / GIB, stretch.to / GIB))
        .collect()
}

fn no_place_has_two_holders(state: &State) {
    let all: Vec<&proto::PoolStretch> = state
        .table::<Pools>()
        .in_order()
        .flat_map(|row| &row.pool().stretches)
        .collect();
    for (at, a) in all.iter().enumerate() {
        for b in &all[at + 1..] {
            assert!(
                a.pool != b.pool || a.to <= b.from || b.to <= a.from,
                "{a:?} and {b:?} are the same place twice"
            );
        }
    }
}

#[test]
fn a_worker_that_tells_a_stretch_another_holds_is_given_only_what_no_one_holds() {
    let mut state = cluster();
    tells(&mut state, "w1", 0, 16);
    tells(&mut state, "w2", 0, 64);
    assert_eq!(held(&state, "w1"), [(0, 16)]);
    assert_eq!(held(&state, "w2"), [(16, 64)]);
    no_place_has_two_holders(&state);
}

#[test]
fn in_the_other_order_the_worker_whose_whole_stretch_is_held_gets_nothing_and_asks_for_room() {
    let mut state = cluster();
    tells(&mut state, "w2", 0, 64);
    tells(&mut state, "w1", 0, 16);
    assert_eq!(held(&state, "w2"), [(0, 64)]);
    assert!(held(&state, "w1").is_empty(), "nothing it told is free");
    no_place_has_two_holders(&state);
    let handed: proto::RoomHanded = done(run(
        &mut state,
        Change::Reported(proto::Reported {
            reported: Some(Reported::RoomWanted(proto::reported::RoomWanted {
                node: String::from("w1"),
            })),
            ..Default::default()
        }),
    ));
    let piece = handed.piece.unwrap();
    assert_eq!((piece.from / GIB, piece.to / GIB), (64, 128));
    no_place_has_two_holders(&state);
}

#[test]
fn a_stretch_told_around_another_holders_is_cut_on_both_sides() {
    let mut state = cluster();
    tells(&mut state, "w1", 64, 128);
    tells(&mut state, "w2", 0, 256);
    assert_eq!(held(&state, "w2"), [(0, 64), (128, 256)]);
    no_place_has_two_holders(&state);
}
