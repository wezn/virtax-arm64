use super::super::{Outcome, apply_to};
use super::proto;
use crate::state::{PoolSize, PoolSizes, Pools, State};
use proto::change::Change;
use proto::reported::Reported;

const SEGMENT: u64 = 64 << 20;

fn run(state: &mut State, change: Change) {
    let outcome = apply_to(
        state,
        proto::Change {
            change: Some(change),
        },
    );
    assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
}

fn join(state: &mut State, name: &str) {
    run(
        state,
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
    );
}

fn want(state: &mut State, node: &str) {
    run(
        state,
        Change::Reported(proto::Reported {
            reported: Some(Reported::RoomWanted(proto::reported::RoomWanted {
                node: String::from(node),
            })),
            ..Default::default()
        }),
    );
}

fn told(state: &mut State, node: &str, segment: u64) {
    run(
        state,
        Change::Capacity(proto::Capacity {
            node: String::from(node),
            segment,
            ..Default::default()
        }),
    );
}

fn segment_of(state: &State, node: &str) -> u64 {
    state
        .table::<Pools>()
        .get(&String::from(node))
        .expect("its pool")
        .pool()
        .segment
}

#[test]
fn a_worker_s_pool_record_says_its_segment_size_however_it_was_made() {
    let mut state = State::default();
    join(&mut state, "w1");
    join(&mut state, "w2");
    let _ = state.put::<PoolSizes>(PoolSize::new(String::from("pool-a"), 1 << 40));
    want(&mut state, "w1");
    assert_eq!(
        segment_of(&state, "w1"),
        0,
        "a worker that asks for room before anyone told a size has none yet"
    );
    told(&mut state, "w1", SEGMENT);
    assert_eq!(
        segment_of(&state, "w1"),
        SEGMENT,
        "the worker's own word gives its record the size"
    );
    want(&mut state, "w2");
    assert_eq!(
        segment_of(&state, "w2"),
        SEGMENT,
        "a record made by asking takes the size the others have"
    );
    told(&mut state, "w2", 2 * SEGMENT);
    assert_eq!(
        segment_of(&state, "w2"),
        SEGMENT,
        "a size the record has already is not changed"
    );
    told(&mut state, "w1", 0);
    assert_eq!(segment_of(&state, "w1"), SEGMENT, "nothing told keeps it");
}
