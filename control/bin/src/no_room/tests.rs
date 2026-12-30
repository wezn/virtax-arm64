//! Issue 2416: NoRoom says when no worker is alive and taking machines, and
//! a full cluster's answer is as it was.

use tonic::Code;
use virtax_cluster::proto::{Health, Member, Membership, Worker, learner};
use virtax_cluster::state::{Members, State};

use super::*;

fn worker(name: &str, membership: Membership, health: Health) -> Member {
    let mut member = Member {
        node: Some(virtax_cluster::proto::Learner {
            kind: Some(learner::Kind::Worker(Worker {
                name: name.to_owned(),
                at: String::new(),
            })),
        }),
        ..Default::default()
    };
    member.set_membership(membership);
    member.set_health(health);
    member
}

fn cluster(members: impl IntoIterator<Item = Member>) -> State {
    let mut state = State::from(virtax_cluster::proto::State::default());
    for member in members {
        let Ok(_) = state.put::<Members>(member);
    }
    state
}

/// NoRoom as the record answers it when every worker is full: no why.
fn full() -> Status {
    failure::refused(&model::NoRoom::default())
}

fn why(status: &Status) -> Option<String> {
    failure::detail_of::<model::NoRoom>(status).and_then(|no_room| no_room.why)
}

#[test]
fn every_worker_dead_or_the_only_one_draining_is_said() {
    for state in [
        cluster([
            worker("w1", Membership::Serving, Health::Dead),
            worker("w2", Membership::Serving, Health::Dead),
        ]),
        cluster([worker("w1", Membership::Draining, Health::Alive)]),
        cluster([]),
    ] {
        let refused = before(&state).expect_err("refused before anything is proposed");
        assert_eq!(refused.code(), Code::ResourceExhausted);
        assert_eq!(why(&refused).as_deref(), Some(NONE_TAKES));
        assert_eq!(why(&said(&state, full())).as_deref(), Some(NONE_TAKES));
    }
}

#[test]
fn a_full_cluster_is_answered_as_it_was() {
    let state = cluster([
        worker("w1", Membership::Serving, Health::Alive),
        worker("w2", Membership::Serving, Health::Dead),
    ]);
    assert!(
        before(&state).is_ok(),
        "a worker takes machines: the record decides"
    );
    let answered = said(&state, full());
    assert_eq!(why(&answered), None);
    assert_eq!(answered.message(), full().message());
}

#[test]
fn what_already_says_why_or_is_another_failure_is_left() {
    let state = cluster([worker("w1", Membership::Serving, Health::Dead)]);
    let told = failure::refused(&model::NoRoom {
        why: Some("worker-3 is full".to_owned()),
        lacks: Vec::new(),
    });
    assert_eq!(
        why(&said(&state, told)).as_deref(),
        Some("worker-3 is full")
    );
    let other = Status::not_found("no such machine");
    let left = said(&state, other);
    assert_eq!(left.code(), Code::NotFound);
    assert_eq!(left.message(), "no such machine");
}

const GIB: u64 = 1 << 30;

/// A worker of `cpus` processors and `total` bytes, `in_use` of them in use.
fn sized(name: &str, cpus: u32, total: u64, in_use: u64) -> Member {
    let mut member = worker(name, Membership::Serving, Health::Alive);
    member.cpus = Some(cpus);
    member.memory_total = Some(total);
    member.memory_in_use = Some(in_use);
    member
}

/// `state` with a running machine of `memory` bytes on `on`.
fn given(mut state: State, id: &str, on: &str, memory: u64) -> State {
    let mut placed = virtax_cluster::proto::Placed {
        id: id.to_owned(),
        on: Some(on.to_owned()),
        shape: Some(model::Shape {
            cpus: 1,
            memory,
            ..Default::default()
        }),
        ..Default::default()
    };
    placed.set_phase(model::Phase::Running);
    placed.set_wanted(model::Phase::Running);
    let Ok(_) = state.put::<virtax_cluster::state::Machines>(placed);
    state
}

fn asked(cpus: u32, more: u64) -> Asked<'static> {
    Asked {
        cpus,
        more,
        named: None,
        not: None,
        under: virtax_cluster::apply::Under::Nothing,
    }
}

/// Issue 2423, as reported: given 48.0 GiB, in use 3.4 GiB, total 31.4
/// GiB, overcommit 2.0 (the default), and a machine of 16 GiB.
#[test]
fn overcommit_refusing_says_what_was_given_and_the_most() {
    let total = 31 * GIB + 4 * GIB / 10;
    let state = cluster([sized("w1", 8, total, 3 * GIB + 4 * GIB / 10)]);
    let state = given(given(state, "m1", "w1", 32 * GIB), "m2", "w1", 16 * GIB);
    let why = why(&said_of(&state, full(), asked(2, 16 * GIB)));
    assert_eq!(
        why.as_deref(),
        Some(
            "every worker lacks memory it may still give: w1 has given 48.0 GiB of the 62.8 GiB \
             it may give (31.4 GiB times 2) and the machine needs 16.0 GiB"
        )
    );
}

/// Each worker with what it is short of; a named one alone.
#[test]
fn each_worker_says_what_it_is_short_of() {
    let state = cluster([
        sized("w1", 2, 64 * GIB, 0),
        sized("w2", 8, 8 * GIB, 6 * GIB),
    ]);
    let both = why(&said_of(&state, full(), asked(4, 4 * GIB)));
    assert_eq!(
        both.as_deref(),
        Some(
            "every worker lacks free memory or processors: w1 has 2 processors and the machine needs 4; \
             w2 has 2.0 GiB free of 8.0 GiB and the machine needs 4.0 GiB"
        )
    );
    let named = Asked {
        named: Some("w2"),
        ..asked(4, 4 * GIB)
    };
    assert_eq!(
        why(&said_of_named(&state, full(), named)).as_deref(),
        Some("w2 lacks free memory: w2 has 2.0 GiB free of 8.0 GiB and the machine needs 4.0 GiB")
    );
}

/// A worker short of nothing placement weighs here means something else
/// kept the machine off: nothing is said of room. A move is kept off its own
/// worker, which is not counted.
#[test]
fn a_worker_with_room_leaves_the_answer_as_it_was() {
    let state = cluster([sized("w1", 8, 64 * GIB, 0), sized("w2", 2, 64 * GIB, 0)]);
    assert_eq!(why(&said_of(&state, full(), asked(4, GIB))), None);
    let moving = Asked {
        not: Some("w1"),
        ..asked(4, GIB)
    };
    assert_eq!(
        why(&said_of(&state, full(), moving)).as_deref(),
        Some("every worker lacks processors: w2 has 2 processors and the machine needs 4")
    );
}
