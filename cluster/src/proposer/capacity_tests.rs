use super::*;
use crate::state::State;

const GIB: u64 = 1 << 30;

fn usage(in_use: Option<u64>) -> crate::proto::Usage {
    crate::proto::Usage {
        cpus: 64,
        memory_total: 512 * GIB,
        memory_in_use: in_use,
        ..Default::default()
    }
}

fn member(in_use: Option<u64>) -> crate::proto::Member {
    crate::proto::Member {
        cpus: Some(64),
        memory_total: Some(512 * GIB),
        memory_in_use: in_use,
        ..Default::default()
    }
}

#[test]
fn memory_in_use_is_recorded_only_when_it_moves_by_more_than_a_little() {
    assert!(
        capacity_told(
            &member(None),
            None,
            &Default::default(),
            "w",
            &usage(Some(GIB))
        )
        .is_some(),
        "first said"
    );
    let little = 512 * GIB / 100;
    assert!(
        capacity_told(
            &member(Some(100 * GIB)),
            None,
            &Default::default(),
            "w",
            &usage(Some(100 * GIB + little))
        )
        .is_none()
    );
    let told = capacity_told(
        &member(Some(100 * GIB)),
        None,
        &Default::default(),
        "w",
        &usage(Some(100 * GIB + little + 1)),
    )
    .unwrap();
    assert_eq!(told.memory_in_use, Some(100 * GIB + little + 1));
    assert!(
        capacity_told(
            &member(Some(GIB)),
            None,
            &Default::default(),
            "w",
            &usage(None)
        )
        .is_none(),
        "nothing said"
    );
    let small = crate::proto::Member {
        memory_total: Some(16 * GIB),
        memory_in_use: Some(GIB),
        ..member(None)
    };
    let small_usage = crate::proto::Usage {
        memory_total: 16 * GIB,
        memory_in_use: Some(2 * GIB),
        ..usage(None)
    };
    assert!(
        capacity_told(&small, None, &Default::default(), "w", &small_usage).is_some(),
        "a fiftieth of 16 GiB, past which 1 GiB is"
    );
}

#[test]
fn a_worker_s_ratio_is_recorded_when_it_says_another() {
    let four = crate::proto::Overcommit {
        most: Some(crate::proto::overcommit::Most::Times(4.0)),
    };
    let told = crate::proto::Usage {
        overcommit: Some(four),
        ..usage(None)
    };
    let recorded = capacity_told(&member(None), None, &Default::default(), "w", &told).unwrap();
    assert_eq!(recorded.overcommit, Some(four));
    let same = crate::proto::Member {
        overcommit: Some(four),
        ..member(None)
    };
    assert!(capacity_told(&same, None, &Default::default(), "w", &told).is_none());
}

#[test]
fn memory_reclaimable_is_recorded_together_with_memory_in_use() {
    let little = 512 * GIB / 100;
    let recorded = crate::proto::Member {
        memory_reclaimable: Some(50 * GIB),
        ..member(Some(100 * GIB))
    };
    let told = |in_use: u64, reclaimable: u64| crate::proto::Usage {
        memory_reclaimable: Some(reclaimable),
        ..usage(Some(in_use))
    };
    assert!(
        capacity_told(
            &recorded,
            None,
            &Default::default(),
            "w",
            &told(100 * GIB, 50 * GIB + little)
        )
        .is_none()
    );
    let moved = capacity_told(
        &recorded,
        None,
        &Default::default(),
        "w",
        &told(100 * GIB + 1, 50 * GIB + little + 1),
    )
    .unwrap();
    assert_eq!(
        moved.memory_in_use,
        Some(100 * GIB + 1),
        "both are recorded"
    );
    assert_eq!(moved.memory_reclaimable, Some(50 * GIB + little + 1));
    let first = capacity_told(
        &member(Some(100 * GIB)),
        None,
        &Default::default(),
        "w",
        &told(100 * GIB, 7 * GIB),
    )
    .unwrap();
    assert_eq!(first.memory_reclaimable, Some(7 * GIB), "first said");
}

#[test]
fn a_worker_s_stretches_of_the_pool_are_recorded_when_they_change() {
    let stretch = crate::proto::PoolStretch {
        pool: String::from("pool-a"),
        from: 0,
        to: 1 << 40,
    };
    let told = crate::proto::Usage {
        pool: vec![stretch.clone()],
        segment: 64 << 20,
        ..usage(None)
    };
    let recorded = capacity_told(&member(None), None, &Default::default(), "w", &told).unwrap();
    assert_eq!((recorded.pool.len(), recorded.segment), (1, 64 << 20));
    let kept = crate::proto::WorkerPool {
        stretches: vec![stretch],
        segment: 64 << 20,
    };
    assert!(capacity_told(&member(None), Some(&kept), &Default::default(), "w", &told).is_none());
}

#[test]
fn memory_put_away_and_its_room_are_recorded_together_when_either_moves() {
    let recorded = crate::proto::Member {
        memory_put_away: Some(10 * GIB),
        put_away_room: Some(100 * GIB),
        ..member(Some(GIB))
    };
    let told = |away: u64, room: u64| crate::proto::Usage {
        memory_put_away: Some(away),
        put_away_room: Some(room),
        ..usage(Some(GIB))
    };
    assert!(
        capacity_told(
            &recorded,
            None,
            &Default::default(),
            "w",
            &told(10 * GIB, 100 * GIB)
        )
        .is_none()
    );
    let moved = capacity_told(
        &recorded,
        None,
        &Default::default(),
        "w",
        &told(10 * GIB, 90 * GIB),
    )
    .unwrap();
    assert_eq!(
        (moved.memory_put_away, moved.put_away_room),
        (Some(10 * GIB), Some(90 * GIB))
    );
    let first = capacity_told(
        &member(Some(GIB)),
        None,
        &Default::default(),
        "w",
        &told(0, 200 * GIB),
    )
    .unwrap();
    assert_eq!(
        (first.memory_put_away, first.put_away_room),
        (Some(0), Some(200 * GIB)),
        "first said"
    );
}

#[test]
fn a_worker_s_own_disk_is_recorded_when_first_said_and_when_it_moves_by_more_than_a_little() {
    let told = |member: &crate::proto::Member, used: u64| {
        capacity_told(
            member,
            None,
            &Default::default(),
            "w",
            &crate::proto::Usage {
                disk: Some(1000 * GIB),
                disk_used: Some(used),
                disk_unpushed: Some(used / 2),
                disk_cached: Some(used / 4),
                ..usage(None)
            },
        )
    };
    let first = told(&member(None), 100 * GIB).expect("first said");
    assert_eq!(
        (
            first.disk,
            first.disk_used,
            first.disk_unpushed,
            first.disk_cached
        ),
        (
            Some(1000 * GIB),
            Some(100 * GIB),
            Some(50 * GIB),
            Some(25 * GIB)
        )
    );
    let mut state = State::default();
    let joined = crate::apply::apply_to(
        &mut state,
        crate::proto::Change {
            change: Some(crate::proto::change::Change::Join(crate::proto::JoinNode {
                name: String::from("w"),
                at: String::from("10.0.0.1"),
                kind: crate::proto::NodeKind::Worker as i32,
                applies: None,
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            })),
        },
    );
    assert!(matches!(joined, crate::apply::Outcome::Done(_)));
    let applied = crate::apply::apply_to(
        &mut state,
        crate::proto::Change {
            change: Some(crate::proto::change::Change::Capacity(first)),
        },
    );
    assert!(matches!(applied, crate::apply::Outcome::Done(_)));
    let recorded = crate::state::members::member_at(&state, 0).clone();
    assert_eq!(recorded.disk_used, Some(100 * GIB));
    assert_eq!(recorded.disk_cached, Some(25 * GIB));
    assert!(
        told(&recorded, 100 * GIB + 512 * (1 << 20)).is_none(),
        "half a GiB of a hundred is not told"
    );
    assert_eq!(
        told(&recorded, 102 * GIB).and_then(|capacity| capacity.disk_used),
        Some(102 * GIB),
        "two GiB of a hundred is, however large the disk"
    );
}

fn joined_worker() -> State {
    let mut state = State::default();
    let joined = crate::apply::apply_to(
        &mut state,
        crate::proto::Change {
            change: Some(crate::proto::change::Change::Join(crate::proto::JoinNode {
                name: String::from("w"),
                at: String::from("10.0.0.1"),
                kind: crate::proto::NodeKind::Worker as i32,
                applies: None,
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            })),
        },
    );
    assert!(matches!(joined, crate::apply::Outcome::Done(_)));
    state
}

fn record(state: &mut State, usage: &crate::proto::Usage) -> bool {
    let member = crate::state::members::member_at(state, 0).clone();
    let Some(capacity) = capacity_told(&member, None, &Default::default(), "w", usage) else {
        return false;
    };
    let applied = crate::apply::apply_to(
        state,
        crate::proto::Change {
            change: Some(crate::proto::change::Change::Capacity(capacity)),
        },
    );
    assert!(matches!(applied, crate::apply::Outcome::Done(_)));
    true
}

#[test]
fn memory_put_away_is_recorded_on_its_own_scale_and_cleared_when_no_longer_told() {
    let mut state = joined_worker();
    let large = |away: Option<u64>, room: Option<u64>| crate::proto::Usage {
        cpus: 64,
        memory_total: 755 * GIB,
        memory_put_away: away,
        put_away_room: room,
        ..Default::default()
    };
    assert!(record(&mut state, &large(Some(0), Some(12 * GIB))));
    let mib = 1 << 20;
    assert!(
        record(
            &mut state,
            &large(Some(6687 * mib), Some(12 * GIB - 6687 * mib))
        ),
        "6.53 GiB put away on a 755 GiB worker is told: from nothing it always is"
    );
    assert_eq!(
        crate::state::members::member_at(&state, 0).memory_put_away,
        Some(6687 * mib)
    );
    assert!(
        !record(
            &mut state,
            &large(Some(6700 * mib), Some(12 * GIB - 6700 * mib))
        ),
        "13 MiB more is not"
    );
    assert!(
        record(
            &mut state,
            &large(Some(6800 * mib), Some(12 * GIB - 6800 * mib))
        ),
        "a hundred MiB more is: more than 64 MiB and a hundredth of it"
    );
    assert!(record(&mut state, &large(None, None)));
    assert_eq!(
        (
            crate::state::members::member_at(&state, 0).memory_put_away,
            crate::state::members::member_at(&state, 0).put_away_room
        ),
        (None, None),
        "a worker that no longer tells it has it cleared"
    );
    assert!(!record(&mut state, &large(None, None)));
}

#[test]
fn a_small_figure_of_a_large_disk_is_recorded_on_its_own_scale_and_cleared_when_no_longer_told() {
    let mut state = joined_worker();
    let disk = |unpushed: u64| crate::proto::Usage {
        cpus: 64,
        memory_total: 512 * GIB,
        disk: Some(7 * 1024 * GIB),
        disk_used: Some(3 * 1024 * GIB),
        disk_unpushed: Some(unpushed),
        disk_cached: Some(2 * 1024 * GIB),
        ..Default::default()
    };
    assert!(record(&mut state, &disk(2 * GIB)));
    assert!(
        record(&mut state, &disk(3 * GIB)),
        "a GiB more not in the pool yet is told on a 7 TiB disk"
    );
    assert_eq!(
        crate::state::members::member_at(&state, 0).disk_unpushed,
        Some(3 * GIB)
    );
    assert!(record(&mut state, &disk(0)), "down to nothing always is");
    assert_eq!(
        crate::state::members::member_at(&state, 0).disk_unpushed,
        Some(0)
    );
    assert!(record(
        &mut state,
        &crate::proto::Usage {
            cpus: 64,
            memory_total: 512 * GIB,
            ..Default::default()
        }
    ));
    let member = crate::state::members::member_at(&state, 0);
    assert_eq!(
        (
            member.disk,
            member.disk_used,
            member.disk_unpushed,
            member.disk_cached
        ),
        (None, None, None, None),
        "a worker that no longer tells its disk has it cleared"
    );
}

/// What a worker that puts memory away lets its machines hold is told from
/// the fourteenth rules, when it moved, and never below them, where the
/// record could not keep it and would be told it at every report.
#[test]
fn what_a_worker_lets_its_machines_hold_is_told_from_the_fourteenth_rules_when_it_moves() {
    let said = crate::proto::Usage {
        memory_kept: Some(100 * GIB),
        ..usage(None)
    };
    let told = |member: &crate::proto::Member, fourteenth| {
        capacity_told_at(member, None, &Default::default(), "w", &said, fourteenth)
            .and_then(|capacity| capacity.memory_kept)
    };
    assert_eq!(told(&member(None), false), None, "below the fourteenth");
    assert_eq!(told(&member(None), true), Some(100 * GIB), "from it");
    let kept = crate::proto::Member {
        memory_kept: Some(100 * GIB),
        ..member(None)
    };
    assert_eq!(told(&kept, true), None, "once recorded, not again");
}

/// Whether a worker of `total` bytes whose memory in use moved by `by`
/// from 1 GiB has it recorded again.
fn recorded_after(total: u64, by: u64) -> bool {
    let member = crate::proto::Member {
        memory_total: Some(total),
        memory_in_use: Some(GIB),
        ..member(None)
    };
    let usage = crate::proto::Usage {
        memory_total: total,
        memory_in_use: Some(GIB + by),
        ..usage(None)
    };
    capacity_told(&member, None, &Default::default(), "w", &usage).is_some()
}

/// A worker's memory in use is recorded again once it moves by a fiftieth
/// of the worker's memory, at least 64 MiB and at most 1 GiB; on a worker
/// of more than 100 GiB, by a hundredth.
#[test]
fn memory_in_use_is_recorded_once_it_moves_by_a_fiftieth_of_the_worker_s_memory() {
    const MIB: u64 = 1 << 20;
    // 1 GiB: a fiftieth is under 64 MiB, so 64 MiB.
    assert!(!recorded_after(GIB, 64 * MIB));
    assert!(recorded_after(GIB, 64 * MIB + 1));
    // 4 GiB: a fiftieth, some 82 MiB.
    assert!(!recorded_after(4 * GIB, 4 * GIB / 50));
    assert!(recorded_after(4 * GIB, 100 * MIB));
    // 64 GiB: a fiftieth is past 1 GiB, so 1 GiB.
    assert!(!recorded_after(64 * GIB, GIB));
    assert!(recorded_after(64 * GIB, GIB + 1));
    // 512 GiB: a hundredth, as before.
    assert!(!recorded_after(512 * GIB, 512 * GIB / 100));
    assert!(recorded_after(512 * GIB, 512 * GIB / 100 + 1));
}
