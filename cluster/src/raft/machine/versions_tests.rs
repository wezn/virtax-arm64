//! Readers holding versions of the state against the one writer, compared
//! with the same changes applied on one thread. The writer here hands each
//! version over with the test's own `Shared::hand`, the same replace of the
//! shared version that the machine's `publish` and `hand_over` make; what is
//! the machine's alone (the position it names, its spares and the batches a
//! spare lacks) is held by `copies_tests`, `agreed_tests` and
//! `answered_tests`.

use std::sync::Arc;

use super::Shared;
use crate::apply::apply_to;
use crate::proto;
use crate::state::State;

/// A place of the pool and a layer it could be held for: few of each, so
/// that places are granted, given back and granted again.
fn place(n: u64) -> (proto::Segment, proto::StoredLayerName) {
    let at = ((n * 31) % 53) << 26;
    let layer = proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::Disk(format!(
            "d{}-live",
            n % 7
        ))),
    };
    let segment = proto::Segment {
        on: format!("storage-{}", n % 2),
        at,
        r#use: None,
    };
    (segment, layer)
}

fn change(n: u64) -> proto::Change {
    let issuer = format!("i{}", (n * 7919) % 97);
    let reported = |reported| {
        proto::change::Change::Reported(proto::Reported {
            reported: Some(reported),
            ..Default::default()
        })
    };
    proto::Change {
        change: Some(match n % 5 {
            0 => proto::change::Change::Join(proto::JoinNode {
                name: format!("w{n}"),
                at: format!("10.0.{}.{}", n / 200, n % 200),
                kind: proto::NodeKind::Worker as i32,
                applies: Some(crate::APPLIES),
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            }),
            2 => {
                let (segment, layer) = place(n);
                reported(proto::reported::Reported::Granted(
                    proto::reported::Granted {
                        runs: Vec::new(),
                        granted: Some(segment),
                        to: Some(layer),
                        by: String::from("w0"),
                        also: Vec::new(),
                    },
                ))
            }
            3 => {
                let (segment, layer) = place(n.saturating_sub(5));
                reported(proto::reported::Reported::GivenBack(
                    proto::reported::GivenBack {
                        runs: Vec::new(),
                        node: String::from("w0"),
                        layer: Some(layer),
                        segments: vec![proto::SegmentAt {
                            on: segment.on,
                            at: segment.at,
                        }],
                    },
                ))
            }
            _ => proto::change::Change::AcmeAccount(proto::AcmeAccount {
                issuer,
                directory: format!("https://x.example/{}", n % 3),
                credentials: n.to_le_bytes().to_vec(),
            }),
        }),
    }
}

/// Readers holding versions while the writer applies `stop_after` of the
/// changes and stops: each must see every version whole as one thread made
/// it, never see a held one change, and see the writer's LAST version before
/// it stops reading, however soon after its last hand-over the writer stops.
fn readers_against_the_writer(stop_after: u64) {
    let start = proto::State {
        rules: 5,
        ..Default::default()
    };
    let mut model = vec![State::from(start.clone()).encode()];
    let mut alone = State::from(start.clone());
    for n in 0..stop_after {
        let _ = apply_to(&mut alone, change(n));
        model.push(alone.encode());
    }
    let model = Arc::new(model);
    let last = stop_after as usize;
    let shared = Arc::new(Shared::holding(start.clone()));
    shared.hand(0, start);
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (shared, model) = (Arc::clone(&shared), Arc::clone(&model));
            std::thread::spawn(move || {
                let mut held = Vec::new();
                let mut seen = 0usize;
                let since = std::time::Instant::now();
                loop {
                    let current = shared.current();
                    let at = current.at.0 as usize;
                    assert_eq!(
                        current.state.encode(),
                        model[at],
                        "the version at {at} is what one thread made"
                    );
                    if seen.is_multiple_of(50) {
                        held.push((at, Arc::clone(&current.state)));
                    }
                    seen += 1;
                    if at == last {
                        break;
                    }
                    assert!(
                        since.elapsed() < std::time::Duration::from_secs(30),
                        "the writer's last version, {last}, was never seen: the reader stopped at {at}"
                    );
                }
                for (at, state) in held {
                    assert_eq!(state.encode(), model[at], "a version held at {at} never changed");
                }
                seen
            })
        })
        .collect();
    let mut state = State::decode(&model[0]).expect("the start");
    for n in 0..stop_after {
        let _ = apply_to(&mut state, change(n));
        shared.hand(n + 1, state.clone());
    }
    drop(state);
    let seen: usize = readers
        .into_iter()
        .map(|reader| {
            reader
                .join()
                .expect("a reader saw only whole versions, and the last")
        })
        .sum();
    assert!(seen > 0, "the readers read");
}

#[test]
fn readers_see_each_version_whole_as_one_thread_made_it_and_never_changing() {
    readers_against_the_writer(1_500);
}

#[test]
fn readers_see_the_last_version_of_a_writer_that_stops_at_any_instant() {
    let mut dice = 0x5eed_u64;
    for _ in 0..40 {
        dice ^= dice << 13;
        dice ^= dice >> 7;
        dice ^= dice << 17;
        readers_against_the_writer(dice % 200);
    }
}
