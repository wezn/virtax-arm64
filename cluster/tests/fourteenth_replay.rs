//! One log at the thirteenth rules, then a raise to the fourteenth: applied by a
//! build of the thirteenth rules (0.1.25's) and by this one. Below the raise the
//! two must leave the same outcome and the same state after every change,
//! and at the raise the build of the thirteenth holds, as a node of it would.
//!
//! The log is a seed's log at the thirteenth rules (`generator::generated`),
//! kept as bytes, a change a line, in fourteenth-replay/seed-N.log, so that
//! the build of the thirteenth reads the very log this one made. What that build
//! came to on it is in fourteenth-replay/seed-N.rules-13, written by the
//! commit fourteenth-replay/written-by names (fourteenth-replay/make BASE).
//!
//! A change to the generator changes the log: it is written again by this
//! test with VIRTAX_WRITE_FOURTEENTH_REPLAY set (a change that reads as the
//! one kept keeps its bytes, as maps are written in no fixed order), and the chain of the thirteenth
//! again by `make`. A piece of the fourteenth rules that adds a field to a
//! change sets it here, as a newer node sets it below the fourteenth, and
//! clears it in `without_fourteenth_fields`.

#![allow(deprecated, reason = "tests build and read agreed states whole")]
#![allow(
    dead_code,
    reason = "the generator and the adapter are shared with same_state, which uses the rest of them"
)]

#[path = "same_state/adapter.rs"]
mod adapter;
#[path = "same_state/canonical.rs"]
mod canonical;
#[path = "same_state/generator.rs"]
mod generator;
#[path = "ninth_replay/run.rs"]
mod run;

use prost::Message;
use std::path::PathBuf;
use virtax_cluster::proto;
use virtax_cluster::proto::change::Change;
use virtax_machine::proto as model;

const SEEDS: [u64; 2] = [3, 6];
const STEPS: usize = 300;
const WRITE: &str = "VIRTAX_WRITE_FOURTEENTH_REPLAY";
/// The ingress node that leaves holding an address before the raise.
const GONE: &str = "ingress-gone";
/// The generator's ingress node that holds addresses from the start, as a
/// real log below the fourteenth rules may hold one, and joins and leaves at
/// random: at the raise of both seeds it is no member.
const NEVER_JOINED: &str = "i1";

fn here() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fourteenth-replay")
}

/// The fields of the fourteenth rules set in `change`, as a newer node sets
/// them below the fourteenth: none yet.
fn with_fourteenth_fields(change: proto::Change) -> proto::Change {
    change
}

/// `change` with the fields of the fourteenth cleared, as a node of the thirteenth
/// sends it.
fn without_fourteenth_fields(change: proto::Change) -> proto::Change {
    change
}

/// The seed's log with the fields of the fourteenth set, each node it names
/// then found alive and saying a build of the fourteenth, as a raise needs,
/// and where its raise to the fourteenth is: its last change. It carries no
/// verdicts: certificates are judged at the raise to the eleventh alone.
fn made(seed: u64) -> (Vec<proto::Change>, usize) {
    let mut log: Vec<proto::Change> = generator::generated(seed, STEPS, 13)
        .into_iter()
        .map(with_fourteenth_fields)
        .collect();
    let mut named: Vec<String> = Vec::new();
    for change in &log {
        let node = match &change.change {
            Some(Change::Join(join)) => &join.name,
            Some(Change::Built(built)) => &built.node,
            _ => continue,
        };
        if !named.contains(node) {
            named.push(node.clone());
        }
    }
    for node in named {
        log.push(proto::Change {
            change: Some(Change::Health(proto::FoundHealth {
                node: node.clone(),
                found: proto::Found::Alive as i32,
            })),
        });
        log.push(proto::Change {
            change: Some(Change::Built(proto::Built {
                node,
                build: String::from("build14"),
                applies: Some(proto::Applies { from: 5, to: 14 }),
                size: None,
                of_itself: false,
            })),
        });
    }
    // An ingress node that holds an address of a hosts range and leaves at
    // the thirteenth, holding it still: what the raise frees.
    log.push(proto::Change {
        change: Some(Change::Join(proto::JoinNode {
            name: String::from(GONE),
            at: String::from("10.0.0.99"),
            kind: proto::NodeKind::Ingress as i32,
            applies: Some(proto::Applies { from: 5, to: 13 }),
            has: None,
        })),
    });
    log.push(proto::Change {
        change: Some(Change::HoldAddresses(proto::HoldAddresses {
            node: String::from(GONE),
            held: vec![proto::RangeHeld {
                range: String::from("gone-web"),
                address: String::from("203.0.113.99"),
                r#use: proto::RangeUse::Hosts as i32,
                blocks: vec![String::from("203.0.113.99/32")],
                only: Vec::new(),
            }],
            dns: None,
        })),
    });
    log.push(proto::Change {
        change: Some(Change::Leave(proto::LeaveNode {
            node: String::from(GONE),
        })),
    });
    let raised = log.len();
    log.push(proto::Change {
        change: Some(Change::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to: 14,
            judged: Vec::new(),
        })),
    });
    (log, raised)
}

fn kept_log(seed: u64) -> Vec<Vec<u8>> {
    let path = here().join(format!("seed-{seed}.log"));
    std::fs::read_to_string(&path)
        .unwrap_or_else(|_| panic!("{} is there", path.display()))
        .lines()
        .map(run::unhex)
        .collect()
}

fn starts() -> String {
    SEEDS
        .iter()
        .map(|seed| format!("{seed} {}\n", run::hex(&generator::start(13, *seed))))
        .collect()
}

#[test]
fn the_kept_log_is_the_one_the_generator_makes() {
    let writing = std::env::var_os(WRITE).is_some();
    if writing {
        std::fs::write(here().join("starts"), starts()).expect("the starts are written");
    } else {
        assert_eq!(
            std::fs::read_to_string(here().join("starts")).expect("the starts are kept"),
            starts(),
            "the generator makes other starts than the ones kept: write them again with {WRITE} set"
        );
    }
    for seed in SEEDS {
        let (made, _) = made(seed);
        if writing {
            let kept = std::fs::read_to_string(here().join(format!("seed-{seed}.log")))
                .map(|kept| kept.lines().map(run::unhex).collect::<Vec<_>>())
                .unwrap_or_default();
            let unchanged = |at: usize, change: &proto::Change| {
                kept.get(at).filter(|bytes| {
                    proto::Change::decode(bytes.as_slice()).is_ok_and(|kept| kept == *change)
                })
            };
            let lines: String = made
                .iter()
                .enumerate()
                .map(|(at, change)| {
                    let bytes = unchanged(at, change)
                        .cloned()
                        .unwrap_or_else(|| change.encode_to_vec());
                    run::hex(&bytes) + "\n"
                })
                .collect();
            std::fs::write(here().join(format!("seed-{seed}.log")), lines)
                .expect("the log is written");
            continue;
        }
        let kept: Vec<proto::Change> = kept_log(seed)
            .iter()
            .map(|bytes| proto::Change::decode(bytes.as_slice()).expect("a kept change reads"))
            .collect();
        let at = made.iter().zip(&kept).position(|(made, kept)| made != kept);
        assert!(
            at.is_none() && made.len() == kept.len(),
            "seed {seed}: the generator makes another log than the one kept (change {at:?}): write it again with {WRITE} set, then the chain of the thirteenth with fourteenth-replay/make"
        );
    }
}

/// This build leaves the same outcome and state after every change below the
/// raise whether the fields of the fourteenth are set or cleared: below the
/// fourteenth it keeps nothing of them.
#[test]
fn below_the_raise_the_fields_of_the_fourteenth_change_nothing_this_build_leaves() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    for seed in SEEDS {
        let start = generator::start(13, seed);
        let (set, raised) = made(seed);
        let unset: Vec<Vec<u8>> = set[..raised]
            .iter()
            .cloned()
            .map(without_fourteenth_fields)
            .map(|change| change.encode_to_vec())
            .collect();
        let set: Vec<Vec<u8>> = set[..raised].iter().map(Message::encode_to_vec).collect();
        let with = run::run(&shape, &start, &set, |_, _, _| {});
        let without = run::run(&shape, &start, &unset, |_, _, _| {});
        if let Some(at) = (0..raised).find(|at| with.marks[*at] != without.marks[*at]) {
            panic!(
                "seed {seed}: change {at} leaves another state or outcome with the fields of the fourteenth set: {:?}",
                proto::Change::decode(set[at].as_slice()).expect("it reads")
            );
        }
    }
}

#[test]
fn below_the_raise_a_build_of_the_thirteenth_leaves_what_this_one_leaves_and_holds_at_the_raise() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    for seed in SEEDS {
        let (_, raised) = made(seed);
        let log = kept_log(seed);
        let mut raise = None;
        let fourteenth = run::run(
            &shape,
            &generator::start(13, seed),
            &log,
            |at, outcome, state| {
                if at == raised {
                    raise = Some((
                        matches!(outcome, virtax_cluster::apply::Outcome::Done(_)),
                        virtax_cluster::rules::fourteenth(state),
                    ));
                }
            },
        );
        assert_eq!(
            fourteenth.held, None,
            "seed {seed}: this build applies the fourteenth rules"
        );
        assert_eq!(
            raise,
            Some((true, true)),
            "seed {seed}: this build takes the raise with its verdicts, and is at the fourteenth rules"
        );
        let path = here().join(format!("seed-{seed}.rules-13"));
        let thirteenth = std::fs::read_to_string(&path)
            .unwrap_or_else(|_| panic!("{} is there", path.display()));
        let (marks, held): (Vec<&str>, Vec<&str>) = thirteenth
            .lines()
            .partition(|line| !line.starts_with("held at "));
        assert_eq!(
            held,
            [format!(
                "held at {raised}: a raise to rules 14, past the rules 13 this build applies"
            )],
            "seed {seed}: the build of the thirteenth holds at the raise and nowhere else"
        );
        assert_eq!(marks.len(), raised, "seed {seed}");
        if let Some(at) = (0..raised).find(|at| fourteenth.marks[*at] != marks[*at]) {
            panic!(
                "seed {seed}: change {at} of {raised} before the raise leaves another state or outcome than the build of the thirteenth left ({} here, {} there): {:?}",
                fourteenth.marks[at],
                marks[at],
                proto::Change::decode(log[at].as_slice()).expect("it reads")
            );
        }
    }
}

/// At the fourteenth no worker leaves a disk nobody's: over the generator's
/// log at the fourteenth, every worker that leaves held no disk, or was dead
/// and holds each it held still, said lost by it; and every worker drained
/// holds no disk it has not let go, unless it is dead.
#[test]
fn at_the_fourteenth_no_worker_leaves_a_disk_nobody_s() {
    use virtax_cluster::state::{Members, Volumes};
    let (mut left, mut left_holding) = (0, 0);
    for seed in SEEDS {
        let mut state = adapter::hold_whole(&generator::start(14, seed));
        for change in generator::generated(seed, STEPS, 14) {
            let leaving = match &change.change {
                Some(Change::Leave(leave)) => Some(leave.node.clone()),
                _ => None,
            };
            let held_before: Vec<String> = leaving
                .as_ref()
                .map(|node| {
                    state
                        .table::<Volumes>()
                        .in_order()
                        .filter(|volume| volume.held.as_deref() == Some(node.as_str()))
                        .map(|volume| volume.name.clone())
                        .collect()
                })
                .unwrap_or_default();
            let dead = leaving.as_ref().is_some_and(|node| {
                state
                    .table::<Members>()
                    .get(node)
                    .is_some_and(|member| member.health() == proto::Health::Dead)
            });
            adapter::apply(&mut state, change);
            if let Some(node) = leaving
                && state.table::<Members>().get(&node).is_none()
            {
                left += 1;
                if !held_before.is_empty() {
                    left_holding += 1;
                    assert!(
                        dead,
                        "seed {seed}: {node} left alive holding {held_before:?}"
                    );
                    for name in &held_before {
                        let volume = state
                            .table::<Volumes>()
                            .get(name)
                            .expect("the volume is there");
                        assert_eq!(volume.held.as_deref(), Some(node.as_str()), "seed {seed}");
                        assert_eq!(volume.lost.as_deref(), Some(node.as_str()), "seed {seed}");
                    }
                }
            }
            for member in state.table::<Members>().in_order() {
                if member.membership() != proto::Membership::Drained
                    || member.health() == proto::Health::Dead
                {
                    continue;
                }
                let Some(name) = virtax_cluster::state::member_name(member) else {
                    continue;
                };
                let holding: Vec<&str> = state
                    .table::<Volumes>()
                    .in_order()
                    .filter(|volume| volume.held.as_deref() == Some(name))
                    .map(|volume| volume.name.as_str())
                    .collect();
                assert!(
                    holding.is_empty(),
                    "seed {seed}: {name} is drained and holds {holding:?}"
                );
            }
        }
    }
    eprintln!("workers that left: {left}, of them holding disks: {left_holding}");
    assert!(left > 0, "the generator makes workers leave");
    assert!(
        left_holding > 0,
        "the generator makes a dead worker leave holding a disk"
    );
}

/// At the fourteenth the end of one certificate's proving over DNS leaves
/// every value another certificate keeps: over the generator's log at the
/// fourteenth, after every change each value a certificate keeps of its
/// proving is in the cluster's TXT record under its name, and a record of
/// the proofs of two certificates under one name goes with the last.
#[test]
fn at_the_fourteenth_the_end_of_one_proving_leaves_the_others_values() {
    use virtax_cluster::state::{Certificates, Zones};
    let mut beside = 0;
    for seed in SEEDS {
        let mut state = adapter::hold_whole(&generator::start(14, seed));
        for change in generator::generated(seed, STEPS, 14) {
            let ending = match &change.change {
                Some(Change::Proved(proved)) => Some(proved.certificate.clone()),
                Some(Change::RemoveCertificate(removed)) => Some(removed.certificate.clone()),
                _ => None,
            };
            let others_keep = ending.as_ref().is_some_and(|ending| {
                state.table::<Certificates>().in_order().any(|kept| {
                    !kept.proofs.is_empty()
                        && kept.certificate.as_ref().is_some_and(|it| &it.id != ending)
                })
            });
            adapter::apply(&mut state, change);
            if others_keep {
                beside += 1;
            }
            let records: Vec<(String, String)> = state
                .table::<Zones>()
                .in_order()
                .flat_map(|zone| zone.records.iter())
                .filter(|record| record.kind() == proto::RecordKind::Txt)
                .flat_map(|record| {
                    record
                        .values
                        .iter()
                        .map(|value| (record.name.clone(), value.clone()))
                })
                .collect();
            for kept in state.table::<Certificates>().in_order() {
                for proof in &kept.proofs {
                    assert!(
                        records.contains(&(proof.name.clone(), proof.value.clone())),
                        "seed {seed}: {:?} keeps {proof:?}, which is not in its record",
                        kept.certificate.as_ref().map(|it| &it.id)
                    );
                }
            }
        }
        assert!(
            state
                .table::<Zones>()
                .get(&String::from("zone-proofs"))
                .is_some_and(|zone| zone
                    .records
                    .iter()
                    .all(|record| record.kind() != proto::RecordKind::Txt)),
            "seed {seed}: the record goes with the last proving"
        );
    }
    assert!(
        beside > 0,
        "the generator ends a proving while another certificate's is in place"
    );
}

/// The fourteenth raise's step, on the kept log: it changes the rules, frees
/// every address held by a node that is neither a member nor a known
/// control node, takes such a node's DNS listener, and makes the zones, the
/// hosts' records and the gateways on those addresses again; every other
/// field of the state is as it was.
#[test]
fn at_the_raise_only_the_addresses_held_by_no_member_are_freed() {
    use prost_reflect::{DynamicMessage, ReflectMessage};
    use virtax_cluster::state::{ControlBuilds, Members, Ranges};
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    let state_kind = pool
        .get_message_by_name("virtax.cluster.State")
        .expect("the state's descriptor");
    let may_differ = ["rules", "ranges", "hosts", "zones", "gateways", "listeners"];
    let held_pairs = |state: &adapter::Held| -> Vec<(String, String)> {
        let mut pairs: Vec<(String, String)> = state
            .table::<Ranges>()
            .in_order()
            .flat_map(|range| range.held.iter())
            .map(|held| (held.address.clone(), held.by.clone()))
            .collect();
        pairs.sort();
        pairs
    };
    for seed in SEEDS {
        let (_, raised) = made(seed);
        let log = kept_log(seed);
        let (mut before, mut after) = (None, None);
        run::run(&shape, &generator::start(13, seed), &log, |at, _, state| {
            let whole = canonical::canonical(&shape, &adapter::whole(state));
            if at + 1 == raised {
                let known: Vec<String> = state
                    .table::<Members>()
                    .in_order()
                    .filter_map(|member| {
                        virtax_cluster::state::member_name(member).map(String::from)
                    })
                    .chain(
                        state
                            .table::<ControlBuilds>()
                            .in_order()
                            .map(|built| built.node.clone()),
                    )
                    .collect();
                let kept: Vec<(String, String)> = held_pairs(state)
                    .into_iter()
                    .filter(|(_, by)| known.contains(by))
                    .collect();
                let freed = held_pairs(state).len() - kept.len();
                assert!(
                    held_pairs(state)
                        .iter()
                        .any(|(_, by)| by == NEVER_JOINED && !known.contains(by)),
                    "seed {seed}: the generator's {NEVER_JOINED}, no member, holds an address before the raise"
                );
                before = Some((whole, kept, freed));
            } else if at == raised {
                let listening: Vec<String> = state
                    .table::<virtax_cluster::state::Listeners>()
                    .in_order()
                    .map(|listener| listener.node.clone())
                    .filter(|node| {
                        state.table::<Members>().get(node).is_none()
                            && state.table::<ControlBuilds>().get(node).is_none()
                    })
                    .collect();
                assert!(
                    listening.is_empty(),
                    "seed {seed}: no node that is no member answers DNS after the raise: {listening:?}"
                );
                after = Some((whole, held_pairs(state)));
            }
        });
        let (before, kept, freed) = before.expect("before the raise");
        let (after, held_after) = after.expect("after it");
        assert!(
            freed > 0,
            "seed {seed}: the log has a node that left holding an address"
        );
        assert_eq!(
            held_after, kept,
            "seed {seed}: what is held after the raise"
        );
        assert!(
            held_after
                .iter()
                .all(|(_, by)| by != GONE && by != NEVER_JOINED),
            "seed {seed}: what the node that left and the one that is no member held is freed"
        );
        let before = DynamicMessage::decode(state_kind.clone(), before.as_slice()).expect("reads");
        let after = DynamicMessage::decode(state_kind.clone(), after.as_slice()).expect("reads");
        let changed: Vec<String> = before
            .descriptor()
            .fields()
            .filter(|field| before.get_field(field) != after.get_field(field))
            .map(|field| field.name().to_owned())
            .collect();
        assert!(
            changed
                .iter()
                .all(|name| may_differ.contains(&name.as_str())),
            "seed {seed}: the raise changed {changed:?}"
        );
        eprintln!("seed {seed}: {freed} freed; fields the raise changed: {changed:?}");
    }
}
