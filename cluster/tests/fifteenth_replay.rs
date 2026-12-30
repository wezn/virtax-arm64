//! One log at the fourteenth rules, then a raise to the fifteenth: applied by
//! a build of the fourteenth rules (0.1.26's) and by this one. Below the raise
//! the two must leave the same outcome and the same state after every change,
//! and at the raise the build of the fourteenth holds, as a node of it would.
//!
//! The log is a seed's log at the fourteenth rules (`generator::generated`),
//! kept as bytes, a change a line, in fifteenth-replay/seed-N.log, so that
//! the build of the fourteenth reads the very log this one made. What that
//! build came to on it is in fifteenth-replay/seed-N.rules-14, written by the
//! commit fifteenth-replay/written-by names (fifteenth-replay/make BASE).
//!
//! A change to the generator changes the log: it is written again by this
//! test with VIRTAX_WRITE_FIFTEENTH_REPLAY set (a change that reads as the
//! one kept keeps its bytes, as maps are written in no fixed order), and the
//! chain of the fourteenth again by `make`. A piece of the fifteenth rules
//! that adds a field to a change sets it here, as a newer node sets it below
//! the fifteenth, and clears it in `without_fifteenth_fields`.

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
const WRITE: &str = "VIRTAX_WRITE_FIFTEENTH_REPLAY";
/// The generator's control nodes: what the raise names as its leader's
/// configuration.
const CONTROLS: [&str; 2] = ["ctl-0", "ctl-1"];
/// The ingress node whose build is agreed after it left, at the fourteenth:
/// the record keeps it as a control node's, and the raise forgets it.
const LEFT: &str = "ingress-left";

fn here() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fifteenth-replay")
}

/// The fields of the fifteenth rules set in `change`, as a newer node sets
/// them below the fifteenth: a control node's own build is told as its own
/// (`of_itself`). The raise's control nodes are set on the raise itself.
fn with_fifteenth_fields(mut change: proto::Change) -> proto::Change {
    if let Some(Change::Built(built)) = &mut change.change {
        built.of_itself = CONTROLS.contains(&built.node.as_str());
    }
    change
}

/// `change` with the fields of the fifteenth cleared, as a node of the
/// fourteenth sends it.
fn without_fifteenth_fields(mut change: proto::Change) -> proto::Change {
    if let Some(Change::Built(built)) = &mut change.change {
        built.of_itself = false;
    }
    change
}

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

/// The seed's log with the fields of the fifteenth set, each node it names
/// then found alive and saying a build of the fifteenth, as a raise needs; a
/// member's build agreed after it left, as when its report and its leave
/// cross; and where its raise to the fifteenth is: its last change, naming
/// the generator's control nodes.
fn made(seed: u64) -> (Vec<proto::Change>, usize) {
    let mut log: Vec<proto::Change> = generator::generated(seed, STEPS, 14)
        .into_iter()
        .map(with_fifteenth_fields)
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
        log.push(change(Change::Health(proto::FoundHealth {
            node: node.clone(),
            found: proto::Found::Alive as i32,
        })));
        log.push(with_fifteenth_fields(change(Change::Built(proto::Built {
            node,
            build: String::from("build15"),
            applies: Some(proto::Applies { from: 5, to: 15 }),
            size: None,
            of_itself: false,
        }))));
    }
    log.push(change(Change::Join(proto::JoinNode {
        name: String::from(LEFT),
        at: String::from("10.0.0.98"),
        kind: proto::NodeKind::Ingress as i32,
        applies: Some(proto::Applies { from: 5, to: 14 }),
        has: None,
    })));
    log.push(change(Change::Leave(proto::LeaveNode {
        node: String::from(LEFT),
    })));
    log.push(change(Change::Built(proto::Built {
        node: String::from(LEFT),
        build: String::from("build14"),
        applies: Some(proto::Applies { from: 5, to: 14 }),
        size: None,
        of_itself: false,
    })));
    let raised = log.len();
    log.push(change(Change::RaiseRules(proto::RaiseRules {
        to: 15,
        judged: Vec::new(),
        controls: CONTROLS.iter().map(|name| String::from(*name)).collect(),
    })));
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
        .map(|seed| format!("{seed} {}\n", run::hex(&generator::start(14, *seed))))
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
            "seed {seed}: the generator makes another log than the one kept (change {at:?}): write it again with {WRITE} set, then the chain of the fourteenth with fifteenth-replay/make"
        );
    }
}

/// This build leaves the same outcome and state after every change below the
/// raise whether the fields of the fifteenth are set or cleared: below the
/// fifteenth it keeps nothing of them.
#[test]
fn below_the_raise_the_fields_of_the_fifteenth_change_nothing_this_build_leaves() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    for seed in SEEDS {
        let start = generator::start(14, seed);
        let (set, raised) = made(seed);
        let unset: Vec<Vec<u8>> = set[..raised]
            .iter()
            .cloned()
            .map(without_fifteenth_fields)
            .map(|change| change.encode_to_vec())
            .collect();
        let set: Vec<Vec<u8>> = set[..raised].iter().map(Message::encode_to_vec).collect();
        let told = set
            .iter()
            .zip(&unset)
            .filter(|(set, unset)| set != unset)
            .count();
        assert!(
            told > 0,
            "seed {seed}: some control node tells its own build below the raise"
        );
        eprintln!("seed {seed}: {told} changes carry the fields of the fifteenth");
        let with = run::run(&shape, &start, &set, |_, _, _| {});
        let without = run::run(&shape, &start, &unset, |_, _, _| {});
        if let Some(at) = (0..raised).find(|at| with.marks[*at] != without.marks[*at]) {
            panic!(
                "seed {seed}: change {at} leaves another state or outcome with the fields of the fifteenth set: {:?}",
                proto::Change::decode(set[at].as_slice()).expect("it reads")
            );
        }
    }
}

#[test]
fn below_the_raise_a_build_of_the_fourteenth_leaves_what_this_one_leaves_and_holds_at_the_raise() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    for seed in SEEDS {
        let (_, raised) = made(seed);
        let log = kept_log(seed);
        let mut raise = None;
        let fifteenth = run::run(
            &shape,
            &generator::start(14, seed),
            &log,
            |at, outcome, state| {
                if at == raised {
                    raise = Some((
                        matches!(outcome, virtax_cluster::apply::Outcome::Done(_)),
                        virtax_cluster::rules::fifteenth(state),
                    ));
                }
            },
        );
        assert_eq!(
            fifteenth.held, None,
            "seed {seed}: this build applies the fifteenth rules"
        );
        assert_eq!(
            raise,
            Some((true, true)),
            "seed {seed}: this build takes the raise, past the build left behind, and is at the fifteenth rules"
        );
        let path = here().join(format!("seed-{seed}.rules-14"));
        let fourteenth = std::fs::read_to_string(&path)
            .unwrap_or_else(|_| panic!("{} is there", path.display()));
        let (marks, held): (Vec<&str>, Vec<&str>) = fourteenth
            .lines()
            .partition(|line| !line.starts_with("held at "));
        assert_eq!(
            held,
            [format!(
                "held at {raised}: a raise to rules 15, past the rules 14 this build applies"
            )],
            "seed {seed}: the build of the fourteenth holds at the raise and nowhere else"
        );
        assert_eq!(marks.len(), raised, "seed {seed}");
        if let Some(at) = (0..raised).find(|at| fifteenth.marks[*at] != marks[*at]) {
            panic!(
                "seed {seed}: change {at} of {raised} before the raise leaves another state or outcome than the build of the fourteenth left ({} here, {} there): {:?}",
                fifteenth.marks[at],
                marks[at],
                proto::Change::decode(log[at].as_slice()).expect("it reads")
            );
        }
    }
}

/// The fifteenth raise's step, on the kept log: it changes the rules and
/// forgets the build and the rules the record keeps of each name that is
/// neither a member nor one of the control nodes the raise names, and what
/// such a name held is held by none; every other field of the state is as
/// it was, and the name of the build left behind joins again after it.
#[test]
fn at_the_raise_only_the_builds_left_behind_are_forgotten() {
    use prost_reflect::{DynamicMessage, ReflectMessage};
    use virtax_cluster::state::{ControlApplies, ControlBuilds, Members};
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    let state_kind = pool
        .get_message_by_name("virtax.cluster.State")
        .expect("the state's descriptor");
    let may_differ = [
        "rules",
        "control_builds",
        "control_applies",
        "ranges",
        "hosts",
        "zones",
        "gateways",
        "listeners",
    ];
    let controls: Vec<String> = CONTROLS.iter().map(|name| String::from(*name)).collect();
    for seed in SEEDS {
        let (_, raised) = made(seed);
        let log = kept_log(seed);
        let (mut before, mut after) = (None, None);
        run::run(&shape, &generator::start(14, seed), &log, |at, _, state| {
            let whole = canonical::canonical(&shape, &adapter::whole(state));
            let builds: Vec<String> = state
                .table::<ControlBuilds>()
                .in_order()
                .map(|built| built.node.clone())
                .collect();
            if at + 1 == raised {
                let left = virtax_cluster::rules::left_behind(state, &controls);
                assert!(
                    left.iter().any(|(node, _)| node == LEFT),
                    "seed {seed}: the record keeps {LEFT}'s build before the raise: {left:?}"
                );
                let kept: Vec<String> = builds
                    .into_iter()
                    .filter(|node| !left.iter().any(|(gone, _)| gone == node))
                    .collect();
                before = Some((whole, kept, left.len()));
            } else if at == raised {
                let applies: Vec<String> = state
                    .table::<ControlApplies>()
                    .in_order()
                    .map(|said| said.node.clone())
                    .filter(|node| {
                        state.table::<Members>().get(node).is_none() && !controls.contains(node)
                    })
                    .collect();
                assert!(
                    applies.is_empty(),
                    "seed {seed}: no rules are kept of a name left behind after the raise: {applies:?}"
                );
                let mut joined = state.clone();
                let outcome = adapter::apply(
                    &mut joined,
                    proto::Change {
                        change: Some(Change::Join(proto::JoinNode {
                            name: String::from(LEFT),
                            at: String::from("10.0.0.98"),
                            kind: proto::NodeKind::Ingress as i32,
                            applies: Some(proto::Applies { from: 5, to: 15 }),
                            has: None,
                        })),
                    },
                );
                assert!(
                    matches!(outcome, virtax_cluster::apply::Outcome::Done(_)),
                    "seed {seed}: {LEFT} joins again after the raise: {outcome:?}"
                );
                after = Some((whole, builds));
            }
        });
        let (before, kept, forgotten) = before.expect("before the raise");
        let (after, builds_after) = after.expect("after it");
        assert_eq!(
            builds_after, kept,
            "seed {seed}: the builds kept after the raise"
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
        eprintln!("seed {seed}: {forgotten} forgotten; fields the raise changed: {changed:?}");
    }
}
