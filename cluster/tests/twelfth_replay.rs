//! One log at the eleventh rules, then a raise to the twelfth: applied by a
//! build of the eleventh rules (0.1.22's) and by this one. Below the raise the
//! two must leave the same outcome and the same state after every change,
//! and at the raise the build of the eleventh holds, as a node of it would.
//!
//! The log is a seed's log at the eleventh rules (`generator::generated`),
//! kept as bytes, a change a line, in twelfth-replay/seed-N.log, so that
//! the build of the eleventh reads the very log this one made. What that build
//! came to on it is in twelfth-replay/seed-N.rules-11, written by the
//! commit twelfth-replay/written-by names (twelfth-replay/make BASE).
//!
//! A change to the generator changes the log: it is written again by this
//! test with VIRTAX_WRITE_TWELFTH_REPLAY set (a change that reads as the
//! one kept keeps its bytes, as maps are written in no fixed order), and the chain of the eleventh
//! again by `make`. A piece of the twelfth rules that adds a field to a
//! change sets it here, as a newer node sets it below the twelfth, and
//! clears it in `without_twelfth_fields`.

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
const WRITE: &str = "VIRTAX_WRITE_TWELFTH_REPLAY";

fn here() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/twelfth-replay")
}

/// The fields of the twelfth rules set in `change`, as a newer node sets
/// them below the twelfth: none yet.
fn with_twelfth_fields(change: proto::Change) -> proto::Change {
    change
}

/// `change` with the fields of the twelfth cleared, as a node of the eleventh
/// sends it.
fn without_twelfth_fields(change: proto::Change) -> proto::Change {
    change
}

/// The seed's log with the fields of the twelfth set, each node it names
/// then found alive and saying a build of the twelfth, as a raise needs,
/// and where its raise to the twelfth is: its last change. It carries no
/// verdicts: certificates are judged at the raise to the eleventh alone.
fn made(seed: u64) -> (Vec<proto::Change>, usize) {
    let mut log: Vec<proto::Change> = generator::generated(seed, STEPS, 11)
        .into_iter()
        .map(with_twelfth_fields)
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
                build: String::from("build12"),
                applies: Some(proto::Applies { from: 5, to: 12 }),
                size: None,
                of_itself: false,
            })),
        });
    }
    let raised = log.len();
    log.push(proto::Change {
        change: Some(Change::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to: 12,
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
        .map(|seed| format!("{seed} {}\n", run::hex(&generator::start(11, *seed))))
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
            "seed {seed}: the generator makes another log than the one kept (change {at:?}): write it again with {WRITE} set, then the chain of the eleventh with twelfth-replay/make"
        );
    }
}

/// This build leaves the same outcome and state after every change below the
/// raise whether the fields of the twelfth are set or cleared: below the
/// twelfth it keeps nothing of them.
#[test]
fn below_the_raise_the_fields_of_the_twelfth_change_nothing_this_build_leaves() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    for seed in SEEDS {
        let start = generator::start(11, seed);
        let (set, raised) = made(seed);
        let unset: Vec<Vec<u8>> = set[..raised]
            .iter()
            .cloned()
            .map(without_twelfth_fields)
            .map(|change| change.encode_to_vec())
            .collect();
        let set: Vec<Vec<u8>> = set[..raised].iter().map(Message::encode_to_vec).collect();
        let with = run::run(&shape, &start, &set, |_, _, _| {});
        let without = run::run(&shape, &start, &unset, |_, _, _| {});
        if let Some(at) = (0..raised).find(|at| with.marks[*at] != without.marks[*at]) {
            panic!(
                "seed {seed}: change {at} leaves another state or outcome with the fields of the twelfth set: {:?}",
                proto::Change::decode(set[at].as_slice()).expect("it reads")
            );
        }
    }
}

#[test]
fn below_the_raise_a_build_of_the_eleventh_leaves_what_this_one_leaves_and_holds_at_the_raise() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    for seed in SEEDS {
        let (_, raised) = made(seed);
        let log = kept_log(seed);
        let mut raise = None;
        let twelfth = run::run(
            &shape,
            &generator::start(11, seed),
            &log,
            |at, outcome, state| {
                if at == raised {
                    raise = Some((
                        matches!(outcome, virtax_cluster::apply::Outcome::Done(_)),
                        virtax_cluster::rules::twelfth(state),
                    ));
                }
            },
        );
        assert_eq!(
            twelfth.held, None,
            "seed {seed}: this build applies the twelfth rules"
        );
        assert_eq!(
            raise,
            Some((true, true)),
            "seed {seed}: this build takes the raise with its verdicts, and is at the twelfth rules"
        );
        let path = here().join(format!("seed-{seed}.rules-11"));
        let eleventh = std::fs::read_to_string(&path)
            .unwrap_or_else(|_| panic!("{} is there", path.display()));
        let (marks, held): (Vec<&str>, Vec<&str>) = eleventh
            .lines()
            .partition(|line| !line.starts_with("held at "));
        assert_eq!(
            held,
            [format!(
                "held at {raised}: a raise to rules 12, past the rules 11 this build applies"
            )],
            "seed {seed}: the build of the eleventh holds at the raise and nowhere else"
        );
        assert_eq!(marks.len(), raised, "seed {seed}");
        if let Some(at) = (0..raised).find(|at| twelfth.marks[*at] != marks[*at]) {
            panic!(
                "seed {seed}: change {at} of {raised} before the raise leaves another state or outcome than the build of the eleventh left ({} here, {} there): {:?}",
                twelfth.marks[at],
                marks[at],
                proto::Change::decode(log[at].as_slice()).expect("it reads")
            );
        }
    }
}

/// At the twelfth the generator's words that a disk is lost and found are
/// taken by this build: each Lost marks its disk, its worker still holding
/// it, and each Found lifts the mark.
#[test]
fn at_the_twelfth_each_lost_marks_its_disk_and_each_found_lifts_the_mark() {
    use virtax_cluster::proto::reported::Reported;
    for seed in SEEDS {
        let mut state = adapter::hold_whole(&generator::start(12, seed));
        let (mut lost, mut found) = (0, 0);
        for change in generator::generated(seed, STEPS, 12) {
            let said = match &change.change {
                Some(Change::Reported(reported)) => match &reported.reported {
                    Some(Reported::Lost(word)) => {
                        Some((true, word.volume.clone(), reported.by.clone()))
                    }
                    Some(Reported::Found(word)) => {
                        Some((false, word.volume.clone(), reported.by.clone()))
                    }
                    _ => None,
                },
                _ => None,
            };
            adapter::apply(&mut state, change);
            let Some((is_lost, volume, by)) = said else {
                continue;
            };
            let known = state
                .table::<virtax_cluster::state::Volumes>()
                .get(&volume)
                .cloned()
                .expect("the disk is there when its worker speaks of it");
            if is_lost {
                lost += 1;
                assert_eq!(
                    known.lost.as_deref(),
                    Some(by.as_str()),
                    "seed {seed}: {volume}"
                );
                assert_eq!(
                    known.held.as_deref(),
                    Some(by.as_str()),
                    "seed {seed}: {volume}"
                );
            } else {
                found += 1;
                assert_eq!(known.lost, None, "seed {seed}: {volume}");
            }
        }
        assert!(
            lost > 0 && found > 0,
            "seed {seed}: {lost} lost, {found} found"
        );
    }
}
