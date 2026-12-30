//! One log at the tenth rules, then a raise to the eleventh: applied by a
//! build of the tenth rules (0.1.22's) and by this one. Below the raise the
//! two must leave the same outcome and the same state after every change,
//! and at the raise the build of the tenth holds, as a node of it would.
//!
//! The log is a seed's log at the tenth rules (`generator::generated`),
//! kept as bytes, a change a line, in eleventh-replay/seed-N.log, so that
//! the build of the tenth reads the very log this one made. What that build
//! came to on it is in eleventh-replay/seed-N.rules-10, written by the
//! commit eleventh-replay/written-by names (eleventh-replay/make BASE).
//!
//! A change to the generator changes the log: it is written again by this
//! test with VIRTAX_WRITE_ELEVENTH_REPLAY set (a change that reads as the
//! one kept keeps its bytes, as maps are written in no fixed order), and the chain of the tenth
//! again by `make`. A piece of the eleventh rules that adds a field to a
//! change sets it here, as a newer node sets it below the eleventh, and
//! clears it in `without_eleventh_fields`.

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
const WRITE: &str = "VIRTAX_WRITE_ELEVENTH_REPLAY";

fn here() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/eleventh-replay")
}

/// The fields of the eleventh rules set in `change`, as a newer node sets
/// them below the eleventh: none yet.
fn with_eleventh_fields(change: proto::Change) -> proto::Change {
    change
}

/// `change` with the fields of the eleventh cleared, as a node of the tenth
/// sends it.
fn without_eleventh_fields(change: proto::Change) -> proto::Change {
    change
}

/// The seed's log with the fields of the eleventh set, each node it names
/// then found alive and saying a build of the eleventh, as a raise needs,
/// and where its raise to the eleventh is: its last change, carrying what a control node judges
/// of the certificates made elsewhere in the state the log leaves.
fn made(seed: u64) -> (Vec<proto::Change>, usize) {
    let mut log: Vec<proto::Change> = generator::generated(seed, STEPS, 10)
        .into_iter()
        .map(with_eleventh_fields)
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
                build: String::from("build11"),
                applies: Some(proto::Applies { from: 5, to: 11 }),
                size: None,
                of_itself: false,
            })),
        });
    }
    let raised = log.len();
    let mut state = adapter::hold_whole(&generator::start(10, seed));
    for change in &log {
        adapter::apply(&mut state, change.clone());
    }
    log.push(proto::Change {
        change: Some(Change::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to: 11,
            judged: judged_at_the_raise(&state),
        })),
    });
    (log, raised)
}

/// The most bytes of verdicts a raise carries, as control's `BUDGET`.
const BUDGET: usize = 1 << 20;

/// What control's `judged_at_the_raise` proposes of `state`: each
/// certificate made elsewhere whose secrets are both there, in the order
/// taken, with the digests of what its secrets hold, up to [`BUDGET`]. The
/// generator's secrets are sealed by no kek, so each is found unopenable.
fn judged_at_the_raise(state: &adapter::Held) -> Vec<proto::CertificateJudged> {
    use proto::certificate::{FromSecrets, Source};
    use sha2::Digest as _;
    use virtax_cluster::state::{Certificates, Stores};
    let sealed = |secret: Option<&model::SecretRef>| {
        let secret = secret?;
        state
            .table::<Stores>()
            .get(&secret.store)?
            .sealed
            .get(&secret.name)
            .cloned()
    };
    let mut used = 0;
    let mut judged = Vec::new();
    for kept in state.in_taken_order::<Certificates>(state.table::<Certificates>().in_order()) {
        let Some(certificate) = kept.certificate.as_ref() else {
            continue;
        };
        let Some(Source::Secrets(FromSecrets {
            certificate: chain,
            key,
            ..
        })) = &certificate.source
        else {
            continue;
        };
        let (Some(chain), Some(key)) = (sealed(chain.as_ref()), sealed(key.as_ref())) else {
            continue;
        };
        let one = proto::CertificateJudged {
            certificate: certificate.id.clone(),
            certificate_read: sha2::Sha256::digest(&chain).to_vec(),
            key_read: sha2::Sha256::digest(&key).to_vec(),
            verdict: Some(proto::certificate_judged::Verdict::Why(String::from(
                "its secrets cannot be opened with this cluster's kek",
            ))),
        };
        used += one.encoded_len();
        if used > BUDGET {
            break;
        }
        judged.push(one);
    }
    judged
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
        .map(|seed| format!("{seed} {}\n", run::hex(&generator::start(10, *seed))))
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
            "seed {seed}: the generator makes another log than the one kept (change {at:?}): write it again with {WRITE} set, then the chain of the tenth with eleventh-replay/make"
        );
    }
}

/// This build leaves the same outcome and state after every change below the
/// raise whether the fields of the eleventh are set or cleared: below the
/// eleventh it keeps nothing of them.
#[test]
fn below_the_raise_the_fields_of_the_eleventh_change_nothing_this_build_leaves() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    for seed in SEEDS {
        let start = generator::start(10, seed);
        let (set, raised) = made(seed);
        let unset: Vec<Vec<u8>> = set[..raised]
            .iter()
            .cloned()
            .map(without_eleventh_fields)
            .map(|change| change.encode_to_vec())
            .collect();
        let set: Vec<Vec<u8>> = set[..raised].iter().map(Message::encode_to_vec).collect();
        let with = run::run(&shape, &start, &set, |_, _, _| {});
        let without = run::run(&shape, &start, &unset, |_, _, _| {});
        if let Some(at) = (0..raised).find(|at| with.marks[*at] != without.marks[*at]) {
            panic!(
                "seed {seed}: change {at} leaves another state or outcome with the fields of the eleventh set: {:?}",
                proto::Change::decode(set[at].as_slice()).expect("it reads")
            );
        }
    }
}

#[test]
fn below_the_raise_a_build_of_the_tenth_leaves_what_this_one_leaves_and_holds_at_the_raise() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    for seed in SEEDS {
        let (_, raised) = made(seed);
        let log = kept_log(seed);
        let mut raise = None;
        let eleventh = run::run(
            &shape,
            &generator::start(10, seed),
            &log,
            |at, outcome, state| {
                if at == raised {
                    raise = Some((
                        matches!(outcome, virtax_cluster::apply::Outcome::Done(_)),
                        virtax_cluster::rules::eleventh(state),
                    ));
                }
            },
        );
        assert_eq!(
            eleventh.held, None,
            "seed {seed}: this build applies the eleventh rules"
        );
        assert_eq!(
            raise,
            Some((true, true)),
            "seed {seed}: this build takes the raise with its verdicts, and is at the eleventh rules"
        );
        let path = here().join(format!("seed-{seed}.rules-10"));
        let tenth = std::fs::read_to_string(&path)
            .unwrap_or_else(|_| panic!("{} is there", path.display()));
        let (marks, held): (Vec<&str>, Vec<&str>) = tenth
            .lines()
            .partition(|line| !line.starts_with("held at "));
        assert_eq!(
            held,
            [format!(
                "held at {raised}: a raise to rules 11, past the rules 10 this build applies"
            )],
            "seed {seed}: the build of the tenth holds at the raise and nowhere else"
        );
        assert_eq!(marks.len(), raised, "seed {seed}");
        if let Some(at) = (0..raised).find(|at| eleventh.marks[*at] != marks[*at]) {
            panic!(
                "seed {seed}: change {at} of {raised} before the raise leaves another state or outcome than the build of the tenth left ({} here, {} there): {:?}",
                eleventh.marks[at],
                marks[at],
                proto::Change::decode(log[at].as_slice()).expect("it reads")
            );
        }
    }
}
