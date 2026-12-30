//! One log at the ninth rules, with the fields of the tenth set as a newer
//! worker sets them below the tenth (`ReadyDisk.layer`, `TakenDisk.top`),
//! then a raise to the tenth: applied by a build of the ninth rules, which
//! knows neither field, and by this one. Below the raise the two must leave
//! the same outcome and the same state after every change, and at the raise
//! the build of the ninth holds, as a node of it would.
//!
//! The log is a seed's log at the ninth rules (`generator::generated`), with
//! every ready disk naming a layer and every point's word naming a top for a
//! disk, kept as bytes, a change a line, in tenth-replay/seed-N.log, so that
//! the build of the ninth reads the very log this one made. What that build
//! came to on it is in tenth-replay/seed-N.rules-9, written by the commit
//! tenth-replay/written-by names (tenth-replay/make BASE).
//!
//! A change to the generator changes the log: it is written again by this
//! test with VIRTAX_WRITE_TENTH_REPLAY set, and the chain of the ninth again
//! by `make`.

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
use virtax_cluster::proto::reported::Reported;
use virtax_machine::proto as model;

const SEEDS: [u64; 2] = [3, 6];
const STEPS: usize = 300;
const WRITE: &str = "VIRTAX_WRITE_TENTH_REPLAY";

fn here() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/tenth-replay")
}

/// The fields of the tenth rules set in `change`, as a newer worker sets
/// them: each ready disk names the layer it made, and each point's word names
/// a top for each disk, with a disk named where the word names none.
fn with_tenth_fields(mut change: proto::Change) -> proto::Change {
    let Some(Change::Reported(reported)) = change.change.as_mut() else {
        return change;
    };
    match reported.reported.as_mut() {
        Some(Reported::Ready(ready)) => ready.layer = format!("{}-made", ready.disk),
        Some(Reported::Taken(taken)) => {
            let point = taken.point.clone();
            let of = taken.of.get_or_insert_with(Default::default);
            if of.disks.is_empty() {
                of.disks.push(proto::TakenDisk {
                    name: String::from("boot"),
                    volume: format!("{point}-disk"),
                    top: String::new(),
                });
            }
            for disk in &mut of.disks {
                disk.top = format!("{point}-{}-top", disk.name);
            }
        }
        _ => {}
    }
    change
}

/// `change` with the fields of the tenth cleared, as a worker of the ninth
/// sends it.
fn without_tenth_fields(mut change: proto::Change) -> proto::Change {
    if let Some(Change::Reported(reported)) = change.change.as_mut() {
        match reported.reported.as_mut() {
            Some(Reported::Ready(ready)) => ready.layer.clear(),
            Some(Reported::Taken(taken)) => {
                for disk in taken.of.iter_mut().flat_map(|of| &mut of.disks) {
                    disk.top.clear();
                }
            }
            _ => {}
        }
    }
    change
}

/// The seed's log with the fields of the tenth set, and where its raise to
/// the tenth is: its last change.
fn made(seed: u64) -> (Vec<proto::Change>, usize) {
    let mut log: Vec<proto::Change> = generator::generated(seed, STEPS, 9)
        .into_iter()
        .map(with_tenth_fields)
        .collect();
    let raised = log.len();
    log.push(proto::Change {
        change: Some(Change::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to: 10,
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
        .map(|seed| format!("{seed} {}\n", run::hex(&generator::start(9, *seed))))
        .collect()
}

#[test]
fn the_kept_log_is_the_one_the_generator_makes_and_it_sets_both_fields() {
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
        let (mut layers, mut tops) = (0, 0);
        for change in &made {
            if let Some(Change::Reported(reported)) = &change.change {
                match &reported.reported {
                    Some(Reported::Ready(ready)) if !ready.layer.is_empty() => layers += 1,
                    Some(Reported::Taken(taken)) => {
                        tops += taken.of.iter().flat_map(|of| &of.disks).count();
                    }
                    _ => {}
                }
            }
        }
        assert!(
            layers > 0 && tops > 0,
            "seed {seed}: the log sets both fields ({layers} layers, {tops} tops)"
        );
        if writing {
            let lines: String = made
                .iter()
                .map(|change| run::hex(&change.encode_to_vec()) + "\n")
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
            "seed {seed}: the generator makes another log than the one kept (change {at:?}): write it again with {WRITE} set, then the chain of the ninth with tenth-replay/make"
        );
    }
}

/// This build leaves the same outcome and state after every change below the
/// raise whether the fields of the tenth are set or cleared: below the tenth
/// it keeps nothing of them.
#[test]
fn below_the_raise_the_fields_of_the_tenth_change_nothing_this_build_leaves() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    for seed in SEEDS {
        let start = generator::start(9, seed);
        let (set, raised) = made(seed);
        let unset: Vec<Vec<u8>> = set[..raised]
            .iter()
            .cloned()
            .map(without_tenth_fields)
            .map(|change| change.encode_to_vec())
            .collect();
        let set: Vec<Vec<u8>> = set[..raised].iter().map(Message::encode_to_vec).collect();
        let with = run::run(&shape, &start, &set, |_, _, _| {});
        let without = run::run(&shape, &start, &unset, |_, _, _| {});
        if let Some(at) = (0..raised).find(|at| with.marks[*at] != without.marks[*at]) {
            panic!(
                "seed {seed}: change {at} leaves another state or outcome with the fields of the tenth set: {:?}",
                proto::Change::decode(set[at].as_slice()).expect("it reads")
            );
        }
    }
}

#[test]
fn below_the_raise_a_build_of_the_ninth_leaves_what_this_one_leaves_and_holds_at_the_raise() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    for seed in SEEDS {
        let (_, raised) = made(seed);
        let log = kept_log(seed);
        let tenth = run::run(&shape, &generator::start(9, seed), &log, |_, _, _| {});
        assert_eq!(
            tenth.held, None,
            "seed {seed}: this build applies the tenth rules"
        );
        let path = here().join(format!("seed-{seed}.rules-9"));
        let ninth = std::fs::read_to_string(&path)
            .unwrap_or_else(|_| panic!("{} is there", path.display()));
        let (marks, held): (Vec<&str>, Vec<&str>) = ninth
            .lines()
            .partition(|line| !line.starts_with("held at "));
        assert_eq!(
            held,
            [format!(
                "held at {raised}: a raise to rules 10, past the rules 9 this build applies"
            )],
            "seed {seed}: the build of the ninth holds at the raise and nowhere else"
        );
        assert_eq!(marks.len(), raised, "seed {seed}");
        if let Some(at) = (0..raised).find(|at| tenth.marks[*at] != marks[*at]) {
            panic!(
                "seed {seed}: change {at} of {raised} before the raise leaves another state or outcome than the build of the ninth left ({} here, {} there): {:?}",
                tenth.marks[at],
                marks[at],
                proto::Change::decode(log[at].as_slice()).expect("it reads")
            );
        }
    }
}
