//! One log at the twelfth rules, then a raise to the thirteenth: applied by a
//! build of the twelfth rules (0.1.23's) and by this one. Below the raise the
//! two must leave the same outcome and the same state after every change,
//! and at the raise the build of the twelfth holds, as a node of it would.
//!
//! The log is a seed's log at the twelfth rules (`generator::generated`),
//! kept as bytes, a change a line, in thirteenth-replay/seed-N.log, so that
//! the build of the twelfth reads the very log this one made. What that build
//! came to on it is in thirteenth-replay/seed-N.rules-12, written by the
//! commit thirteenth-replay/written-by names (thirteenth-replay/make BASE).
//!
//! A change to the generator changes the log: it is written again by this
//! test with VIRTAX_WRITE_THIRTEENTH_REPLAY set (a change that reads as the
//! one kept keeps its bytes, as maps are written in no fixed order), and the chain of the twelfth
//! again by `make`. A piece of the thirteenth rules that adds a field to a
//! change sets it here, as a newer node sets it below the thirteenth, and
//! clears it in `without_thirteenth_fields`.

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
const WRITE: &str = "VIRTAX_WRITE_THIRTEENTH_REPLAY";

fn here() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/thirteenth-replay")
}

/// The fields of the thirteenth rules set in `change`, as a newer node sets
/// them below the thirteenth: none yet.
fn with_thirteenth_fields(change: proto::Change) -> proto::Change {
    change
}

/// `change` with the fields of the thirteenth cleared, as a node of the twelfth
/// sends it.
fn without_thirteenth_fields(change: proto::Change) -> proto::Change {
    change
}

/// The seed's log with the fields of the thirteenth set, each node it names
/// then found alive and saying a build of the thirteenth, as a raise needs,
/// and where its raise to the thirteenth is: its last change. It carries no
/// verdicts: certificates are judged at the raise to the eleventh alone.
fn made(seed: u64) -> (Vec<proto::Change>, usize) {
    let mut log: Vec<proto::Change> = generator::generated(seed, STEPS, 12)
        .into_iter()
        .map(with_thirteenth_fields)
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
                build: String::from("build13"),
                applies: Some(proto::Applies { from: 5, to: 13 }),
                size: None,
                of_itself: false,
            })),
        });
    }
    let raised = log.len();
    log.push(proto::Change {
        change: Some(Change::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to: 13,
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
        .map(|seed| format!("{seed} {}\n", run::hex(&generator::start(12, *seed))))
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
            "seed {seed}: the generator makes another log than the one kept (change {at:?}): write it again with {WRITE} set, then the chain of the twelfth with thirteenth-replay/make"
        );
    }
}

/// This build leaves the same outcome and state after every change below the
/// raise whether the fields of the thirteenth are set or cleared: below the
/// thirteenth it keeps nothing of them.
#[test]
fn below_the_raise_the_fields_of_the_thirteenth_change_nothing_this_build_leaves() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    for seed in SEEDS {
        let start = generator::start(12, seed);
        let (set, raised) = made(seed);
        let unset: Vec<Vec<u8>> = set[..raised]
            .iter()
            .cloned()
            .map(without_thirteenth_fields)
            .map(|change| change.encode_to_vec())
            .collect();
        let set: Vec<Vec<u8>> = set[..raised].iter().map(Message::encode_to_vec).collect();
        let with = run::run(&shape, &start, &set, |_, _, _| {});
        let without = run::run(&shape, &start, &unset, |_, _, _| {});
        if let Some(at) = (0..raised).find(|at| with.marks[*at] != without.marks[*at]) {
            panic!(
                "seed {seed}: change {at} leaves another state or outcome with the fields of the thirteenth set: {:?}",
                proto::Change::decode(set[at].as_slice()).expect("it reads")
            );
        }
    }
}

#[test]
fn below_the_raise_a_build_of_the_twelfth_leaves_what_this_one_leaves_and_holds_at_the_raise() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    for seed in SEEDS {
        let (_, raised) = made(seed);
        let log = kept_log(seed);
        let mut raise = None;
        let thirteenth = run::run(
            &shape,
            &generator::start(12, seed),
            &log,
            |at, outcome, state| {
                if at == raised {
                    raise = Some((
                        matches!(outcome, virtax_cluster::apply::Outcome::Done(_)),
                        virtax_cluster::rules::thirteenth(state),
                    ));
                }
            },
        );
        assert_eq!(
            thirteenth.held, None,
            "seed {seed}: this build applies the thirteenth rules"
        );
        assert_eq!(
            raise,
            Some((true, true)),
            "seed {seed}: this build takes the raise with its verdicts, and is at the thirteenth rules"
        );
        let path = here().join(format!("seed-{seed}.rules-12"));
        let twelfth = std::fs::read_to_string(&path)
            .unwrap_or_else(|_| panic!("{} is there", path.display()));
        let (marks, held): (Vec<&str>, Vec<&str>) = twelfth
            .lines()
            .partition(|line| !line.starts_with("held at "));
        assert_eq!(
            held,
            [format!(
                "held at {raised}: a raise to rules 13, past the rules 12 this build applies"
            )],
            "seed {seed}: the build of the twelfth holds at the raise and nowhere else"
        );
        assert_eq!(marks.len(), raised, "seed {seed}");
        if let Some(at) = (0..raised).find(|at| thirteenth.marks[*at] != marks[*at]) {
            panic!(
                "seed {seed}: change {at} of {raised} before the raise leaves another state or outcome than the build of the twelfth left ({} here, {} there): {:?}",
                thirteenth.marks[at],
                marks[at],
                proto::Change::decode(log[at].as_slice()).expect("it reads")
            );
        }
    }
}

/// At the thirteenth the generator's words that a machine's run ended
/// unseen are taken by this build: one naming no point fails every point of
/// the machine not yet taken, one naming a point fails that point, and the
/// machine runs on.
#[test]
fn at_the_thirteenth_each_run_ended_unseen_fails_the_points_not_taken() {
    use virtax_cluster::proto::reported::Reported;
    for seed in SEEDS {
        let mut state = adapter::hold_whole(&generator::start(13, seed));
        let (mut said, mut named_said) = (0, 0);
        for change in generator::generated(seed, STEPS, 13) {
            let ended = match &change.change {
                Some(Change::Reported(reported)) => match &reported.reported {
                    Some(Reported::Stayed(stayed))
                        if stayed.doing() == proto::Doing::Run
                            && stayed.why.contains("that run ended") =>
                    {
                        Some((stayed.machine.clone(), stayed.point.clone()))
                    }
                    _ => None,
                },
                _ => None,
            };
            adapter::apply(&mut state, change);
            let Some((machine, named)) = ended else {
                continue;
            };
            said += 1;
            if !named.is_empty() {
                let point = state
                    .table::<virtax_cluster::state::Points>()
                    .get(&named)
                    .cloned()
                    .expect("the point named is there");
                assert_eq!(
                    point.failed.as_deref(),
                    Some(
                        "its worker never takes it: it was asked of its machine's run that ended, or agreed before the worker had seen the run that followed"
                    ),
                    "seed {seed}: the point named fails"
                );
                named_said += 1;
                continue;
            }
            let open: Vec<String> = state
                .table::<virtax_cluster::state::Points>()
                .in_order()
                .filter(|point| point.of == machine && !point.ready && point.failed.is_none())
                .filter(|point| {
                    state
                        .table::<virtax_cluster::state::Taken>()
                        .get(&point.id)
                        .is_none()
                })
                .map(|point| point.id.clone())
                .collect();
            assert!(
                open.is_empty(),
                "seed {seed}: points of {machine} left open: {open:?}"
            );
            let placed = state
                .table::<virtax_cluster::state::Machines>()
                .get(&machine)
                .expect("the machine is there");
            assert_eq!(
                placed.wanted(),
                virtax_machine::proto::Phase::Running,
                "seed {seed}"
            );
        }
        assert!(
            said > 0 && named_said > 0,
            "seed {seed}: the generator says a run ended, naming a point and not"
        );
    }
}

/// What placement counts under the machines of each worker of the
/// generator's state, at `rules`: for every machine counted on a worker
/// that puts no memory away, what a second machine over what is under it
/// would add of it there, and what the worker was given of layers.
/// Of each machine counted on a worker with memory under it: the worker,
/// the machine, and what a second machine over that memory adds there.
type Forks = Vec<(String, String, u64)>;
/// Of each worker that puts no memory away: its name, what it was given of
/// the layers under its machines, and of its machines' own memory.
type Given = Vec<(String, u64, u64)>;

fn under_counted(rules: u32, seed: u64) -> (Forks, Given) {
    use virtax_cluster::apply::{Under, reckon, under_machine};
    use virtax_cluster::proto::reported::Reported;
    use virtax_cluster::state::{Machines, Members, member_name};
    let mut state = adapter::hold_whole(&generator::start(rules, seed));
    for change in generator::generated(seed, STEPS, rules) {
        adapter::apply(&mut state, change);
    }
    // The pool's places for every layer under a machine counted on its
    // worker, granted by that worker as the generator grants them, past
    // every place it drew.
    let under: Vec<(String, String)> = state
        .table::<Machines>()
        .in_order()
        .filter(|machine| {
            matches!(
                machine.wanted(),
                model::Phase::Running | model::Phase::Paused
            )
        })
        .filter_map(|machine| Some((machine.on.clone()?, under_machine(&state, machine))))
        .flat_map(|(on, layers)| layers.into_iter().map(move |layer| (on.clone(), layer)))
        .collect();
    let mut at = 1 << 40;
    let mut granted = 0;
    for (on, layer) in under {
        let places: Vec<proto::Segment> = (0..2)
            .map(|_| {
                at += 64 << 20;
                proto::Segment {
                    on: String::from("storage-1"),
                    at,
                    r#use: None,
                }
            })
            .collect();
        let outcome = adapter::apply(
            &mut state,
            proto::Change {
                change: Some(Change::Reported(proto::Reported {
                    reported: Some(Reported::Granted(proto::reported::Granted {
                        granted: Some(places[0].clone()),
                        to: Some(proto::StoredLayerName {
                            name: Some(proto::stored_layer_name::Name::Memory(layer)),
                        }),
                        by: on,
                        also: places[1..].to_vec(),
                        ..Default::default()
                    })),
                    ..Default::default()
                })),
            },
        );
        if matches!(outcome, virtax_cluster::apply::Outcome::Done(_)) {
            granted += 1;
        }
    }
    assert!(
        granted > 0,
        "seed {seed} at {rules}: places are granted under machines"
    );
    let mut forks = Vec::new();
    let mut workers = Vec::new();
    for member in state.table::<Members>().in_order() {
        let Some(worker) = member_name(member) else {
            continue;
        };
        if member.put_away_room.is_some() || member.memory_total.is_none() {
            continue;
        }
        let Some(counted) = reckon(&state, worker, 0, &Under::Nothing) else {
            continue;
        };
        workers.push((
            worker.to_owned(),
            counted.under_given,
            counted.given - counted.under_given,
        ));
        for machine in state.table::<Machines>().in_order().filter(|machine| {
            machine.on.as_deref() == Some(worker)
                && matches!(
                    machine.wanted(),
                    model::Phase::Running | model::Phase::Paused
                )
        }) {
            if under_machine(&state, machine).is_empty() {
                continue;
            }
            let again =
                reckon(&state, worker, 0, &Under::Machine(machine.id.clone())).expect("a worker");
            forks.push((worker.to_owned(), machine.id.clone(), again.point_given));
        }
    }
    (forks, workers)
}

/// At the thirteenth a worker that puts no memory away is given the layers
/// under its machines, each once: a machine over what another there has
/// under it adds nothing of it; at the twelfth nothing under a machine is
/// counted; and the same state counts the same however often it is made.
#[test]
fn at_the_thirteenth_what_is_under_a_worker_s_machines_is_counted_once_and_at_the_twelfth_not_at_all()
 {
    for seed in SEEDS {
        let (forks, workers) = under_counted(13, seed);
        assert!(
            !forks.is_empty(),
            "seed {seed}: the generator leaves machines with memory under them"
        );
        assert!(
            workers.iter().any(|(_, under, _)| *under > 0),
            "seed {seed}: some worker is given layers under its machines: {workers:?}"
        );
        for (worker, machine, added) in &forks {
            assert_eq!(
                *added, 0,
                "seed {seed}: {machine} on {worker}: what is under it is counted there already"
            );
        }
        assert_eq!(
            (forks.clone(), workers.clone()),
            under_counted(13, seed),
            "seed {seed}: the same log counts the same"
        );
        let (_, twelfth) = under_counted(12, seed);
        assert!(
            twelfth.iter().all(|(_, under, _)| *under == 0),
            "seed {seed}: at the twelfth nothing under a machine counts: {twelfth:?}"
        );
    }
}

/// At the thirteenth a machine the generator's log leaves waiting for room
/// says, in its waiting, which workers are short and of what
/// (`short_of_whom`, from a refusal's reckoning), and a drain that cannot
/// move a machine says the same; at the twelfth the same log says only that
/// no worker has room.
#[test]
fn at_the_thirteenth_a_machine_waiting_for_room_says_what_each_worker_is_short_of() {
    use virtax_cluster::apply::{DRAIN_STAYS, short_of_whom};
    use virtax_cluster::state::{AskedOn, Machines};
    for seed in SEEDS {
        for rules in [12, 13] {
            let mut state = adapter::hold_whole(&generator::start(rules, seed));
            let (mut short, mut plain) = (0, 0);
            for change in generator::generated(seed, STEPS, rules) {
                adapter::apply(&mut state, change);
                for machine in state.table::<Machines>().in_order() {
                    let Some(waiting) = machine.waiting.as_deref() else {
                        continue;
                    };
                    let shape = machine.shape.clone().unwrap_or_default();
                    let draining = waiting.strip_prefix(DRAIN_STAYS);
                    let named = state
                        .table::<AskedOn>()
                        .get(&machine.id)
                        .map(|asked| asked.worker.clone());
                    let (said, named, not) = match draining {
                        Some(said) => (said, None, machine.on.as_deref()),
                        None if machine.on.is_none() => (waiting, named.as_deref(), None),
                        None => continue,
                    };
                    let words = short_of_whom(
                        &state,
                        named,
                        not,
                        shape.cpus,
                        shape.memory,
                        &virtax_cluster::apply::Under::Machine(machine.id.clone()),
                    );
                    let lacks = said.contains(" lack");
                    if rules == 12 {
                        assert!(
                            !lacks,
                            "seed {seed}: at the twelfth {} says {said:?}",
                            machine.id
                        );
                        continue;
                    }
                    let of_room = said.contains("has room") || said.contains("has no room");
                    match &words {
                        Some(words) if of_room => {
                            assert!(
                                said.starts_with(words.as_str()),
                                "seed {seed}: {} says {said:?} where the record's reckoning says {words:?}",
                                machine.id
                            );
                            short += 1;
                        }
                        _ => plain += 1,
                    }
                }
            }
            if rules == 13 {
                assert!(
                    short > 0,
                    "seed {seed}: the log leaves a machine waiting for room ({plain} other waitings)"
                );
            }
        }
    }
}
