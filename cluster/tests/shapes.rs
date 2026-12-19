//! The cluster's state at the shapes the data layer is measured at: as many
//! machines as staging has, and 1,000, 10,000 and 25,000, each made by the
//! changes that make a machine (its disk, ready, the machine on a worker,
//! running, places held for its live layer), applied as a node applies them.
//!
//! cargo test --release -p virtax-cluster --test shapes -- --ignored --nocapture

use std::time::{Duration, Instant};

use virtax_cluster::apply::apply_to;
use virtax_cluster::proto::{self, Change, change, reported};
use virtax_cluster::state::{Machines, State};
use virtax_machine::proto as model;

/// The shapes, by name, machines and the pool's places listed beyond the
/// four each machine's disk holds. Staging at rest is today's kept state
/// (3 machines, 19,823 places listed, 570 of them in use, 562,110 bytes);
/// in a nightly it holds some hundreds of machines for minutes.
pub const SHAPES: [(&str, usize, usize); 5] = [
    ("staging at rest", 3, 19_823),
    ("staging in a nightly", 300, 19_823),
    ("1,000", 1_000, 0),
    ("10,000", 10_000, 0),
    ("25,000", 25_000, 0),
];

fn made(what: change::Change) -> Change {
    Change { change: Some(what) }
}

fn report(what: reported::Reported) -> Change {
    made(change::Change::Reported(proto::Reported {
        reported: Some(what),
        ..Default::default()
    }))
}

/// The changes that make machine `n`.
pub fn machine(n: usize) -> Vec<Change> {
    let disk = format!("dsk_{n:05}");
    let id = format!("mch_{n:05}");
    let mut changes = vec![
        made(change::Change::CreateDisk(proto::CreateDisk {
            id: disk.clone(),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{disk}-live"),
            base: format!("{disk}-base"),
        })),
        report(reported::Reported::Ready(proto::ReadyDisk {
            disk: disk.clone(),
            size: 0,
            says: None,
        })),
        made(change::Change::CreateMachine(proto::CreateMachine {
            id: id.clone(),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    architecture: None,
                    disk: disk.clone(),
                    size: Some(model::Size {
                        cpus: 2,
                        memory: 1 << 30,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: Vec::new(),
            on: String::from("w1"),
        })),
        report(reported::Reported::Transition(proto::Transition {
            machine: id,
            to: model::Phase::Running as i32,
            on: String::from("w1"),
        })),
    ];
    for s in 0..4u64 {
        changes.push(report(reported::Reported::Granted(reported::Granted {
            runs: Vec::new(),
            granted: Some(proto::Segment {
                on: String::from("pool-0"),
                at: ((n as u64) * 4 + s) << 26,
                r#use: None,
            }),
            to: Some(proto::StoredLayerName {
                name: Some(proto::stored_layer_name::Name::Disk(format!("{disk}-live"))),
            }),
            by: String::from("w1"),
            also: Vec::new(),
        })));
    }
    changes
}

/// The state with `machines` machines and `listed` places of the pool listed
/// free beyond theirs.
pub fn shaped(machines: usize, listed: usize) -> State {
    let free = (0..listed as u64).map(|n| proto::Segment {
        on: String::from("pool-1"),
        at: n << 26,
        r#use: Some(proto::segment::Use::Free(proto::segment::Free {})),
    });
    let mut state = State::from_ordered(
        proto::State {
            rules: 4,
            ..Default::default()
        },
        free,
    );
    let setup = [
        made(change::Change::Join(proto::JoinNode {
            name: String::from("w1"),
            at: String::from("10.0.0.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(proto::Applies { from: 1, to: 5 }),
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
        made(change::Change::Capacity(proto::Capacity {
            node: String::from("w1"),
            cpus: 1_000_000,
            memory_total: 1 << 50,
            ..Default::default()
        })),
    ];
    for change in setup.into_iter().chain((0..machines).flat_map(machine)) {
        let _ = apply_to(&mut state, change);
    }
    state
}

fn timed<T>(what: impl FnOnce() -> T) -> (T, Duration) {
    let started = Instant::now();
    let done = what();
    (done, started.elapsed())
}

#[test]
#[ignore = "a measurement, run in release"]
fn what_holding_the_state_costs_at_each_shape() {
    for (name, machines, listed) in SHAPES {
        let (state, made) = timed(|| shaped(machines, listed));
        let (copy, cloned) = timed(|| state.clone());
        let (bytes, encoded) = timed(|| state.encode());
        let mut next = copy;
        let (_, applied) = timed(|| {
            for change in machine(machines) {
                let _ = apply_to(&mut next, change);
            }
        });
        println!(
            "virtax-try: shape {name}: {} machines, {} places, {} bytes; made in {made:?}; a copy {cloned:?}; written whole {encoded:?}; one more machine's six changes {applied:?}",
            state.table::<Machines>().len(),
            state.segments().len(),
            bytes.len()
        );
    }
}

#[test]
fn the_staging_shape_has_its_machines() {
    let (_, machines, listed) = SHAPES[0];
    let state = shaped(machines, listed);
    assert_eq!(state.table::<Machines>().len(), machines);
    assert_eq!(
        state.segments().len(),
        u64::try_from(listed + 4 * machines).expect("a count")
    );
}
