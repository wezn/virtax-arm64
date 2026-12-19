//! A machine switched to this worker is arriving in the cluster's view until
//! this worker says it runs it, or holds it paused, whatever phase the view
//! already has it in: a switch of a running machine changes no phase, and
//! the machine would stay arriving, its disks neither copied nor captured
//! and its hibernation waiting, for as long as nothing else changed it.

use super::*;

fn told(local: &Local, machine: &str) -> Vec<Phase> {
    let machine = MachineId::from(machine);
    local
        .registered()
        .into_iter()
        .filter_map(|change| match change {
            Change::Transition {
                machine: told, to, ..
            } if told == machine => Some(to),
            _ => None,
        })
        .collect()
}

fn arriving(local: &Local, machine: &str) -> Option<NodeName> {
    local.state().machines[&MachineId::from(machine)]
        .arriving
        .clone()
}

/// The view as a switch from worker-9 to this worker leaves it: the machine
/// on this worker, in the phase it had, arriving from worker-9.
fn switched_here(local: &Local, machine: &str) {
    local
        .change(|state| {
            let placed = state.machines.get_mut(&MachineId::from(machine)).unwrap();
            assert_eq!(placed.on, Some("worker-0".into()));
            placed.moving = None;
            placed.arriving = Some("worker-9".into());
        })
        .unwrap();
}

async fn no_longer_arriving(local: &Local, machine: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while arriving(local, machine).is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine is no longer arriving");
}

#[tokio::test]
async fn a_running_machine_switched_here_is_said_to_run_here_once_and_arrives() {
    let bench = Bench::new().await;
    bench.create("arrived-runs", "10.64.0.3").await;
    want(&bench.local, phase_of("arrived-runs", Phase::Running)).await;
    let before = told(&bench.local, "arrived-runs").len();
    switched_here(&bench.local, "arrived-runs");
    no_longer_arriving(&bench.local, "arrived-runs").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        told(&bench.local, "arrived-runs")[before..],
        [Phase::Running],
        "the phase it has, said once"
    );
    assert_eq!(bench.phase("arrived-runs"), Phase::Running);
    bench.end().await;
}

#[tokio::test]
async fn a_paused_machine_switched_here_is_said_to_be_held_paused_here_and_arrives() {
    let bench = Bench::new().await;
    bench.create("arrived-paused", "10.64.0.4").await;
    want(&bench.local, phase_of("arrived-paused", Phase::Running)).await;
    want(
        &bench.local,
        Want::Want {
            machine: "arrived-paused".into(),
            phase: Phase::Paused,
        },
    )
    .await;
    want(&bench.local, phase_of("arrived-paused", Phase::Paused)).await;
    let before = told(&bench.local, "arrived-paused").len();
    switched_here(&bench.local, "arrived-paused");
    no_longer_arriving(&bench.local, "arrived-paused").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        told(&bench.local, "arrived-paused")[before..],
        [Phase::Paused],
        "held paused, it says so, and nothing else"
    );
    assert_eq!(bench.phase("arrived-paused"), Phase::Paused);
    bench.end().await;
}

/// A leader that takes the phase the machine already has for a change of
/// nothing drops it: the machine stays arriving and runs on, as before this
/// worker said anything, and the phase is said again, not at once, for as
/// long as it stays arriving.
#[tokio::test]
async fn a_said_phase_the_cluster_drops_leaves_the_machine_running_and_arriving_as_before() {
    let bench = Bench::new().await;
    bench.create("arrived-dropped", "10.64.0.5").await;
    want(&bench.local, phase_of("arrived-dropped", Phase::Running)).await;
    let before = told(&bench.local, "arrived-dropped").len();
    bench.local.drop_transitions(true);
    switched_here(&bench.local, "arrived-dropped");
    tokio::time::timeout(Duration::from_secs(10), async {
        while told(&bench.local, "arrived-dropped").len() == before {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the phase is said");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        told(&bench.local, "arrived-dropped")[before..],
        [Phase::Running],
        "said once, and not again before a while"
    );
    tokio::time::timeout(Duration::from_secs(15), async {
        while told(&bench.local, "arrived-dropped").len() < before + 2 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("said again while it stays arriving");
    assert_eq!(
        arriving(&bench.local, "arrived-dropped"),
        Some("worker-9".into())
    );
    assert_eq!(bench.phase("arrived-dropped"), Phase::Running);
    bench.end().await;
}

/// What a worker started again finds of machine `m`, which ran here (and was
/// paused here when `paused`), with the view switched here meanwhile: `m`
/// still arriving from worker-9, and this worker's own record keeping it as
/// on its way here and never run here when `kept_arriving`. Answers the
/// phases it said of `m` after starting again, once `settle` passed or it
/// is no longer arriving, and whether the view still has it arriving.
async fn started_again(paused: bool, kept_arriving: bool, settle: Duration) -> (Vec<Phase>, bool) {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let serving_stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            serving_stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: Arc::default(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        })
    };
    let memory = FakeMemory::default();
    let processes = Arc::new(FakeProcesses::default());
    let start = |sockets: Sockets| {
        Worker::new(Parts {
            cluster: local.clone(),
            link: Link::open(link_at.clone(), local.clone()),
            memory: Arc::new(memory.clone()),
            processes: processes.clone(),
            paths: Paths {
                vmm: "virtax-vmm".into(),
                vmms: directory.path().join("vmm"),
                blocks: directory.path().join("blocks.sock"),
                held: directory.path().join("held.json"),
                taps: "vx".into(),
            },
            spare: 1,
            sockets,
            maker: None,
            network: None,
            nets: nets(),
        })
        .unwrap()
    };
    want(
        &local,
        Want::Volume {
            volume: "m.root".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    want(
        &local,
        Want::Create {
            machine: "m".into(),
            shape: Shape {
                cpus: 1,
                memory: 64 * MIB,
                boot: "root".into(),
                nets: Vec::new(),
            },
            boot: Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: vec![Disk {
                name: "root".into(),
                volume: "m.root".into(),
            }],
            begin: None,
        },
    )
    .await;
    let stop = CancellationToken::new();
    let working = tokio::spawn(start(Sockets::default()).work(stop.clone()));
    want(&local, phase_of("m", Phase::Running)).await;
    if paused {
        want(
            &local,
            Want::Want {
                machine: "m".into(),
                phase: Phase::Paused,
            },
        )
        .await;
        want(&local, phase_of("m", Phase::Paused)).await;
    }
    stop.cancel();
    working.await.unwrap().unwrap();

    switched_here(&local, "m");
    if kept_arriving {
        std::fs::write(directory.path().join("arriving.json"), br#"["m"]"#).unwrap();
    }
    let before = told(&local, "m").len();
    let sockets = Sockets::default();
    let stop = CancellationToken::new();
    let working = tokio::spawn(start(sockets.clone()).work(stop.clone()));
    tokio::time::timeout(Duration::from_secs(10), async {
        while !sockets.read().unwrap().contains_key(&MachineId::from("m")) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the vmm holding the machine is found again");
    let _ = tokio::time::timeout(settle, no_longer_arriving(&local, "m")).await;
    let said = told(&local, "m")[before..].to_vec();
    let still = arriving(&local, "m").is_some();
    stop.cancel();
    working.await.unwrap().unwrap();
    serving_stop.cancel();
    let _ = serving.await;
    (said, still)
}

/// This worker started again after the machine ran here and before it said
/// so: the machine it finds running here, still arriving in the view, is
/// said to run here then.
#[tokio::test]
async fn a_machine_found_running_after_a_start_again_is_said_to_run_here_while_it_arrives() {
    assert_eq!(
        started_again(false, false, Duration::from_secs(10)).await,
        (vec![Phase::Running], false)
    );
}

/// A machine this worker keeps as on its way here and never run here, whose
/// vmm a start again finds holding it paused, as the view has it, is never
/// said to be held paused here: the worker it left holds it still, and it
/// stays arriving.
#[tokio::test]
async fn a_machine_kept_as_never_run_here_found_held_paused_after_a_start_again_is_never_said_here()
{
    assert_eq!(
        started_again(true, true, Duration::from_secs(3)).await,
        (Vec::new(), true)
    );
}
