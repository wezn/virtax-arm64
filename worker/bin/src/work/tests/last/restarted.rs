//! A worker a machine is moving to started again after the machine's last
//! came, while the vmm built ahead for it holds what was sent and the machine
//! has never run here: the gate's restart of a move's destination.

use super::prepared::{prepared, vmms};
use super::*;

fn built() -> vmm::AsBuilt {
    vmm::AsBuilt {
        memory: 64 * MIB,
        room_cpus: 1,
        room_memory: 64 * MIB,
        queues: 1,
        present: vec![0],
        ..Default::default()
    }
}

/// The worker started again over the same vmms, files, cluster and storage
/// server's record of what was ordered.
struct Restarted {
    stop: CancellationToken,
    working: tokio::task::JoinHandle<anyhow::Result<()>>,
    client: crate::proto::workers_client::WorkersClient<tonic::transport::Channel>,
}

impl Restarted {
    async fn end(self) {
        self.stop.cancel();
        let _ = self.working.await;
    }
}

/// Stops `coming`'s worker and starts it again; `before_start` sees it with no
/// worker running, so what it changes is found by the restarted worker's first
/// pass and by no pass of the one before.
async fn restart(coming: &mut Coming, before_start: impl FnOnce(&Coming)) -> Restarted {
    coming.stop.cancel();
    (&mut coming.working).await.unwrap().unwrap();
    let directory = coming._directory.path().to_owned();
    before_start(coming);
    let stop = CancellationToken::new();
    let storage = FakeStorage {
        cluster: coming.local.clone(),
        kept: Arc::default(),
        here: coming.here.clone(),
        lives: Arc::default(),
    };
    let link = directory.join("link-again.sock");
    {
        let (at, stop) = (link.clone(), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        });
    }
    let (peers, asked) = crate::peers::peers();
    let at = directory.join("workers-again.sock");
    {
        let (at, stop) = (at.clone(), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder()
                    .add_service(crate::proto::workers_server::WorkersServer::new(peers)),
                &at,
                stop,
            )
            .await
        });
    }
    let worker = Worker::new(Parts {
        cluster: coming.local.clone(),
        link: Link::open(link, coming.local.clone()),
        memory: Arc::new(coming.memory.clone()),
        processes: coming.processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.join("vmm"),
            blocks: directory.join("blocks.sock"),
            held: directory.join("held.json"),
            taps: "vx".into(),
        },
        spare: 0,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap()
    .answering(asked);
    let working = tokio::spawn(worker.work(stop.clone()));
    tokio::time::timeout(Duration::from_secs(10), async {
        while std::os::unix::net::UnixStream::connect(&at).is_err() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the workers' socket listens");
    Restarted {
        stop,
        working,
        client: crate::proto::workers_client::WorkersClient::new(virtax_program::unix_channel(at)),
    }
}

/// The switch is agreed: the machine is on this worker, arriving from
/// worker-0, its disk open here, as the cluster's second rules have it.
fn switched(coming: &Coming) {
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-1".into());
                m.moving = None;
                m.from = None;
                m.phase = Phase::Running;
                m.wanted = Phase::Running;
                m.arriving = Some("worker-0".into());
            }
            if let Some(volume) = state.volumes.get_mut(&VolumeName::from("m.root")) {
                volume.open = Some("worker-1".into());
                volume.held = Some("worker-1".into());
            }
        })
        .unwrap();
}

/// The machine's tap here.
fn tap() -> String {
    crate::taps::first("vx", "m", "eth0")
}

/// How the worker found what it found after it started again.
#[derive(Clone, Copy)]
struct Found {
    /// The switch was agreed before its first pass, not after it.
    agreed_first: bool,
    /// What it holds of the machine names its disk, as once a start began.
    disk_held: bool,
    /// The vmm built ahead does not say so, as a vmm of a build before.
    prepared_unsaid: bool,
}

/// What it holds of the machine, as it kept it, naming the machine's disk.
fn naming_the_disk(directory: &std::path::Path) {
    let path = directory.join("held.json");
    let mut held: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap_or_else(|_| b"{}".to_vec()))
            .expect("what the worker holds");
    let entry = held
        .as_object_mut()
        .expect("machines by name")
        .entry("m")
        .or_insert_with(|| serde_json::json!({"regions": [], "taps": []}));
    entry["volumes"] = serde_json::json!(["m.root"]);
    std::fs::write(&path, serde_json::to_vec(&held).unwrap()).expect("written");
}

/// The gate's case: what was sent came, the vmm kept for the machine is built
/// ahead, and this worker starts again before the machine runs here.
async fn the_gates_restart(found: Found) {
    let Found {
        agreed_first,
        disk_held,
        prepared_unsaid,
    } = found;
    let mut coming = coming_built(Some(built())).await;
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    coming.sent().await;
    prepared(&coming.processes).await;
    assert!(coming.processes.taps.lock().unwrap().contains(&tap()));
    assert!(
        !coming.memory.0.lock().unwrap().regions.is_empty(),
        "what was sent is in a region before the restart"
    );
    let mut restarted = restart(&mut coming, |stopped| {
        if agreed_first {
            switched(stopped);
        }
        stopped
            .processes
            .prepared_unsaid
            .store(prepared_unsaid, std::sync::atomic::Ordering::SeqCst);
        if disk_held {
            naming_the_disk(stopped._directory.path());
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    if !agreed_first {
        switched(&coming);
    }
    let volume = String::from("m.root");
    let said = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let told = restarted
                .client
                .run(crate::proto::RunRequest {
                    machine: "m".into(),
                    at: coming.local.position(),
                    ..Default::default()
                })
                .await;
            match told {
                Err(status) if status.message().contains("not here any more") => {
                    return status.message().to_owned();
                }
                Ok(_) => panic!("it never says that it runs the machine"),
                Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    })
    .await
    .expect("asked to run it, it says what was sent is gone");
    let _ended = tokio::time::timeout(Duration::from_secs(10), async {
        while !(vmms(&coming.processes).is_empty()
            && !coming.processes.taps.lock().unwrap().contains(&tap())
            && coming.memory.0.lock().unwrap().regions.is_empty())
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let machine = coming.local.state().machines[&MachineId::from("m")].clone();
    assert_eq!(
        (machine.phase, machine.wanted, machine.on.clone()),
        (Phase::Running, Phase::Running, Some("worker-1".into())),
        "never reported stopped: {said}"
    );
    {
        let here = coming.here.lock().unwrap();
        // Given up here it may be (a GiveUp of what this worker's storage
        // server does not hold touches nothing, and is how a worker started
        // again makes sure no TakeOver of an earlier run of it is still
        // running), never dropped, taken over or resumed.
        assert!(
            !here.dropped.contains(&volume)
                && !here
                    .disks
                    .iter()
                    .any(|(what, of)| { matches!(*what, "take over" | "resume") && *of == volume }),
            "its disk is neither dropped, taken over nor resumed here: {:?} {:?}",
            here.dropped,
            here.disks
        );
    }
    assert!(
        vmms(&coming.processes).is_empty(),
        "the vmm built ahead is ended: {:?}",
        vmms(&coming.processes)
    );
    assert!(
        !coming.processes.taps.lock().unwrap().contains(&tap()),
        "nothing of it stays on the host: its tap is removed"
    );
    assert!(
        std::fs::read_to_string(coming._directory.path().join("arriving.json"))
            .unwrap_or_default()
            .contains("\"m\""),
        "it is still kept as arriving here"
    );
    let regions: Vec<RegionName> = coming
        .memory
        .0
        .lock()
        .unwrap()
        .regions
        .keys()
        .cloned()
        .collect();
    assert_eq!(regions, Vec::<RegionName>::new(), "nor its regions");
    #[allow(
        clippy::needless_update,
        reason = "the request names only what this test means; fields added later stay at their defaults"
    )]
    let again = crate::proto::ExpectRequest {
        attempt: "again".into(),
        machine: "m".into(),
        from: "worker-0".into(),
        built: Some(built()),
        ..Default::default()
    };
    restarted
        .client
        .expect(again)
        .await
        .expect("sent again, it is expected again");
    restarted
        .client
        .pages(tokio_stream::iter(vec![page(0, 0xab)]))
        .await
        .expect("the pages are held");
    restarted
        .client
        .last(tokio_stream::iter(last(&[9, 9], 4096, 0xcd)))
        .await
        .expect("the last is taken");
    let ran = tokio::time::timeout(
        Duration::from_secs(20),
        restarted.client.run(crate::proto::RunRequest {
            machine: "m".into(),
            at: coming.local.position(),
            ..Default::default()
        }),
    )
    .await
    .expect("the run is answered");
    assert!(ran.is_ok(), "sent again, it runs here: {ran:?}");
    restarted.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_destination_started_again_after_the_last_with_the_switch_agreed_never_stops_the_machine()
{
    the_gates_restart(Found {
        agreed_first: true,
        disk_held: false,
        prepared_unsaid: false,
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_destination_started_again_after_the_last_before_the_switch_never_stops_the_machine() {
    the_gates_restart(Found {
        agreed_first: false,
        disk_held: false,
        prepared_unsaid: false,
    })
    .await;
}

/// Let go before the switch is agreed, what it holds of a machine on its way
/// here that never ran here orders no drop of its disks, even when it names
/// them: the arm an upgrade can still meet.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_on_its_way_here_let_go_at_a_start_again_never_has_its_disks_dropped() {
    the_gates_restart(Found {
        agreed_first: false,
        disk_held: true,
        prepared_unsaid: false,
    })
    .await;
}

/// A vmm built ahead of a build that does not say so reads as a machine
/// stopped here: it is ended all the same, never reported stopped, its disks
/// never let go here.
#[tokio::test(flavor = "multi_thread")]
async fn a_vmm_built_ahead_that_does_not_say_so_never_stops_the_machine() {
    the_gates_restart(Found {
        agreed_first: true,
        disk_held: false,
        prepared_unsaid: true,
    })
    .await;
}

/// The same, let go before the switch is agreed, its held disk named.
#[tokio::test(flavor = "multi_thread")]
async fn a_vmm_built_ahead_that_does_not_say_so_let_go_before_the_switch_never_drops_its_disks() {
    the_gates_restart(Found {
        agreed_first: false,
        disk_held: true,
        prepared_unsaid: true,
    })
    .await;
}
