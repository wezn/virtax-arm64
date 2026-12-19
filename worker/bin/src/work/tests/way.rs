//! A worker told to move machines through the pool: the move skips the
//! rounds and takes the hand-over, as a move whose memory is too deep for the
//! rounds' freeze does.

use super::*;

#[tokio::test]
async fn a_move_under_the_pool_way_skips_the_rounds_and_takes_the_hand_over() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || {
                State::new(
                    64 * MIB,
                    vec![Stretch {
                        on: "pool".into(),
                        from: 0,
                        to: 1 << 30,
                    }],
                )
            },
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let serving = {
        let (at, stop, storage) = (
            link_at.clone(),
            stop.clone(),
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
    let processes = Arc::new(FakeProcesses::default());
    let memory = FakeMemory::default();
    memory.0.lock().unwrap().written = vec![512 << 20, 1 << 20];
    let sockets = Sockets::default();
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
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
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
        sockets: sockets.clone(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap()
    .with_move_way(virtax_cluster::configuration::MoveWay::Pool);
    let working = tokio::spawn(worker.work(stop.clone()));
    want(&local, phase_of("m", Phase::Running)).await;

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while local.state().machines[&MachineId::from("m")].on != Some("worker-1".into()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the machine is handed over to worker-1");
    let state = local.state();
    let m = &state.machines[&MachineId::from("m")];
    assert_eq!(m.moving, None);
    let point = m
        .from
        .clone()
        .expect("the machine is carried on from its own point");
    let taken = state.points[&point]
        .taken
        .clone()
        .expect("the point was taken");
    assert!(
        state.points[&point].kept_in_pool,
        "the machine's state is in the pool"
    );
    assert!(
        taken
            .memory
            .iter()
            .flat_map(|region| &region.layers)
            .all(|layer| state.memory[layer].whole),
        "all of the machine's memory is in the pool"
    );
    assert_eq!(
        state.volumes[&VolumeName::from("m.root")].frozen.len(),
        1,
        "a machine moved through the pool is frozen once, at the switch: no rounds froze it before"
    );
    assert!(
        sockets.read().unwrap().contains_key(&MachineId::from("m")),
        "it is held, not let go, until it runs there"
    );

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.phase = Phase::Running;
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while sockets.read().unwrap().contains_key(&MachineId::from("m"))
            || !memory.0.lock().unwrap().regions.is_empty()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the worker lets the machine go once it runs on the other worker");

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}
