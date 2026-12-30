use super::*;

/// What a machine handed over to this worker starts from is brought ahead of
/// the agreed move: its point's state, as soon as this worker's view has the
/// point kept. Nothing is taken or started before the move is agreed.
#[tokio::test]
async fn the_state_of_a_machine_handed_over_here_is_brought_before_the_move_is_agreed() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-1".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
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
                nets: eth0("10.64.0.3"),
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
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-0".into());
                m.wanted = Phase::Stopped;
            }
        })
        .unwrap();
    let stop = CancellationToken::new();
    let here: Arc<Mutex<Here>> = Arc::default();
    let kept: Arc<Mutex<BTreeMap<String, Vec<u8>>>> = Arc::default();
    kept.lock()
        .unwrap()
        .insert(String::from("m.moved"), vec![4, 2]);
    let serving = {
        let storage = FakeStorage {
            cluster: local.clone(),
            kept: kept.clone(),
            here: here.clone(),
            lives: Arc::default(),
        };
        let (at, stop) = (directory.path().join("link.sock"), stop.clone());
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
    let (peers, asked) = crate::peers::peers();
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(directory.path().join("link.sock"), local.clone()),
        memory: Arc::new(FakeMemory::default()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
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
    let tap = crate::taps::first("vx", "m", "eth0");
    use crate::proto::workers_server::Workers;

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
            }
            state.points.insert(
                PointId::from("m.moved"),
                Point {
                    of: MachineId::from("m"),
                    kept: Kept::ForTheMachineAlone,
                    shape: state.machines[&MachineId::from("m")].shape.clone(),
                    boot: state.machines[&MachineId::from("m")].boot.clone(),
                    taken: Some(crate::state::Taken {
                        of: None,
                        on: "worker-0".into(),
                        state: Saved(Vec::new()),
                        memory: Vec::new(),
                        disks: Vec::new(),
                        tops: std::collections::BTreeMap::new(),
                    }),
                    kept_in_pool: true,
                    blocks: Vec::new(),
                    segments: Vec::new(),
                    disks: Vec::new(),
                    ready: true,
                    failed: false,
                },
            );
        })
        .unwrap();
    peers
        .expect(tonic::Request::new(crate::proto::ExpectRequest {
            position: 0,
            regions: Vec::new(),
            assets: false,
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
            built: None,
        }))
        .await
        .expect("a machine moving here is expected");
    peers
        .bring(tonic::Request::new(crate::proto::Coming {
            machine: "m".into(),
            memory: Vec::new(),
            volumes: vec!["m.root".into()],
            connections: None,
            left_behind_ms: 0,
            from: "worker-0".into(),
            handed_over: true,
            point: "m.moved".into(),
        }))
        .await
        .expect("what of the machine is in the pool is taken");
    tokio::time::timeout(Duration::from_secs(10), async {
        while !here
            .lock()
            .unwrap()
            .fetches
            .contains(&String::from("m.moved"))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the point's state is brought ahead");
    assert_eq!(
        local.state().machines[&MachineId::from("m")].on,
        Some("worker-0".into()),
        "the move is not agreed yet"
    );
    assert!(
        processes.taken_with_state() == 0,
        "the machine is not taken before the move is agreed"
    );
    let _ = &tap;
    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
}
