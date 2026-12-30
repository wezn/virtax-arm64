use super::handover::Peered;
use super::*;

#[tokio::test]
async fn a_hand_over_the_other_worker_does_not_take_in_time_is_called_off_and_the_machine_runs_on_here()
 {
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
    let peer_at = directory.path().join("worker-1.sock");
    let (peers, mut asked) = crate::peers::peers();
    let peer_serving = {
        let (at, stop) = (peer_at.clone(), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(
                    crate::proto::workers_server::WorkersServer::new(super::TakesPages(
                        peers,
                        Arc::default(),
                    )),
                ),
                &at,
                stop,
            )
            .await
        })
    };
    let forgotten = Arc::new(AtomicBool::new(false));
    let told = forgotten.clone();
    let answering = tokio::spawn(async move {
        let mut never = Vec::new();
        while let Some(asking) = asked.recv().await {
            let Some(asking) = super::took_packets(asking) else {
                continue;
            };
            if matches!(asking.asked, crate::peers::Asked::Forget { .. }) {
                told.store(true, Ordering::SeqCst);
            }
            match &asking.asked {
                crate::peers::Asked::Bring(coming) if coming.handed_over => never.push(asking),
                _ => {
                    let _ = asking.answer.send(Ok(()));
                }
            }
        }
    });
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
        cluster: Arc::new(Peered {
            local: local.clone(),
            peer: peer_at,
        }),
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
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));
    want(&local, phase_of("m", Phase::Running)).await;

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
            }
        })
        .unwrap();
    let asked_to_move = std::time::Instant::now();
    tokio::time::timeout(STILL_AFTER + Duration::from_secs(10), async {
        loop {
            let state = local.state();
            let m = &state.machines[&MachineId::from("m")];
            if m.moving.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a hand-over the other worker never takes is called off");
    let state = local.state();
    let m = &state.machines[&MachineId::from("m")];
    assert_eq!(
        m.on,
        Some("worker-0".into()),
        "the machine stays where it ran"
    );
    assert!(
        asked_to_move.elapsed() < STILL_AFTER + Duration::from_secs(8),
        "the machine is held still no longer than a moving machine may be, plus its rounds: {:?}",
        asked_to_move.elapsed()
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while local.state().machines[&MachineId::from("m")].phase != Phase::Running
            || !sockets.read().unwrap().contains_key(&MachineId::from("m"))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine runs on here");
    tokio::time::timeout(Duration::from_secs(5), async {
        while !forgotten.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the worker it was going to is told to forget it");

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
    let _ = peer_serving.await;
    answering.abort();
}

#[tokio::test]
async fn a_hand_over_taken_up_after_the_move_was_forgotten_takes_nothing() {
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
    let processes = Arc::new(FakeProcesses::default());
    let stop = CancellationToken::new();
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
    let expect = || {
        tonic::Request::new(crate::proto::ExpectRequest {
            position: 0,
            regions: Vec::new(),
            assets: false,
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
            built: None,
        })
    };

    let refused = peers.expect(expect()).await;
    assert!(
        refused.is_err(),
        "a machine not moving here is not expected"
    );
    assert!(processes.taps.lock().unwrap().is_empty());

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
            }
        })
        .unwrap();
    peers
        .expect(expect())
        .await
        .expect("a machine moving here is expected");

    let hand_over = || {
        tonic::Request::new(crate::proto::Coming {
            machine: "m".into(),
            memory: Vec::new(),
            volumes: vec!["m.root".into()],
            connections: None,
            left_behind_ms: 0,
            from: "worker-0".into(),
            handed_over: true,
            point: String::new(),
        })
    };
    let forget = || {
        tonic::Request::new(crate::proto::ForgetRequest {
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
        })
    };
    peers
        .forget(forget())
        .await
        .expect("the called-off move is forgotten");
    let late = peers.bring(hand_over()).await;
    assert!(
        late.is_err(),
        "a hand-over taken up after the move was forgotten finds nothing on its way here and takes nothing"
    );
    assert!(
        processes.taps.lock().unwrap().is_empty(),
        "nothing of the machine is left here"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !processes.running.lock().unwrap().values().any(|(_, vmm)| {
            let held = vmm.0.lock().unwrap();
            matches!(&held.holding, Some((held, _)) if held.id == "m")
                || held.held_taps == [tap.clone()]
        }),
        "no vmm here holds or runs the machine: it runs only where it ran"
    );
    stop.cancel();
    working.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_hand_over_taken_up_before_the_move_is_forgotten_leaves_nothing_once_it_is() {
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
    let processes = Arc::new(FakeProcesses::default());
    let stop = CancellationToken::new();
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
    let expect = || {
        tonic::Request::new(crate::proto::ExpectRequest {
            position: 0,
            regions: Vec::new(),
            assets: false,
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
            built: None,
        })
    };

    let refused = peers.expect(expect()).await;
    assert!(
        refused.is_err(),
        "a machine not moving here is not expected"
    );
    assert!(processes.taps.lock().unwrap().is_empty());

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
            }
        })
        .unwrap();
    peers
        .expect(expect())
        .await
        .expect("a machine moving here is expected");

    let hand_over = || {
        tonic::Request::new(crate::proto::Coming {
            machine: "m".into(),
            memory: Vec::new(),
            volumes: vec!["m.root".into()],
            connections: None,
            left_behind_ms: 0,
            from: "worker-0".into(),
            handed_over: true,
            point: String::new(),
        })
    };
    let forget = || {
        tonic::Request::new(crate::proto::ForgetRequest {
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
        })
    };
    peers
        .bring(hand_over())
        .await
        .expect("a late hand-over is taken up while the move is still expected");
    peers
        .forget(forget())
        .await
        .expect("the called-off move is forgotten after it");
    assert!(
        processes.taps.lock().unwrap().is_empty(),
        "nothing of the machine is left here"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !processes.running.lock().unwrap().values().any(|(_, vmm)| {
            let held = vmm.0.lock().unwrap();
            matches!(&held.holding, Some((held, _)) if held.id == "m")
                || held.held_taps == [tap.clone()]
        }),
        "no vmm here holds or runs the machine: it runs only where it ran"
    );
    stop.cancel();
    working.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_move_that_asks_for_a_shorter_stillness_is_called_off_beyond_it_and_not_at_the_configured_bound()
 {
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
    let peer_at = directory.path().join("worker-1.sock");
    let (peers, mut asked) = crate::peers::peers();
    let peer_serving = {
        let (at, stop) = (peer_at.clone(), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(
                    crate::proto::workers_server::WorkersServer::new(super::TakesPages(
                        peers,
                        Arc::default(),
                    )),
                ),
                &at,
                stop,
            )
            .await
        })
    };
    let forgotten = Arc::new(AtomicBool::new(false));
    let told = forgotten.clone();
    let answering = tokio::spawn(async move {
        let mut never = Vec::new();
        while let Some(asking) = asked.recv().await {
            let Some(asking) = super::took_packets(asking) else {
                continue;
            };
            if matches!(asking.asked, crate::peers::Asked::Forget { .. }) {
                told.store(true, Ordering::SeqCst);
            }
            match &asking.asked {
                crate::peers::Asked::Bring(coming) if coming.handed_over => never.push(asking),
                _ => {
                    let _ = asking.answer.send(Ok(()));
                }
            }
        }
    });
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
        cluster: Arc::new(Peered {
            local: local.clone(),
            peer: peer_at,
        }),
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
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));
    want(&local, phase_of("m", Phase::Running)).await;

    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
                m.held_still_at_most = Some(Duration::from_secs(2));
            }
        })
        .unwrap();
    let asked_to_move = std::time::Instant::now();
    tokio::time::timeout(STILL_AFTER + Duration::from_secs(10), async {
        loop {
            let state = local.state();
            let m = &state.machines[&MachineId::from("m")];
            if m.moving.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a hand-over the other worker never takes is called off");
    let state = local.state();
    let m = &state.machines[&MachineId::from("m")];
    assert_eq!(
        m.on,
        Some("worker-0".into()),
        "the machine stays where it ran"
    );
    assert!(
        asked_to_move.elapsed() < Duration::from_secs(2) + Duration::from_secs(6),
        "the machine is held still no longer than its move asked, plus its rounds, not the configured {STILL_AFTER:?}: {:?}",
        asked_to_move.elapsed()
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while local.state().machines[&MachineId::from("m")].phase != Phase::Running
            || !sockets.read().unwrap().contains_key(&MachineId::from("m"))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the machine runs on here");
    tokio::time::timeout(Duration::from_secs(5), async {
        while !forgotten.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the worker it was going to is told to forget it");

    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
    let _ = peer_serving.await;
    answering.abort();
}
