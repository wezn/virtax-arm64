use super::*;

fn chunk(at: u64, data: Vec<u8>, zeros: u64) -> crate::proto::PageChunk {
    crate::proto::PageChunk {
        machine: "m".into(),
        round: 0,
        at,
        data: data.into(),
        zeros,
        over: String::new(),
        runs: Vec::new(),
        attempt: String::new(),
        again: 0,
    }
}

/// A machine's pages that come straight from the worker it moves from are
/// written into regions made here over the layers the pool brought, as each
/// region's own layer, several senders at once; a move called off lets them
/// go.
#[tokio::test]
async fn a_coming_machines_pages_are_written_into_its_regions_here_and_let_go_if_it_does_not_come()
{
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
    let memory = FakeMemory::default();
    memory
        .0
        .lock()
        .unwrap()
        .layers
        .insert(MemoryLayerName::from("m.base"));
    let (peers, asked) = crate::peers::peers();
    let workers_at = directory.path().join("workers.sock");
    let workers_serving = {
        let (at, stop) = (workers_at.clone(), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder()
                    .add_service(crate::proto::workers_server::WorkersServer::new(peers)),
                &at,
                stop,
            )
            .await
        })
    };
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(directory.path().join("link.sock"), local.clone()),
        memory: Arc::new(memory.clone()),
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
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
                m.regions = vec![Region {
                    at: 0,
                    size: 64 * MIB,
                    layers: vec!["m.base".into(), "m.own".into()],
                }];
            }
        })
        .unwrap();
    let mut client = crate::proto::workers_client::WorkersClient::new(
        virtax_program::unix_channel(workers_at.clone()),
    );
    client
        .expect(crate::proto::ExpectRequest {
            position: 0,
            regions: Vec::new(),
            assets: false,
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
            built: None,
        })
        .await
        .expect("a machine moving here is expected");
    let (mut one, mut other) = (client.clone(), client.clone());
    let (written, zeroed) = tokio::join!(
        one.pages(tokio_stream::iter(vec![chunk(0, vec![0xab; 4096], 0)])),
        other.pages(tokio_stream::iter(vec![chunk(8192, Vec::new(), 4096)])),
    );
    assert_eq!(
        written.expect("the pages are held").into_inner().bytes,
        4096
    );
    assert_eq!(zeroed.expect("the zeros are held").into_inner().bytes, 4096);
    {
        let module = memory.0.lock().unwrap();
        assert_eq!(
            module.regions.len(),
            1,
            "one region is made, however many send"
        );
        let (under, _) = module.regions.values().next().unwrap();
        assert_eq!(under, &vec![MemoryLayerName::from("m.base")]);
        assert_eq!(
            module.pages.get(&("virtax-m".to_owned(), 0)),
            Some(&vec![0xab; 4096]),
            "the pages are written at their place in the machine's memory"
        );
        assert_eq!(
            module.pages.get(&("virtax-m".to_owned(), 8192)),
            Some(&vec![0; 4096]),
            "zeros named are written as zeros"
        );
    }
    client
        .forget(crate::proto::ForgetRequest {
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
        })
        .await
        .expect("a move called off is forgotten");
    {
        let module = memory.0.lock().unwrap();
        assert!(module.regions.is_empty(), "the region is let go");
        assert_eq!(module.unmapped, vec!["virtax-m".to_owned()]);
    }
    let _ = &tap;
    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
    let _ = workers_serving.await;
}

#[tokio::test]
async fn the_pages_sent_straight_stand_in_place_of_the_layer_they_were_sent_from_and_it_is_not_brought()
 {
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
    let memory = FakeMemory::default();
    memory
        .0
        .lock()
        .unwrap()
        .layers
        .insert(MemoryLayerName::from("m.base"));
    let (peers, asked) = crate::peers::peers();
    let workers_at = directory.path().join("workers.sock");
    let workers_serving = {
        let (at, stop) = (workers_at.clone(), stop.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder()
                    .add_service(crate::proto::workers_server::WorkersServer::new(peers)),
                &at,
                stop,
            )
            .await
        })
    };
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(directory.path().join("link.sock"), local.clone()),
        memory: Arc::new(memory.clone()),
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
    local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = Some("worker-1".into());
                m.regions = vec![Region {
                    at: 0,
                    size: 64 * MIB,
                    layers: vec!["m.base".into(), "m.own".into()],
                }];
            }
        })
        .unwrap();
    let mut client = crate::proto::workers_client::WorkersClient::new(
        virtax_program::unix_channel(workers_at.clone()),
    );
    client
        .expect(crate::proto::ExpectRequest {
            position: 0,
            regions: Vec::new(),
            assets: false,
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
            built: None,
        })
        .await
        .expect("a machine moving here is expected");
    let (mut one, mut other) = (client.clone(), client.clone());
    let (written, zeroed) = tokio::join!(
        one.pages(tokio_stream::iter(vec![crate::proto::PageChunk {
            over: "m.l0".into(),
            ..chunk(0, vec![0xab; 4096], 0)
        }])),
        other.pages(tokio_stream::iter(vec![chunk(8192, Vec::new(), 4096)])),
    );
    assert_eq!(
        written.expect("the pages are held").into_inner().bytes,
        4096
    );
    assert_eq!(zeroed.expect("the zeros are held").into_inner().bytes, 4096);
    {
        let module = memory.0.lock().unwrap();
        assert_eq!(
            module.regions.len(),
            1,
            "one region is made, however many send"
        );
        let (under, _) = module.regions.values().next().unwrap();
        assert_eq!(under, &vec![MemoryLayerName::from("m.base")]);
        assert_eq!(
            module.pages.get(&("virtax-m".to_owned(), 0)),
            Some(&vec![0xab; 4096]),
            "the pages are written at their place in the machine's memory"
        );
        assert_eq!(
            module.pages.get(&("virtax-m".to_owned(), 8192)),
            Some(&vec![0; 4096]),
            "zeros named are written as zeros"
        );
    }
    local
        .change(|state| {
            for layer in ["m.base", "m.l0", "m.last"] {
                state.memory.insert(
                    MemoryLayerName::from(layer),
                    crate::state::MemoryLayer {
                        size: 64 * MIB,
                        segments: Vec::new(),
                        whole: true,
                        here: BTreeSet::new(),
                    },
                );
            }
            let shape = state.machines[&MachineId::from("m")].shape.clone();
            let boot = state.machines[&MachineId::from("m")].boot.clone();
            state.points.insert(
                PointId::from("m.moved"),
                Point {
                    of: MachineId::from("m"),
                    kept: Kept::ForTheMachineAlone,
                    shape,
                    boot,
                    taken: Some(crate::state::Taken {
                        of: None,
                        on: "worker-0".into(),
                        state: Saved(Vec::new()),
                        memory: vec![Region {
                            at: 0,
                            size: 64 * MIB,
                            layers: vec!["m.base".into(), "m.l0".into(), "m.last".into()],
                        }],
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
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.on = Some("worker-1".into());
                m.moving = None;
                m.from = Some(PointId::from("m.moved"));
                m.phase = Phase::Stopped;
                m.wanted = Phase::Running;
            }
        })
        .unwrap();
    want(&local, phase_of("m", Phase::Running)).await;
    {
        let module = memory.0.lock().unwrap();
        let chains: Vec<Vec<MemoryLayerName>> = module
            .regions
            .values()
            .map(|(under, _)| under.clone())
            .collect();
        assert_eq!(chains.len(), 1, "the machine runs on one region");
        let chain = &chains[0];
        assert_eq!(chain.len(), 3, "{chain:?}");
        assert_eq!(chain[0], MemoryLayerName::from("m.base"));
        assert_ne!(chain[1], MemoryLayerName::from("m.l0"), "{chain:?}");
        assert_eq!(chain[2], MemoryLayerName::from("m.last"));
        assert_eq!(
            module.unmapped,
            vec!["virtax-m".to_owned()],
            "this worker's own mapping is let go before the vmm takes the memory"
        );
    }
    assert!(
        !here.lock().unwrap().brings.contains(&"m.l0".to_owned()),
        "the layer the pages were sent from is not brought from the pool: {:?}",
        here.lock().unwrap().brings
    );
    assert!(here.lock().unwrap().brings.contains(&"m.last".to_owned()));
    let _ = &tap;
    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
    let _ = workers_serving.await;
}
