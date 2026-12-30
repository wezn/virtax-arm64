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

/// A machine of two memory regions moves with one round-0 layer frozen per
/// region, named together; each region's pages stand in place of its own
/// layer and neither layer is brought from the pool.
#[tokio::test]
async fn each_regions_pages_stand_in_place_of_its_own_round_0_layer_on_a_machine_of_two_regions() {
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
    memory.0.lock().unwrap().layers.extend([
        MemoryLayerName::from("m.base"),
        MemoryLayerName::from("m.base2"),
    ]);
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
                m.regions = vec![
                    Region {
                        at: 0,
                        size: 64 * MIB,
                        layers: vec!["m.base".into(), "m.own".into()],
                    },
                    Region {
                        at: 64 * MIB,
                        size: 64 * MIB,
                        layers: vec!["m.base2".into(), "m.own2".into()],
                    },
                ];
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
            over: "m.l0,m.l0b".into(),
            ..chunk(0, vec![0xab; 4096], 0)
        }])),
        other.pages(tokio_stream::iter(vec![chunk(
            64 * MIB + 8192,
            Vec::new(),
            4096
        )])),
    );
    assert_eq!(
        written.expect("the pages are held").into_inner().bytes,
        4096
    );
    assert_eq!(zeroed.expect("the zeros are held").into_inner().bytes, 4096);
    {
        let module = memory.0.lock().unwrap();
        let mut unders: Vec<Vec<MemoryLayerName>> = module
            .regions
            .values()
            .map(|(under, _)| under.clone())
            .collect();
        unders.sort();
        assert_eq!(
            unders,
            vec![
                vec![MemoryLayerName::from("m.base")],
                vec![MemoryLayerName::from("m.base2")]
            ],
            "a region is made over each region's layers"
        );
        assert_eq!(
            module.pages.get(&("virtax-m".to_owned(), 0)),
            Some(&vec![0xab; 4096]),
            "the pages are written at their place in the machine's memory"
        );
        assert_eq!(
            module.pages.get(&("virtax-m".to_owned(), 64 * MIB + 8192)),
            Some(&vec![0; 4096]),
            "zeros named are written as zeros"
        );
    }
    local
        .change(|state| {
            for layer in ["m.base", "m.l0", "m.last", "m.base2", "m.l0b", "m.lastb"] {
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
                        memory: vec![
                            Region {
                                at: 0,
                                size: 64 * MIB,
                                layers: vec!["m.base".into(), "m.l0".into(), "m.last".into()],
                            },
                            Region {
                                at: 64 * MIB,
                                size: 64 * MIB,
                                layers: vec!["m.base2".into(), "m.l0b".into(), "m.lastb".into()],
                            },
                        ],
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
        let mut chains: Vec<Vec<MemoryLayerName>> = module
            .regions
            .values()
            .map(|(under, _)| under.clone())
            .collect();
        chains.sort();
        assert_eq!(
            chains.len(),
            2,
            "the machine runs on two regions: {chains:?}"
        );
        for (chain, (base, l0, last)) in chains.iter().zip([
            ("m.base", "m.l0", "m.last"),
            ("m.base2", "m.l0b", "m.lastb"),
        ]) {
            assert_eq!(chain.len(), 3, "{chain:?}");
            assert_eq!(chain[0], MemoryLayerName::from(base));
            assert_ne!(chain[1], MemoryLayerName::from(l0), "{chain:?}");
            assert_eq!(chain[2], MemoryLayerName::from(last));
        }
    }
    let brings = here.lock().unwrap().brings.clone();
    assert!(
        !brings.contains(&"m.l0".to_owned()) && !brings.contains(&"m.l0b".to_owned()),
        "neither region's round-0 layer is brought from the pool: {brings:?}"
    );
    let _ = &tap;
    stop.cancel();
    working.await.unwrap().unwrap();
    let _ = serving.await;
    let _ = workers_serving.await;
}
