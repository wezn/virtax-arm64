use super::*;

/// The cluster may list a layer of memory as here, on this worker's own
/// copy, while the host module has let it go: a bring brings such a layer
/// again, so that a region can be made over it.
#[tokio::test]
async fn a_layer_the_cluster_lists_here_but_the_host_module_let_go_is_brought_again() {
    let directory = tempfile::tempdir().unwrap();
    let local = Arc::new(
        Local::open(
            "worker-0".into(),
            directory.path().join("record.json"),
            || State::new(64 * MIB, Vec::new()),
        )
        .unwrap(),
    );
    let layer = MemoryLayerName::from("mch_a.18ed");
    local
        .change(|state| {
            state.memory.insert(
                layer.clone(),
                crate::state::MemoryLayer {
                    size: 64 * MIB,
                    segments: Vec::new(),
                    whole: true,
                    here: BTreeSet::from([NodeName::from("worker-0")]),
                },
            );
        })
        .unwrap();
    let stop = CancellationToken::new();
    let link_at = directory.path().join("link.sock");
    let storage = FakeStorage {
        cluster: local.clone(),
        kept: Arc::default(),
        here: Arc::default(),
        lives: Arc::default(),
    };
    let (at, serving_stop) = (link_at.clone(), stop.clone());
    tokio::spawn(async move {
        virtax_program::serve_unix(
            tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
            &at,
            serving_stop,
        )
        .await
    });
    let memory = FakeMemory::default();
    let worker = Worker::new(Parts {
        cluster: local.clone(),
        link: Link::open(link_at, local.clone()),
        memory: Arc::new(memory.clone()),
        processes: Arc::new(FakeProcesses::default()),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.path().join("vmm"),
            blocks: directory.path().join("blocks.sock"),
            held: directory.path().join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let mut hand = Hand {
        shared: Arc::clone(&worker.shared),
        running: None,
        using: Vec::new(),
        stopping: CancellationToken::new(),
        at: 0,
        triggered: None,
        still: None,
        attempt: String::new(),
        again: 0,
        slowed: None,
        stalls: 0,
        fresh: 0,
        why_ended: None,
        faulted: false,
        ended: None,
        forget_again: None,
    };
    hand.bring(None, std::slice::from_ref(&layer))
        .await
        .expect("the layer is brought");
    assert!(
        memory.0.lock().unwrap().layers.contains(&layer),
        "the host module holds the layer once it is brought"
    );
    assert!(
        local.state().memory[&layer]
            .here
            .contains(&NodeName::from("worker-0")),
        "and the cluster lists it here again"
    );
    stop.cancel();
}
