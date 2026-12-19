use super::*;

fn state_freezes(bench: &Bench, live: &str) {
    bench
        .local
        .change(|state| {
            state.apply(&Change::Frozen {
                volume: "m.root".into(),
                live: live.into(),
            })
        })
        .unwrap()
        .unwrap();
}

async fn until_freezes(bench: &Bench, count: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.here.lock().unwrap().freezes < count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the freeze the state names is ordered");
}

/// A worker that heard its storage server freeze a volume under one live
/// layer, while the state names another its storage server refuses, orders
/// the refused freeze once and not again on every change it hears.
#[tokio::test]
async fn a_freeze_the_storage_server_refused_is_not_ordered_again_for_the_same_live_layer() {
    let bench = Bench::new().await;
    bench.create("m", "10.64.0.3").await;
    want(&bench.local, phase_of("m", Phase::Running)).await;
    let before = bench.here.lock().unwrap().freezes;
    state_freezes(&bench, "m.root.heard");
    until_freezes(&bench, before + 1).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !bench.shared.parts.link.heard.read(|heard| {
            heard.frozen.get(&VolumeName::from("m.root")) == Some(&LayerName::from("m.root.heard"))
        }) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the worker hears its storage server froze the volume, and says so to the cluster");

    bench.here.lock().unwrap().freezing_fails = true;
    state_freezes(&bench, "m.root.stale");
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.here.lock().unwrap().refused_freezes == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the freeze the state names is ordered");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        bench.here.lock().unwrap().refused_freezes,
        1,
        "a freeze the storage server refused is ordered once, not again and again"
    );
    bench.end().await;
}

/// A volume this worker has open for a machine it runs, whose live layer a
/// copy freezes after one pass saw the volume open nowhere (the view behind
/// the machine's Running report, as right after a start): the freeze the
/// state names is still ordered here.
#[tokio::test]
async fn a_freeze_after_a_pass_that_saw_the_volume_open_nowhere_is_still_ordered() {
    let bench = Bench::new().await;
    bench.create("m", "10.64.0.3").await;
    want(&bench.local, phase_of("m", Phase::Running)).await;
    let node = bench.local.node().clone();
    let open_on = |on: Option<NodeName>| {
        bench
            .local
            .change(|state| {
                if let Some(volume) = state.volumes.get_mut(&VolumeName::from("m.root")) {
                    volume.open = on;
                }
            })
            .unwrap();
    };
    open_on(None);
    tokio::time::sleep(Duration::from_millis(500)).await;
    open_on(Some(node));
    tokio::time::sleep(Duration::from_millis(200)).await;
    let before = bench.here.lock().unwrap().freezes;
    state_freezes(&bench, "m.root.copied");
    until_freezes(&bench, before + 1).await;
    bench.end().await;
}

/// A worker started again beside a machine still running here knows nothing
/// of the live layer its storage server writes for the machine's disk; a
/// copy then freezes that disk in the state: the worker orders the freeze.
#[tokio::test]
async fn a_worker_started_again_beside_a_running_machine_freezes_what_a_copy_froze() {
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
    let lives: Arc<Mutex<BTreeMap<String, String>>> = Arc::default();
    {
        let (at, stop, storage) = (
            link_at.clone(),
            serving_stop.clone(),
            FakeStorage {
                cluster: local.clone(),
                kept: Arc::default(),
                here: Arc::default(),
                lives: lives.clone(),
            },
        );
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                stop,
            )
            .await
        });
    }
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
            spare: 0,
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
    stop.cancel();
    working.await.unwrap().unwrap();

    let sockets = Sockets::default();
    let stop = CancellationToken::new();
    let working = tokio::spawn(start(sockets.clone()).work(stop.clone()));
    tokio::time::timeout(Duration::from_secs(10), async {
        while !sockets.read().unwrap().contains_key(&MachineId::from("m")) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the restarted worker finds its machine again");
    local
        .change(|state| {
            state.apply(&Change::Frozen {
                volume: "m.root".into(),
                live: "m.root.copied".into(),
            })
        })
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while lives.lock().unwrap().get("m.root").map(String::as_str) != Some("m.root.copied") {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the freeze a copy made in the state is ordered by the worker started again");
    stop.cancel();
    working.await.unwrap().unwrap();
    serving_stop.cancel();
}

#[test]
fn a_volume_whose_storage_server_is_behind_by_several_layers_is_frozen_one_layer_at_a_time() {
    let layers = |names: &[&str]| -> Vec<LayerName> {
        names.iter().map(|name| LayerName::from(*name)).collect()
    };
    let frozen = layers(&["base", "l0", "l1"]);
    let named = LayerName::from("l2");
    let steps = |here: Option<&str>| {
        crate::work::steps(&frozen, here.map(LayerName::from).as_ref(), &named)
    };
    assert_eq!(steps(Some("l0")), layers(&["l1", "l2"]));
    assert_eq!(steps(Some("l1")), layers(&["l2"]));
    assert_eq!(steps(Some("l2")), layers(&[]));
    assert_eq!(
        steps(Some("elsewhere")),
        layers(&["l2"]),
        "a layer not in the chain goes to the state's live one"
    );
    assert_eq!(steps(None), layers(&["l2"]));
}

/// A freeze its storage server refused for a reason that passes (its live
/// layer let go for a switch that was then called off) is ordered again a
/// while later, and the layer the state named is then frozen.
#[tokio::test]
async fn a_freeze_refused_for_a_reason_that_passes_is_ordered_again_later() {
    let bench = Bench::new().await;
    bench.create("m", "10.64.0.3").await;
    want(&bench.local, phase_of("m", Phase::Running)).await;
    bench.here.lock().unwrap().freezing_fails = true;
    state_freezes(&bench, "m.root.copied");
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.here.lock().unwrap().refused_freezes == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the freeze is ordered and refused");
    let before = bench.here.lock().unwrap().freezes;
    bench.here.lock().unwrap().freezing_fails = false;
    until_freezes(&bench, before + 1).await;
    bench.end().await;
}

/// While a machine's own work is under way here (a hibernation waiting for
/// its memory to be saved, its disk frozen already), a layer the state names
/// for its disk is not frozen behind that work's back: the work orders the
/// freezes it needs itself.
#[tokio::test]
async fn nothing_is_frozen_for_a_machine_whose_own_work_is_under_way() {
    let bench = Bench::new().await;
    bench.create("m", "10.64.0.3").await;
    want(&bench.local, phase_of("m", Phase::Running)).await;
    let before = bench.here.lock().unwrap().freezes;
    bench.here.lock().unwrap().saving_slowly = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    until_freezes(&bench, before + 1).await;
    let frozen_by_the_work = bench.here.lock().unwrap().freezes;
    state_freezes(&bench, "m.root.copied");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        bench.here.lock().unwrap().freezes,
        frozen_by_the_work,
        "no freeze is ordered while the hibernation is under way"
    );
    bench.here.lock().unwrap().saving_slowly = false;
    want(&bench.local, phase_of("m", Phase::Hibernated)).await;
    bench.end().await;
}

/// A freeze the storage server refused earlier, ordered by the pass and
/// left among the refusals heard, does not make a later capture that orders
/// the same layer fail at once: the capture is taken in one hold.
#[tokio::test]
async fn a_capture_is_taken_although_a_freeze_of_the_same_layer_was_refused_before() {
    let bench = Bench::new().await;
    bench.create("m", "10.64.0.3").await;
    want(&bench.local, phase_of("m", Phase::Running)).await;
    bench.here.lock().unwrap().freezing_fails = true;
    state_freezes(&bench, "m.root.copied");
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.here.lock().unwrap().refused_freezes == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the pass's freeze is ordered and refused");
    bench.here.lock().unwrap().freezing_fails = false;
    let before = bench.here.lock().unwrap().freezes;
    want(
        &bench.local,
        Want::Capture {
            machine: "m".into(),
            point: "p".into(),
        },
    )
    .await;
    tokio::time::timeout(
        Duration::from_secs(20),
        want(&bench.local, until(Awaited::Ready { point: "p".into() })),
    )
    .await
    .expect("the capture is taken");
    assert_eq!(bench.phase("m"), Phase::Running);
    assert_eq!(
        bench.here.lock().unwrap().freezes - before,
        2,
        "one hold: the layer the state named, then its own, with no attempt refused on the old refusal"
    );
    bench.end().await;
}

#[test]
fn a_machine_held_still_steps_from_what_its_storage_server_said_and_never_behind_it() {
    let layers = |names: &[&str]| -> Vec<LayerName> {
        names.iter().map(|name| LayerName::from(*name)).collect()
    };
    let frozen = layers(&["base", "l0", "l1"]);
    let named = LayerName::from("l2");
    let held = |here: Option<&str>, own: &str| {
        crate::work::held_steps(
            &frozen,
            Some(&named),
            here.map(LayerName::from).as_ref(),
            &LayerName::from(own),
        )
    };
    assert_eq!(
        held(Some("l0"), "l2"),
        layers(&["l1", "l2"]),
        "a capture behind by one"
    );
    assert_eq!(
        held(Some("l0"), "fresh"),
        layers(&["l1", "l2", "fresh"]),
        "a hibernation behind by one"
    );
    assert_eq!(held(Some("l2"), "fresh"), layers(&["fresh"]), "caught up");
    assert_eq!(
        held(Some("frozen-not-applied"), "fresh"),
        layers(&["fresh"]),
        "ahead of the state: a freeze the state has not applied yet; nothing behind it is ordered"
    );
    assert_eq!(
        held(None, "l2"),
        layers(&["l2"]),
        "not known: the state's own"
    );
}
