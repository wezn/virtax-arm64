use super::handover::{Peered, Recorded};
use super::*;

/// A worker on its own program, beside the cluster, its storage server and
/// worker-1 that stay: how to stop it, and its work.
struct Program {
    stop: CancellationToken,
    working: tokio::task::JoinHandle<anyhow::Result<()>>,
}

fn start(
    local: &Arc<Local>,
    seen: &Arc<Mutex<Vec<Change>>>,
    peer_at: &Path,
    link_at: &Path,
    directory: &Path,
    memory: &FakeMemory,
    processes: &Arc<FakeProcesses>,
) -> Program {
    let stop = CancellationToken::new();
    let worker = Worker::new(Parts {
        cluster: Arc::new(Recorded {
            inner: Peered {
                local: local.clone(),
                peer: peer_at.to_owned(),
            },
            seen: seen.clone(),
        }),
        link: Link::open(link_at.to_owned(), local.clone()),
        memory: Arc::new(memory.clone()),
        processes: processes.clone(),
        paths: Paths {
            vmm: "virtax-vmm".into(),
            vmms: directory.join("vmm"),
            blocks: directory.join("blocks.sock"),
            held: directory.join("held.json"),
            taps: "vx".into(),
        },
        spare: 1,
        sockets: Sockets::default(),
        maker: None,
        network: None,
        nets: nets(),
    })
    .unwrap();
    let working = tokio::spawn(worker.work(stop.clone()));
    Program { stop, working }
}

/// A hold cut after it froze the machine's region and before it kept what it
/// froze (the worker stopped meanwhile) leaves the region with a fresh own
/// layer that held.json does not name, the one it names frozen under it.
/// Started again, the worker takes the region up as the host module has it,
/// so a move through the rounds sends every page: those the machine wrote
/// into the fresh own layer since, whose marks the rounds' first ask takes,
/// as well as those of the layer frozen.
#[tokio::test]
async fn a_move_after_a_hold_cut_before_it_was_kept_sends_every_page_written_since() {
    moved_after_a_cut_hold(Listing::Lists).await;
}

/// As above, with a host module that cannot list its regions (ABI 1): the
/// region is marked unsure, and its move sends the whole of it.
#[tokio::test]
async fn a_move_after_a_cut_hold_with_a_module_that_cannot_list_its_regions_sends_the_whole_region()
{
    moved_after_a_cut_hold(Listing::Cannot).await;
}

/// As above, with a host module whose listing fails as the worker starts.
#[tokio::test]
async fn a_move_after_a_cut_hold_with_a_failing_listing_sends_the_whole_region() {
    moved_after_a_cut_hold(Listing::Fails).await;
}

/// The machine run, its worker stopped, its region frozen behind the
/// record's back as a cut hold leaves it, with a page written into the fresh
/// own layer since, the worker started again with a host module that answers
/// what its regions are as `listing` says, and the machine moved through the
/// rounds.
async fn moved_after_a_cut_hold(listing: Listing) {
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
    let sent: Arc<Mutex<Vec<crate::proto::PageChunk>>> = Arc::default();
    let (peers, mut asked) = crate::peers::peers();
    let peer_serving = {
        let (at, stop, pages) = (peer_at.clone(), stop.clone(), sent.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(
                    crate::proto::workers_server::WorkersServer::new(super::TakesPages(
                        peers, pages,
                    )),
                ),
                &at,
                stop,
            )
            .await
        })
    };
    let answering = tokio::spawn(async move {
        while let Some(asking) = asked.recv().await {
            if let Some(asking) = super::took_packets(asking) {
                let _ = asking.answer.send(Ok(()));
            }
        }
    });
    let processes = Arc::new(FakeProcesses::default());
    let memory = FakeMemory::default();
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
    let seen: Arc<Mutex<Vec<Change>>> = Arc::default();
    let first = start(
        &local,
        &seen,
        &peer_at,
        &link_at,
        directory.path(),
        &memory,
        &processes,
    );
    want(&local, phase_of("m", Phase::Running)).await;
    first.stop.cancel();
    first.working.await.unwrap().unwrap();

    let (region, recorded) = {
        let module = memory.0.lock().unwrap();
        let (region, (_, own)) = module.regions.iter().next().expect("the machine's region");
        (region.clone(), own.clone())
    };
    // Named as the worker names every own layer it makes for machine m.
    let fresh = MemoryLayerName::from("m.c07");
    crate::memory::Memory::freeze(&memory, &region, &fresh).expect("the hold's freeze");
    let before_hold = (4 << 20, 4096);
    let written_since = (20 << 20, 4096);
    {
        let mut module = memory.0.lock().unwrap();
        module.layer_holds = [
            (recorded.clone(), vec![before_hold]),
            (fresh.clone(), vec![written_since]),
        ]
        .into();
        module.pending = vec![written_since];
        module.listing = listing;
    }

    let second = start(
        &local,
        &seen,
        &peer_at,
        &link_at,
        directory.path(),
        &memory,
        &processes,
    );
    // As the worker started again keeps it, before the move changes it.
    let held: serde_json::Value =
        serde_json::from_slice(&std::fs::read(directory.path().join("held.json")).unwrap())
            .unwrap();
    // A listing that failed as the worker started answers by the move: a
    // hold freezes nothing the module has not just said is the machine's.
    if listing == Listing::Fails {
        memory.0.lock().unwrap().listing = Listing::Lists;
    }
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
    let carried = |at: u64| {
        sent.lock().unwrap().iter().any(|chunk| {
            let len = match chunk.data.is_empty() {
                true => chunk.zeros,
                false => chunk.data.len() as u64,
            };
            match chunk.runs.is_empty() {
                true => chunk.at <= at && at < chunk.at + len,
                false => chunk
                    .runs
                    .iter()
                    .any(|run| run.at <= at && at < run.at + run.len),
            }
        })
    };
    assert!(
        carried(written_since.0),
        "a page the machine wrote into the own layer its record did not name reaches worker-1, though the rounds' first ask took its mark"
    );
    assert!(
        carried(before_hold.0),
        "a page of the layer frozen by the hold reaches worker-1"
    );

    let taken_up = &held["m"]["regions"][0];
    match listing {
        Listing::Lists => {
            assert_eq!(
                taken_up["own"], fresh.0,
                "the region is taken up with the host module's own layer: {held}"
            );
            assert_eq!(
                taken_up["under"].as_array().and_then(|under| under.last()),
                Some(&serde_json::Value::from(recorded.0.clone())),
                "the own layer recorded is kept as frozen right under it: {held}"
            );
            assert!(taken_up.get("unsure").is_none(), "nor is it unsure: {held}");
        }
        Listing::Cannot | Listing::Fails => {
            assert_eq!(
                taken_up["own"], recorded.0,
                "the region is taken up as recorded: {held}"
            );
            assert_eq!(
                taken_up["unsure"], true,
                "and marked unsure, so that its move sends the whole of it: {held}"
            );
        }
    }
    let state = local.state();
    let point = state.machines[&MachineId::from("m")]
        .from
        .clone()
        .expect("the machine is carried on from the point its hold took");
    let layers: Vec<MemoryLayerName> = state.points[&point]
        .taken
        .clone()
        .expect("the point was taken")
        .memory
        .iter()
        .flat_map(|region| region.layers.clone())
        .collect();
    assert!(
        layers.contains(&recorded) && layers.contains(&fresh),
        "the point the hold takes after the restart, as a capture's or a hibernation's would, stands on the layer the cut hold froze and on the own layer it left: {layers:?}"
    );
    second.stop.cancel();
    second.working.await.unwrap().unwrap();
    stop.cancel();
    let _ = serving.await;
    let _ = peer_serving.await;
    answering.abort();
}

fn region(name: &str, under: &[&str], own: &str) -> HeldRegion {
    HeldRegion {
        name: RegionName::from(name),
        at: 0,
        size: 4096,
        under: under
            .iter()
            .map(|layer| MemoryLayerName::from(*layer))
            .collect(),
        own: MemoryLayerName::from(own),
        unsure: false,
    }
}

/// What the worker holds: machine m with `regions`.
fn holding(regions: Vec<HeldRegion>) -> super::super::Held {
    super::super::Held(
        [(
            MachineId::from("m"),
            HeldMachine {
                regions,
                ..HeldMachine::default()
            },
        )]
        .into(),
    )
}

/// A fake host module with these regions, each its layers under and own.
fn module_with(regions: &[(&str, &[&str], &str)]) -> FakeMemory {
    let memory = FakeMemory::default();
    {
        let mut module = memory.0.lock().unwrap();
        for (name, under, own) in regions {
            let under: Vec<MemoryLayerName> = under
                .iter()
                .map(|layer| MemoryLayerName::from(*layer))
                .collect();
            module.layers.extend(under.iter().cloned());
            module.regions.insert(
                RegionName::from(*name),
                (under, MemoryLayerName::from(*own)),
            );
            // Made for the memory of the machine its own layer is named for.
            let machine = own.split_once('.').map_or("m", |(machine, _)| machine);
            module.mapped.insert(
                RegionName::from(*name),
                super::super::memory_name(&MachineId::from(machine)),
            );
        }
    }
    memory
}

fn regions_of(held: &super::super::Held) -> Vec<HeldRegion> {
    held.0[&MachineId::from("m")].regions.clone()
}

/// Of a machine's several regions only the one a cut hold froze changes: it
/// takes the module's own layer, the own recorded right under it, and it is
/// not unsure, as the others are not.
#[test]
fn of_several_regions_only_the_one_a_cut_hold_froze_is_taken_up_anew() {
    let mut held = holding(vec![
        region("r1", &["u1"], "o1"),
        region("r2", &["u2"], "o2"),
        region("r3", &[], "o3"),
    ]);
    let memory = module_with(&[
        ("r1", &["u1"], "o1"),
        ("r2", &["u2", "o2"], "m.2"),
        ("r3", &[], "o3"),
    ]);
    assert!(held.take_up(&memory), "the record changed");
    assert_eq!(
        regions_of(&held),
        vec![
            region("r1", &["u1"], "o1"),
            region("r2", &["u2", "o2"], "m.2"),
            region("r3", &[], "o3"),
        ]
    );
    assert!(
        !held.take_up(&memory),
        "taken up once, it is as the module has it"
    );
}

/// The own layer recorded goes under the module's own without asking the
/// module whether it has it: an ask that fails as the worker starts must not
/// leave out the pages it holds.
#[test]
fn the_own_recorded_goes_under_though_asking_about_it_fails() {
    let mut held = holding(vec![region("r1", &["u1"], "o1")]);
    let memory = module_with(&[("r1", &["u1", "o1"], "m.1")]);
    memory
        .0
        .lock()
        .unwrap()
        .held_fails
        .insert(MemoryLayerName::from("o1"));
    assert!(held.take_up(&memory));
    assert_eq!(regions_of(&held), vec![region("r1", &["u1", "o1"], "m.1")]);
}

/// A module that cannot list its regions, or whose listing fails, leaves
/// every region held as recorded and unsure. A later start whose module
/// lists them ends it for a region whose own is the one recorded, and keeps
/// it for one whose own is not: a layer between may be missing there.
#[test]
fn regions_a_module_cannot_list_are_unsure_until_it_says_they_are_as_recorded() {
    for listing in [Listing::Cannot, Listing::Fails] {
        let mut held = holding(vec![region("r1", &["u1"], "o1"), region("r2", &[], "o2")]);
        let memory = module_with(&[("r1", &["u1"], "o1"), ("r2", &["o2"], "m.2")]);
        memory.0.lock().unwrap().listing = listing;
        assert!(held.take_up(&memory), "{listing:?}: the record changed");
        let unsure = |held: &super::super::Held| {
            regions_of(held)
                .iter()
                .map(|region| (region.own.0.clone(), region.unsure))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            unsure(&held),
            vec![("o1".to_owned(), true), ("o2".to_owned(), true)],
            "{listing:?}: as recorded, and unsure"
        );
        assert!(!held.take_up(&memory), "{listing:?}: unsure already");

        memory.0.lock().unwrap().listing = Listing::Lists;
        assert!(held.take_up(&memory));
        assert_eq!(
            unsure(&held),
            vec![("o1".to_owned(), false), ("m.2".to_owned(), true)],
            "{listing:?}: sure where the module's own is the one recorded, still unsure where it is not"
        );
    }
}

/// A region held that the listing at the worker's start does not name is
/// gone: nothing makes or removes a region while the worker starts, and a
/// module loaded anew lists none of what was recorded. It is dropped from the
/// record, so no later remove, freeze or read of the machine takes that name
/// for a region the module makes since for another machine.
#[test]
fn a_held_region_the_listing_at_the_start_does_not_name_is_dropped() {
    let mut held = holding(vec![region("r1", &["u1"], "o1"), region("r2", &[], "o2")]);
    let memory = module_with(&[("r1", &["u1"], "o1")]);
    assert!(held.take_up(&memory), "the record changed");
    assert_eq!(regions_of(&held), vec![region("r1", &["u1"], "o1")]);
    assert!(!held.take_up(&memory), "dropped once");
}

/// After the host module was loaded anew it names regions afresh, so a name
/// held.json recorded for machine m may be one the module has made since
/// for another machine. Such a region is dropped from m's record: nothing of
/// m freezes, reads or removes it. A region of m's own, under the same name
/// or another, is taken up as before.
#[test]
fn a_region_recorded_for_a_machine_that_the_module_made_since_for_another_is_dropped() {
    let mut held = holding(vec![
        region("region-1", &["u1"], "m.1"),
        region("region-2", &[], "m.2"),
    ]);
    let memory = module_with(&[
        ("region-1", &["uo"], "other.5"),
        ("region-2", &["m.2"], "m.3"),
    ]);
    assert!(held.take_up(&memory), "the record changed");
    assert_eq!(
        regions_of(&held),
        vec![region("region-2", &["m.2"], "m.3")],
        "region-1 is the other machine's now: it is m's no longer"
    );
}

/// The reported case, through the worker: machine m ran, the host started
/// again and the host module was loaded anew, and the name held.json records
/// for m's region is now that of a region the module made for another
/// machine. A capture of m, asked as a person asks it after the restart,
/// freezes nothing of the other machine's region, keeps none of its layers
/// in m's point, and removes nothing of it.
#[tokio::test]
async fn a_capture_after_the_module_named_another_machine_s_region_as_recorded_takes_nothing_of_it()
{
    took_after_the_module_named_another_machine_s_region(Took::Capture).await;
}

/// As above, for a hibernation of m.
#[tokio::test]
async fn a_hibernation_after_the_module_named_another_machine_s_region_as_recorded_takes_nothing_of_it()
 {
    took_after_the_module_named_another_machine_s_region(Took::Hibernation).await;
}

/// As above, for a move of m through the pool's point.
#[tokio::test]
async fn a_move_after_the_module_named_another_machine_s_region_as_recorded_takes_nothing_of_it() {
    took_after_the_module_named_another_machine_s_region(Took::Move).await;
}

/// A hold lists the module's regions again right before it freezes: one
/// whose listing fails then freezes nothing, and no point of it is taken.
#[tokio::test]
async fn a_capture_whose_listing_fails_at_its_hold_freezes_nothing() {
    took_after_the_module_named_another_machine_s_region(Took::CaptureListingFails).await;
}

/// A stop whose listing fails removes none of the machine's regions: whose
/// they are cannot be told; once the module lists them, they go.
#[tokio::test]
async fn a_stop_whose_listing_fails_removes_none_of_its_regions_until_it_answers() {
    took_after_the_module_named_another_machine_s_region(Took::StopListingFails).await;
}

/// A capture of a running machine whose recorded region the listing leaves
/// out, however long, is refused: never taken without that region, which
/// the machine's vmm maps, and which a point without it would lack.
#[tokio::test]
async fn a_capture_of_a_region_never_listed_is_refused_never_taken_without_it() {
    took_after_the_module_named_another_machine_s_region(Took::CaptureRegionNeverListed).await;
}

/// What is asked of m after the restart: each takes a point of its memory.
#[derive(Debug, Clone, Copy)]
enum Took {
    Capture,
    Hibernation,
    Move,
    CaptureListingFails,
    StopListingFails,
    CaptureRegionNeverListed,
}

async fn took_after_the_module_named_another_machine_s_region(took: Took) {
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
    let sent: Arc<Mutex<Vec<crate::proto::PageChunk>>> = Arc::default();
    let (peers, mut asked) = crate::peers::peers();
    let peer_serving = {
        let (at, stop, pages) = (peer_at.clone(), stop.clone(), sent.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(
                    crate::proto::workers_server::WorkersServer::new(super::TakesPages(
                        peers, pages,
                    )),
                ),
                &at,
                stop,
            )
            .await
        })
    };
    let answering = tokio::spawn(async move {
        while let Some(asking) = asked.recv().await {
            if let Some(asking) = super::took_packets(asking) {
                let _ = asking.answer.send(Ok(()));
            }
        }
    });
    let processes = Arc::new(FakeProcesses::default());
    let memory = FakeMemory::default();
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
    let seen: Arc<Mutex<Vec<Change>>> = Arc::default();
    let first = start(
        &local,
        &seen,
        &peer_at,
        &link_at,
        directory.path(),
        &memory,
        &processes,
    );
    want(&local, phase_of("m", Phase::Running)).await;
    first.stop.cancel();
    first.working.await.unwrap().unwrap();

    let (recorded_name, recorded_own) = {
        let module = memory.0.lock().unwrap();
        let (region, (_, own)) = module.regions.iter().next().expect("the machine's region");
        (region.clone(), own.clone())
    };
    let theirs = MemoryLayerName::from("other.5");
    let under_theirs = MemoryLayerName::from("other-base");
    // Loaded anew: m's region is made again under a fresh name, and the name
    // recorded for it is another machine's region now. A stop's case keeps
    // m's region under its name: what it shows is the listing's failure.
    if !matches!(
        took,
        Took::StopListingFails | Took::CaptureRegionNeverListed
    ) {
        let mut module = memory.0.lock().unwrap();
        let mine = module.regions.remove(&recorded_name).expect("m's region");
        module.regions.insert(RegionName::from("region-9"), mine);
        module.mapped.insert(
            RegionName::from("region-9"),
            super::super::memory_name(&MachineId::from("m")),
        );
        module.layers.insert(under_theirs.clone());
        module.regions.insert(
            recorded_name.clone(),
            (vec![under_theirs.clone()], theirs.clone()),
        );
        module.mapped.insert(
            recorded_name.clone(),
            super::super::memory_name(&MachineId::from("other")),
        );
    }
    let second = start(
        &local,
        &seen,
        &peer_at,
        &link_at,
        directory.path(),
        &memory,
        &processes,
    );
    if let Took::CaptureRegionNeverListed = took {
        memory
            .0
            .lock()
            .unwrap()
            .unlisted
            .insert(recorded_name.clone());
        want(
            &local,
            Want::Capture {
                machine: "m".into(),
                point: "p1".into(),
            },
        )
        .await;
        // Past the three listings the bound once counted, whatever the
        // passes' backoff.
        tokio::time::sleep(Duration::from_secs(15)).await;
        assert!(
            local
                .state()
                .points
                .get(&PointId::from("p1"))
                .is_none_or(|point| point.taken.is_none()),
            "no point is taken without the region the listing leaves out"
        );
        let held: serde_json::Value =
            serde_json::from_slice(&std::fs::read(directory.path().join("held.json")).unwrap())
                .unwrap();
        assert!(
            held["m"]["regions"]
                .as_array()
                .is_some_and(|regions| regions
                    .iter()
                    .any(|region| region["name"] == recorded_name.0)),
            "the region stays recorded: {held}"
        );
        second.stop.cancel();
        second.working.await.unwrap().unwrap();
        stop.cancel();
        let _ = serving.await;
        let _ = peer_serving.await;
        answering.abort();
        return;
    }
    if let Took::StopListingFails = took {
        memory.0.lock().unwrap().listing = Listing::Fails;
        want(
            &local,
            Want::Want {
                machine: "m".into(),
                phase: Phase::Stopped,
            },
        )
        .await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(
            memory
                .0
                .lock()
                .unwrap()
                .regions
                .contains_key(&recorded_name),
            "none of m's regions is removed while the listing fails"
        );
        memory.0.lock().unwrap().listing = Listing::Lists;
        tokio::time::timeout(Duration::from_secs(20), async {
            while memory
                .0
                .lock()
                .unwrap()
                .regions
                .contains_key(&recorded_name)
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("once the module answers, m's region is removed");
        second.stop.cancel();
        second.working.await.unwrap().unwrap();
        stop.cancel();
        let _ = serving.await;
        let _ = peer_serving.await;
        answering.abort();
        return;
    }
    if let Took::CaptureListingFails = took {
        memory.0.lock().unwrap().listing = Listing::Fails;
        let frozen_before = memory.0.lock().unwrap().regions.clone();
        want(
            &local,
            Want::Capture {
                machine: "m".into(),
                point: "p1".into(),
            },
        )
        .await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(
            local
                .state()
                .points
                .get(&PointId::from("p1"))
                .is_none_or(|point| point.taken.is_none()),
            "no point is taken while the module does not say what its regions are"
        );
        assert_eq!(
            memory.0.lock().unwrap().regions,
            frozen_before,
            "nothing is frozen"
        );
        second.stop.cancel();
        second.working.await.unwrap().unwrap();
        stop.cancel();
        let _ = serving.await;
        let _ = peer_serving.await;
        answering.abort();
        return;
    }
    match took {
        Took::Capture
        | Took::CaptureListingFails
        | Took::StopListingFails
        | Took::CaptureRegionNeverListed => {
            want(
                &local,
                Want::Capture {
                    machine: "m".into(),
                    point: "p1".into(),
                },
            )
            .await;
        }
        Took::Hibernation => {
            want(
                &local,
                Want::Want {
                    machine: "m".into(),
                    phase: Phase::Hibernated,
                },
            )
            .await;
        }
        Took::Move => {
            local
                .change(|state| {
                    if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                        m.moving = Some("worker-1".into());
                    }
                })
                .unwrap();
        }
    }
    let point = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let state = local.state();
            let point = match took {
                Took::Capture
                | Took::CaptureListingFails
                | Took::StopListingFails
                | Took::CaptureRegionNeverListed => Some(PointId::from("p1")),
                Took::Hibernation | Took::Move => {
                    state.machines[&MachineId::from("m")].from.clone()
                }
            };
            if let Some(point) = point
                && state
                    .points
                    .get(&point)
                    .is_some_and(|point| point.taken.is_some())
            {
                return point;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{took:?}: its point is taken"));
    let layers: Vec<MemoryLayerName> = local.state().points[&point]
        .taken
        .clone()
        .expect("taken")
        .memory
        .iter()
        .flat_map(|region| region.layers.clone())
        .collect();
    assert!(
        !layers.contains(&theirs) && !layers.contains(&under_theirs),
        "{took:?}: m's point keeps nothing of the other machine's region: {layers:?}"
    );
    {
        let module = memory.0.lock().unwrap();
        assert_eq!(
            module
                .regions
                .get(&recorded_name)
                .map(|(_, own)| own.clone()),
            Some(theirs.clone()),
            "{took:?}: the other machine's region is neither frozen nor removed"
        );
    }
    let held: serde_json::Value =
        serde_json::from_slice(&std::fs::read(directory.path().join("held.json")).unwrap())
            .unwrap();
    assert!(
        held["m"]["regions"].as_array().is_none_or(|regions| regions
            .iter()
            .all(|region| region["name"] != recorded_name.0)),
        "{took:?}: m's record no longer names the other machine's region: {held}"
    );
    let _ = recorded_own;
    second.stop.cancel();
    second.working.await.unwrap().unwrap();
    stop.cancel();
    let _ = serving.await;
    let _ = peer_serving.await;
    answering.abort();
}
