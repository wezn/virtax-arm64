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
    let fresh = MemoryLayerName::from("lyr_cut_own");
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
        ("r2", &["u2", "o2"], "n2"),
        ("r3", &[], "o3"),
    ]);
    assert!(held.take_up(&memory), "the record changed");
    assert_eq!(
        regions_of(&held),
        vec![
            region("r1", &["u1"], "o1"),
            region("r2", &["u2", "o2"], "n2"),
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
    let memory = module_with(&[("r1", &["u1", "o1"], "n1")]);
    memory
        .0
        .lock()
        .unwrap()
        .held_fails
        .insert(MemoryLayerName::from("o1"));
    assert!(held.take_up(&memory));
    assert_eq!(regions_of(&held), vec![region("r1", &["u1", "o1"], "n1")]);
}

/// A module that cannot list its regions, or whose listing fails, leaves
/// every region held as recorded and unsure. A later start whose module
/// lists them ends it for a region whose own is the one recorded, and keeps
/// it for one whose own is not: a layer between may be missing there.
#[test]
fn regions_a_module_cannot_list_are_unsure_until_it_says_they_are_as_recorded() {
    for listing in [Listing::Cannot, Listing::Fails] {
        let mut held = holding(vec![region("r1", &["u1"], "o1"), region("r2", &[], "o2")]);
        let memory = module_with(&[("r1", &["u1"], "o1"), ("r2", &["o2"], "n2")]);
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
            vec![("o1".to_owned(), false), ("n2".to_owned(), true)],
            "{listing:?}: sure where the module's own is the one recorded, still unsure where it is not"
        );
    }
}

/// A region held that a listing which answered does not name, as one made
/// or removed between its pages can be missed, is taken up as recorded and
/// unsure, so that its next move sends the whole of it; the regions listed
/// are taken up as the module has them.
#[test]
fn a_held_region_the_listing_does_not_name_is_unsure() {
    let mut held = holding(vec![region("r1", &["u1"], "o1"), region("r2", &[], "o2")]);
    let memory = module_with(&[("r1", &["u1"], "o1")]);
    assert!(held.take_up(&memory), "the record changed");
    let regions = regions_of(&held);
    assert_eq!(
        regions
            .iter()
            .map(|region| (region.name.0.as_str(), region.own.0.as_str(), region.unsure))
            .collect::<Vec<_>>(),
        vec![("r1", "o1", false), ("r2", "o2", true)]
    );
    assert!(!held.take_up(&memory), "unsure already");
}
