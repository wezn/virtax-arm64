//! A storage server that starts with a store new to it, under a machine
//! running here: the machine's disk, open here and not in that store, is not
//! served, whatever the pool has of it; the worker stops the machine and holds the disk,
//! a start of it fails, its points still make machines, and removing it
//! frees the disk.

use super::*;

/// What the storage server's store keeps: whether it is new, and the live
/// layers it does not serve, with their volumes.
fn store_of(staged: &Staged) -> (bool, toml::Table) {
    let kept: toml::Table =
        std::fs::read_to_string(staged.directory.path().join("local").join("store"))
            .expect("the store has an identity")
            .parse()
            .expect("the identity reads");
    let behind = kept
        .get("behind")
        .and_then(|behind| behind.as_table())
        .cloned()
        .unwrap_or_default();
    (kept["fresh"].as_bool().expect("fresh or not"), behind)
}

async fn until(what: &str, done: impl Fn() -> bool) {
    tokio::time::timeout(PATIENCE, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_machine_whose_store_is_emptied_under_it_is_stopped_and_its_disk_is_never_served_empty() {
    // Below the twelfth rules, where a worker holds such a disk on.
    let mut staged = Staged::up_applying(42, cluster::Applies { from: 5, to: 11 }).await;
    until("the store, new at the start, is known", || {
        !store_of(&staged).0
    })
    .await;
    assert!(
        store_of(&staged).1.is_empty(),
        "a new store on a worker where nothing is open refuses nothing"
    );
    staged.machine("mch-kept", SMALL).await;
    staged.capture("mch-kept", "pnt-kept").await;
    let saved = staged.states.last("mch-kept").expect("a state");

    staged.restart_storage(true).await;
    staged.until_phase("mch-kept", model::Phase::Stopped).await;
    assert!(
        crate::waiting::reason(&MachineId::from("mch-kept"), crate::waiting::Source::Lost)
            .is_some_and(|why| why.contains("it was stopped") && why.contains("dsk-mch-kept")),
        "why it stopped is said at the stop, without a start: {:?}",
        crate::waiting::reason(&MachineId::from("mch-kept"), crate::waiting::Source::Lost)
    );
    until("the emptied store is known", || !store_of(&staged).0).await;
    let behind = store_of(&staged).1;
    assert_eq!(
        behind
            .values()
            .filter_map(|volume| volume.as_str())
            .collect::<Vec<_>>(),
        ["dsk-mch-kept"],
        "the machine's disk is not served: {behind:?}"
    );
    assert!(
        !behind.keys().any(|live| staged
            .directory
            .path()
            .join("local")
            .join("layers")
            .join(live)
            .exists()),
        "its live layer is never opened in the new store"
    );
    let held = |staged: &Staged| {
        staged
            .control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::Volumes>()
            .get(&String::from("dsk-mch-kept"))
            .and_then(|found| found.held.clone())
    };
    assert_eq!(
        held(&staged).as_deref(),
        Some("worker-0"),
        "the stopped machine's disk stays held here"
    );

    staged
        .propose(cluster::change::Change::StartMachine(
            cluster::StartMachine {
                machine: "mch-kept".into(),
                on: String::new(),
            },
        ))
        .await;
    until("the start says why it fails", || {
        worker_says("mch-kept").is_some_and(|why| why.contains("not in the server's store"))
    })
    .await;
    assert_eq!(
        staged.placed("mch-kept").map(|placed| placed.phase()),
        Some(model::Phase::Stopped),
        "a start of the machine fails"
    );

    staged
        .start_from("mch-from-point", "pnt-kept", &saved)
        .await;

    staged.stop_and_remove("mch-kept").await;
    let freed = tokio::time::timeout(PATIENCE, async {
        while !(store_of(&staged).1.is_empty() && held(&staged).is_none()) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        freed.is_ok(),
        "the removal frees the disk: the store refuses {:?}, the disk is held by {:?}",
        store_of(&staged).1,
        held(&staged)
    );
    staged.down().await;
}

/// The worker started again, the storage server left up, after it stopped a
/// machine whose disk is not served: it knows nothing of that disk until the
/// new link says so, and lets nothing go before it has, so the disk stays
/// held here and refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_started_again_never_lets_a_disk_not_served_go() {
    // Below the twelfth rules, where a worker holds such a disk on.
    let mut staged = Staged::up_applying(43, cluster::Applies { from: 5, to: 11 }).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-again", SMALL).await;
    staged.restart_storage(true).await;
    staged.until_phase("mch-again", model::Phase::Stopped).await;
    until("the disk is refused", || !store_of(&staged).1.is_empty()).await;
    let held = |staged: &Staged| {
        staged
            .control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::Volumes>()
            .get(&String::from("dsk-mch-again"))
            .and_then(|found| found.held.clone())
    };
    for _ in 0..3 {
        staged.restart_worker().await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(
            store_of(&staged).1.len(),
            1,
            "the disk is still refused after the worker started again"
        );
        assert_eq!(
            held(&staged).as_deref(),
            Some("worker-0"),
            "the disk is still held here after the worker started again"
        );
    }
    staged.down().await;
}

/// A machine stopped while its storage server is down: the Drop of its disk
/// is cut, and given again as the link opens, before the worker names what
/// is open here, to a server started on an emptied store. The Drop is
/// refused, the disk stays held here and not served, and the machine is
/// stopped.
#[tokio::test(flavor = "multi_thread")]
async fn a_drop_cut_by_a_restart_on_an_emptied_store_leaves_the_disk_held() {
    // Below the twelfth rules, where a worker holds such a disk on.
    let mut staged = Staged::up_applying(44, cluster::Applies { from: 5, to: 11 }).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-cut-drop", SMALL).await;
    staged.stop_storage().await;
    staged
        .propose(cluster::change::Change::StopMachine(cluster::StopMachine {
            machine: "mch-cut-drop".into(),
            force: true,
            grace: 0,
        }))
        .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    staged.start_storage(true);
    staged
        .until_phase("mch-cut-drop", model::Phase::Stopped)
        .await;
    until("the disk is refused", || {
        store_of(&staged)
            .1
            .values()
            .any(|volume| volume.as_str() == Some("dsk-mch-cut-drop"))
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        staged
            .control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::Volumes>()
            .get(&String::from("dsk-mch-cut-drop"))
            .and_then(|found| found.held.clone())
            .as_deref(),
        Some("worker-0"),
        "the disk stays held here"
    );
    staged.down().await;
}

/// The store that comes back, under a worker that runs on: the real store
/// set aside (a disk that did not mount), the server started on an empty
/// one, which refuses the disk and stops the machine; then the real store
/// in its place again and the server started on it. What the server said
/// on the link before is not believed: nothing is refused, and the machine
/// starts again on its store. (Thanks to vf-s3a's read of #1447.)
#[tokio::test(flavor = "multi_thread")]
async fn the_store_that_comes_back_under_a_running_worker_starts_the_machine_again() {
    // Below the twelfth rules, where a worker holds such a disk on.
    let mut staged = Staged::up_applying(45, cluster::Applies { from: 5, to: 11 }).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-back", SMALL).await;
    let local = staged.directory.path().join("local");
    let aside = staged.directory.path().join("local-aside");

    staged.stop_storage().await;
    std::fs::rename(&local, &aside).unwrap();
    staged.start_storage(false);
    staged.until_phase("mch-back", model::Phase::Stopped).await;
    until("the disk is refused", || !store_of(&staged).1.is_empty()).await;

    staged.stop_storage().await;
    std::fs::remove_dir_all(&local).unwrap();
    std::fs::rename(&aside, &local).unwrap();
    staged.start_storage(false);
    staged
        .propose(cluster::change::Change::StartMachine(
            cluster::StartMachine {
                machine: "mch-back".into(),
                on: String::new(),
            },
        ))
        .await;
    staged.until_phase("mch-back", model::Phase::Running).await;
    let (fresh, behind) = store_of(&staged);
    assert!(!fresh, "the store that came back is the one the server had");
    assert!(
        behind.is_empty(),
        "nothing of the empty store's marks follows"
    );
    staged.down().await;
}

/// A disk plugged onto a running machine while its worker's store is new and
/// the worker's KnownStore is on its way: made before, never opened, nothing
/// of it written here. The machine's own disk, served before, is refused by
/// the new store as it must be; the plugged one is never named to it, and is
/// not refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_plugged_while_known_store_is_on_its_way_is_not_refused() {
    let mut staged = Staged::up(47).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-window", SMALL).await;
    staged.disk("dsk-plugged", SMALL).await;
    staged.stop_storage().await;
    staged.between.known_held.store(true, Ordering::SeqCst);
    staged.start_storage(true);
    let identity = staged.directory.path().join("local").join("store");
    until("the emptied store is new", || {
        identity.exists() && store_of(&staged).0
    })
    .await;
    staged
        .propose(cluster::change::Change::PlugDevice(cluster::PlugDevice {
            machine: "mch-window".into(),
            device: Some(cluster::NewDevice {
                kind: Some(cluster::new_device::Kind::Block(model::BlockDevice {
                    name: "data".into(),
                    disk: "dsk-plugged".into(),
                    mount_at: None,
                })),
            }),
        }))
        .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(store_of(&staged).0, "the KnownStore is still held");
    staged.between.known_held.store(false, Ordering::SeqCst);

    let refused = |staged: &Staged, disk: &str| {
        store_of(staged)
            .1
            .values()
            .any(|volume| volume.as_str() == Some(disk))
    };
    until("the machine's own disk is refused", || {
        refused(&staged, "dsk-mch-window")
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !refused(&staged, "dsk-plugged"),
        "the disk plugged in the window is not refused: {:?}",
        store_of(&staged).1
    );
    staged.down().await;
}

/// What a machine's storage server served is on this worker's disk before
/// the machine runs: so a worker gone at any moment after (a crash), started
/// again over an emptied store, names the disk to the new store, which
/// refuses it. A KnownStore never skips a disk that could have been written
/// here.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_served_is_kept_as_served_before_its_machine_runs() {
    let mut staged = Staged::up(48).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-served", SMALL).await;
    let held: serde_json::Value = serde_json::from_slice(
        &std::fs::read(staged.directory.path().join("held.json")).expect("the held file"),
    )
    .expect("it reads");
    assert_eq!(
        held["mch-served"]["served"],
        serde_json::json!(["dsk-mch-served"]),
        "the disk is kept as served once the machine runs: {held}"
    );

    staged.stop_worker().await;
    staged.restart_storage(true).await;
    staged.start_worker();
    let identity = staged.directory.path().join("local").join("store");
    until("the disk is refused by the new store", || {
        identity.exists()
            && store_of(&staged)
                .1
                .values()
                .any(|volume| volume.as_str() == Some("dsk-mch-served"))
    })
    .await;
    staged.down().await;
}

/// A machine with a second disk plugged and served, its store emptied under
/// it: both disks are refused and the machine stopped, and the second is
/// unplugged from it.
async fn unplugged_from_a_lost_store(staged: &mut Staged) {
    until("the new store is known", || !store_of(staged).0).await;
    staged.machine("mch-plugged", SMALL).await;
    staged.disk("dsk-data", SMALL).await;
    staged
        .propose(cluster::change::Change::PlugDevice(cluster::PlugDevice {
            machine: "mch-plugged".into(),
            device: Some(cluster::NewDevice {
                kind: Some(cluster::new_device::Kind::Block(model::BlockDevice {
                    name: "data".into(),
                    disk: "dsk-data".into(),
                    mount_at: None,
                })),
            }),
        }))
        .await;
    let open_here = |staged: &Staged| {
        staged
            .control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::Volumes>()
            .get(&String::from("dsk-data"))
            .is_some_and(|volume| volume.open.as_deref() == Some("worker-0"))
    };
    until("the plugged disk is open here", || open_here(staged)).await;
    // Served on the old store, and so named to the new one: a disk never
    // served there had nothing written to it, and a new store refuses
    // only what was.
    let held = staged.directory.path().join("held.json");
    until("the plugged disk is served", || {
        std::fs::read(&held)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .is_some_and(|held| {
                held["mch-plugged"]["served"]
                    .as_array()
                    .is_some_and(|served| served.iter().any(|disk| disk == "dsk-data"))
            })
    })
    .await;

    staged.restart_storage(true).await;
    staged
        .until_phase("mch-plugged", model::Phase::Stopped)
        .await;
    let refused = |staged: &Staged, disk: &str| {
        store_of(staged)
            .1
            .values()
            .any(|volume| volume.as_str() == Some(disk))
    };
    until("both disks are refused", || {
        refused(staged, "dsk-mch-plugged") && refused(staged, "dsk-data")
    })
    .await;

    staged
        .propose(cluster::change::Change::UnplugDevice(
            cluster::UnplugDevice {
                machine: "mch-plugged".into(),
                name: "data".into(),
            },
        ))
        .await;
}

fn refused(staged: &Staged, disk: &str) -> bool {
    store_of(staged)
        .1
        .values()
        .any(|volume| volume.as_str() == Some(disk))
}

/// Below the twelfth rules, the second disk, unplugged from the stopped
/// machine, stays held by its worker, which never serves it again: its
/// removal alone is refused, by control's look and by the change, for as
/// long as the record keeps it, so that it is never served elsewhere without
/// its last writes. Its machine's removal lets it go (below).
#[tokio::test(flavor = "multi_thread")]
async fn below_the_twelfth_rules_a_disk_its_store_refuses_unplugged_alone_stays_held() {
    let mut staged = Staged::up_applying(46, cluster::Applies { from: 5, to: 11 }).await;
    unplugged_from_a_lost_store(&mut staged).await;
    let removal = cluster::change::Change::RemoveDisk(cluster::RemoveDisk {
        disk: "dsk-data".into(),
    });
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let state = staged.control.repository().agreed().1;
        let looked = virtax_cluster::apply::held_for_another(&state, "dsk-data");
        assert_eq!(
            looked.map(|held| (held.disk, held.worker)),
            Some((String::from("dsk-data"), String::from("worker-0"))),
            "control's look refuses the removal, naming the worker that holds it"
        );
        match staged
            .control
            .proposer()
            .propose(super::change(removal.clone()))
            .await
        {
            Ok((_, Some(virtax_cluster::apply::Outcome::Refused(refusal)))) => assert_eq!(
                refusal.detail_type, "virtax.machine.DiskNotLetGo",
                "{}",
                refusal.reason
            ),
            Ok((_, outcome)) => panic!("the removal alone is taken: {outcome:?}"),
            Err(error) => panic!("the removal is not proposed: {error:?}"),
        }
        if tokio::time::Instant::now() >= until {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(
        refused(&staged, "dsk-data") && refused(&staged, "dsk-mch-plugged"),
        "both disks stay refused"
    );
    staged.down().await;
}

/// From the twelfth rules, the second disk, unplugged from the stopped
/// machine, and the machine's own disk: their worker says each lost, the record marks it so, still held by it, in the same
/// change, and it is then refused as a block or a copy's source, its stopped
/// machine refused a start, and its removal taken, the worker letting it go
/// as removed. Its live layer has no place in the pool at all: nothing of it
/// was ever pushed, and it is lost all the same, never read as empty.
#[tokio::test(flavor = "multi_thread")]
async fn from_the_twelfth_rules_a_disk_its_store_lost_is_marked_lost_and_removed() {
    let mut staged = Staged::up(50).await;
    unplugged_from_a_lost_store(&mut staged).await;
    let row = |staged: &Staged, disk: &str| {
        staged
            .control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::Volumes>()
            .get(&String::from(disk))
            .cloned()
    };
    for disk in ["dsk-data", "dsk-mch-plugged"] {
        until(&format!("{disk} is marked lost by worker-0"), || {
            row(&staged, disk).is_some_and(|volume| {
                volume.lost.as_deref() == Some("worker-0")
                    && volume.held.as_deref() == Some("worker-0")
            })
        })
        .await;
    }
    let state = staged.control.repository().agreed().1;
    let live = row(&staged, "dsk-data")
        .and_then(|volume| volume.chain.last().map(|layer| layer.layer.clone()))
        .expect("a live layer");
    assert!(
        !state.segments().has_layer(&cluster::StoredLayerName {
            name: Some(cluster::stored_layer_name::Name::Disk(live.clone())),
        }),
        "the live layer {live} has no place in the pool"
    );
    let refused_lost = |outcome: Result<(_, Option<virtax_cluster::apply::Outcome>), _>,
                        what: &str| match outcome {
        Ok((_, Some(virtax_cluster::apply::Outcome::Refused(refusal)))) => {
            assert_eq!(
                refusal.detail_type, "virtax.machine.DiskLost",
                "{what}: {}",
                refusal.reason
            );
        }
        other => panic!("{what} is not refused DiskLost: {other:?}"),
    };
    let plug = cluster::change::Change::PlugDevice(cluster::PlugDevice {
        machine: "mch-plugged".into(),
        device: Some(cluster::NewDevice {
            kind: Some(cluster::new_device::Kind::Block(model::BlockDevice {
                name: "again".into(),
                disk: "dsk-data".into(),
                mount_at: None,
            })),
        }),
    });
    refused_lost(
        staged.control.proposer().propose(super::change(plug)).await,
        "a plug of it",
    );
    let copy = cluster::change::Change::CopyDisk(cluster::CopyDisk {
        id: "dsk-copied".into(),
        made: None,
        disk: "dsk-data".into(),
        described: None,
        live: "dsk-copied-live".into(),
        source_live: String::new(),
    });
    refused_lost(
        staged.control.proposer().propose(super::change(copy)).await,
        "a copy of it",
    );
    let start = cluster::change::Change::StartMachine(cluster::StartMachine {
        machine: "mch-plugged".into(),
        on: String::new(),
    });
    refused_lost(
        staged
            .control
            .proposer()
            .propose(super::change(start))
            .await,
        "a start of its machine",
    );
    assert!(refused(&staged, "dsk-data"), "never served meanwhile");
    staged
        .propose(cluster::change::Change::RemoveDisk(cluster::RemoveDisk {
            disk: "dsk-data".into(),
        }))
        .await;
    until("the disk removed is let go here", || {
        !refused(&staged, "dsk-data")
    })
    .await;
    staged.down().await;
}

/// A machine whose store is emptied under it is removed with its disks: the
/// worker lets each disk its store refuses go as its machine is removed, so
/// that each disk's removal, refused while the worker held it, goes through.
#[tokio::test(flavor = "multi_thread")]
async fn the_disks_its_store_refuses_are_removed_with_their_machine() {
    let mut staged = Staged::up(49).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-gone", SMALL).await;
    let held = staged.directory.path().join("held.json");
    until("the machine's disk is served", || {
        std::fs::read(&held)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .is_some_and(|held| {
                held["mch-gone"]["served"]
                    .as_array()
                    .is_some_and(|served| served.iter().any(|disk| disk == "dsk-mch-gone"))
            })
    })
    .await;
    staged.restart_storage(true).await;
    staged.until_phase("mch-gone", model::Phase::Stopped).await;
    let refused = |staged: &Staged| {
        store_of(staged)
            .1
            .values()
            .any(|volume| volume.as_str() == Some("dsk-mch-gone"))
    };
    until("its disk is refused", || refused(&staged)).await;
    staged
        .propose(cluster::change::Change::RemoveMachine(
            cluster::RemoveMachine {
                machine: "mch-gone".into(),
            },
        ))
        .await;
    staged
        .propose(cluster::change::Change::RemoveDisk(cluster::RemoveDisk {
            disk: "dsk-mch-gone".into(),
        }))
        .await;
    until(
        "the disk removed with its machine is refused no longer",
        || !refused(&staged),
    )
    .await;
    staged.down().await;
}

/// Sets the store of `staged`'s storage server aside and starts the server
/// on an empty one, which refuses the disks it served before; answers where
/// the real store was put.
async fn the_store_set_aside(staged: &mut Staged) -> (std::path::PathBuf, std::path::PathBuf) {
    let local = staged.directory.path().join("local");
    let aside = staged.directory.path().join("local-aside");
    staged.stop_storage().await;
    std::fs::rename(&local, &aside).unwrap();
    staged.start_storage(false);
    (local, aside)
}

/// The real store mounted in its place again, and the server started on it.
async fn the_store_back(
    staged: &mut Staged,
    (local, aside): (std::path::PathBuf, std::path::PathBuf),
) {
    staged.stop_storage().await;
    std::fs::remove_dir_all(&local).unwrap();
    std::fs::rename(&aside, &local).unwrap();
    staged.start_storage(false);
}

fn marked(staged: &Staged, disk: &str) -> Option<String> {
    staged
        .control
        .repository()
        .agreed()
        .1
        .table::<virtax_cluster::state::Volumes>()
        .get(&String::from(disk))
        .and_then(|volume| volume.lost.clone())
}

/// From the twelfth rules, the store that comes back: on the empty store the
/// worker says the disk lost and the record marks it; the real store mounted
/// again, its server serves the disk's live layer, the worker says it found,
/// the mark is lifted, and the machine starts again on its own disk with
/// nobody's hand.
#[tokio::test(flavor = "multi_thread")]
async fn from_the_twelfth_rules_a_disk_whose_store_comes_back_is_found_and_its_machine_starts() {
    let mut staged = Staged::up(51).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-late", SMALL).await;
    let set_aside = the_store_set_aside(&mut staged).await;
    staged.until_phase("mch-late", model::Phase::Stopped).await;
    until("the disk is marked lost by worker-0", || {
        marked(&staged, "dsk-mch-late").as_deref() == Some("worker-0")
    })
    .await;
    // Marked, its store still set aside: neither sweep lets it go, before a
    // restart of the worker nor after, so no Dropped leaves it held by none.
    let held_by = |staged: &Staged| {
        staged
            .control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::Volumes>()
            .get(&String::from("dsk-mch-late"))
            .and_then(|volume| volume.held.clone())
    };
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        held_by(&staged).as_deref(),
        Some("worker-0"),
        "held through the passes"
    );
    staged.stop_worker().await;
    staged.start_worker();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        (
            held_by(&staged).as_deref(),
            marked(&staged, "dsk-mch-late").as_deref()
        ),
        (Some("worker-0"), Some("worker-0")),
        "held and marked after the worker started again"
    );
    the_store_back(&mut staged, set_aside).await;
    until("the mark is lifted", || {
        marked(&staged, "dsk-mch-late").is_none()
    })
    .await;
    staged
        .propose(cluster::change::Change::StartMachine(
            cluster::StartMachine {
                machine: "mch-late".into(),
                on: String::new(),
            },
        ))
        .await;
    staged.until_phase("mch-late", model::Phase::Running).await;
    staged.down().await;
}

/// From the twelfth rules, a disk removed while it is marked lost: the store
/// that comes back brings nothing of it back. The disk stays removed, and
/// its worker says nothing of it again.
#[tokio::test(flavor = "multi_thread")]
async fn from_the_twelfth_rules_a_disk_removed_while_marked_lost_stays_removed_when_its_store_comes_back()
 {
    let mut staged = Staged::up(53).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-gone", SMALL).await;
    let set_aside = the_store_set_aside(&mut staged).await;
    staged.until_phase("mch-gone", model::Phase::Stopped).await;
    until("the disk is marked lost by worker-0", || {
        marked(&staged, "dsk-mch-gone").as_deref() == Some("worker-0")
    })
    .await;
    staged
        .propose(cluster::change::Change::RemoveMachine(
            cluster::RemoveMachine {
                machine: "mch-gone".into(),
            },
        ))
        .await;
    staged
        .propose(cluster::change::Change::RemoveDisk(cluster::RemoveDisk {
            disk: "dsk-mch-gone".into(),
        }))
        .await;
    the_store_back(&mut staged, set_aside).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let state = staged.control.repository().agreed().1;
    assert!(
        state
            .table::<virtax_cluster::state::Volumes>()
            .get(&String::from("dsk-mch-gone"))
            .is_none(),
        "the disk stays removed"
    );
    assert!(
        !refused(&staged, "dsk-mch-gone"),
        "nothing of it is kept as refused"
    );
    staged.down().await;
}

/// From the twelfth rules, a machine removed the moment after its stop, its
/// disk not yet marked lost: the worker lets the disk go only once the record
/// marks it lost by this worker, so the disk ends marked and held, and no
/// machine is made over it with older writes.
#[tokio::test(flavor = "multi_thread")]
async fn from_the_twelfth_rules_a_removal_before_the_mark_leaves_the_disk_marked_and_held() {
    let mut staged = Staged::up(75).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-soon", SMALL).await;
    let held = staged.directory.path().join("held.json");
    crate::work::SAYING_LOST_HELD
        .lock()
        .unwrap()
        .insert(held.clone());
    let _set_aside = the_store_set_aside(&mut staged).await;
    staged.until_phase("mch-soon", model::Phase::Stopped).await;
    let row = |staged: &Staged| {
        staged
            .control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::Volumes>()
            .get(&String::from("dsk-mch-soon"))
            .map(|volume| (volume.held.clone(), volume.lost.clone()))
    };
    staged
        .propose(cluster::change::Change::RemoveMachine(
            cluster::RemoveMachine {
                machine: "mch-soon".into(),
            },
        ))
        .await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        row(&staged),
        Some((Some("worker-0".into()), None)),
        "held, unmarked, while nothing is said lost"
    );
    crate::work::SAYING_LOST_HELD.lock().unwrap().remove(&held);
    until("the disk is marked lost by worker-0", || {
        marked(&staged, "dsk-mch-soon").as_deref() == Some("worker-0")
    })
    .await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        row(&staged),
        Some((Some("worker-0".into()), Some("worker-0".into()))),
        "marked and held once let go"
    );
    let copy = cluster::change::Change::CopyDisk(cluster::CopyDisk {
        id: "dsk-over".into(),
        made: None,
        disk: "dsk-mch-soon".into(),
        described: None,
        live: "dsk-over-live".into(),
        source_live: String::new(),
    });
    match staged.control.proposer().propose(super::change(copy)).await {
        Ok((_, Some(virtax_cluster::apply::Outcome::Refused(refusal)))) => assert_eq!(
            refusal.detail_type, "virtax.machine.DiskLost",
            "{}",
            refusal.reason
        ),
        other => panic!("a copy of it is not refused DiskLost: {other:?}"),
    }
    staged.down().await;
}

/// From the twelfth rules, a machine whose disk's live layer is lost here
/// with nothing said of it, removed the moment after its stop, before the
/// worker's pass says the disk lost: the stop's drop finds the loss and says
/// it, the disk is kept, and the removal lets it go only once the record
/// marks it lost, so the disk ends marked and held, and no machine is made
/// over it.
#[tokio::test(flavor = "multi_thread")]
async fn from_the_twelfth_rules_a_disk_lost_here_and_removed_after_its_stop_ends_marked_and_held() {
    let staged = Staged::up(76).await;
    until("the new store is known", || !store_of(&staged).0).await;
    staged.machine("mch-torn", SMALL).await;
    let held = staged.directory.path().join("held.json");
    until("the machine's disk is served", || {
        std::fs::read(&held)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .is_some_and(|held| {
                held["mch-torn"]["served"]
                    .as_array()
                    .is_some_and(|served| served.iter().any(|disk| disk == "dsk-mch-torn"))
            })
    })
    .await;
    let row = |staged: &Staged| {
        staged
            .control
            .repository()
            .agreed()
            .1
            .table::<virtax_cluster::state::Volumes>()
            .get(&String::from("dsk-mch-torn"))
            .cloned()
    };
    let live = row(&staged)
        .and_then(|volume| volume.chain.last().map(|layer| layer.layer.clone()))
        .expect("a live layer");
    crate::work::SAYING_LOST_HELD
        .lock()
        .unwrap()
        .insert(held.clone());
    virtax_storage::engine::lose_untold(&live, true);
    // The push's next look loses it, at most a second: nothing says so but
    // the stop's drop that finds it.
    tokio::time::sleep(Duration::from_secs(3)).await;
    staged
        .propose(cluster::change::Change::StopMachine(cluster::StopMachine {
            machine: "mch-torn".into(),
            force: true,
            grace: 0,
        }))
        .await;
    staged.until_phase("mch-torn", model::Phase::Stopped).await;
    staged
        .propose(cluster::change::Change::RemoveMachine(
            cluster::RemoveMachine {
                machine: "mch-torn".into(),
            },
        ))
        .await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        row(&staged).map(|volume| (volume.held, volume.lost)),
        Some((Some("worker-0".into()), None)),
        "held, unmarked, while nothing is said lost"
    );
    crate::work::SAYING_LOST_HELD.lock().unwrap().remove(&held);
    let marked_and_held = |staged: &Staged| {
        row(staged).is_some_and(|volume| {
            volume.held.as_deref() == Some("worker-0") && volume.lost.as_deref() == Some("worker-0")
        })
    };
    until("the disk is marked lost by worker-0 and held by it", || {
        marked_and_held(&staged)
    })
    .await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(
        marked_and_held(&staged),
        "marked and held once let go: {:?}",
        row(&staged)
    );
    let copy = cluster::change::Change::CopyDisk(cluster::CopyDisk {
        id: "dsk-over-torn".into(),
        made: None,
        disk: "dsk-mch-torn".into(),
        described: None,
        live: "dsk-over-torn-live".into(),
        source_live: String::new(),
    });
    match staged.control.proposer().propose(super::change(copy)).await {
        Ok((_, Some(virtax_cluster::apply::Outcome::Refused(refusal)))) => assert_eq!(
            refusal.detail_type, "virtax.machine.DiskLost",
            "{}",
            refusal.reason
        ),
        other => panic!("a copy of it is not refused DiskLost: {other:?}"),
    }
    virtax_storage::engine::lose_untold(&live, false);
    staged.down().await;
}
