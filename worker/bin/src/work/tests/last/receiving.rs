use super::*;

const PAGE: u64 = 4096;

fn chunk(attempt: &str, round: u32, page: u64, byte: u8) -> crate::proto::PageChunk {
    crate::proto::PageChunk {
        machine: "m".into(),
        attempt: attempt.into(),
        round,
        at: page * PAGE,
        data: vec![byte; PAGE as usize].into(),
        ..Default::default()
    }
}

fn expect(attempt: &str) -> crate::proto::ExpectRequest {
    crate::proto::ExpectRequest {
        position: 0,
        assets: false,
        attempt: attempt.into(),
        machine: "m".into(),
        from: "worker-0".into(),
        built: None,
    }
}

fn left_over_file(coming: &Coming) -> std::path::PathBuf {
    coming._directory.path().join("left-over.json")
}

/// Has the worker make a pass now, as any change it sees does.
fn poke(coming: &Coming) {
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.gently = Some(m.gently.map_or(Duration::from_millis(1), |gently| {
                    gently + Duration::from_millis(1)
                }));
            }
        })
        .unwrap();
}

/// A region still written into when its attempt is called off is left over,
/// kept in a file beside what the worker holds, and removed as soon as
/// nothing maps it, with no next attempt of the machine coming.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_region_left_over_is_kept_and_removed_once_nothing_maps_it_with_no_next_attempt() {
    let mut coming = coming().await;
    coming
        .client
        .expect(expect("first"))
        .await
        .expect("expected");
    let gate: crate::work::tests::Gate =
        Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    {
        let mut module = coming.memory.0.lock().unwrap();
        module.gated_write = Some((60 * PAGE, Arc::clone(&gate)));
        let closed = Arc::clone(&gate);
        module.in_use = Some(Arc::new(move || !*closed.0.lock().unwrap()));
    }
    let (chunks, stream) = tokio::sync::mpsc::channel(4);
    let mut call = coming.client.clone();
    let held = tokio::spawn(async move {
        call.pages(tokio_stream::wrappers::ReceiverStream::new(stream))
            .await
    });
    chunks.send(chunk("first", 0, 60, 0x61)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let _ = tokio::time::timeout(
        crate::work::laying::LAY_BOUND + Duration::from_secs(3),
        coming.client.forget(crate::proto::ForgetRequest {
            attempt: "first".into(),
            machine: "m".into(),
            from: "worker-0".into(),
        }),
    )
    .await
    .expect("the call-off is answered within the bound");
    let kept: crate::work::left_over::LeftOvers = serde_json::from_slice(
        &std::fs::read(left_over_file(&coming)).expect("the file of what is left over"),
    )
    .expect("it reads");
    let region = kept[&MachineId::from("m")][0].region.clone();
    assert!(
        coming
            .memory
            .0
            .lock()
            .unwrap()
            .regions
            .contains_key(&region)
    );
    {
        let (open, opened) = &*gate;
        *open.lock().unwrap() = true;
        opened.notify_all();
    }
    drop(chunks);
    let _ = tokio::time::timeout(Duration::from_secs(5), held).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while coming
        .memory
        .0
        .lock()
        .unwrap()
        .regions
        .contains_key(&region)
    {
        assert!(
            Instant::now() < deadline,
            "the region left over is removed once nothing maps it"
        );
        poke(&coming);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The record goes after the region: the worker removes the region from
    // the module, gives up or keeps the layers under it, and only then
    // rewrites the file, so that a stop in between leaves a record of a
    // region that is gone (swept again at the start), never a region nothing
    // records. The machine is still on its way here, so the layer its region
    // lay on is kept for it, named in the file with why.
    let kept_for_m = |coming: &Coming| -> Option<Vec<crate::work::left_over::LeftOver>> {
        let left = crate::work::left_over::load(&left_over_file(coming));
        let entries = left.get(&MachineId::from("m"))?.clone();
        entries
            .iter()
            .all(|entry| entry.kept.is_some())
            .then_some(entries)
    };
    let kept = loop {
        if let Some(kept) = kept_for_m(&coming) {
            break kept;
        }
        assert!(
            Instant::now() < deadline,
            "the region left over is recorded as gone, its layers kept"
        );
        poke(&coming);
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(
        kept.iter()
            .map(|entry| (entry.under.clone(), entry.kept.clone()))
            .collect::<Vec<_>>(),
        vec![(
            vec![MemoryLayerName::from("m.base")],
            Some("it is on its way here".to_owned())
        )],
        "the layer its region lay on is kept for the machine, with why"
    );
    assert!(
        coming
            .memory
            .0
            .lock()
            .unwrap()
            .layers
            .contains(&MemoryLayerName::from("m.base")),
        "and the host module still holds it"
    );
    // The cluster no longer moves the machine here: what was kept for it is
    // given up, and nothing is left over any more.
    coming
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
                m.moving = None;
            }
        })
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while left_over_file(&coming).exists() {
        assert!(
            Instant::now() < deadline,
            "nothing is kept as left over any more"
        );
        poke(&coming);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !coming
            .memory
            .0
            .lock()
            .unwrap()
            .layers
            .contains(&MemoryLayerName::from("m.base")),
        "the layer kept for it is given up"
    );
    coming.end().await;
}

/// A sweep of what is left over that runs between the making of a coming
/// machine's region and its first page leaves the region of the attempt
/// expected now alone: round 0 is held in it, and it is kept as this
/// attempt's until the machine runs on it.
#[tokio::test]
async fn a_sweep_between_a_regions_making_and_its_first_page_leaves_the_current_attempts_region() {
    let mut coming = coming().await;
    crate::work::left_over::SWEPT_WHEN_MADE
        .lock()
        .unwrap()
        .insert("swept-when-made".into());
    coming
        .client
        .expect(expect("swept-when-made"))
        .await
        .expect("expected");
    coming
        .client
        .pages(tokio_stream::iter(vec![chunk(
            "swept-when-made",
            0,
            3,
            0x41,
        )]))
        .await
        .expect("round 0 is held");
    let left = crate::work::left_over::load(&left_over_file(&coming));
    let kept = left.get(&MachineId::from("m")).cloned().unwrap_or_default();
    assert_eq!(
        kept.len(),
        1,
        "the region made for this attempt is kept as its own: {left:?}"
    );
    assert!(
        coming
            .memory
            .0
            .lock()
            .unwrap()
            .regions
            .contains_key(&kept[0].region),
        "the region made for this attempt is not removed by the sweep"
    );
    assert_eq!(kept[0].attempt.as_deref(), Some("swept-when-made"));
    coming.end().await;
}

/// What is left over is read back from its file, as a worker started again
/// reads it.
#[test]
fn what_is_left_over_is_read_back_from_its_file() {
    let directory = tempfile::tempdir().unwrap();
    let held = directory.path().join("held.json");
    let path = crate::work::left_over::path(&held);
    assert_eq!(path, directory.path().join("left-over.json"));
    assert!(crate::work::left_over::load(&path).is_empty());
    let mut left = crate::work::left_over::LeftOvers::new();
    left.entry(MachineId::from("m"))
        .or_default()
        .push(crate::work::left_over::LeftOver {
            region: RegionName::from("region-7"),
            own: MemoryLayerName::from("m.own"),
            under: vec![MemoryLayerName::from("m.point")],
            attempt: Some("first".into()),
            kept: None,
            refused_at: None,
        });
    std::fs::write(&path, serde_json::to_vec(&left).unwrap()).unwrap();
    assert_eq!(crate::work::left_over::load(&path), left);
    std::fs::write(&path, b"not json").unwrap();
    assert!(
        crate::work::left_over::load(&path).is_empty(),
        "a file that cannot be read is said and taken as nothing"
    );
}

/// A machine's move forgotten here keeps no attempt of it.
#[tokio::test]
async fn a_forgotten_move_keeps_no_attempt() {
    let mut coming = coming().await;
    coming
        .client
        .expect(expect("first"))
        .await
        .expect("expected");
    assert!(lock(&coming.shared.attempts).contains_key(&MachineId::from("m")));
    coming
        .client
        .forget(crate::proto::ForgetRequest {
            attempt: "first".into(),
            machine: "m".into(),
            from: "worker-0".into(),
        })
        .await
        .expect("forgotten");
    assert!(
        !lock(&coming.shared.attempts).contains_key(&MachineId::from("m")),
        "no attempt is kept for a machine nothing expects"
    );
    coming
        .client
        .expect(expect("second"))
        .await
        .expect("expected again");
    coming
        .client
        .pages(tokio_stream::iter(vec![chunk("first", 0, 3, 0x31)]))
        .await
        .expect_err("a call of the forgotten attempt lays nothing");
    coming
        .client
        .pages(tokio_stream::iter(vec![chunk("second", 0, 3, 0x32)]))
        .await
        .expect("the attempt expected now is laid");
    coming.end().await;
}

/// One machine's pages waiting for a layer of its memory to come from the
/// pool hold up no other machine's pages into this worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_machines_receive_waiting_holds_up_no_other_machines_pages() {
    let mut coming = coming_shaped(None, |state| {
        let mut other = state.machines[&MachineId::from("m")].clone();
        other.disks = Vec::new();
        other.regions = vec![Region {
            at: 0,
            size: 64 * MIB,
            layers: vec!["o.under".into(), "o.own".into()],
        }];
        state.machines.insert(MachineId::from("o"), other);
    })
    .await;
    coming
        .client
        .expect(crate::proto::ExpectRequest {
            position: 0,
            assets: false,
            attempt: "o1".into(),
            machine: "o".into(),
            from: "worker-0".into(),
            built: None,
        })
        .await
        .expect("the other machine is expected");
    let mut call = coming.client.clone();
    let waiting = tokio::spawn(async move {
        call.pages(tokio_stream::iter(vec![crate::proto::PageChunk {
            machine: "o".into(),
            attempt: "o1".into(),
            round: 0,
            at: 0,
            data: vec![0x0f; PAGE as usize].into(),
            ..Default::default()
        }]))
        .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !waiting.is_finished(),
        "the other machine's receive waits for its layer"
    );
    let started = Instant::now();
    tokio::time::timeout(Duration::from_secs(5), coming.sent())
        .await
        .expect("this machine's pages and last are taken while the other one's receive waits");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "not held up: {:?}",
        started.elapsed()
    );
    coming
        .memory
        .0
        .lock()
        .unwrap()
        .layers
        .insert(MemoryLayerName::from("o.under"));
    tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("the other machine's pages are taken once its layer is here")
        .unwrap()
        .expect("held");
    coming.end().await;
}
