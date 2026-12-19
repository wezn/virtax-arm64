use super::*;

fn built() -> vmm::AsBuilt {
    vmm::AsBuilt {
        memory: 64 * MIB,
        room_cpus: 1,
        room_memory: 64 * MIB,
        queues: 1,
        present: vec![0],
        ..Default::default()
    }
}

fn layer(state: &mut State, name: &str, whole: bool) {
    state.memory.insert(
        MemoryLayerName::from(name),
        crate::state::MemoryLayer {
            size: 64 * MIB,
            segments: Vec::new(),
            whole,
            here: BTreeSet::new(),
        },
    );
}

fn regions(state: &mut State, layers: &[&str]) {
    if let Some(m) = state.machines.get_mut(&MachineId::from("m")) {
        m.regions = vec![Region {
            at: 0,
            size: 64 * MIB,
            layers: layers.iter().map(|name| (*name).into()).collect(),
        }];
    }
}

fn round_0(over: &str) -> crate::proto::PageChunk {
    crate::proto::PageChunk {
        machine: "m".into(),
        round: 0,
        at: 0,
        data: vec![0xab; 4096].into(),
        zeros: 0,
        over: over.to_owned(),
        runs: Vec::new(),
        attempt: String::new(),
        again: 0,
    }
}

impl Coming {
    fn brings(&self) -> Vec<String> {
        self.here.lock().unwrap().brings.clone()
    }

    fn vmms(&self) -> Vec<std::path::PathBuf> {
        self.processes
            .running
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    }

    /// The last, the agreed move and the run, after round 0.
    async fn ends_running(&mut self) {
        self.client
            .last(tokio_stream::iter(last(&[9, 9], 4096, 0xcd)))
            .await
            .expect("the last is taken");
        self.agreed(Phase::Running);
        self.client
            .run(crate::proto::RunRequest {
                machine: "m".into(),
                at: 1,
                ..Default::default()
            })
            .await
            .expect("it runs");
        assert!(self.processes.taken_states().is_empty(), "restored");
    }

    /// The machine runs over `under`, with its pages as sent.
    fn runs_over(&self, under: &[&str]) {
        let module = self.memory.0.lock().unwrap();
        let chains: Vec<&Vec<MemoryLayerName>> =
            module.regions.values().map(|(chain, _)| chain).collect();
        let under: Vec<MemoryLayerName> = under.iter().map(|name| (*name).into()).collect();
        assert_eq!(chains, vec![&under]);
        assert_eq!(
            module.pages.get(&("virtax-m".to_owned(), 0)),
            Some(&vec![0xab; 4096])
        );
        assert_eq!(
            module.pages.get(&("virtax-m".to_owned(), 4096)),
            Some(&vec![0xcd; 4096])
        );
    }
}

/// A layer under the machine's own that the pool does not have whole yet:
/// the worker it moves from sends its pages in round 0 and names it, so this
/// worker neither brings it nor waits for it, and the machine runs on its
/// pages as sent.
#[tokio::test]
async fn a_layer_not_whole_in_the_pool_is_not_brought_nor_waited_for() {
    let mut coming = coming_shaped(Some(built()), |state| {
        regions(state, &["m.base", "m.saving", "m.own"]);
        layer(state, "m.saving", false);
    })
    .await;
    assert!(coming.brings().is_empty(), "{:?}", coming.brings());
    let started = std::time::Instant::now();
    coming
        .client
        .pages(tokio_stream::iter(vec![round_0("m.saving")]))
        .await
        .expect("round 0 is held");
    assert!(started.elapsed() < Duration::from_secs(5));
    coming.ends_running().await;
    coming.runs_over(&["m.base"]);
    assert!(!coming.brings().contains(&"m.saving".to_owned()));
    coming.end().await;
}

/// A move right after a capture, and right after a hibernation and a wake:
/// the last layer under the machine's own is still being saved. A layer the
/// pool has whole and this worker lacks is brought when the machine is
/// expected; the one being saved is sent, never brought.
#[tokio::test]
async fn a_move_right_after_a_capture_or_a_wake_brings_what_is_whole_and_takes_the_rest_as_sent() {
    for (shape, whole, saving) in [
        (vec!["m.base", "m.captured", "m.own"], None, "m.captured"),
        (
            vec!["m.slept", "m.woke", "m.own"],
            Some("m.slept"),
            "m.woke",
        ),
    ] {
        let mut coming = coming_shaped(Some(built()), |state| {
            regions(state, &shape);
            if let Some(whole) = whole {
                layer(state, whole, true);
            }
            layer(state, saving, false);
        })
        .await;
        assert_eq!(
            coming.brings(),
            whole
                .iter()
                .map(|name| (*name).to_owned())
                .collect::<Vec<_>>(),
            "what the pool has whole is brought ahead of the rounds"
        );
        coming
            .client
            .pages(tokio_stream::iter(vec![round_0(saving)]))
            .await
            .expect("round 0 is held");
        coming.ends_running().await;
        coming.runs_over(&[shape[0]]);
        assert!(!coming.brings().contains(&saving.to_owned()), "{saving}");
        coming.end().await;
    }
}

/// This worker's view lags: it still has a layer as not whole that the
/// worker the machine moves from saw whole, and so did not send. The layer
/// is not left out: it is brought once this worker's view has it whole, and
/// the machine runs over it with its pages as sent.
#[tokio::test]
async fn a_destination_whose_view_lags_brings_the_layer_round_0_did_not_send() {
    let mut coming = coming_shaped(Some(built()), |state| {
        regions(state, &["m.base", "m.late", "m.own"]);
        layer(state, "m.late", false);
    })
    .await;
    assert!(coming.brings().is_empty());
    let mut client = coming.client.clone();
    let round = tokio::spawn(async move {
        client
            .pages(tokio_stream::iter(vec![round_0("")]))
            .await
            .map(|_| ())
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !round.is_finished(),
        "round 0 waits for the layer it did not send"
    );
    coming
        .local
        .change(|state| layer(state, "m.late", true))
        .unwrap();
    round
        .await
        .unwrap()
        .expect("round 0 is held once the layer is brought");
    assert_eq!(coming.brings(), vec!["m.late".to_owned()]);
    coming.ends_running().await;
    coming.runs_over(&["m.base", "m.late"]);
    coming.end().await;
}

/// An Expect asked again for a machine expected here already from the same
/// worker holds no second vmm.
#[tokio::test]
async fn an_expect_asked_again_keeps_one_vmm_for_the_machine() {
    let mut coming = coming_built(Some(built())).await;
    let kept = coming.vmms();
    assert_eq!(kept.len(), 1);
    coming
        .client
        .expect(crate::proto::ExpectRequest {
            position: 0,
            assets: false,
            attempt: String::new(),
            machine: "m".into(),
            from: "worker-0".into(),
            built: Some(built()),
        })
        .await
        .expect("expected again");
    assert_eq!(coming.vmms(), kept, "the same vmm, and no second one");
    coming
        .client
        .pages(tokio_stream::iter(vec![round_0("")]))
        .await
        .expect("round 0 is held");
    coming.ends_running().await;
    coming.end().await;
}
