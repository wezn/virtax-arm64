use super::*;

/// Hibernates and wakes machine `name` until its memory was made short, so
/// that a layer of it was merged here; answers its region's layers then.
async fn made_short(bench: &Bench, name: &str) -> Vec<MemoryLayerName> {
    let id = MachineId::from(name);
    let depth = |bench: &Bench| bench.local.state().machines[&id].regions[0].layers.len();
    for _ in 0..12 {
        want(
            &bench.local,
            Want::Want {
                machine: name.into(),
                phase: Phase::Hibernated,
            },
        )
        .await;
        want(&bench.local, phase_of(name, Phase::Hibernated)).await;
        want(
            &bench.local,
            Want::Want {
                machine: name.into(),
                phase: Phase::Running,
            },
        )
        .await;
        want(&bench.local, phase_of(name, Phase::Running)).await;
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while depth(bench) > super::super::LONGEST {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("its memory is made short");
    bench.local.state().machines[&id].regions[0].layers.clone()
}

/// The layers the host module still holds of those named.
fn still_held(bench: &Bench, layers: &[MemoryLayerName]) -> Vec<MemoryLayerName> {
    let module = bench.memory.0.lock().unwrap();
    layers
        .iter()
        .filter(|layer| {
            module.layers.contains(*layer)
                || module
                    .regions
                    .values()
                    .any(|(under, own)| own == *layer || under.contains(*layer))
        })
        .cloned()
        .collect()
}

/// Waits until the host module holds none of `layers`, or 10 s have passed;
/// answers what it still holds.
async fn let_go(bench: &Bench, layers: &[MemoryLayerName]) -> Vec<MemoryLayerName> {
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while !still_held(bench, layers).is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    still_held(bench, layers)
}

/// A machine whose memory was merged here and that then stops leaves no
/// layer of it in the host module: the merged layer, which only its region
/// had and which the cluster forgets with the region, is given up with it.
#[tokio::test]
async fn a_merged_layer_is_given_up_when_its_machine_stops() {
    let bench = Bench::new().await;
    bench.create("m-merged-stops", "10.64.0.3").await;
    want(&bench.local, phase_of("m-merged-stops", Phase::Running)).await;
    let layers = made_short(&bench, "m-merged-stops").await;
    want(
        &bench.local,
        Want::Want {
            machine: "m-merged-stops".into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    want(&bench.local, phase_of("m-merged-stops", Phase::Stopped)).await;
    let left = let_go(&bench, &layers).await;
    assert!(
        left.is_empty(),
        "the stopped machine's layers are given up, the merged one too; still held: {left:?} of {layers:?}"
    );
    bench.end().await;
}

/// Captures machine `name` into point `point` and waits until the point is
/// ready; answers the layers of memory the point has.
async fn captured(bench: &Bench, name: &str, point: &str) -> Vec<MemoryLayerName> {
    want(
        &bench.local,
        Want::Capture {
            machine: name.into(),
            point: point.into(),
        },
    )
    .await;
    want(
        &bench.local,
        until(Awaited::Ready {
            point: point.into(),
        }),
    )
    .await;
    bench.local.state().points[&PointId::from(point)]
        .memory()
        .cloned()
        .collect()
}

async fn stopped(bench: &Bench, name: &str) {
    want(
        &bench.local,
        Want::Want {
            machine: name.into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    want(&bench.local, phase_of(name, Phase::Stopped)).await;
}

/// A layer another machine's region here still has under it stays when the
/// first machine stops, and goes once that one stops too.
#[tokio::test]
async fn a_layer_another_machines_region_has_stays_until_that_machine_stops() {
    let bench = Bench::new().await;
    bench.create("m-shared", "10.64.0.3").await;
    want(&bench.local, phase_of("m-shared", Phase::Running)).await;
    let in_point = captured(&bench, "m-shared", "p-shared").await;
    want(
        &bench.local,
        Want::CarryOn {
            point: "p-shared".into(),
            machine: "n-shared".into(),
        },
    )
    .await;
    want(&bench.local, phase_of("n-shared", Phase::Running)).await;
    let id = MachineId::from("m-shared");
    let mine = bench.local.state().machines[&id].regions[0].layers.clone();
    let shared: Vec<MemoryLayerName> = in_point
        .iter()
        .filter(|layer| mine.contains(*layer))
        .cloned()
        .collect();
    assert!(!shared.is_empty(), "the machines share the point's layers");
    stopped(&bench, "m-shared").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        still_held(&bench, &shared),
        shared,
        "a layer the other machine's region has under it stays"
    );
    stopped(&bench, "n-shared").await;
    let left = let_go(&bench, &shared).await;
    assert!(left.is_empty(), "once no region has it, it goes: {left:?}");
    bench.end().await;
}

/// A layer a region this worker does not hold still has under it in the host
/// module is kept when its machine stops; the machine's other layers go.
#[tokio::test]
async fn a_layer_still_in_use_in_the_host_module_is_kept() {
    let bench = Bench::new().await;
    bench.create("m-foreign", "10.64.0.3").await;
    want(&bench.local, phase_of("m-foreign", Phase::Running)).await;
    let in_point = captured(&bench, "m-foreign", "p-foreign").await;
    let layers = bench.local.state().machines[&MachineId::from("m-foreign")].regions[0]
        .layers
        .clone();
    let foreign = in_point[0].clone();
    bench.memory.0.lock().unwrap().regions.insert(
        RegionName::from("region-not-held"),
        (vec![foreign.clone()], MemoryLayerName::from("not-held.own")),
    );
    stopped(&bench, "m-foreign").await;
    let others: Vec<MemoryLayerName> = layers
        .iter()
        .filter(|layer| **layer != foreign)
        .cloned()
        .collect();
    let left = let_go(&bench, &others).await;
    assert!(left.is_empty(), "the machine's other layers go: {left:?}");
    assert_eq!(
        still_held(&bench, std::slice::from_ref(&foreign)),
        vec![foreign],
        "the layer the host module still has in use is kept"
    );
    bench.end().await;
}

/// A layer of a point not yet whole in the pool is kept when its machine
/// stops, as the only copy of what the point lacks, and goes once the pool
/// has it.
#[tokio::test]
async fn a_layer_a_point_has_not_whole_in_the_pool_stays_until_it_is_whole() {
    let bench = Bench::new().await;
    bench.create("m-unsaved", "10.64.0.3").await;
    want(&bench.local, phase_of("m-unsaved", Phase::Running)).await;
    let in_point = captured(&bench, "m-unsaved", "p-unsaved").await;
    bench
        .local
        .change(|state| {
            for layer in &in_point {
                if let Some(found) = state.memory.get_mut(layer) {
                    found.whole = false;
                }
            }
            if let Some(m) = state.machines.get_mut(&MachineId::from("m-unsaved")) {
                m.wanted = Phase::Stopped;
            }
        })
        .unwrap();
    want(&bench.local, phase_of("m-unsaved", Phase::Stopped)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        still_held(&bench, &in_point),
        in_point,
        "a point's layer not yet whole in the pool is kept"
    );
    bench
        .local
        .change(|state| {
            for layer in &in_point {
                if let Some(found) = state.memory.get_mut(layer) {
                    found.whole = true;
                    found.here.insert("worker-0".into());
                }
            }
        })
        .unwrap();
    let left = let_go(&bench, &in_point).await;
    assert!(left.is_empty(), "once whole in the pool it goes: {left:?}");
    bench.end().await;
}

/// A machine that moves away leaves none of its layers in the host module
/// here, the merged one included.
#[tokio::test]
async fn a_machine_that_moves_away_leaves_none_of_its_layers() {
    let bench = Bench::new().await;
    bench.create("m-away", "10.64.0.3").await;
    want(&bench.local, phase_of("m-away", Phase::Running)).await;
    let layers = made_short(&bench, "m-away").await;
    let id = MachineId::from("m-away");
    bench
        .local
        .change(|state| {
            if let Some(m) = state.machines.get_mut(&id) {
                m.moving = Some("worker-1".into());
            }
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.local.state().machines[&id].on != Some("worker-1".into()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the machine moves away");
    let left = let_go(&bench, &layers).await;
    assert!(left.is_empty(), "none of its layers is left here: {left:?}");
    bench.end().await;
}

/// Every layer the host module holds, as a layer or in a region.
fn all_held(bench: &Bench) -> BTreeSet<MemoryLayerName> {
    let module = bench.memory.0.lock().unwrap();
    module
        .layers
        .iter()
        .cloned()
        .chain(
            module
                .regions
                .values()
                .flat_map(|(under, own)| under.iter().chain(std::iter::once(own)).cloned()),
        )
        .collect()
}

/// Watches the host module until `stop` and answers each layer it let go of
/// while a point had it and the pool did not have it whole: the module is
/// read before the state, and a layer once whole stays whole, so a layer
/// gone from the module that the state then still has not whole was not
/// whole when it went.
fn lost_while_unsaved(
    bench: &Bench,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<Vec<MemoryLayerName>> {
    let (memory, local) = (bench.memory.clone(), bench.local.clone());
    tokio::spawn(async move {
        let mut seen: BTreeSet<MemoryLayerName> = BTreeSet::new();
        let mut lost = Vec::new();
        while !stop.is_cancelled() {
            let held: BTreeSet<MemoryLayerName> =
                {
                    let module = memory.0.lock().unwrap();
                    module
                        .layers
                        .iter()
                        .cloned()
                        .chain(module.regions.values().flat_map(|(under, own)| {
                            under.iter().chain(std::iter::once(own)).cloned()
                        }))
                        .collect()
                };
            let state = local.state();
            for layer in seen.difference(&held) {
                let whole = state.memory.get(layer).is_some_and(|found| found.whole);
                if state.in_points(layer) && !whole && !lost.contains(layer) {
                    lost.push(layer.clone());
                }
            }
            seen.extend(held);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        lost
    })
}

/// A hibernating machine is given up only once its point is kept and every
/// layer of the point is whole in the pool, so that giving its layers up
/// here loses nothing; while the pool is still saving them, they stay.
#[tokio::test]
async fn a_hibernating_machine_is_given_up_only_once_its_point_is_whole() {
    let bench = Bench::new().await;
    bench.create("m-sleeps", "10.64.0.3").await;
    want(&bench.local, phase_of("m-sleeps", Phase::Running)).await;
    let watching = CancellationToken::new();
    let lost = lost_while_unsaved(&bench, watching.clone());
    bench.here.lock().unwrap().saving_slowly = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m-sleeps".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.here.lock().unwrap().saves == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the hibernation saves its memory to the pool");
    let saving = all_held(&bench);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let id = MachineId::from("m-sleeps");
    assert_ne!(
        bench.local.state().machines[&id].phase,
        Phase::Hibernated,
        "the machine is not hibernated while the pool saves its memory"
    );
    let kept: Vec<MemoryLayerName> = saving.iter().cloned().collect();
    assert_eq!(
        still_held(&bench, &kept),
        kept,
        "nothing is given up while the pool saves the machine's memory"
    );
    bench.here.lock().unwrap().saving_slowly = false;
    want(&bench.local, phase_of("m-sleeps", Phase::Hibernated)).await;
    let state = bench.local.state();
    let point = state.machines[&id]
        .from
        .clone()
        .expect("the hibernated machine carries on from its point");
    let in_point: Vec<MemoryLayerName> = state.points[&point].memory().cloned().collect();
    assert!(
        in_point
            .iter()
            .all(|layer| state.memory.get(layer).is_some_and(|found| found.whole)),
        "every layer of the hibernated machine's point is whole in the pool"
    );
    let left = let_go(&bench, &in_point).await;
    assert!(
        left.is_empty(),
        "once its point is whole, the hibernated machine's layers go: {left:?}"
    );
    watching.cancel();
    let lost = lost.await.unwrap();
    assert!(
        lost.is_empty(),
        "no layer a point had went from the host module before it was whole: {lost:?}"
    );
    bench.end().await;
}

/// A stop that cuts into a hibernation while the pool saves its memory
/// keeps every layer still being saved, and gives up none a point has
/// before it is whole.
#[tokio::test]
async fn a_stop_during_a_save_keeps_the_layers_being_saved() {
    let bench = Bench::new().await;
    bench.create("m-cut", "10.64.0.3").await;
    want(&bench.local, phase_of("m-cut", Phase::Running)).await;
    let watching = CancellationToken::new();
    let lost = lost_while_unsaved(&bench, watching.clone());
    bench.here.lock().unwrap().saving_slowly = true;
    want(
        &bench.local,
        Want::Want {
            machine: "m-cut".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.here.lock().unwrap().saves == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the hibernation saves its memory to the pool");
    stopped(&bench, "m-cut").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let state = bench.local.state();
    let unsaved: Vec<MemoryLayerName> = all_held(&bench)
        .into_iter()
        .filter(|layer| !state.memory.get(layer).is_some_and(|found| found.whole))
        .collect();
    assert!(
        !unsaved.is_empty(),
        "the layers the pool was still saving are kept"
    );
    bench.here.lock().unwrap().saving_slowly = false;
    let left = let_go(&bench, &unsaved).await;
    assert!(
        left.is_empty(),
        "once the pool has them whole they go: {left:?}"
    );
    watching.cancel();
    let lost = lost.await.unwrap();
    assert!(
        lost.is_empty(),
        "no layer a point had went from the host module before it was whole: {lost:?}"
    );
    bench.end().await;
}

/// Stops machine `name` while the pool saves its memory for a hibernation,
/// with the save to fail or not once let go, then deletes the point and its
/// layer of memory while the save is still under way; answers the layers the
/// stop kept, which stay as long as the save is under way.
async fn saved_for_a_deleted_point(bench: &Bench, name: &str, fails: bool) -> Vec<MemoryLayerName> {
    bench.create(name, "10.64.0.3").await;
    want(&bench.local, phase_of(name, Phase::Running)).await;
    {
        let mut here = bench.here.lock().unwrap();
        here.saving_slowly = true;
        here.saving_fails = fails;
    }
    want(
        &bench.local,
        Want::Want {
            machine: name.into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.here.lock().unwrap().saves == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the hibernation saves its memory to the pool");
    stopped(bench, name).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let kept: Vec<MemoryLayerName> = all_held(bench).into_iter().collect();
    assert!(
        !kept.is_empty(),
        "the layer being saved is kept at the stop"
    );
    bench
        .local
        .change(|state| {
            state.points.clear();
            state.memory.clear();
        })
        .unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        still_held(bench, &kept),
        kept,
        "while its save is under way the layer stays"
    );
    bench.here.lock().unwrap().saving_slowly = false;
    kept
}

/// A layer kept at a stop because the pool was still saving it, whose point
/// and layer of memory are then deleted before the save ends, is given up
/// once the save ends whole: nothing names it any more.
#[tokio::test]
async fn a_layer_saved_for_a_point_deleted_meanwhile_is_given_up_once_the_save_ends() {
    let bench = Bench::new().await;
    let kept = saved_for_a_deleted_point(&bench, "m-gone-point", false).await;
    let left = let_go(&bench, &kept).await;
    assert!(
        left.is_empty(),
        "once the save ends, the layer no point names any more goes: {left:?}"
    );
    bench.end().await;
}

/// The same layer whose save fails is kept: a point naming it may still come
/// to be agreed, and only a layer saved whole is given up for being named by
/// nothing.
#[tokio::test]
async fn a_layer_whose_save_failed_is_kept_though_nothing_names_it() {
    let bench = Bench::new().await;
    let kept = saved_for_a_deleted_point(&bench, "m-failed-save", true).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    want(
        &bench.local,
        Want::Volume {
            volume: "after-the-failure".into(),
            size: 64 * MIB,
            over: Vec::new(),
        },
    )
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        still_held(&bench, &kept),
        kept,
        "a layer whose save failed stays"
    );
    bench.end().await;
}

/// A merge counts as a region going for what the module refused to forget:
/// the worker's count is the module's removals and merges together.
#[tokio::test]
async fn merges_count_with_removals_for_refused_forgets() {
    let bench = Bench::new().await;
    bench.create("m-merges-count", "10.64.0.9").await;
    want(&bench.local, phase_of("m-merges-count", Phase::Running)).await;
    made_short(&bench, "m-merges-count").await;
    let (removed, merged) = {
        let module = bench.memory.0.lock().unwrap();
        (module.removed, module.merged)
    };
    assert!(merged > 0, "the machine's layers were merged");
    assert_eq!(
        bench
            .shared
            .regions_removed
            .load(std::sync::atomic::Ordering::Acquire),
        removed + merged
    );
}

/// A machine whose memory is merged while the pool saves the merged layer
/// slowly is paused at once when it is asked to be: the pass that merged
/// does not wait for the pool, and the merged layer is named in place of the
/// ones it replaced once the pool has it whole.
#[tokio::test]
async fn a_pause_given_while_a_merged_layer_is_saved_is_taken_at_once() {
    let bench = Bench::new().await;
    let name = "m-merged-paused";
    bench.create(name, "10.64.0.3").await;
    want(&bench.local, phase_of(name, Phase::Running)).await;
    let id = MachineId::from(name);
    let depth = |bench: &Bench| {
        bench.local.state().machines[&id]
            .regions
            .first()
            .map_or(0, |region| region.layers.len())
    };
    // Hibernated and woken until the next wake leaves the chain deeper than
    // it is kept: the pass after that wake merges.
    // Hibernated and woken: each hibernation freezes a layer more under the
    // region, and the wake after the one that makes them more than are kept
    // merges them, its save held by the pool.
    for cycle in 1..=super::super::LONGEST {
        want(
            &bench.local,
            Want::Want {
                machine: name.into(),
                phase: Phase::Hibernated,
            },
        )
        .await;
        want(&bench.local, phase_of(name, Phase::Hibernated)).await;
        if cycle == super::super::LONGEST {
            bench.here.lock().unwrap().saving_slowly = true;
        }
        want(
            &bench.local,
            Want::Want {
                machine: name.into(),
                phase: Phase::Running,
            },
        )
        .await;
        want(&bench.local, phase_of(name, Phase::Running)).await;
    }
    // The merge's save is now held by the pool.
    let saves = bench.here.lock().unwrap().saves;
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.here.lock().unwrap().saves == saves {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the merged layer's save is asked of the pool");
    // The pool answers the merged layer's save 300 ms after it was asked.
    let releasing = {
        let here = Arc::clone(&bench.here);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            here.lock().unwrap().saving_slowly = false;
        })
    };
    let asked = Instant::now();
    want(
        &bench.local,
        Want::Want {
            machine: name.into(),
            phase: Phase::Paused,
        },
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.local.state().machines[&id].phase != Phase::Paused {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the machine is paused");
    let took = asked.elapsed();
    eprintln!(
        "FIGURE paused {took:?} after it was asked, the pool answering the merge's save 300 ms after it was asked"
    );
    assert!(
        took < Duration::from_millis(150),
        "a pause waits for no save of a merged layer: {took:?}"
    );
    releasing.await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while depth(&bench) > super::super::LONGEST {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("once the pool has it whole, the merged layer is named in their place");
    bench.end().await;
}

/// A merged layer's save the pool refuses is not ordered again at once, nor
/// at every pass after: the merge fails and is tried again after it has
/// rested, as when the pass waited for the save.
#[tokio::test]
async fn a_merged_layer_s_save_the_pool_refuses_is_not_ordered_again_at_every_pass() {
    let bench = Bench::new().await;
    let name = "m-merged-refused";
    bench.create(name, "10.64.0.3").await;
    want(&bench.local, phase_of(name, Phase::Running)).await;
    for cycle in 1..=super::super::LONGEST {
        want(
            &bench.local,
            Want::Want {
                machine: name.into(),
                phase: Phase::Hibernated,
            },
        )
        .await;
        want(&bench.local, phase_of(name, Phase::Hibernated)).await;
        if cycle == super::super::LONGEST {
            bench.here.lock().unwrap().saving_fails = true;
        }
        want(
            &bench.local,
            Want::Want {
                machine: name.into(),
                phase: Phase::Running,
            },
        )
        .await;
        want(&bench.local, phase_of(name, Phase::Running)).await;
    }
    let saves = bench.here.lock().unwrap().saves;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let ordered = bench.here.lock().unwrap().saves - saves;
    assert!(
        ordered <= 1,
        "the refused save is ordered {ordered} times in 3 s"
    );
    bench.end().await;
}

/// A machine whose memory was merged once holds the layer that merge made as
/// the lowest of its own: the next merge leaves it as it is while it holds
/// more than the layers above it together, and merges only those, so that a
/// merge costs what was written since the last one.
#[tokio::test]
async fn a_merge_leaves_the_lowest_layer_as_it_is_while_it_holds_more_than_the_others() {
    let bench = Bench::new().await;
    let name = "m-merged-base";
    bench.create(name, "10.64.0.3").await;
    want(&bench.local, phase_of(name, Phase::Running)).await;
    let first = made_short(&bench, name).await;
    let base = first[0].clone();
    bench
        .memory
        .0
        .lock()
        .unwrap()
        .held_bytes
        .insert(base.clone(), 512 * MIB);
    let merged_before = bench.memory.0.lock().unwrap().merged;
    let id = MachineId::from(name);
    let depth = |bench: &Bench| {
        bench.local.state().machines[&id]
            .regions
            .first()
            .map_or(0, |region| region.layers.len())
    };
    for _ in 0..super::super::LONGEST {
        want(
            &bench.local,
            Want::Want {
                machine: name.into(),
                phase: Phase::Hibernated,
            },
        )
        .await;
        want(&bench.local, phase_of(name, Phase::Hibernated)).await;
        want(
            &bench.local,
            Want::Want {
                machine: name.into(),
                phase: Phase::Running,
            },
        )
        .await;
        want(&bench.local, phase_of(name, Phase::Running)).await;
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while bench.memory.0.lock().unwrap().merged == merged_before
            || depth(&bench) > super::super::LONGEST
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("its memory is merged again");
    let layers = bench.local.state().machines[&id].regions[0].layers.clone();
    assert_eq!(
        layers.first(),
        Some(&base),
        "the lowest layer, holding more than the others, is left as it is: {layers:?}"
    );
    bench.end().await;
}
