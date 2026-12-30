use super::*;

/// The layers of the first region of `machine` as the cluster has them.
fn layers_of(bench: &Bench, machine: &str) -> Vec<MemoryLayerName> {
    bench.local.state().machines[&MachineId::from(machine)].regions[0]
        .layers
        .clone()
}

/// Captures `machine` into `point`, waits until the point is ready, and
/// answers the layers of memory the point names. A capture is waited for as
/// long as a loaded host may take with it: these tests ask what the points
/// name, never how soon they are ready.
async fn captured(bench: &Bench, machine: &str, point: &str) -> Vec<MemoryLayerName> {
    want(
        &bench.local,
        Want::Capture {
            machine: machine.into(),
            point: point.into(),
        },
    )
    .await;
    want(
        &bench.local,
        Want::Wait {
            on: Awaited::Ready {
                point: point.into(),
            },
            seconds: 60,
        },
    )
    .await;
    bench.local.state().points[&PointId::from(point)]
        .memory()
        .cloned()
        .collect()
}

/// Takes `point` out of the cluster's record, as a person removing it does.
fn removed(bench: &Bench, point: &str) {
    bench
        .local
        .change(|state| state.points.remove(&PointId::from(point)))
        .expect("the point is taken out");
}

/// How many merges the host module has made.
fn merges(bench: &Bench) -> u64 {
    bench.memory.0.lock().unwrap().merged
}

/// Waits until the host module has made more than `before` merges, and the
/// cluster has the region of `machine` over the merged layer.
async fn merged_since(bench: &Bench, machine: &str, before: u64) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while merges(bench) <= before
            || layers_of(bench, machine).len() + 1 > super::super::MOST_LAYERS / 2
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the layers are merged and the cluster has the region made short");
}

/// Captures `machine` again and again, each time taking out the point
/// before, so that the newest point always names every layer under the
/// region, until the region has more than half the most a region may have;
/// answers the newest point's name.
async fn deep_with_newest_kept(bench: &Bench, machine: &str, prefix: &str) -> String {
    let mut before: Option<String> = None;
    let mut round = 0;
    loop {
        round += 1;
        let point = format!("{prefix}-{round}");
        captured(bench, machine, &point).await;
        if let Some(before) = before.replace(point.clone()) {
            removed(bench, &before);
        }
        if layers_of(bench, machine).len() > super::super::MOST_LAYERS / 2 || merges(bench) > 0 {
            return point;
        }
        assert!(round < super::super::MOST_LAYERS, "the region grows");
    }
}

/// A machine whose newest point is always kept, so that the point names every
/// layer under the region, has those layers merged once the region is past
/// half the most a region may have. The point goes on naming the layers it
/// had, and a machine carried on from it here, after the merge forgot them
/// here, is made over those very layers, brought from the pool.
#[tokio::test]
async fn a_point_s_layers_are_merged_past_half_and_a_carry_on_from_it_gets_its_own_layers() {
    let bench = Bench::new().await;
    bench.create("m-merged", "10.64.0.3").await;
    want(&bench.local, phase_of("m-merged", Phase::Running)).await;
    let before = merges(&bench);
    let point = deep_with_newest_kept(&bench, "m-merged", "p-merged").await;
    let named: Vec<MemoryLayerName> = bench.local.state().points[&PointId::from(point.as_str())]
        .memory()
        .cloned()
        .collect();
    merged_since(&bench, "m-merged", before).await;
    let after: Vec<MemoryLayerName> = bench.local.state().points[&PointId::from(point.as_str())]
        .memory()
        .cloned()
        .collect();
    assert_eq!(after, named, "the point goes on naming the layers it had");
    let region = layers_of(&bench, "m-merged");
    assert!(
        named.iter().any(|layer| !region.contains(layer)),
        "the region went over to the merged layer: {region:?}"
    );
    for layer in &named {
        assert!(
            bench
                .local
                .state()
                .memory
                .get(layer)
                .is_some_and(|found| found.whole),
            "{layer} stays whole in the pool while the point names it"
        );
    }
    want(
        &bench.local,
        Want::CarryOn {
            point: point.as_str().into(),
            machine: "n-merged".into(),
        },
    )
    .await;
    want(&bench.local, phase_of("n-merged", Phase::Running)).await;
    let carried = layers_of(&bench, "n-merged");
    assert_eq!(
        carried[..carried.len() - 1],
        named[..],
        "the machine carried on from the point is made over the point's own layers"
    );
    bench.end().await;
}

/// A machine carried on here from a point of the first, which has the
/// point's layers under its region, keeps them: the first machine's merge
/// past half takes none of what the other machine has.
#[tokio::test]
async fn a_merge_past_half_takes_nothing_another_machine_here_has() {
    let bench = Bench::new().await;
    bench.create("m-fork", "10.64.0.3").await;
    want(&bench.local, phase_of("m-fork", Phase::Running)).await;
    captured(&bench, "m-fork", "p-fork").await;
    want(
        &bench.local,
        Want::CarryOn {
            point: "p-fork".into(),
            machine: "n-fork".into(),
        },
    )
    .await;
    want(&bench.local, phase_of("n-fork", Phase::Running)).await;
    let theirs = layers_of(&bench, "n-fork");
    let shared: Vec<MemoryLayerName> = theirs[..theirs.len() - 1].to_vec();
    assert!(!shared.is_empty(), "the machines share layers");
    let before = merges(&bench);
    deep_with_newest_kept(&bench, "m-fork", "q-fork").await;
    merged_since(&bench, "m-fork", before).await;
    let mine = layers_of(&bench, "m-fork");
    for layer in &shared {
        assert!(
            mine.contains(layer),
            "{layer}, which the other machine has, is not merged away: {mine:?}"
        );
    }
    assert_eq!(
        layers_of(&bench, "n-fork"),
        theirs,
        "the other machine's region is as it was"
    );
    bench.end().await;
}

/// The layers of memory something in the cluster's record names (a region or
/// a point), and those the host module here holds: what the pool must keep,
/// and what this worker keeps.
fn kept(bench: &Bench) -> (BTreeSet<MemoryLayerName>, BTreeSet<MemoryLayerName>) {
    let state = bench.local.state();
    let named: BTreeSet<MemoryLayerName> = state
        .points
        .values()
        .flat_map(|point| point.memory())
        .chain(
            state
                .machines
                .values()
                .flat_map(|machine| machine.regions.iter().flat_map(|region| &region.layers)),
        )
        .cloned()
        .collect();
    let module = bench.memory.0.lock().unwrap();
    (named, module.layers.clone())
}

/// Two hundred rounds of capturing a machine and taking out the point
/// before: the region never reaches the most a region may have, and the
/// layers of memory the record names, and those the host module here holds,
/// come back to a steady number.
///
/// How high either climbs between two merges is the host's: a merge is made
/// beside the captures, and on a loaded host more of them come before it
/// lands. What a leak would change is where they come back to: so each
/// stretch of [`MOST_LAYERS`] rounds of the later hundred, two merges' worth,
/// comes back as low as the earlier hundred did after its first merge, give
/// or take the layer of a forget still on its way; and once the rounds end
/// and the worker is left be, the host module holds nothing the record does
/// not name.
#[tokio::test]
async fn a_machine_captured_two_hundred_times_with_its_newest_point_kept_stays_short() {
    const MOST_LAYERS: usize = super::super::MOST_LAYERS;
    // Two hundred captures on a loaded host: a storage server slow to
    // answer one of them is waited for, not given up on and tried again.
    let bench = Bench::with_silences(super::super::Silences {
        any: Duration::from_secs(60),
        saving: Duration::from_secs(60),
    })
    .await;
    bench.create("m-loop", "10.64.0.3").await;
    want(&bench.local, phase_of("m-loop", Phase::Running)).await;
    let mut before: Option<String> = None;
    let mut deepest = 0;
    let mut known = Vec::new();
    for round in 1..=200 {
        let point = format!("p-loop-{round}");
        captured(&bench, "m-loop", &point).await;
        if let Some(before) = before.replace(point) {
            removed(&bench, &before);
        }
        deepest = deepest.max(layers_of(&bench, "m-loop").len());
        let (named, held) = kept(&bench);
        known.push((named.len(), held.len()));
    }
    assert!(
        deepest <= MOST_LAYERS / 2 + 2,
        "the region stays short of the most a region may have: {deepest}"
    );
    assert!(
        merges(&bench) >= 5,
        "the region was made short again and again"
    );
    let low = |rounds: &[(usize, usize)]| {
        rounds
            .iter()
            .fold((usize::MAX, usize::MAX), |(named, held), (n, h)| {
                (named.min(*n), held.min(*h))
            })
    };
    let steady = low(&known[MOST_LAYERS / 2..100]);
    for from in 100..=known.len() - MOST_LAYERS {
        let back = low(&known[from..from + MOST_LAYERS]);
        assert!(
            back.0 <= steady.0 + 1 && back.1 <= steady.1 + 1,
            "the layers named, and those held here, come back as low as before within {MOST_LAYERS} rounds: {steady:?} then {back:?} from round {}",
            from + 1
        );
    }
    let unnamed = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let (named, held) = kept(&bench);
            let unnamed: Vec<MemoryLayerName> = held.difference(&named).cloned().collect();
            if unnamed.is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let (named, held) = kept(&bench);
    assert!(
        unnamed.is_ok(),
        "the host module holds layers nothing names: {:?}",
        held.difference(&named).collect::<Vec<_>>()
    );
    bench.end().await;
}

/// Stops `machine` and takes it out of the record, as a person removing it
/// does.
async fn gone(bench: &Bench, machine: &str) {
    want(
        &bench.local,
        Want::Want {
            machine: machine.into(),
            phase: Phase::Stopped,
        },
    )
    .await;
    want(&bench.local, phase_of(machine, Phase::Stopped)).await;
    want(
        &bench.local,
        Want::Remove {
            machine: machine.into(),
        },
    )
    .await;
}

/// A line of machines started from points: `generations` times, the newest
/// machine is captured and the next one started from that point, the point
/// before taken out, and, unless `before_kept`, the machine before the newest
/// stopped and taken out, so that only the newest parent point names what
/// lies under the newest machine; when `to_half`, it ends once the newest
/// machine's region is past half the most a region may have, or a merge
/// came. Answers the newest machine, its parent point, and the most layers
/// a region of the line came to.
async fn line(
    bench: &Bench,
    prefix: &str,
    generations: usize,
    before_kept: bool,
    to_half: bool,
) -> (String, String, usize) {
    let merged = merges(bench);
    let first = format!("{prefix}-m0");
    bench.create(&first, "10.64.0.3").await;
    want(&bench.local, phase_of(&first, Phase::Running)).await;
    let (mut newest, mut parent, mut deepest) = (first, None::<String>, 0);
    let mut older: Option<String> = None;
    for generation in 1..=generations {
        let point = format!("{prefix}-p{generation}");
        captured(bench, &newest, &point).await;
        let next = format!("{prefix}-m{generation}");
        want(
            &bench.local,
            Want::CarryOn {
                point: point.as_str().into(),
                machine: next.as_str().into(),
            },
        )
        .await;
        want(&bench.local, phase_of(&next, Phase::Running)).await;
        if let Some(before) = parent.replace(point) {
            removed(bench, &before);
        }
        let before = std::mem::replace(&mut newest, next);
        match before_kept {
            false => gone(bench, &before).await,
            true => {
                if let Some(older) = older.replace(before) {
                    gone(bench, &older).await;
                }
            }
        }
        let depth = layers_of(bench, &newest).len();
        deepest = deepest.max(depth);
        if to_half && (depth > super::super::MOST_LAYERS / 2 || merges(bench) > merged) {
            break;
        }
    }
    (newest, parent.unwrap_or_default(), deepest)
}

/// A line of seventy machines started from points, each one's machine before
/// and point before taken out: the parent point, a point of another machine,
/// holds its layers back only to half the most a region may have, so the
/// layers are merged past it, no capture is refused, and no region of the
/// line comes to the most.
#[tokio::test]
async fn a_line_of_machines_started_from_points_is_merged_past_half_and_never_reaches_the_most() {
    let bench = Bench::new().await;
    let (_, _, deepest) = line(&bench, "l", 70, false, false).await;
    assert!(
        deepest < super::super::MOST_LAYERS,
        "no region of the line reaches the most a region may have: {deepest}"
    );
    assert!(merges(&bench) > 0, "the line was made short");
    bench.end().await;
}

/// The same line with the machine before the newest still there: its region
/// has the layers under the newest, and those are not merged away.
#[tokio::test]
async fn a_line_whose_machine_before_is_kept_keeps_the_layers_that_machine_has() {
    let bench = Bench::new().await;
    let generations = super::super::MOST_LAYERS / 2 + 4;
    let before_any = merges(&bench);
    let (newest, _, deepest) = line(&bench, "k", generations, true, false).await;
    assert!(
        deepest > super::super::MOST_LAYERS / 2,
        "nothing of a line whose machine before is kept is merged: it grows as before ({deepest})"
    );
    let before = format!("k-m{}", generations - 1);
    let theirs = layers_of(&bench, &before);
    // A merge is tried as the newest machine is frozen again, and lands
    // beside everything else: it is captured once more and watched long
    // enough for one to land if one were to.
    captured(&bench, &newest, "k-last").await;
    let watched = std::time::Instant::now();
    while watched.elapsed() < Duration::from_secs(10) {
        let mine = layers_of(&bench, &newest);
        for layer in &theirs[..theirs.len() - 1] {
            assert!(
                mine.contains(layer),
                "{layer}, which the machine before has, is not merged away: {mine:?}"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(merges(&bench), before_any, "no merge was made");
    bench.end().await;
}

/// Past the merge, the parent point of the line names the layers it had,
/// each whole in the pool, and a machine started from it is made over them.
#[tokio::test]
async fn a_machine_started_from_a_line_s_parent_point_after_the_merge_gets_the_point_s_memory() {
    let bench = Bench::new().await;
    let before = merges(&bench);
    let (newest, parent, _) = line(&bench, "s", super::super::MOST_LAYERS, false, true).await;
    merged_since(&bench, &newest, before).await;
    let named: Vec<MemoryLayerName> = bench.local.state().points[&PointId::from(parent.as_str())]
        .memory()
        .cloned()
        .collect();
    let region = layers_of(&bench, &newest);
    assert!(
        named.iter().any(|layer| !region.contains(layer)),
        "the newest machine went over to the merged layer: {region:?}"
    );
    for layer in &named {
        assert!(
            bench
                .local
                .state()
                .memory
                .get(layer)
                .is_some_and(|found| found.whole),
            "{layer} stays whole in the pool while the point names it"
        );
    }
    want(
        &bench.local,
        Want::CarryOn {
            point: parent.as_str().into(),
            machine: "s-again".into(),
        },
    )
    .await;
    want(&bench.local, phase_of("s-again", Phase::Running)).await;
    let carried = layers_of(&bench, "s-again");
    assert_eq!(
        carried[..carried.len() - 1],
        named[..],
        "the machine started from the point is made over the point's own layers"
    );
    bench.end().await;
}

/// A machine deep in such a line, wanted hibernated, hibernates: its memory
/// is frozen once more, as a region short of the most may be.
#[tokio::test]
async fn a_machine_deep_in_a_line_of_points_hibernates() {
    let bench = Bench::new().await;
    let (newest, _, _) = line(&bench, "h", super::super::MOST_LAYERS + 2, false, false).await;
    want(
        &bench.local,
        Want::Want {
            machine: newest.as_str().into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    want(
        &bench.local,
        Want::Wait {
            on: Awaited::Phase {
                machine: newest.as_str().into(),
                phase: Phase::Hibernated,
            },
            seconds: 60,
        },
    )
    .await;
    bench.end().await;
}

/// A machine started from a point of another takes nothing from the machine
/// the point was captured from: that one runs on, on its worker, at its own
/// address, and the worker points none of its addresses anywhere else and
/// asks no worker to forget its connections. (The copy's address is the
/// cluster's to give: the worker's own control here copies the point's.)
#[tokio::test]
async fn a_machine_carried_on_from_a_point_takes_nothing_from_the_machine_it_was_captured_from() {
    let bench = Bench::new().await;
    bench.create("m-fork-src", "10.64.0.3").await;
    want(&bench.local, phase_of("m-fork-src", Phase::Running)).await;
    let address = |bench: &Bench, machine: &str| {
        bench.local.state().machines[&MachineId::from(machine)]
            .shape
            .nets
            .iter()
            .map(|net| net.address.clone())
            .collect::<Vec<_>>()
    };
    let before = crate::work::redirect::flips::of("m-fork-src");
    let _ = captured(&bench, "m-fork-src", "p-fork").await;
    want(
        &bench.local,
        Want::CarryOn {
            point: "p-fork".into(),
            machine: "n-fork-copy".into(),
        },
    )
    .await;
    want(&bench.local, phase_of("n-fork-copy", Phase::Running)).await;
    let state = bench.local.state();
    let source = &state.machines[&MachineId::from("m-fork-src")];
    assert_eq!(source.phase, Phase::Running, "the first machine runs on");
    assert_eq!(
        source.on.as_ref(),
        Some(bench.local.node()),
        "on its worker"
    );
    assert_eq!(
        address(&bench, "m-fork-src"),
        ["10.64.0.3"],
        "at its own address"
    );
    assert_eq!(
        crate::work::redirect::flips::of("m-fork-src"),
        before,
        "nothing of the first machine is pointed elsewhere or forgotten"
    );
    bench.end().await;
}

/// A layer this worker saved for a point, whose places the cluster frees
/// once the point is removed (`pool::release`: not whole, still listed
/// here), is saved again when a new point names it: the new point gets
/// ready.
#[tokio::test]
async fn a_layer_saved_before_and_freed_since_is_saved_again_for_a_new_point() {
    let bench = Bench::new().await;
    bench.create("m-again", "10.64.0.3").await;
    want(&bench.local, phase_of("m-again", Phase::Running)).await;
    let first = captured(&bench, "m-again", "p-first").await;
    removed(&bench, "p-first");
    bench
        .local
        .change(|state| {
            for layer in &first {
                if let Some(found) = state.memory.get_mut(layer) {
                    found.whole = false;
                    found.segments.clear();
                }
            }
        })
        .expect("the places are freed");
    want(
        &bench.local,
        Want::Capture {
            machine: "m-again".into(),
            point: "p-next".into(),
        },
    )
    .await;
    want(
        &bench.local,
        Want::Wait {
            on: Awaited::Ready {
                point: "p-next".into(),
            },
            seconds: 20,
        },
    )
    .await;
    let next: Vec<MemoryLayerName> = bench.local.state().points[&PointId::from("p-next")]
        .memory()
        .cloned()
        .collect();
    assert!(
        first.iter().any(|layer| next.contains(layer)),
        "the new point names a layer saved before: {first:?} {next:?}"
    );
    bench.end().await;
}

/// When a save of a layer is taken for under way, and not ordered again:
/// never while this worker's report that it saved it is on its way to the
/// cluster, so that a layer is not saved twice for one point; always ordered
/// again once the cluster has freed what this worker saved before.
#[test]
fn a_save_is_under_way_while_its_report_is_on_its_way_and_not_once_its_places_are_freed() {
    use super::super::save_under_way;
    // (first, unanswered, saved, whole, pending) → under way
    for (first, unanswered, saved, whole, pending, under_way, case) in [
        (true, false, false, false, false, false, "asked first"),
        (
            true,
            false,
            true,
            false,
            false,
            false,
            "asked first, heard saved before",
        ),
        (
            false,
            true,
            false,
            false,
            false,
            true,
            "ordered, not answered",
        ),
        (
            false,
            false,
            true,
            true,
            false,
            true,
            "saved and whole in the cluster",
        ),
        (
            false,
            false,
            true,
            false,
            true,
            true,
            "saved, its report on its way",
        ),
        (
            false,
            false,
            true,
            false,
            false,
            false,
            "saved, its places freed since",
        ),
        (
            false,
            false,
            false,
            false,
            false,
            false,
            "failed, or cut by a restart",
        ),
    ] {
        assert_eq!(
            save_under_way(first, unanswered, saved, whole, pending),
            under_way,
            "{case}"
        );
    }
}
