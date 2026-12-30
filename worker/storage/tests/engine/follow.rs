use super::*;
use virtax_storage::engine::Tail;

const SIZE: u64 = 32 * MIB;

/// The cluster's change at a switch, as far as the storage servers see it:
/// the volume open on `to`, and the places `from` held for its live layer
/// held by `to`.
fn switched(place: &Place, live: &str, from: &str, to: &str) {
    let mut state = place.record.state.lock().expect("record");
    let layer = AnyLayer::Disk(LayerName::from(live));
    for segment in &mut state.segments {
        if let Use::Held { by, layer: held } = &mut segment.usage
            && by.as_str() == from
            && *held == layer
        {
            *by = NodeName::from(to);
        }
    }
    if let Some(volume) = state.volumes.get_mut(&VolumeName::from("v")) {
        volume.open = Some(NodeName::from(to));
    }
}

/// How far `layer` is in the pool, as its writer last told.
fn pushed(place: &Place, layer: &str) -> u64 {
    place
        .record
        .told()
        .iter()
        .filter_map(|told| match told {
            Told::Pushed {
                layer: pushed,
                through,
                ..
            } if pushed.as_str() == layer => Some(*through),
            _ => None,
        })
        .max()
        .unwrap_or(0)
}

fn held_by(place: &Place, node: &str, live: &str) -> Vec<(PoolName, u64)> {
    let state = place.record.state.lock().expect("record");
    let layer = AnyLayer::Disk(LayerName::from(live));
    let mut held: Vec<(PoolName, u64)> = state
        .segments
        .iter()
        .filter(|segment| {
            matches!(&segment.usage, Use::Held { by, layer: held } if by.as_str() == node && *held == layer)
        })
        .map(|segment| (segment.on.clone(), segment.at))
        .collect();
    held.sort();
    held
}

#[test]
fn a_live_layer_followed_while_it_is_written_is_taken_over_exactly_where_it_was_let_go() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let destination = place.worker("worker-1");
    let first = destination.follow(&volume, None).expect("a follow");
    assert!(first.ready, "{first:?}");
    for round in 0..6u64 {
        scribble(&mut model, &disk, 100 + round, 150);
        overwrite(&mut model, &disk, 4, MIB);
        disk.flush().expect("a flush");
        let through = pushed(&place, "v-0");
        let followed = destination
            .follow(&volume, Some(through))
            .expect("a follow on");
        let in_pool = stats(&source, "v-0").pushed;
        assert!(
            followed.at <= in_pool + 4096,
            "never past what the pool has: {followed:?} {in_pool}"
        );
    }
    assert!(
        stats(&source, "v-0").checkpoint > 4096,
        "a checkpoint was written while it was followed"
    );
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    assert_eq!(released.volume, volume);
    let mut held: Vec<(PoolName, u64)> = released.held.clone();
    held.sort();
    assert_eq!(
        held,
        held_by(&place, "worker-0", "v-0"),
        "it answers every place it holds, as the cluster has them"
    );
    switched(&place, "v-0", "worker-0", "worker-1");
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    model.check(&taken);
    source.give_up_volume(&volume).expect("given up");
    assert!(source.disk(&volume).is_none());
    scribble(&mut model, &taken, 200, 300);
    taken.flush().expect("a flush");
    settle(&destination);
    model.check(&taken);
    let _ = destination.stop();
    let _ = source.stop();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-2"));
    let third = place.worker("worker-2");
    model.check(&third.warm(&volume).expect("warm on a third worker"));
}

#[test]
fn a_follower_left_behind_by_given_back_segments_reads_on_from_the_newest_checkpoint() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 1, 100);
    disk.flush().expect("a flush");
    let destination = place.worker("worker-1");
    destination
        .follow(&volume, Some(pushed(&place, "v-0")))
        .expect("a follow");
    for round in 0..40 {
        overwrite(&mut model, &disk, 2, 2 * MIB);
        if round % 10 == 9 {
            disk.flush().expect("a flush");
        }
    }
    disk.flush().expect("a flush");
    settle(&source);
    assert!(
        !stats(&source, "v-0").given_back.is_empty(),
        "the writer gave back segments the follower had not read past"
    );
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(&place, "v-0", "worker-0", "worker-1");
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over after reading from the newest checkpoint");
    model.check(&taken);
}

#[test]
fn a_take_over_is_refused_unless_the_pool_has_exactly_what_was_let_go() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 3, 200);
    disk.flush().expect("a flush");
    let destination = place.worker("worker-1");
    destination.follow(&volume, None).expect("a follow");
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(&place, "v-0", "worker-0", "worker-1");
    let more = Tail {
        seq: released.tail.seq + 1,
        ..released.tail.clone()
    };
    assert!(
        destination.take_over(&volume, &more, false).is_err(),
        "a batch the pool does not have is never taken as written"
    );
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("the take over as it was let go");
    model.check(&taken);
}

#[test]
fn a_released_volume_taken_back_goes_on_where_it_was_let_go() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 5, 200);
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    assert!(released.tail.end > 4096);
    source.resume(&volume).expect("taken back");
    scribble(&mut model, &disk, 6, 200);
    disk.flush().expect("a flush");
    settle(&source);
    model.check(&disk);
    let _ = source.stop();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    model.check(&other.warm(&volume).expect("warm on another worker"));
}

#[test]
fn a_volume_with_frozen_layers_is_followed_and_taken_over_with_them() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 7, 200);
    source
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze");
    settle(&source);
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    scribble(&mut model, &disk, 8, 200);
    disk.flush().expect("a flush");
    let destination = place.worker("worker-1");
    let followed = destination
        .follow(&volume, Some(pushed(&place, "v-1")))
        .expect("a follow");
    assert!(followed.ready, "its frozen layer is open: {followed:?}");
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(&place, "v-1", "worker-0", "worker-1");
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    assert_eq!(taken.layers().len(), 2);
    model.check(&taken);
}

#[test]
fn a_volume_no_longer_followed_keeps_nothing_here() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 9, 100);
    disk.flush().expect("a flush");
    let destination = place.worker("worker-1");
    destination.follow(&volume, None).expect("a follow");
    destination.unfollow(&volume);
    let tail = Tail {
        live: LayerName::from("v-0"),
        end: 0,
        seq: 0,
        newest: None,
    };
    assert!(destination.take_over(&volume, &tail, false).is_err());
    assert!(
        local_files(&place, "worker-1", "v-0") == 0,
        "nothing of the live layer is kept by the follower"
    );
}

fn left_at(place: &Place, live: &str, end: u64, sequence: u64) {
    let mut state = place.record.state.lock().expect("record");
    if let Some(volume) = state.volumes.get_mut(&VolumeName::from("v")) {
        volume.left = Some(virtax_storage::engine::LiveLeft {
            layer: LayerName::from(live),
            end,
            sequence,
        });
    }
}

#[test]
fn a_worker_restarted_after_a_take_over_opens_the_disk_from_the_pool_only_with_all_that_was_left() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 11, 300);
    let destination = place.worker("worker-1");
    destination.follow(&volume, None).expect("a follow");
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(&place, "v-0", "worker-0", "worker-1");
    left_at(&place, "v-0", released.tail.end, released.tail.seq);
    destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    source.give_up_volume(&volume).expect("given up");
    let _ = destination.stop();
    let again = place.worker("worker-1");
    model.check(&again.warm(&volume).expect("warm again after a restart"));
    let let_go = again
        .release(&volume, Duration::from_secs(30))
        .expect("a release after the restart");
    assert!(let_go.tail.seq >= released.tail.seq);
    let _ = again.stop();
    left_at(&place, "v-0", let_go.tail.end, let_go.tail.seq + 1);
    place
        .record
        .put_left_kept("v", SIZE, &[], Some("v-0"), Some("worker-2"));
    let third = place.worker("worker-2");
    assert!(
        third.warm(&volume).is_err(),
        "a disk the pool has less of than was left is not opened"
    );
}

/// What `node` told the cluster of layer `live` since the `since`-th tell.
fn told_of(place: &Place, node: &str, live: &str, since: usize) -> Vec<Told> {
    let state = place.record.state.lock().expect("record");
    let layer = AnyLayer::Disk(LayerName::from(live));
    state.told[since..]
        .iter()
        .filter(|(by, _)| by.as_str() == node)
        .map(|(_, told)| told.clone())
        .filter(|told| match told {
            Told::Pushed { layer: pushed, .. } => pushed.as_str() == live,
            Told::GivenBack { layer: given, .. } => *given == layer,
            _ => false,
        })
        .collect()
}

#[test]
fn a_disk_refused_for_less_than_was_left_leaves_nothing_behind_and_stays_refused() {
    let segment = 4 * MIB;
    let size = 16 * MIB;
    let place = Place::new(128 * MIB, segment, 2 * MIB);
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let source = place.worker("worker-0");
    // Nothing is cleaned: the log grows past its bound, though the pool has
    // room, and the writes stop as soon as it has.
    source.hold_cleaning(true);
    let disk = source.warm(&volume).expect("warm");
    let mut state = 13u64;
    for _ in 0..1024 {
        state = next(state);
        let at = (state >> 33) % (size / (256 << 10)) * (256 << 10);
        model.write(&disk, at, &pattern(state, 256 << 10));
        let log = stats(&source, "v-0");
        let reached: u64 = log.live.values().sum();
        if log.live.len() as u64 * segment > reached / 100 * LOG_BOUND_PERCENT + 2 * segment {
            break;
        }
    }
    disk.flush().expect("a flush");
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    let log = source
        .log_stats(&LayerName::from("v-0"))
        .expect("the released layer");
    let reached: u64 = log.live.values().sum();
    assert!(
        log.live.len() as u64 * segment > reached / 100 * LOG_BOUND_PERCENT + 2 * segment,
        "the live layer is let go over its log's bound: {log:?}"
    );
    switched(&place, "v-0", "worker-0", "worker-1");
    left_at(&place, "v-0", released.tail.end, released.tail.seq + 1);
    let stray = held_stray(&place, "worker-1", "v-0");
    let before = place.pool_snapshot();
    let segments_before = place.record.state.lock().expect("record").segments.clone();
    let since = place.record.state.lock().expect("record").told.len();
    let refused = place.worker("worker-1");
    assert!(
        refused.warm(&volume).is_err(),
        "a disk the pool has less of than was left is not opened"
    );
    assert!(
        refused.log_stats(&LayerName::from("v-0")).is_none(),
        "nothing of a live layer that was refused is kept here"
    );
    assert!(
        !place.dir.path().join("worker-1/layers/v-0").exists(),
        "nothing of a live layer that was refused is on this worker's disk"
    );
    thread::sleep(Duration::from_secs(1));
    assert!(
        refused.warm(&volume).is_err(),
        "a disk refused once is refused again while the pool has no more"
    );
    thread::sleep(Duration::from_secs(1));
    assert_eq!(
        told_of(&place, "worker-1", "v-0", since),
        Vec::new(),
        "a worker refused a disk pushes and gives back nothing of its live layer"
    );
    assert!(
        place.record.state.lock().expect("record").segments == segments_before,
        "a worker refused a disk takes no segment of the pool"
    );
    assert!(
        place.pool_snapshot() == before,
        "a worker refused a disk writes nothing into the pool"
    );
    left_at(&place, "v-0", released.tail.end, released.tail.seq);
    model.check(
        &refused
            .warm(&volume)
            .expect("warm once the pool has all that was left"),
    );
    assert!(
        told_of(&place, "worker-1", "v-0", since).contains(&Told::GivenBack {
            layer: AnyLayer::Disk(LayerName::from("v-0")),
            segments: vec![stray],
        }),
        "the stray place is given back once the layer is opened"
    );
}

/// A free segment of the pool held by `node` for `live` whose header was
/// never written, as a grant whose write did not happen.
fn held_stray(place: &Place, node: &str, live: &str) -> (PoolName, u64) {
    let mut state = place.record.state.lock().expect("record");
    let free = state
        .segments
        .iter_mut()
        .rev()
        .find(|segment| segment.usage == Use::Free)
        .expect("a free segment");
    free.usage = Use::Held {
        by: NodeName::from(node),
        layer: AnyLayer::Disk(LayerName::from(live)),
    };
    (free.on.clone(), free.at)
}

/// Every file under `dir` with its bytes, by its path under `dir`.
fn files_under(dir: &Path) -> Vec<(std::path::PathBuf, Vec<u8>)> {
    let mut files = Vec::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(at) = dirs.pop() {
        let Ok(entries) = std::fs::read_dir(&at) else {
            continue;
        };
        for entry in entries {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let bytes = std::fs::read(&path).expect("a file");
                files.push((path.strip_prefix(dir).expect("under").to_path_buf(), bytes));
            }
        }
    }
    files.sort();
    files
}

/// The pool's place of the last segment of `live`'s log, and its header.
fn last_log_header(place: &Place, live: &str) -> (u64, Vec<u8>) {
    let ats: Vec<u64> = place
        .record
        .state
        .lock()
        .expect("record")
        .segments
        .iter()
        .filter(|segment| segment.layer() == Some(&AnyLayer::Disk(LayerName::from(live))))
        .map(|segment| segment.at)
        .collect();
    ats.into_iter()
        .filter_map(|at| {
            let mut block = vec![0u8; 4096];
            place.pool_read(at, &mut block);
            let len = usize::from(u16::from_le_bytes([block[40], block[41]]));
            let log =
                &block[..4] == b"VXSG" && block[6] == 1 && &block[48..48 + len] == live.as_bytes();
            let ordinal = u32::from_le_bytes([block[8], block[9], block[10], block[11]]);
            log.then_some((ordinal, at, block))
        })
        .max_by_key(|(ordinal, _, _)| *ordinal)
        .map(|(_, at, block)| (at, block))
        .expect("a log segment")
}

fn write_pool(place: &Place, at: u64, bytes: &[u8]) {
    place.pool_write(at, bytes);
}

#[test]
fn a_disk_the_pool_really_has_less_of_keeps_this_workers_own_copy_as_it_was() {
    for own in ["a torn record", "no record"] {
        let place = Place::small();
        let volume = VolumeName::from("v");
        place
            .record
            .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
        let mut model = Model::new(SIZE);
        let source = place.worker("worker-0");
        let disk = source.warm(&volume).expect("warm");
        scribble(&mut model, &disk, 14, 300);
        let released = source
            .release(&volume, Duration::from_secs(30))
            .expect("a release");
        switched(&place, "v-0", "worker-0", "worker-1");
        left_at(&place, "v-0", released.tail.end, released.tail.seq);
        let copy = place.dir.path().join("worker-1/layers/v-0");
        std::fs::create_dir_all(&copy).expect("a copy's directory");
        std::fs::write(copy.join("7"), pattern(7, 64 << 10)).expect("a segment file");
        if own == "a torn record" {
            std::fs::write(copy.join("layer"), b"torn").expect("a record");
        }
        let kept = files_under(&copy);
        let (at, header) = last_log_header(&place, "v-0");
        write_pool(&place, at, &[0; 4096]);
        let since = place.record.state.lock().expect("record").told.len();
        let refused = place.worker("worker-1");
        assert!(
            refused.warm(&volume).is_err(),
            "a disk the pool has less of than was left is not opened ({own})"
        );
        assert!(
            refused.log_stats(&LayerName::from("v-0")).is_none(),
            "nothing of a live layer that was refused is kept here ({own})"
        );
        assert!(
            files_under(&copy) == kept,
            "this worker's own copy is as it was ({own})"
        );
        assert!(
            refused.warm(&volume).is_err(),
            "a disk refused once is refused again while the pool has no more ({own})"
        );
        assert!(files_under(&copy) == kept, "and still as it was ({own})");
        assert_eq!(
            told_of(&place, "worker-1", "v-0", since),
            Vec::new(),
            "a worker refused a disk pushes and gives back nothing of its live layer ({own})"
        );
        write_pool(&place, at, &header);
        model.check(
            &refused
                .warm(&volume)
                .expect("warm once the pool has all that was left"),
        );
    }
}

#[test]
fn a_copy_a_crashed_open_held_aside_never_replaces_what_was_written_after_it() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 11, 300);
    let held = place.dir.path().join("worker-1/layers/%held/v-0");
    std::fs::create_dir_all(&held).expect("a held copy's directory");
    std::fs::write(held.join("layer"), b"torn").expect("a record");
    std::fs::write(held.join("7"), pattern(7, 64 << 10)).expect("a segment file");
    let destination = place.worker("worker-1");
    destination.follow(&volume, None).expect("a follow");
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(&place, "v-0", "worker-0", "worker-1");
    left_at(&place, "v-0", released.tail.end, released.tail.seq);
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    source.give_up_volume(&volume).expect("given up");
    place.set_delay(Duration::from_millis(200));
    scribble(&mut model, &taken, 15, 300);
    taken.flush().expect("a flush");
    let _ = destination.stop();
    place.set_delay(Duration::ZERO);
    let again = place.worker("worker-1");
    model.check(&again.warm(&volume).expect("warm again after a restart"));
    assert!(
        !held.exists(),
        "no copy is held aside once the engine has started"
    );
}

/// A live layer let go by worker-0 and switched to worker-1, as left.
fn switched_to_worker_1(place: &Place, model: &mut Model) {
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(model, &disk, 16, 200);
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(place, "v-0", "worker-0", "worker-1");
    left_at(place, "v-0", released.tail.end, released.tail.seq);
    source.give_up_volume(&volume).expect("given up");
    let _ = source.stop();
}

/// Writes to `disk` that reach the pool, then writes that stay on this
/// worker's disk, as the pool has no free segment for them, and stops.
fn written_and_stopped(place: &Place, model: &mut Model, engine: &Arc<Engine>, disk: &Disk) {
    scribble(model, disk, 17, 50);
    disk.flush().expect("a flush");
    settle(engine);
    // The pool answers late: what is written next is not in it at the stop.
    place.set_delay(Duration::from_millis(200));
    scribble(model, disk, 18, 300);
    disk.flush().expect("a flush");
    let _ = engine.stop();
    place.set_delay(Duration::ZERO);
}

#[test]
fn a_live_layer_is_not_opened_while_a_copy_of_it_is_held_aside() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    let mut model = Model::new(SIZE);
    switched_to_worker_1(&place, &mut model);
    let engine = place.worker("worker-1");
    let held = place.dir.path().join("worker-1/layers/%held/v-0");
    std::fs::create_dir_all(&held).expect("a held copy's directory");
    std::fs::write(held.join("layer"), b"torn").expect("a record");
    std::fs::write(held.join("7"), pattern(7, 64 << 10)).expect("a segment file");
    let kept = files_under(&held);
    let (engine, disk) = match engine.warm(&volume) {
        Ok(disk) => (engine, disk),
        Err(_) => {
            assert!(
                files_under(&held) == kept,
                "the held copy is kept while the layer is refused"
            );
            assert!(
                !place.dir.path().join("worker-1/layers/v-0").exists(),
                "nothing of the layer is made in its place"
            );
            let _ = engine.stop();
            let started = place.worker("worker-1");
            let disk = started
                .warm(&volume)
                .expect("warm once the engine started again and put the copy back");
            (started, disk)
        }
    };
    written_and_stopped(&place, &mut model, &engine, &disk);
    let again = place.worker("worker-1");
    model.check(&again.warm(&volume).expect("warm again after a restart"));
}

#[test]
fn a_copy_that_cannot_be_set_aside_to_be_deleted_is_deleted_where_it_is() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    let mut model = Model::new(SIZE);
    switched_to_worker_1(&place, &mut model);
    let copy = place.dir.path().join("worker-1/layers/v-0");
    std::fs::create_dir_all(&copy).expect("a copy's directory");
    std::fs::write(copy.join("layer"), b"torn").expect("a record");
    std::fs::write(copy.join("7"), pattern(7, 64 << 10)).expect("a segment file");
    let engine = place.worker("worker-1");
    let blocker = place.dir.path().join("worker-1/layers/%dropped");
    std::fs::write(&blocker, b"").expect("a file where the dropped go");
    let disk = engine
        .warm(&volume)
        .expect("warm, the copy deleted where it is");
    assert!(
        !place.dir.path().join("worker-1/layers/%held/v-0").exists(),
        "no copy is left held aside"
    );
    std::fs::remove_file(&blocker).expect("the file gone");
    written_and_stopped(&place, &mut model, &engine, &disk);
    let again = place.worker("worker-1");
    model.check(&again.warm(&volume).expect("warm again after a restart"));
}

#[test]
fn a_live_layer_left_with_batches_the_pool_has_none_of_is_not_opened_fresh() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    left_at(&place, "v-0", 4096 * 3, 2);
    let since = place.record.state.lock().expect("record").told.len();
    let segments_before = place.record.state.lock().expect("record").segments.clone();
    let refused = place.worker("worker-1");
    assert!(
        refused.warm(&volume).is_err(),
        "a disk the pool has nothing of is not opened empty when batches were left"
    );
    assert!(refused.log_stats(&LayerName::from("v-0")).is_none());
    assert!(!place.dir.path().join("worker-1/layers/v-0").exists());
    thread::sleep(Duration::from_millis(500));
    assert!(refused.warm(&volume).is_err());
    assert_eq!(told_of(&place, "worker-1", "v-0", since), Vec::new());
    assert!(place.record.state.lock().expect("record").segments == segments_before);
}

/// Writes one sector of zeros at every `stride`-th sector from `offset`, over
/// `threads` threads at once, so that the writes are batched as a busy
/// guest's are: one extent each.
fn sprinkle(disk: &Arc<Disk>, size: u64, stride: u64, offset: u64, threads: u64) {
    let sectors = size / 512;
    thread::scope(|scope| {
        for part in 0..threads {
            let disk = Arc::clone(disk);
            scope.spawn(move || {
                let mut sector = offset + part * stride;
                while sector < sectors {
                    disk.write_zeroes(sector * 512, 512).expect("a write");
                    sector += stride * threads;
                }
            });
        }
    });
}

fn env_or(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// The shape of staging's busiest disk, or what the environment asks for:
/// frozen layers, extents in each, extents in the live layer.
fn staging_shape() -> (u64, u64, u64) {
    (
        env_or("VIRTAX_FOLLOW_LAYERS", 9),
        env_or("VIRTAX_FOLLOW_EXTENTS", 1 << 20),
        env_or("VIRTAX_FOLLOW_LIVE", 500_000),
    )
}

/// Volume `v` open on worker-0 with `layers` frozen layers of about
/// `extents` extents each, whole in the pool, and a live layer of about
/// `live_extents`, all of it in the pool: its engine, its disk, its layers'
/// names (the live one last) and its size.
fn staging_disk(
    place: &Place,
    layers: u64,
    extents: u64,
    live_extents: u64,
) -> (Arc<Engine>, Arc<Disk>, Vec<String>, u64) {
    let size = (extents.max(live_extents) * 2 * 512).next_multiple_of(MIB);
    let volume = VolumeName::from("v");
    let names: Vec<String> = (0..=layers).map(|at| format!("v-{at}")).collect();
    place
        .record
        .put("v", size, &[], Some(&names[0]), Some("worker-0"));
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let built = Instant::now();
    for at in 0..layers as usize {
        sprinkle(&disk, size, 2, at as u64 % 2, 8);
        disk.flush().expect("a flush");
        source
            .freeze(&volume, LayerName::from(names[at + 1].as_str()))
            .expect("a freeze");
        settle(&source);
        let frozen: Vec<&str> = names[..=at].iter().map(String::as_str).collect();
        place
            .record
            .put("v", size, &frozen, Some(&names[at + 1]), Some("worker-0"));
    }
    let live_stride = (size / 512 / live_extents).max(2);
    sprinkle(&disk, size, live_stride, 1, 8);
    disk.flush().expect("a flush");
    settle(&source);
    eprintln!(
        "built {layers} frozen layers and the live one in {:?}",
        built.elapsed()
    );
    (source, disk, names, size)
}

/// How long a disk shaped like staging's busiest takes to be followed ready
/// and to be taken over: VIRTAX_FOLLOW_LAYERS frozen layers (9) of about
/// VIRTAX_FOLLOW_EXTENTS extents each (1 M), and a live layer of
/// VIRTAX_FOLLOW_LIVE extents (500 k), in 64 MiB segments of a file pool.
/// For comparison, how long today's warm of the same disk takes on a third
/// worker. Prints the figures; checks only that the disk reads the same.
#[test]
#[ignore = "a measurement: builds millions of extents"]
fn how_long_a_disk_shaped_like_stagings_busiest_takes_to_follow_and_take_over() {
    let (layers, extents, live_extents) = staging_shape();
    let place = Place::new(64 * 1024 * MIB, 64 * MIB, 2 * MIB);
    let (source, disk, names, size) = staging_disk(&place, layers, extents, live_extents);
    let volume = VolumeName::from("v");
    let live_stride = (size / 512 / live_extents).max(2);
    let live = names[layers as usize].as_str();

    let destination = place.worker("worker-1");
    let started = Instant::now();
    let followed = destination.follow(&volume, None).expect("a follow");
    let follow_took = started.elapsed();
    assert!(followed.ready);
    let started = Instant::now();
    let again = destination
        .follow(&volume, Some(stats(&source, live).pushed))
        .expect("a follow on");
    let follow_on_took = started.elapsed();

    sprinkle(&disk, size, live_stride * 7, 3, 8);
    disk.flush().expect("a flush");
    let started = Instant::now();
    let released = source
        .release(&volume, Duration::from_secs(60))
        .expect("a release");
    let release_took = started.elapsed();
    let started = Instant::now();
    let handed = destination
        .follow(&volume, Some(released.tail.end))
        .expect("read up to where it was let go");
    let hand_took = started.elapsed();
    assert_eq!(handed.seq, released.tail.seq);
    switched(&place, live, "worker-0", "worker-1");
    let started = Instant::now();
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    let take_over_took = started.elapsed();
    let mut whole = vec![0u8; size as usize];
    disk.read(0, &mut whole).expect("the source reads its disk");
    let mut there = vec![0u8; size as usize];
    taken
        .read(0, &mut there)
        .expect("the destination reads the disk");
    assert!(whole == there, "the disk reads the same on both workers");
    source.give_up_volume(&volume).expect("given up");
    settle(&destination);
    let _ = destination.stop();

    place.record.put(
        "v",
        size,
        &names[..layers as usize]
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        Some(live),
        Some("worker-2"),
    );
    let third = place.worker("worker-2");
    let started = Instant::now();
    third.warm(&volume).expect("warm on a third worker");
    let warm_took = started.elapsed();
    eprintln!(
        "FIGURES layers={layers} extents_per_layer~{extents} live_extents~{live_extents} follow={follow_took:?} follow_on={follow_on_took:?} (at {} seq {}) release={release_took:?} hand={hand_took:?} take_over={take_over_took:?} todays_warm={warm_took:?}",
        again.at, again.seq
    );
}

/// How long the point path's warm of a disk shaped like staging's busiest
/// takes on a worker that followed it during the move, against a worker that
/// did not: at the switch the source freezes the live layer and lets the
/// volume go, so the destination opens one frozen layer more than it
/// followed. Prints the figures; checks that both read the disk the same.
#[test]
#[ignore = "a measurement: builds millions of extents"]
fn how_long_the_point_paths_warm_takes_after_a_follow_against_cold() {
    let (layers, extents, live_extents) = staging_shape();
    let place = Place::new(64 * 1024 * MIB, 64 * MIB, 2 * MIB);
    let (source, disk, names, size) = staging_disk(&place, layers, extents, live_extents);
    let volume = VolumeName::from("v");
    let followed_here = place.worker("worker-1");
    let started = Instant::now();
    followed_here.follow(&volume, None).expect("a follow");
    let follow_took = started.elapsed();
    let next = format!("v-{}", layers + 1);
    source
        .freeze(&volume, LayerName::from(next.as_str()))
        .expect("the switch's freeze");
    source.drop_volume(&volume).expect("let go");
    let frozen: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut whole = vec![0u8; size as usize];
    place
        .record
        .put("v", size, &frozen, Some(&next), Some("worker-1"));
    let started = Instant::now();
    let warmed = followed_here.warm(&volume).expect("warm after a follow");
    let followed_warm_took = started.elapsed();
    warmed.read(0, &mut whole).expect("a read");
    drop(disk);
    let _ = followed_here.stop();
    place
        .record
        .put("v", size, &frozen, Some(&next), Some("worker-2"));
    let cold = place.worker("worker-2");
    let started = Instant::now();
    let warmed = cold.warm(&volume).expect("a cold warm");
    let cold_warm_took = started.elapsed();
    let mut there = vec![0u8; size as usize];
    warmed.read(0, &mut there).expect("a read");
    assert!(whole == there, "both workers read the disk the same");
    eprintln!(
        "FIGURES layers={layers} extents_per_layer~{extents} live_extents~{live_extents} follow={follow_took:?} warm_after_follow={followed_warm_took:?} cold_warm={cold_warm_took:?}"
    );
}

/// A volume let go for a switch is never frozen: a drop gives its live layer
/// up as it is, with nothing sealed or made whole in the pool, since the
/// worker it went to may write that layer now; a freeze is refused. Taking
/// back a volume not open here changes nothing.
#[test]
fn a_released_volume_is_given_up_by_a_drop_and_never_frozen() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 15, 200);
    source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    assert!(
        source.freeze(&volume, LayerName::from("v-1")).is_err(),
        "a released volume is not frozen"
    );
    source.drop_volume(&volume).expect("dropped");
    assert!(source.disk(&volume).is_none());
    assert!(
        !place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))),
        "the live layer is not made whole by the drop"
    );
    assert!(place.record.told().contains(&Told::Dropped(volume.clone())));
    source
        .resume(&VolumeName::from("not-here"))
        .expect("taking back a volume not open here changes nothing");
    let _ = source.stop();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let warmed = other.warm(&volume).expect("warm where it went");
    model.check(&warmed);
    scribble(&mut model, &warmed, 16, 100);
    model.check(&warmed);
}

/// A worker's view of the cluster that does not name some places yet, as a
/// view behind the grants another worker reported.
struct Behind {
    inner: Arc<View>,
    hidden: Mutex<Vec<(PoolName, u64)>>,
}

impl Cluster for Behind {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        let (record, mut segments) = self.inner.volume(volume)?;
        let hidden = self.hidden.lock().expect("hidden");
        segments.retain(|segment| !hidden.contains(&(segment.on.clone(), segment.at)));
        Ok((record, segments))
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.inner.segment(layer)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }

    fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
        self.inner.place(on, at)
    }

    fn tell(&self, told: Told) {
        self.inner.tell(told);
    }
}

/// The places the worker that writes a live layer names as it lets it go
/// are read by the worker following it, whose view does not have them yet:
/// it reads up to where the layer was let go and takes it over from there,
/// every byte as written. A place named that is not the layer's is passed
/// over; without the places named, the follower stops where its view does.
#[test]
fn a_follower_behind_the_grants_reads_on_from_the_places_the_writer_named() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 1, 100);
    disk.flush().expect("a flush");
    let behind = Arc::new(Behind {
        inner: place.record.view("worker-1"),
        hidden: Mutex::new(Vec::new()),
    });
    let destination = Engine::new(EngineConfig {
        node: NodeName::from("worker-1"),
        local: place.dir.path().join("worker-1"),
        pools: HashMap::from([(PoolName::from("pool-a"), place.base() as Arc<dyn PoolIo>)]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: Arc::clone(&behind) as Arc<dyn Cluster>,
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    let first = destination
        .follow(&volume, Some(pushed(&place, "v-0")))
        .expect("a follow");
    overwrite(&mut model, &disk, 2, 3 * MIB);
    disk.flush().expect("a flush");
    let mut released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    if released
        .tail
        .newest
        .is_some_and(|newest| newest.at >= released.tail.end)
    {
        source.resume(&volume).expect("taken back");
        model.write(&disk, 0, &pattern(3, 4096));
        disk.flush().expect("a flush");
        released = source
            .release(&volume, Duration::from_secs(30))
            .expect("a release");
    }
    assert!(
        released
            .tail
            .newest
            .is_none_or(|newest| newest.at < released.tail.end),
        "the log goes on past its newest checkpoint, which a follower reads from: {:?}",
        released.tail
    );
    let log_ordinal = |at: u64| -> Option<u64> {
        let mut block = vec![0u8; 4096];
        place.pool_read(at, &mut block);
        let layer_len = usize::from(u16::from_le_bytes([block[40], block[41]]));
        let log = &block[..4] == b"VXSG" && block[6] == 1 && &block[48..48 + layer_len] == b"v-0";
        log.then(|| {
            u64::from(u32::from_le_bytes([
                block[8], block[9], block[10], block[11],
            ]))
        })
    };
    let unseen: Vec<(PoolName, u64)> = released
        .held
        .iter()
        .filter(|(_, at)| {
            log_ordinal(*at).is_some_and(|ordinal| ordinal > first.at / place.segment)
        })
        .cloned()
        .collect();
    assert!(
        !unseen.is_empty(),
        "the log reached segments past where it was first followed"
    );
    behind.hidden.lock().expect("hidden").extend(unseen);
    let short = destination
        .follow(&volume, Some(released.tail.end))
        .expect("a follow");
    assert!(
        short.at < released.tail.end,
        "without the places named, it stops where its view does: {short:?} {:?}",
        released.tail
    );
    let mut named = released.held.clone();
    named.push((PoolName::from("pool-a"), 0));
    let followed = destination
        .follow_carrying(&volume, Some(released.tail.end), &named)
        .expect("a follow with the places named");
    assert_eq!(
        (followed.at, followed.seq),
        (released.tail.end, released.tail.seq),
        "read exactly up to where it was let go"
    );
    switched(&place, "v-0", "worker-0", "worker-1");
    behind.hidden.lock().expect("hidden").clear();
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over, once the view has the switch and the grants before it");
    model.check(&taken);
    source.give_up_volume(&volume).expect("given up");
    let _ = destination.stop();
    let _ = source.stop();
}

/// A writer that outpaces the follower's view: the places of its newest log
/// segments are granted and written, but not yet in the view. A follow that
/// knows only its view stops short of where the pool is; the same follow
/// carrying the places the writer holds, as a moving machine's worker tells
/// them while the rounds run, reads on to there.
/// Each place with a digest of all it holds, so that a place written since
/// differs from the same place before: one the writer went on filling, one it
/// wrote a checkpoint over, and one it gave back and took again.
fn contents(place: &Place, places: &[(PoolName, u64)]) -> Vec<(PoolName, u64, u64)> {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut held = vec![0; place.segment as usize];
    places
        .iter()
        .map(|(on, at)| {
            place.pool_read(*at, &mut held);
            let mut digest = DefaultHasher::new();
            held.hash(&mut digest);
            (on.clone(), *at, digest.finish())
        })
        .collect()
}

#[test]
fn a_follow_carrying_the_writers_places_keeps_up_with_a_writer_the_view_lags() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let destination = place.worker("worker-1");
    destination.follow(&volume, None).expect("a follow");
    scribble(&mut model, &disk, 9, 150);
    disk.flush().expect("a flush");
    destination
        .follow(&volume, Some(pushed(&place, "v-0")))
        .expect("a follow on");
    let before = contents(&place, &held_by(&place, "worker-0", "v-0"));
    for round in 0..12u64 {
        model.write(
            &disk,
            round * 2 * MIB,
            &pattern(20 + round, (2 * MIB) as usize),
        );
    }
    disk.flush().expect("a flush");
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release, after which nothing of the layer changes");
    let through = released.tail.end;
    let written: Vec<(PoolName, u64)> = contents(&place, &released.held)
        .into_iter()
        .filter(|now| !before.contains(now))
        .map(|(on, at, _)| (on, at))
        .collect();
    assert!(!written.is_empty(), "the writer wrote places since");
    let withheld: Vec<_> = {
        let mut state = place.record.state.lock().expect("record");
        let (withheld, kept): (Vec<_>, Vec<_>) = state
            .segments
            .drain(..)
            .partition(|segment| written.contains(&(segment.on.clone(), segment.at)));
        state.segments = kept;
        withheld
    };
    let plain = destination
        .follow(&volume, Some(through))
        .expect("a follow that knows only its view");
    assert!(
        plain.at < through,
        "it stops where its view runs out: {plain:?} {through}"
    );
    let carried = destination
        .follow_carrying(&volume, Some(through), &released.held)
        .expect("a follow carrying the writer's places");
    assert!(
        carried.at >= through,
        "it reads on to where the pool is: {carried:?} {through}"
    );
    place
        .record
        .state
        .lock()
        .expect("record")
        .segments
        .extend(withheld);
    switched(&place, "v-0", "worker-0", "worker-1");
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    model.check(&taken);
}

/// A source that wrote a live layer and let it go for a switch, and a
/// destination following it: the layer released and the cluster's switch
/// done, ready to be taken over on `worker-1`.
fn let_go_to_worker_1(place: &Place, model: &mut Model) -> (Arc<Engine>, Arc<Engine>, Tail) {
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let destination = place.worker("worker-1");
    destination.follow(&volume, None).expect("a follow");
    for round in 0..4u64 {
        scribble(model, &disk, 300 + round, 150);
        overwrite(model, &disk, 4, MIB);
        disk.flush().expect("a flush");
        destination
            .follow(&volume, Some(pushed(place, "v-0")))
            .expect("a follow on");
    }
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(place, "v-0", "worker-0", "worker-1");
    (source, destination, released.tail)
}

/// What was told of `v` and its live layer since `since`: a push further,
/// a freeze or segments given back.
fn changes_of_v(place: &Place, since: usize, pushed_before: u64) -> Vec<Told> {
    place.record.told()[since..]
        .iter()
        .filter(|told| match told {
            Told::Pushed { layer, through, .. } => {
                layer.as_str() == "v-0" && *through > pushed_before
            }
            Told::Frozen { volume, .. } => volume.as_str() == "v",
            Told::GivenBack { layer, .. } => *layer == AnyLayer::Disk(LayerName::from("v-0")),
            _ => false,
        })
        .cloned()
        .collect()
}

/// A volume taken over until it is resumed writes nothing of its live layer:
/// a write waits, nothing is pushed further, frozen or given back, and the
/// layer's log stays where it was let go; once resumed the write lands.
#[test]
fn a_volume_taken_over_until_resumed_writes_nothing_until_it_is_resumed() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    let mut model = Model::new(SIZE);
    let (source, destination, tail) = let_go_to_worker_1(&place, &mut model);
    let taken = destination
        .take_over(&volume, &tail, true)
        .expect("a take over");
    assert!(taken.held(), "the live layer is held until it is resumed");
    model.check(&taken);
    let before = stats(&destination, "v-0");
    let told = place.record.told().len();
    let data = pattern(77, 64 * 1024);
    let (done, written) = std::sync::mpsc::channel();
    let writing = {
        let taken = Arc::clone(&taken);
        let data = data.clone();
        thread::spawn(move || {
            let _ = done.send(taken.write(0, &data).map_err(|error| error.to_string()));
        })
    };
    assert!(
        written.recv_timeout(Duration::from_millis(500)).is_err(),
        "a write waits while the layer is held"
    );
    thread::sleep(Duration::from_millis(300));
    let held = stats(&destination, "v-0");
    assert_eq!(
        (held.end, held.pushed, held.checkpoint, &held.given_back),
        (
            before.end,
            before.pushed,
            before.checkpoint,
            &before.given_back
        ),
        "nothing of the layer changes while it is held"
    );
    assert_eq!(changes_of_v(&place, told, before.pushed), Vec::new());
    destination.resume(&volume).expect("resumed");
    assert_eq!(
        written
            .recv_timeout(Duration::from_secs(10))
            .expect("the waiting write is answered once the layer is resumed"),
        Ok(())
    );
    writing.join().expect("the writer");
    model.bytes[..data.len()].copy_from_slice(&data);
    assert!(!taken.held());
    source.give_up_volume(&volume).expect("given up");
    scribble(&mut model, &taken, 400, 100);
    taken.flush().expect("a flush");
    settle(&destination);
    model.check(&taken);
    let _ = destination.stop();
    let _ = source.stop();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-2"));
    model.check(&place.worker("worker-2").warm(&volume).expect("warm"));
}

/// A volume taken over until it is resumed, whose machine does not come to
/// run there, is left exactly as the worker it came from let it go: dropped
/// there it is given up, never frozen, a write that waited fails, and the
/// worker it came from takes its live layer back and writes on.
#[test]
fn a_volume_taken_over_for_a_machine_that_does_not_run_there_is_left_as_it_was_let_go() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    let mut model = Model::new(SIZE);
    let (source, destination, tail) = let_go_to_worker_1(&place, &mut model);
    let taken = destination
        .take_over(&volume, &tail, true)
        .expect("a take over");
    let before = stats(&destination, "v-0");
    let told = place.record.told().len();
    let (done, written) = std::sync::mpsc::channel();
    let writing = {
        let taken = Arc::clone(&taken);
        thread::spawn(move || {
            let _ = done.send(
                taken
                    .write(0, &pattern(78, 4096))
                    .map_err(|error| error.to_string()),
            );
        })
    };
    thread::sleep(Duration::from_millis(200));
    destination.drop_volume(&volume).expect("dropped");
    assert!(destination.disk(&volume).is_none());
    assert!(
        written
            .recv_timeout(Duration::from_secs(10))
            .expect("the waiting write is answered")
            .is_err(),
        "a write that waited fails once the volume is given up"
    );
    writing.join().expect("the writer");
    assert!(place.record.told()[told..].contains(&Told::Dropped(volume.clone())));
    assert_eq!(
        changes_of_v(&place, told, before.pushed),
        Vec::new(),
        "nothing of the layer is pushed further, frozen or given back"
    );
    switched(&place, "v-0", "worker-1", "worker-0");
    source.resume(&volume).expect("taken back");
    let back = source.disk(&volume).expect("still open on the source");
    model.check(&back);
    scribble(&mut model, &back, 500, 100);
    back.flush().expect("a flush");
    settle(&source);
    model.check(&back);
    let _ = source.stop();
    let _ = destination.stop();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-2"));
    model.check(&place.worker("worker-2").warm(&volume).expect("warm"));
}

/// How long the writes a machine makes while its disk is held wait once the
/// disk is resumed: eight writers waiting, from the resume to each answer,
/// idle and with every other processor busy. Run with --ignored --nocapture.
#[test]
#[ignore = "a measurement"]
fn how_long_writes_wait_once_a_held_volume_is_resumed() {
    for loaded in [false, true] {
        let busy = Arc::new(AtomicBool::new(loaded));
        let cpus = thread::available_parallelism().map_or(2, std::num::NonZero::get);
        let spinning: Vec<_> = (1..if loaded { cpus } else { 1 })
            .map(|_| {
                let busy = Arc::clone(&busy);
                thread::spawn(move || {
                    let mut spin = 0u64;
                    while busy.load(Ordering::Relaxed) {
                        spin = std::hint::black_box(spin.wrapping_add(1));
                    }
                })
            })
            .collect();
        let mut waited = Vec::new();
        for _ in 0..20 {
            let place = Place::small();
            let volume = VolumeName::from("v");
            let mut model = Model::new(SIZE);
            let (source, destination, tail) = let_go_to_worker_1(&place, &mut model);
            let taken = destination
                .take_over(&volume, &tail, true)
                .expect("a take over");
            let (done, answered) = std::sync::mpsc::channel();
            let writers: Vec<_> = (0..8u64)
                .map(|writer| {
                    let taken = Arc::clone(&taken);
                    let done = done.clone();
                    thread::spawn(move || {
                        taken
                            .write(writer * MIB, &pattern(writer + 1, 64 * 1024))
                            .expect("a write");
                        let _ = done.send(Instant::now());
                    })
                })
                .collect();
            thread::sleep(Duration::from_millis(50));
            let resumed = Instant::now();
            destination.resume(&volume).expect("resumed");
            for _ in 0..8 {
                let at = answered
                    .recv_timeout(Duration::from_secs(10))
                    .expect("a write is answered");
                waited.push(at.saturating_duration_since(resumed));
            }
            for writer in writers {
                writer.join().expect("a writer");
            }
            let _ = destination.stop();
            let _ = source.stop();
        }
        busy.store(false, Ordering::Relaxed);
        for thread in spinning {
            thread.join().expect("a busy thread");
        }
        waited.sort();
        let at = |part: f64| waited[((waited.len() - 1) as f64 * part) as usize];
        eprintln!(
            "writes after the resume, {}: {} writes, median {:?}, p90 {:?}, p99 {:?}, most {:?}",
            if loaded { "loaded" } else { "idle" },
            waited.len(),
            at(0.5),
            at(0.9),
            at(0.99),
            waited[waited.len() - 1]
        );
    }
}

/// Giving up a volume that is not warm here (this storage server lost it, or
/// gave it up already) tells it dropped at once: whoever ordered it hears an
/// answer, and nothing is opened.
#[test]
fn a_volume_given_up_that_is_not_warm_here_is_told_dropped() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let engine = place.worker("worker-1");
    let told = place.record.told().len();
    engine.give_up_volume(&volume).expect("given up");
    assert!(engine.disk(&volume).is_none(), "nothing is opened");
    assert!(place.record.told()[told..].contains(&Told::Dropped(volume.clone())));
}

/// A layer taken over held, whose machine then runs here (resumed) without
/// writing, is frozen and sealed when its volume is dropped, as any layer this
/// worker had: a third worker opens the frozen layer whole.
#[test]
fn a_volume_resumed_here_and_dropped_unwritten_is_frozen_and_sealed() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    let mut model = Model::new(SIZE);
    let (source, destination, tail) = let_go_to_worker_1(&place, &mut model);
    destination
        .take_over(&volume, &tail, true)
        .expect("a take over");
    destination
        .resume(&volume)
        .expect("resumed: its machine runs here");
    source.give_up_volume(&volume).expect("given up");
    let told = place.record.told().len();
    destination.drop_volume(&volume).expect("dropped");
    let fresh = place.record.told()[told..]
        .iter()
        .find_map(|told| match told {
            Told::Frozen {
                volume: frozen,
                live,
                ..
            } if *frozen == volume => Some(live.clone()),
            _ => None,
        })
        .expect("its live layer is frozen");
    assert!(
        place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))),
        "and sealed whole"
    );
    let _ = destination.stop();
    let _ = source.stop();
    place
        .record
        .put("v", SIZE, &["v-0"], Some(fresh.as_str()), Some("worker-2"));
    model.check(
        &place
            .worker("worker-2")
            .warm(&volume)
            .expect("warm on a third worker"),
    );
}

/// A held open of a local copy that has batches the pool has not yet keeps
/// them here until it is resumed: nothing of it is pushed further while held.
#[test]
fn a_held_open_pushes_nothing_further_until_it_is_resumed() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    let mut model = Model::new(SIZE);
    switched_to_worker_1(&place, &mut model);
    let engine = place.worker("worker-1");
    let disk = engine.warm(&volume).expect("warm");
    written_and_stopped(&place, &mut model, &engine, &disk);
    let again = place.worker("worker-1");
    let held = again.warm_until_resumed(&volume).expect("a held open");
    assert!(held.held());
    let before = stats(&again, "v-0");
    assert!(
        before.pushed < before.end,
        "batches the pool has not: {before:?}"
    );
    thread::sleep(Duration::from_secs(1));
    assert_eq!(
        stats(&again, "v-0").pushed,
        before.pushed,
        "nothing pushed while held"
    );
    again.resume(&volume).expect("resumed");
    settle(&again);
    let after = stats(&again, "v-0");
    assert!(after.pushed >= before.end, "pushed once resumed: {after:?}");
    model.check(&held);
}

/// A write waiting on a held layer ends at once when the layer is marked
/// given up, before the volume is let go.
#[test]
fn a_write_waiting_on_a_held_layer_ends_when_it_is_given_up() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    let mut model = Model::new(SIZE);
    let (source, destination, tail) = let_go_to_worker_1(&place, &mut model);
    let taken = destination
        .take_over(&volume, &tail, true)
        .expect("a take over");
    let (done, written) = std::sync::mpsc::channel();
    let writing = {
        let taken = Arc::clone(&taken);
        thread::spawn(move || {
            let _ = done.send(taken.write(0, &pattern(79, 4096)).is_err());
        })
    };
    thread::sleep(Duration::from_millis(300));
    let ended = Instant::now();
    taken.end_waiting();
    assert_eq!(
        written.recv_timeout(Duration::from_secs(1)),
        Ok(true),
        "the waiting write fails at once"
    );
    assert!(ended.elapsed() < Duration::from_secs(1));
    writing.join().expect("the writer");
    destination.give_up_volume(&volume).expect("given up");
    let _ = destination.stop();
    let _ = source.stop();
}

/// The places granted to a held layer that hold no header of it are not
/// given back while it is held, since the worker it came from may still
/// write them; once resumed here they are.
#[test]
fn strays_of_a_held_layer_are_given_back_only_once_it_is_resumed() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    let mut model = Model::new(SIZE);
    switched_to_worker_1(&place, &mut model);
    let stray = held_stray(&place, "worker-1", "v-0");
    let engine = place.worker("worker-1");
    let since = place.record.told().len();
    let disk = engine.warm_until_resumed(&volume).expect("a held open");
    assert!(disk.held());
    let given_back = |since: usize| {
        place.record.told()[since..].contains(&Told::GivenBack {
            layer: AnyLayer::Disk(LayerName::from("v-0")),
            segments: vec![stray.clone()],
        })
    };
    thread::sleep(Duration::from_millis(300));
    assert!(!given_back(since), "not given back while held");
    engine.resume(&volume).expect("resumed");
    assert!(given_back(since), "given back once resumed");
    model.check(&disk);
}

/// A held takeover whose storage server starts again before the volume is let
/// go: the worker, which knows the machine never ran there, orders it given
/// up, and the restarted server, which has nothing of it warm, tells it
/// dropped without opening it: nothing is frozen, sealed or written into the
/// pool. (A drop here would open its copy writable and freeze it.)
#[test]
fn a_held_takeover_given_up_after_a_storage_restart_is_never_frozen() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    let mut model = Model::new(SIZE);
    let (source, destination, tail) = let_go_to_worker_1(&place, &mut model);
    let taken = destination
        .take_over(&volume, &tail, true)
        .expect("a take over");
    assert!(taken.held());
    let _ = destination.stop();
    let pool = place.pool_snapshot();
    let told = place.record.told().len();
    let restarted = place.worker("worker-1");
    restarted.give_up_volume(&volume).expect("given up");
    assert!(restarted.disk(&volume).is_none(), "nothing is opened");
    let after: Vec<Told> = place.record.told()[told..].to_vec();
    assert!(after.contains(&Told::Dropped(volume.clone())), "{after:?}");
    assert!(
        !after.iter().any(|told| matches!(
            told,
            Told::Frozen { .. } | Told::Whole { .. } | Told::Pushed { .. } | Told::GivenBack { .. }
        )),
        "nothing frozen, sealed, pushed or given back: {after:?}"
    );
    assert!(
        place.pool_snapshot() == pool,
        "the pool is byte for byte as it was"
    );
    switched(&place, "v-0", "worker-1", "worker-0");
    source
        .resume(&volume)
        .expect("taken back by the worker it came from");
    let back = source.disk(&volume).expect("open there still");
    model.check(&back);
    scribble(&mut model, &back, 600, 50);
    back.flush().expect("a flush");
    settle(&source);
    model.check(&back);
    let _ = restarted.stop();
    let _ = source.stop();
}

/// A GiveUp of a layer resumed meanwhile is refused as one that takes writes
/// here, a reason the worker reads as such and lets the volume go by a Drop.
#[test]
fn giving_up_a_resumed_layer_is_refused_as_one_that_takes_writes() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    let mut model = Model::new(SIZE);
    let (source, destination, tail) = let_go_to_worker_1(&place, &mut model);
    destination
        .take_over(&volume, &tail, true)
        .expect("a take over");
    destination.resume(&volume).expect("resumed");
    assert!(matches!(
        destination.give_up_volume(&volume),
        Err(virtax_storage::engine::EngineError::TakesWrites(refused)) if refused == volume
    ));
    let _ = destination.stop();
    let _ = source.stop();
}

/// Staging's VIR-101 case, the storage server running: a volume only
/// followed here, whose switch made the record say it is open here, is told
/// dropped: unfollowed, not opened, not frozen; the pool is as it was, and
/// the source goes on with it.
#[test]
fn a_volume_only_followed_here_is_dropped_unopened() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 61, 100);
    source
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze");
    settle(&source);
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    scribble(&mut model, &disk, 62, 60);
    disk.flush().expect("a flush");
    let destination = place.worker("worker-1");
    destination
        .follow(&volume, Some(pushed(&place, "v-1")))
        .expect("a follow");
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(&place, "v-1", "worker-0", "worker-1");
    left_at(&place, "v-1", released.tail.end, released.tail.seq);
    assert!(
        place.dir.path().join("worker-1/layers/v-0/layer").exists(),
        "the follow left a frozen layer of the volume here"
    );
    let segments = place.record.state.lock().expect("record").segments.clone();
    let pool = place.pool_snapshot();
    let since = place.record.state.lock().expect("record").told.len();
    destination.drop_volume(&volume).expect("dropped");
    let told: Vec<Told> = place.record.state.lock().expect("record").told[since..]
        .iter()
        .filter(|(by, _)| by.as_str() == "worker-1")
        .map(|(_, told)| told.clone())
        .collect();
    assert_eq!(
        told,
        vec![Told::Dropped(volume.clone())],
        "only dropped is told"
    );
    assert!(
        place.record.state.lock().expect("record").segments == segments,
        "no segment is taken or given back"
    );
    assert!(
        place.pool_snapshot() == pool,
        "nothing is written into the pool"
    );
    let _ = destination.stop();
    source.resume(&volume).expect("taken back");
    scribble(&mut model, &disk, 63, 60);
    disk.flush().expect("a flush");
    settle(&source);
    let _ = source.stop();
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-2"));
    model.check(&place.worker("worker-2").warm(&volume).expect("warm whole"));
}

/// A single-layer disk let go unfrozen by both workers of a move whose
/// machine never ran where it went: written on worker-0, followed by worker-1,
/// released, switched to worker-1, given up by worker-0 as it was; worker-1
/// let it go without opening it. Its live layer's places stay held by
/// worker-1, which no longer has it.
fn let_go_unfrozen_by_both(place: &Place, model: &mut Model) {
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(model, &disk, 41, 100);
    disk.flush().expect("a flush");
    let destination = place.worker("worker-1");
    destination
        .follow(&volume, Some(pushed(place, "v-0")))
        .expect("a follow");
    source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(place, "v-0", "worker-0", "worker-1");
    source.give_up_volume(&volume).expect("given up");
    destination.unfollow(&volume);
    place.record.put("v", SIZE, &[], Some("v-0"), None);
    let _ = destination.stop();
    let _ = source.stop();
    assert!(
        !held_by(place, "worker-1", "v-0").is_empty(),
        "its live layer's places are held by worker-1, which no longer has it"
    );
}

/// Frozen for a copy as it is, the layer is never sealed: neither the copy
/// nor the disk opens anywhere. This is what the control API refuses
/// (DiskNotWhole) before the disk is made whole.
#[test]
fn a_copy_of_a_disk_let_go_unfrozen_opens_nowhere() {
    let place = Place::small();
    let mut model = Model::new(SIZE);
    let_go_unfrozen_by_both(&place, &mut model);
    place.record.put("v", SIZE, &["v-0"], Some("v-1"), None);
    place
        .record
        .put("c", SIZE, &["v-0"], Some("c-0"), Some("worker-2"));
    let third = place.worker("worker-2");
    assert!(
        third.warm(&VolumeName::from("c")).is_err(),
        "the copy does not open"
    );
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-2"));
    let started = Instant::now();
    let refused = third
        .warm(&VolumeName::from("v"))
        .err()
        .expect("nor does the disk");
    assert!(
        refused.to_string().contains("v-0 is not whole in the pool")
            && started.elapsed() < Duration::from_secs(5),
        "a start elsewhere fails at once and says why: {refused}"
    );
    let _ = third.stop();
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-1"));
    let holder = place.worker("worker-1");
    model.check(
        &holder
            .warm(&VolumeName::from("v"))
            .expect("on the node that holds its places it opens"),
    );
    settle(&holder);
    assert!(
        place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))),
        "and is sealed whole there"
    );
    let _ = holder.stop();
    place
        .record
        .put("c", SIZE, &["v-0"], Some("c-0"), Some("worker-3"));
    model.check(
        &place
            .worker("worker-3")
            .warm(&VolumeName::from("c"))
            .expect("then the copy opens anywhere"),
    );
}

/// The way out: the disk's machine started on another worker opens its live
/// layer from the pool, and its stop freezes it and seals it whole, the old
/// holder's places with it; then a copy opens whole elsewhere, and so does
/// the disk.
#[test]
fn a_disk_let_go_unfrozen_is_made_whole_by_a_start_and_a_stop() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    let mut model = Model::new(SIZE);
    let_go_unfrozen_by_both(&place, &mut model);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-2"));
    let third = place.worker("worker-2");
    let started = third
        .warm(&volume)
        .expect("its machine starts: the layer opens live");
    model.check(&started);
    let told = place.record.told().len();
    third.drop_volume(&volume).expect("its machine stops");
    let fresh = place.record.told()[told..]
        .iter()
        .find_map(|told| match told {
            Told::Frozen {
                volume: frozen,
                live,
                ..
            } if *frozen == volume => Some(live.clone()),
            _ => None,
        })
        .expect("frozen at the stop");
    assert!(
        place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))),
        "and told whole"
    );
    assert!(
        held_by(&place, "worker-1", "v-0").is_empty(),
        "the old holder's places are sealed with the rest"
    );
    let _ = third.stop();
    place
        .record
        .put("v", SIZE, &["v-0"], Some(fresh.as_str()), None);
    place
        .record
        .put("c", SIZE, &["v-0"], Some("c-0"), Some("worker-3"));
    let fourth = place.worker("worker-3");
    model.check(
        &fourth
            .warm(&VolumeName::from("c"))
            .expect("a copy opens whole"),
    );
    place
        .record
        .put("v", SIZE, &["v-0"], Some(fresh.as_str()), Some("worker-3"));
    model.check(&fourth.warm(&volume).expect("and so does the disk"));
    let _ = fourth.stop();
}

/// A healthy disk, stopped normally on its worker, is copied as today: the
/// copy and the disk open whole elsewhere.
#[test]
fn a_disk_stopped_normally_is_copied_as_before() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    let mut model = Model::new(SIZE);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let worker = place.worker("worker-0");
    let disk = worker.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 42, 100);
    disk.flush().expect("a flush");
    let told = place.record.told().len();
    worker.drop_volume(&volume).expect("its machine stops");
    let fresh = place.record.told()[told..]
        .iter()
        .find_map(|told| match told {
            Told::Frozen { live, .. } => Some(live.clone()),
            _ => None,
        })
        .expect("frozen at the stop");
    let _ = worker.stop();
    assert!(
        held_by(&place, "worker-0", "v-0").is_empty(),
        "sealed whole"
    );
    place
        .record
        .put("v", SIZE, &["v-0"], Some(fresh.as_str()), None);
    place
        .record
        .put("c", SIZE, &["v-0"], Some("c-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    model.check(&other.warm(&VolumeName::from("c")).expect("the copy opens"));
    place
        .record
        .put("v", SIZE, &["v-0"], Some(fresh.as_str()), Some("worker-1"));
    model.check(&other.warm(&volume).expect("and the disk"));
    let _ = other.stop();
}

/// The cluster as a worker's view gives it, losing the first whole told of
/// `lose`, as one never agreed.
struct LosesWhole {
    inner: Arc<dyn Cluster>,
    lose: Mutex<Option<LayerName>>,
}

impl Cluster for LosesWhole {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.inner.segment(layer)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }

    fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
        self.inner.place(on, at)
    }

    fn tell(&self, told: Told) {
        if let Told::Whole {
            layer: AnyLayer::Disk(layer),
            ..
        } = &told
        {
            let mut lose = self.lose.lock().expect("lose");
            if lose.as_ref() == Some(layer) {
                *lose = None;
                return;
            }
        }
        self.inner.tell(told);
    }
}

/// A layer frozen while the volume stays open, whose whole was told once and
/// never agreed, is told whole again before the volume is let go: by the
/// time it is told dropped no place of that layer is held for this worker,
/// and another worker opens the disk whole.
#[test]
fn a_layer_whose_whole_was_lost_is_told_whole_again_before_the_volume_is_dropped() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let cluster = Arc::new(LosesWhole {
        inner: place.record.view("worker-0"),
        lose: Mutex::new(Some(LayerName::from("v-0"))),
    });
    let worker = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: place.dir.path().join("worker-0"),
        pools: HashMap::from([(PoolName::from("pool-a"), place.base() as Arc<dyn PoolIo>)]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: Arc::clone(&cluster) as Arc<dyn Cluster>,
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    let mut model = Model::new(SIZE);
    let disk = worker.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 51, 100);
    worker
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze");
    settle(&worker);
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    assert!(
        cluster.lose.lock().expect("lose").is_none(),
        "the whole of v-0 was told once, and lost"
    );
    assert!(
        !held_by(&place, "worker-0", "v-0").is_empty(),
        "so its places are still held for worker-0"
    );
    scribble(&mut model, &disk, 52, 100);
    disk.flush().expect("a flush");
    let since = place.record.told().len();
    worker.drop_volume(&volume).expect("its machine stops");
    let told = place.record.told()[since..].to_vec();
    let whole_v0 = told
        .iter()
        .position(|told| matches!(told, Told::Whole { layer, .. } if *layer == AnyLayer::Disk(LayerName::from("v-0"))));
    let dropped = told
        .iter()
        .position(|told| *told == Told::Dropped(volume.clone()));
    assert!(
        matches!((whole_v0, dropped), (Some(whole), Some(dropped)) if whole < dropped),
        "v-0 is told whole again before the volume is told dropped: {told:?}"
    );
    assert!(
        held_by(&place, "worker-0", "v-0").is_empty(),
        "no place of v-0 is held for worker-0 any more"
    );
    let fresh = told
        .iter()
        .find_map(|told| match told {
            Told::Frozen { live, .. } => Some(live.clone()),
            _ => None,
        })
        .expect("frozen at the stop");
    let _ = worker.stop();
    place.record.put(
        "v",
        SIZE,
        &["v-0", "v-1"],
        Some(fresh.as_str()),
        Some("worker-2"),
    );
    model.check(&place.worker("worker-2").warm(&volume).expect("warm whole"));
}

/// A follow that fails keeps no follower it made, and returns: the worker is
/// never told the volume is followed, so it would never stop following it,
/// and its layers would stay in use here for good.
#[test]
fn a_follow_that_fails_leaves_nothing_followed() {
    let place = Place::small();
    let own = VolumeName::from("w");
    place
        .record
        .put("w", SIZE, &[], Some("x-0"), Some("worker-1"));
    let destination = place.worker("worker-1");
    destination.warm(&own).expect("warm");
    place
        .record
        .put("v", SIZE, &["x-0"], Some("v-0"), Some("worker-0"));
    let (done, answered) = std::sync::mpsc::channel();
    let following = Arc::clone(&destination);
    let follow = std::thread::spawn(move || {
        let _ = done.send(following.follow(&VolumeName::from("v"), None).is_err());
    });
    assert_eq!(
        answered.recv_timeout(Duration::from_secs(30)),
        Ok(true),
        "the follow fails, a frozen layer of the volume still taking writes here, and returns"
    );
    follow.join().expect("the follow");
    assert_eq!(
        destination
            .followed_volumes()
            .expect("the followed volumes"),
        Vec::<VolumeName>::new(),
        "nothing is left followed"
    );
    assert!(
        destination.warm(&own).is_ok(),
        "the volume that writes the layer is untouched"
    );
}

fn layer_dir_here(place: &Place, node: &str, layer: &str) -> bool {
    place
        .dir
        .path()
        .join(node)
        .join("layers")
        .join(layer)
        .exists()
}

/// worker-0 writes "v" and freezes its first layer, and worker-1 follows it
/// with that frozen layer open; the follower, as worker-1 has it.
fn followed_with_a_frozen_layer(place: &Place) -> Arc<Engine> {
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 11, 100);
    source
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze");
    settle(&source);
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    let destination = place.worker("worker-1");
    let followed = destination.follow(&volume, None).expect("a follow");
    assert!(followed.ready, "its frozen layer is open: {followed:?}");
    assert!(
        layer_dir_here(place, "worker-1", "v-0"),
        "the frozen layer is opened here"
    );
    destination
}

/// A follow of a volume whose chain changed replaces its follower, and what
/// the replaced follower opened that the new one does not use is given up,
/// as an unfollow gives it up: nothing else would ever give it up.
#[test]
fn a_follower_replaced_for_a_changed_chain_gives_up_what_only_it_used() {
    let place = Place::small();
    let destination = followed_with_a_frozen_layer(&place);
    place
        .record
        .put("v", SIZE, &[], Some("v-9"), Some("worker-0"));
    destination
        .follow(&VolumeName::from("v"), None)
        .expect("the follow of the new chain");
    assert_eq!(
        destination
            .followed_volumes()
            .expect("the followed volumes"),
        vec![VolumeName::from("v")],
        "the volume is followed, by its new follower"
    );
    assert!(
        !layer_dir_here(&place, "worker-1", "v-0"),
        "the frozen layer only the replaced follower used is given up"
    );
}

/// The same when the follow of the changed chain fails: the volume is no
/// longer followed, and nothing either follower opened is left here.
#[test]
fn a_follower_replaced_by_a_follow_that_fails_leaves_nothing_here() {
    let place = Place::small();
    let destination = followed_with_a_frozen_layer(&place);
    let own = VolumeName::from("w");
    place
        .record
        .put("w", SIZE, &[], Some("x-0"), Some("worker-1"));
    destination.warm(&own).expect("warm");
    place
        .record
        .put("v", SIZE, &["x-0"], Some("v-9"), Some("worker-0"));
    let (done, answered) = std::sync::mpsc::channel();
    let following = Arc::clone(&destination);
    let follow = std::thread::spawn(move || {
        let _ = done.send(following.follow(&VolumeName::from("v"), None).is_err());
    });
    assert_eq!(
        answered.recv_timeout(Duration::from_secs(30)),
        Ok(true),
        "the follow fails, a frozen layer of the new chain still taking writes here, and returns"
    );
    follow.join().expect("the follow");
    assert_eq!(
        destination
            .followed_volumes()
            .expect("the followed volumes"),
        Vec::<VolumeName>::new(),
        "nothing is left followed"
    );
    assert!(
        !layer_dir_here(&place, "worker-1", "v-0"),
        "the frozen layer the replaced follower opened is given up"
    );
    assert!(
        layer_dir_here(&place, "worker-1", "x-0"),
        "the live layer of the volume open here is untouched"
    );
}

/// A follower replaced as its volume is frozen again gives up nothing the
/// new follower still uses: the earlier frozen layer stays open here.
#[test]
fn a_follower_replaced_after_another_freeze_keeps_what_the_new_one_uses() {
    let place = Place::small();
    let destination = followed_with_a_frozen_layer(&place);
    place
        .record
        .put("v", SIZE, &["v-0", "v-1"], Some("v-2"), Some("worker-0"));
    destination
        .follow(&VolumeName::from("v"), None)
        .expect("the follow of the longer chain");
    assert_eq!(
        destination
            .followed_volumes()
            .expect("the followed volumes"),
        vec![VolumeName::from("v")]
    );
    assert!(
        layer_dir_here(&place, "worker-1", "v-0"),
        "the frozen layer both followers use stays here"
    );
}

/// The fields of each "answered short" line logged on this thread.
#[derive(Clone, Default)]
struct Shorts(Arc<Mutex<Vec<std::collections::BTreeMap<String, String>>>>);

impl tracing::field::Visit for FieldsOf<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

struct FieldsOf<'a>(&'a mut std::collections::BTreeMap<String, String>);

impl tracing::Subscriber for Shorts {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = std::collections::BTreeMap::new();
        event.record(&mut FieldsOf(&mut fields));
        if fields
            .get("message")
            .is_some_and(|message| message.contains("answered short"))
        {
            self.0.lock().expect("the lines").push(fields);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// Runs test `name` alone in a process of its own, and answers whether
/// this is that process. A test that counts the lines it logs through a
/// subscriber of its own thread needs it: a callsite's interest is the
/// process's, so another test's threads can have an event it counts
/// dropped.
pub(super) fn in_a_process_of_its_own(name: &str) -> bool {
    if std::env::var_os("VIRTAX_TEST_ALONE").is_some() {
        return true;
    }
    let status = std::process::Command::new(std::env::current_exe().expect("this test binary"))
        .args([name, "--exact", "--test-threads=1"])
        .env("VIRTAX_TEST_ALONE", "1")
        .status()
        .expect("the test in a process of its own");
    assert!(status.success(), "{name} failed in a process of its own");
    false
}

/// A follow asked to read further than the pool has the live layer's log
/// says so, once a follow: what stopped it, how far short it is, what it
/// read again from the newest checkpoint, and how many follows in a row were
/// answered short of the same bound. A follow that reads to its bound says
/// nothing, and the count starts again.
#[test]
fn a_follow_answered_short_of_its_bound_says_why_and_how_many_times() {
    if !in_a_process_of_its_own(
        "follow::a_follow_answered_short_of_its_bound_says_why_and_how_many_times",
    ) {
        return;
    }
    let shorts = Shorts::default();
    let _logged = tracing::subscriber::set_default(shorts.clone());
    tracing::callsite::rebuild_interest_cache();
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 12, 100);
    disk.flush().expect("a flush");
    // Let go, so that nothing is appended or pushed any more: a follow asked
    // past where the pool has the log could otherwise meet a batch whose
    // descriptor the pool has and whose payload it does not yet, and read
    // again from the newest checkpoint for that, not for the segment it
    // lacks.
    let pushed = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release")
        .tail
        .end;
    let destination = place.worker("worker-1");
    let beyond = pushed + (64 << 20);
    for _ in 0..2 {
        let followed = destination.follow(&volume, Some(beyond)).expect("a follow");
        assert!(followed.at < beyond, "the pool has less: {followed:?}");
    }
    destination
        .follow(&volume, Some(pushed))
        .expect("a follow to where the pool has it");
    let lines = shorts.0.lock().expect("the lines").clone();
    assert_eq!(lines.len(), 2, "one line a short follow: {lines:?}");
    for (at, line) in lines.iter().enumerate() {
        assert_eq!(line["volume"], "v");
        assert_eq!(line["through"], beyond.to_string());
        assert_eq!(line["tries"], (at + 1).to_string(), "{line:?}");
        assert!(line["stopped"].starts_with("Some(Lacks"), "{line:?}");
        assert!(line.contains_key("read_again_bytes") && line.contains_key("read_again_ms"));
    }
    assert!(
        lines[0]["read_again_for"].starts_with("Some(Lacks"),
        "the first read again from the newest checkpoint for the segment it lacked: {:?}",
        lines[0]
    );
}

/// The lines a follow logs on this thread, by their message.
#[derive(Clone, Default)]
struct Said(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for Said {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = std::collections::BTreeMap::new();
        event.record(&mut FieldsOf(&mut fields));
        if fields.contains_key("message") {
            self.0
                .lock()
                .expect("the lines")
                .push(format!("{fields:?}"));
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

impl Said {
    fn count(&self, part: &str) -> usize {
        self.0
            .lock()
            .expect("the lines")
            .iter()
            .filter(|line| line.contains(part))
            .count()
    }
}

/// What following a volume under steady writes came to, as a move's rounds
/// follow it and then read it up to where it was let go.
#[derive(Debug)]
struct UnderWrites {
    /// Segments of the log the writer gave back.
    given_back: usize,
    /// Round follows that read the log again from the newest checkpoint.
    again_in_rounds: usize,
    /// Whether the hand-over's follow did.
    again_at_hand_over: usize,
    /// How long the hand-over's follow took.
    hand_over: Duration,
    /// Places a follow found granted again to the layer for a later
    /// segment, reading the places of the segments it had read again.
    granted_again: usize,
    /// The batches the follower read, from its first follow to the
    /// hand-over's.
    batches: u64,
    /// The reads the follower made of the pool meanwhile.
    reads: u64,
}

/// worker-0 writes the volume steadily, its log given back behind its
/// checkpoints, while worker-1 follows it every few writes, as a move's
/// rounds do; `keeping`, worker-0 is told after each round how far worker-1
/// read, as the worker moving it tells its storage server. Then worker-0
/// writes on, lets the volume go, and worker-1 reads it up to there and
/// takes it over: the disk's bytes are checked exact. `small`, each round
/// also writes many one-page commits, each its own batch, as a database
/// does: the follower reads them ahead, in large reads of the pool.
fn follow_under_writes(keeping: bool, small: bool) -> UnderWrites {
    let said = Said::default();
    let _logged = tracing::subscriber::set_default(said.clone());
    tracing::callsite::rebuild_interest_cache();
    let place = Place::small();
    let volume = VolumeName::from("v");
    let live = LayerName::from("v-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 1, 100);
    disk.flush().expect("a flush");
    let counted = Arc::new(ReadsCounted {
        pool: place.base(),
        reads: AtomicU64::new(0),
    });
    let destination = place.worker_on("worker-1", Arc::clone(&counted) as Arc<dyn PoolIo>);
    // As before each round's follow: the writer's log all pushed first, so
    // that the follower starts where the writer is. Followed only as far as
    // a push lagging behind had reached, it would start further behind the
    // writer than a log is kept for a follower, and be read again from the
    // newest checkpoint by design at its first round.
    settle(&source);
    let first = destination
        .follow(&volume, Some(pushed(&place, "v-0")))
        .expect("a follow");
    let reads_before = counted.reads.load(Ordering::SeqCst);
    if keeping {
        assert!(source.keep_log(&volume, &live, first.at));
    }
    for round in 0..40u64 {
        overwrite(&mut model, &disk, 2, 2 * MIB);
        disk.flush().expect("a flush");
        if small {
            for commit in 0..64u64 {
                model.write(
                    &disk,
                    ((round * 64 + commit) * 37 % (SIZE / 4096)) * 4096,
                    &pattern(round * 64 + commit + 1, 4096),
                );
                disk.flush().expect("a flush");
            }
        }
        // Small commits grow the log about twice as fast: followed every
        // two rounds, the follower stays within what is kept for it. A kept
        // log is kept at most KEPT_FOR_FOLLOWER_MOST segments behind the
        // writer's newest checkpoint, and cleaning can carry a writer past
        // that in four rounds of 4 MiB segments: then nothing is kept, by
        // design, and the follower reads again from the checkpoint. A
        // follower whose log is kept follows every round, well within it.
        let every = match (small, keeping) {
            (true, _) => 2,
            (false, true) => 1,
            (false, false) => 4,
        };
        if round % every == every - 1 {
            settle(&source);
            let followed = destination
                .follow(&volume, Some(pushed(&place, "v-0")))
                .expect("a round follow");
            if keeping {
                assert!(source.keep_log(&volume, &live, followed.at));
            }
        }
    }
    let again_in_rounds = said.count("read again from its newest checkpoint");
    overwrite(&mut model, &disk, 2, 2 * MIB);
    disk.flush().expect("a flush");
    settle(&source);
    let given_back = stats(&source, "v-0").given_back.len();
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    let since = Instant::now();
    let handed = destination
        .follow(&volume, Some(released.tail.end))
        .expect("the hand-over follow");
    let hand_over = since.elapsed();
    let reads = counted.reads.load(Ordering::SeqCst) - reads_before;
    let batches = handed.seq - first.seq;
    assert_eq!(
        handed.at, released.tail.end,
        "read up to where it was let go"
    );
    let again_at_hand_over = said.count("read again from its newest checkpoint") - again_in_rounds;
    let granted_again = said
        .0
        .lock()
        .expect("the lines")
        .iter()
        .filter(|line| line.contains("read again for which segment"))
        .filter_map(|line| {
            let at = line.find("\"granted_again\": \"")? + "\"granted_again\": \"".len();
            line[at..].split('"').next()?.parse::<usize>().ok()
        })
        .sum();
    switched(&place, "v-0", "worker-0", "worker-1");
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    model.check(&taken);
    UnderWrites {
        given_back,
        again_in_rounds,
        again_at_hand_over,
        hand_over,
        granted_again,
        batches,
        reads,
    }
}

/// A move's rounds following a volume under steady overwrites, its writer
/// giving back the log behind its checkpoints: the follower finds segments
/// it had not read given back, and reads the log again from the newest
/// checkpoint, at every round and at the hand-over, inside the switch.
#[test]
fn a_follower_under_steady_writes_reads_again_from_the_checkpoint_when_nothing_keeps_its_log() {
    let plain = follow_under_writes(false, false);
    eprintln!("hand-over read, nothing kept: {:?}", plain.hand_over);
    assert!(plain.given_back > 0, "{plain:?}");
    assert!(plain.again_in_rounds > 0, "{plain:?}");
}

/// The same with the writer told after each round how far the follower read
/// (as the worker moving the volume tells its storage server): it keeps the
/// log from there, and no follow reads again from the checkpoint, the
/// hand-over's neither; the disk's bytes are exact after the take-over.
/// This needs the follower to read again which segment a place is when one
/// it lacks may be a place it knows: kept or not, a place given back is
/// granted to the layer again for a later segment between two follows.
#[test]
fn a_follower_whose_log_its_writer_keeps_never_reads_again_from_the_checkpoint() {
    let kept = follow_under_writes(true, false);
    eprintln!("hand-over read, the log kept: {:?}", kept.hand_over);
    assert!(
        kept.given_back > 0,
        "the log before the follower is still given back: {kept:?}"
    );
    assert_eq!(kept.again_in_rounds, 0, "{kept:?}");
    assert_eq!(kept.again_at_hand_over, 0, "{kept:?}");
    assert!(
        kept.granted_again > 0,
        "the follower found places granted again to the layer, and read them for their segment: {kept:?}"
    );
}

/// A follower reading ahead a log of small batches, its log given back
/// under it, reads again from the newest checkpoint and on from there as one
/// reading each batch alone does: nothing it read ahead of the places it
/// knew before is read after; the disk's bytes are exact after the
/// take-over.
#[test]
fn a_follower_reading_ahead_reads_again_from_the_checkpoint_when_its_log_is_given_back() {
    let plain = follow_under_writes(false, true);
    eprintln!("read ahead, nothing kept: {plain:?}");
    assert!(plain.given_back > 0, "{plain:?}");
    assert!(plain.again_in_rounds > 0, "{plain:?}");
    assert!(
        plain.reads * 4 <= plain.batches,
        "the batches were read ahead: {plain:?}"
    );
}

/// A follower reading ahead a log of small batches whose writer keeps it
/// finds places granted again to the layer for a later segment, and reads
/// them for their segment: nothing it read ahead under the earlier segment
/// is read as the later one; it never reads again from the checkpoint, and
/// the disk's bytes are exact after the take-over.
#[test]
fn a_follower_reading_ahead_reads_places_granted_again_for_their_segment() {
    let kept = follow_under_writes(true, true);
    eprintln!("read ahead, the log kept: {kept:?}");
    assert!(
        kept.granted_again > 0,
        "the follower found places granted again: {kept:?}"
    );
    assert_eq!(kept.again_in_rounds, 0, "{kept:?}");
    assert_eq!(kept.again_at_hand_over, 0, "{kept:?}");
    assert!(
        kept.reads * 4 <= kept.batches,
        "the batches were read ahead: {kept:?}"
    );
}

/// A follow bounded in the middle of a batch does not take it, though the
/// read ahead stops at the bound inside it: the batch is unpushed as far as
/// the follower knows. The next follow, bounded past it, takes it whole, and
/// the disk's bytes are exact after the take-over.
#[test]
fn a_batch_cut_by_a_follows_bound_is_taken_whole_at_the_next() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 7, 50);
    disk.flush().expect("a flush");
    settle(&source);
    let destination = place.worker("worker-1");
    let before = pushed(&place, "v-0");
    let first = destination.follow(&volume, Some(before)).expect("a follow");
    assert_eq!(first.at, before);
    model.write(&disk, 0, &pattern(99, MIB as usize));
    disk.flush().expect("a flush");
    settle(&source);
    let after = pushed(&place, "v-0");
    let cut = (before + (after - before) / 2) / 4096 * 4096;
    assert!(before + 4096 < cut && cut < after, "{before} {cut} {after}");
    let short = destination.follow(&volume, Some(cut)).expect("a follow");
    assert!(
        short.at < cut,
        "the batch the bound cuts is not taken: at {} of {cut}",
        short.at
    );
    assert!(short.at >= before, "{short:?}");
    let whole = destination.follow(&volume, Some(after)).expect("a follow");
    assert_eq!(whole.at, after, "taken whole at the next follow");
    assert!(whole.seq > short.seq, "{short:?} {whole:?}");
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(&place, "v-0", "worker-0", "worker-1");
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    model.check(&taken);
}

/// A follower further behind than the writer keeps the log for reads again
/// from the newest checkpoint, as one nothing keeps it for: what is kept is
/// bounded.
#[test]
fn the_log_kept_for_a_follower_is_bounded() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 3, 100);
    disk.flush().expect("a flush");
    assert!(source.keep_log(&volume, &LayerName::from("v-0"), 0));
    assert!(
        !source.keep_log(&volume, &LayerName::from("v-9"), 0),
        "a layer that is not the volume's live one is kept for nothing"
    );
    for _ in 0..40 {
        overwrite(&mut model, &disk, 2, 2 * MIB);
        disk.flush().expect("a flush");
    }
    settle(&source);
    let stats = stats(&source, "v-0");
    assert!(
        !stats.given_back.is_empty(),
        "a follower more than KEPT_FOR_FOLLOWER_MOST segments behind keeps nothing: {:?}",
        stats.given_back
    );
}

/// Places of a volume's log given back while it is followed and granted to
/// ANOTHER layer between two follows (the writer's second volume) are never
/// read as the followed layer's: the follower reads the log on, and the
/// followed disk's bytes are exact after the take-over.
#[test]
fn a_place_granted_to_another_layer_between_two_follows_is_never_read_as_the_followed_layers() {
    let place = Place::new(128 * MIB, 4 * MIB, 2 * MIB);
    let (volume, other) = (VolumeName::from("v"), VolumeName::from("w"));
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    place
        .record
        .put("w", SIZE, &[], Some("w-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let mut others = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let second = source.warm(&other).expect("warm the other");
    scribble(&mut model, &disk, 4, 100);
    disk.flush().expect("a flush");
    let destination = place.worker("worker-1");
    destination
        .follow(&volume, Some(pushed(&place, "v-0")))
        .expect("a follow");
    let mut were_v: BTreeSet<(PoolName, u64)> =
        held_by(&place, "worker-0", "v-0").into_iter().collect();
    let mut taken_by_w = false;
    for round in 0..12 {
        overwrite(&mut model, &disk, 2, 2 * MIB);
        disk.flush().expect("a flush");
        settle(&source);
        were_v.extend(held_by(&place, "worker-0", "v-0"));
        // The writer gives back what its newest checkpoint no longer needs
        // as its push idles: the other volume writes once it has.
        thread::sleep(Duration::from_millis(1200));
        scribble(&mut others, &second, 100 + round, 200);
        second.flush().expect("a flush of the other");
        settle(&source);
        taken_by_w |= held_by(&place, "worker-0", "w-0")
            .iter()
            .any(|held| were_v.contains(held));
        destination
            .follow(&volume, Some(pushed(&place, "v-0")))
            .expect("a round follow");
        were_v.extend(held_by(&place, "worker-0", "v-0"));
    }
    assert!(
        taken_by_w,
        "a place the followed layer held was granted to the other layer meanwhile: v held {were_v:?}, w holds {:?}",
        held_by(&place, "worker-0", "w-0")
    );
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    let handed = destination
        .follow(&volume, Some(released.tail.end))
        .expect("the hand-over follow");
    assert_eq!(handed.at, released.tail.end);
    switched(&place, "v-0", "worker-0", "worker-1");
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    model.check(&taken);
    others.check(&second);
}

/// What is kept for a follower lapses when it is not told again (a move
/// ended or called off): the kept segments are given back, and count toward
/// the log's bound again. The follower stays within what is kept for one all
/// along, so only the lapse gives them back: nothing from where it read is
/// given back while the keep holds (segments before it may be), and the same
/// writes after it lapses give them back.
#[test]
fn the_log_kept_for_a_follower_is_given_back_once_the_keep_lapses() {
    const SEGMENT: u64 = 4 * MIB;
    // Long enough for a bucket's latency to make a segment one that would be
    // given back, were it not kept, before the keep lapses.
    const KEPT: Duration = Duration::from_secs(10);
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 5, 100);
    disk.flush().expect("a flush");
    settle(&source);
    // The log grows here by the test's own writes alone: the cleaner, whose
    // copies follow the host's pace and not the test's, is held. Writing
    // over the same bytes leaves whole segments dead, given back (or kept
    // for the follower) with no cleaning.
    source.hold_cleaning(true);
    let from = pushed(&place, "v-0");
    let within = |at: u64| {
        at.saturating_sub(from) / SEGMENT
            < u64::from(virtax_storage::engine::KEPT_FOR_FOLLOWER_MOST)
    };
    // A write of 2 MiB may carry the log's end further than its own bytes:
    // one that does not fit what is left of its segment begins the next,
    // behind a header. A round of two such writes moves the end by less than
    // three segments, so the test writes on only while three more stay
    // within.
    const MARGIN: u64 = 3 * SEGMENT;
    let kept_at = Instant::now();
    assert!(source.keep_log_for(&volume, &LayerName::from("v-0"), from, KEPT));
    let kept_for_it = |stats: &virtax_storage::engine::LogStats| {
        stats
            .given_back
            .range(u32::try_from(from / SEGMENT).unwrap()..)
            .count()
    };
    // Written over until a segment is held for the follower alone: how many
    // writes that takes is the pool's pace, not what is told here.
    let mut kept = stats(&source, "v-0");
    for _ in 0..8 {
        overwrite(&mut model, &disk, 2, 2 * MIB);
        disk.flush().expect("a flush");
        settle(&source);
        kept = stats(&source, "v-0");
        if kept.kept_for_follower > 0
            || !within(pushed(&place, "v-0") + MARGIN)
            || kept_at.elapsed() > KEPT / 2
        {
            break;
        }
    }
    assert!(
        kept_at.elapsed() < KEPT,
        "the writes while the keep holds took {:?}: too slow to tell the lapse apart",
        kept_at.elapsed()
    );
    assert!(
        within(pushed(&place, "v-0")),
        "the follower is within what is kept for one: {kept:?}"
    );
    assert!(
        kept.kept_for_follower > 0,
        "segments are kept for the follower: {kept:?}"
    );
    assert_eq!(
        kept_for_it(&kept),
        0,
        "nothing from where the follower read is given back while the keep holds: {kept:?}"
    );
    thread::sleep(KEPT.saturating_sub(kept_at.elapsed()) + Duration::from_millis(100));
    // After the lapse, a write of a block now and then makes the push look
    // again and give back what is no longer kept, the log hardly growing: a
    // block moves the end by itself, or into the next segment, so one
    // segment more within is margin enough.
    let lapsed = tokio_free_until(Duration::from_secs(20), || {
        if within(pushed(&place, "v-0") + SEGMENT) {
            overwrite(&mut model, &disk, 1, 4096);
            disk.flush().expect("a flush");
        }
        settle(&source);
        let now = stats(&source, "v-0");
        (now.kept_for_follower == 0 && kept_for_it(&now) > 0).then_some(now)
    });
    assert!(
        lapsed.is_some(),
        "the lapsed keep's segments are given back and nothing is kept: {:?}",
        stats(&source, "v-0")
    );
    let (pushed, now) = (pushed(&place, "v-0"), stats(&source, "v-0"));
    assert!(
        within(pushed),
        "given back with the follower still within what is kept for one: read from {from}, pushed {pushed}, {now:?}"
    );
    model.check(&disk);
}

/// Retries `step` until it answers, for at most `within`.
fn tokio_free_until<T>(within: Duration, mut step: impl FnMut() -> Option<T>) -> Option<T> {
    let since = Instant::now();
    while since.elapsed() < within {
        if let Some(done) = step() {
            return Some(done);
        }
        thread::sleep(Duration::from_millis(50));
    }
    None
}

/// A short pool gives back the log kept for a follower first: the guest's
/// writes are never held up by it. The pool is kept at the worker's reserve
/// by another layer that takes every free segment above it, so it is short
/// for as long as the test needs; then room comes back from outside, and
/// the writes end, the disk's bytes exact.
#[test]
fn a_short_pool_gives_the_log_kept_for_a_follower_back_before_writes_wait() {
    let place = Place::new(128 * MIB, 4 * MIB, 2 * MIB);
    place.record.state.lock().expect("record").kept = 4;
    let volume = VolumeName::from("v");
    let live = LayerName::from("v-0");
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(8 * MIB);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let _watch = watch(
        "the kept log at a short pool",
        Duration::from_secs(200),
        &place,
        &[(&source, "v-0")],
    );
    scribble(&mut model, &disk, 6, 50);
    disk.flush().expect("a flush");
    settle(&source);
    for _ in 0..12 {
        // A follower some segments behind, within what is kept for one.
        let from = pushed(&place, "v-0").saturating_sub(7 * 4 * MIB);
        assert!(source.keep_log_for(&volume, &live, from, Duration::from_secs(600)));
        overwrite(&mut model, &disk, 1, 2 * MIB);
        disk.flush().expect("a flush");
    }
    settle(&source);
    let from = pushed(&place, "v-0");
    assert!(source.keep_log_for(&volume, &live, from, Duration::from_secs(600)));
    // Another layer takes every free segment above the reserve, again and
    // again: what this layer gives back does not lift the pool out of short.
    let other = AnyLayer::Disk(LayerName::from("other-0"));
    let fill = || {
        let mut state = place.record.state.lock().expect("record");
        let mut free = state.free();
        let kept = state.kept;
        for segment in &mut state.segments {
            if free <= kept {
                break;
            }
            if segment.usage == Use::Free {
                segment.usage = Use::Held {
                    by: NodeName::from("worker-9"),
                    layer: other.clone(),
                };
                free -= 1;
            }
        }
    };
    fill();
    let writing = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            for _ in 0..6 {
                overwrite(&mut model, &disk, 1, 2 * MIB);
                disk.flush().expect("a flush");
            }
            model
        })
    };
    let since = Instant::now();
    while stats(&source, "v-0").kept_given_back_for_room == 0 && !writing.is_finished() {
        assert!(
            since.elapsed() < Duration::from_secs(120),
            "the pool ran short: {:?}",
            stats(&source, "v-0")
        );
        fill();
        thread::sleep(Duration::from_millis(10));
    }
    let now = stats(&source, "v-0");
    assert!(
        now.kept_given_back_for_room > 0,
        "the pool ran short, and the log kept for the follower was given back: {now:?}"
    );
    {
        let mut state = place.record.state.lock().expect("record");
        for segment in &mut state.segments {
            if segment.layer() == Some(&other) {
                segment.usage = Use::Free;
            }
        }
    }
    let model = writing.join().expect("the writes once room came");
    settle(&source);
    let now = stats(&source, "v-0");
    assert!(
        now.escapes == 0,
        "no write waited the longest a write waits: {now:?}"
    );
    model.check(&disk);
}

/// A pool that counts the reads made of it.
struct ReadsCounted {
    pool: Arc<dyn PoolIo>,
    reads: AtomicU64,
}

impl Through for ReadsCounted {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn held_by(&self, holds: virtax_storage::bucket::Holds) {
        self.pool.held_by(holds);
    }
    fn size(&self) -> u64 {
        self.pool.size()
    }

    fn refresh(&self) -> Result<u64, PoolFailure> {
        self.pool.refresh()
    }

    fn block(&self) -> u32 {
        self.pool.block()
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.pool.read(at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.pool.write(at, data)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        self.pool.write_zeroes(at, len)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        self.pool.flush()
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.pool.read_then(at, len, done);
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        self.pool.write_then(at, data, done);
    }

    fn writes_in_flight(&self) -> u64 {
        self.pool.writes_in_flight()
    }

    fn reads_given_back_empty(&self) -> bool {
        self.pool.reads_given_back_empty()
    }

    fn fresh(&self, at: u64, len: u64) {
        self.pool.fresh(at, len);
    }

    fn unwritten(&self, at: u64, len: u64) {
        self.pool.unwritten(at, len);
    }

    fn shaped(&self, at: u64, len: u64, shape: virtax_storage::bucket::Shape) {
        self.pool.shaped(at, len, shape);
    }

    fn checkpoints_apart(&self) -> Option<std::time::Duration> {
        self.pool.checkpoints_apart()
    }

    fn give_back(
        &self,
        at: u64,
        len: u64,
    ) -> Result<virtax_storage::engine::LetGo, virtax_storage::engine::PoolFailure> {
        self.pool.give_back(at, len)
    }

    fn forget(&self, at: u64, len: u64) {
        self.pool.forget(at, len);
    }
}

through!(ReadsCounted);

/// A follower reads a log of many small batches, as a database that flushes
/// each commit writes, in a few large reads of the pool, not each batch with
/// reads of its own: a pool that answers each read only after a while would
/// leave it behind a writer at a fraction of the pool's speed. It reads the
/// disk exactly all the same.
#[test]
fn a_follower_reads_a_log_of_small_batches_in_a_few_large_reads() {
    const BATCHES: u64 = 600;
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let counted = Arc::new(ReadsCounted {
        pool: place.base(),
        reads: AtomicU64::new(0),
    });
    let destination = place.worker_on("worker-1", Arc::clone(&counted) as Arc<dyn PoolIo>);
    destination.follow(&volume, None).expect("a follow");
    let seq_before = destination
        .follow(&volume, Some(pushed(&place, "v-0")))
        .expect("a follow on")
        .seq;
    for commit in 0..BATCHES {
        model.write(
            &disk,
            (commit * 37 % (SIZE / 4096)) * 4096,
            &pattern(commit + 1, 4096),
        );
        disk.flush().expect("a flush");
    }
    settle(&source);
    let through = pushed(&place, "v-0");
    let reads_before = counted.reads.load(Ordering::SeqCst);
    let followed = destination
        .follow(&volume, Some(through))
        .expect("a follow on");
    let reads = counted.reads.load(Ordering::SeqCst) - reads_before;
    let batches = followed.seq - seq_before;
    println!("virtax-try: a follower read {batches} batches in {reads} reads of the pool");
    assert_eq!(followed.at, through, "read up to where the pool has it");
    assert!(
        batches >= BATCHES / 2,
        "the writes went into many batches: {batches}"
    );
    assert!(
        reads * 20 <= batches,
        "{batches} batches read in {reads} reads of the pool"
    );
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(&place, "v-0", "worker-0", "worker-1");
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    model.check(&taken);
}

/// A pool that keeps the length of each read.
struct Counted {
    pool: Arc<dyn PoolIo>,
    reads: Mutex<Vec<usize>>,
}

impl Counted {
    fn taken(&self) -> Vec<usize> {
        std::mem::take(&mut *self.reads.lock().expect("reads"))
    }

    fn count(&self, len: usize) {
        self.reads.lock().expect("reads").push(len);
    }
}

impl Through for Counted {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn held_by(&self, holds: virtax_storage::bucket::Holds) {
        self.pool.held_by(holds);
    }
    fn size(&self) -> u64 {
        self.pool.size()
    }
    fn refresh(&self) -> Result<u64, PoolFailure> {
        self.pool.refresh()
    }
    fn block(&self) -> u32 {
        self.pool.block()
    }
    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.count(into.len());
        self.pool.read(at, into)
    }
    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.pool.write(at, data)
    }
    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        self.pool.write_zeroes(at, len)
    }
    fn flush(&self) -> Result<(), PoolFailure> {
        self.pool.flush()
    }
    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.count(len);
        self.pool.read_then(at, len, done);
    }
    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        self.pool.write_then(at, data, done);
    }

    fn writes_in_flight(&self) -> u64 {
        self.pool.writes_in_flight()
    }

    fn reads_given_back_empty(&self) -> bool {
        self.pool.reads_given_back_empty()
    }

    fn fresh(&self, at: u64, len: u64) {
        self.pool.fresh(at, len);
    }

    fn unwritten(&self, at: u64, len: u64) {
        self.pool.unwritten(at, len);
    }

    fn shaped(&self, at: u64, len: u64, shape: virtax_storage::bucket::Shape) {
        self.pool.shaped(at, len, shape);
    }

    fn checkpoints_apart(&self) -> Option<std::time::Duration> {
        self.pool.checkpoints_apart()
    }

    fn give_back(
        &self,
        at: u64,
        len: u64,
    ) -> Result<virtax_storage::engine::LetGo, virtax_storage::engine::PoolFailure> {
        self.pool.give_back(at, len)
    }

    fn forget(&self, at: u64, len: u64) {
        self.pool.forget(at, len);
    }
}

through!(Counted);

/// A disk written on worker-0, whose reads there are counted, moved to
/// worker-1, which writes nothing: worker-0 gave it up, and worker-1 writes
/// it on from the next segment.
struct MovedOnce {
    place: Place,
    counted: Arc<Counted>,
    first: Arc<Engine>,
    second: Arc<Engine>,
    left: Tail,
    since: usize,
}

fn moved_once() -> MovedOnce {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let counted = Arc::new(Counted {
        pool: place.base(),
        reads: Mutex::new(Vec::new()),
    });
    let first = place.worker_on("worker-0", Arc::clone(&counted) as Arc<dyn PoolIo>);
    let mut model = Model::new(SIZE);
    let disk = first.warm(&volume).expect("warm");
    for at in 0..8u64 {
        model.write(&disk, at * MIB, &pattern(at + 1, 64 << 10));
        disk.flush().expect("a flush");
    }
    settle(&first);
    let second = place.worker("worker-1");
    second
        .follow(&volume, Some(pushed(&place, "v-0")))
        .expect("a follow");
    let released = first
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    second
        .follow(&volume, Some(released.tail.end))
        .expect("the release's follow");
    switched(&place, "v-0", "worker-0", "worker-1");
    let since = place.record.state.lock().expect("record").told.len();
    let taken = second
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    model.check(&taken);
    first.give_up_volume(&volume).expect("given up");
    counted.taken();
    MovedOnce {
        place,
        counted,
        first,
        second,
        left: released.tail,
        since,
    }
}

/// A worker that takes a live layer over tells, before it writes anything,
/// how far the pool has the log: where it writes it on from. A move's rounds
/// follow up to what it tells, so the next move's follower reads up to there
/// before the machine is held, and the release's follow reads nothing.
#[test]
fn a_take_over_tells_where_the_writer_is_so_the_next_release_reads_nothing() {
    let moved = moved_once();
    let volume = VolumeName::from("v");
    let log = stats(&moved.second, "v-0");
    assert!(
        log.end > moved.left.end,
        "the taking worker writes on from the next segment"
    );
    assert_eq!(
        told_of(&moved.place, "worker-1", "v-0", moved.since),
        [Told::Pushed {
            layer: LayerName::from("v-0"),
            through: log.pushed,
            end: log.end,
        }],
        "it tells where the pool has the log, and its end"
    );
    assert_eq!(pushed(&moved.place, "v-0"), log.pushed);
    moved
        .first
        .follow(&volume, Some(pushed(&moved.place, "v-0")))
        .expect("the rounds' follow");
    moved.counted.taken();
    let released = moved
        .second
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    assert_eq!(released.tail.end, log.end);
    let followed = moved
        .first
        .follow(&volume, Some(released.tail.end))
        .expect("the release's follow");
    assert_eq!(followed.at, released.tail.end);
    assert_eq!(
        moved.counted.taken(),
        Vec::<usize>::new(),
        "the release's follow reads nothing"
    );
}

/// A follower that has read a segment's batches and follows into the next
/// segment reads one block where the batches end, not on ahead through the
/// rest of the segment; the batches themselves are read ahead.
#[test]
fn a_follow_into_the_next_segment_reads_one_block_where_the_batches_end() {
    let moved = moved_once();
    let volume = VolumeName::from("v");
    moved
        .first
        .follow(&volume, Some(moved.left.end))
        .expect("a follow up to where the first writer stopped");
    let batches = moved.counted.taken();
    assert!(
        batches.iter().any(|len| *len > 64 << 10),
        "the batches are read ahead: {batches:?}"
    );
    let end = stats(&moved.second, "v-0").end;
    let followed = moved
        .first
        .follow(&volume, Some(end))
        .expect("a follow into the next segment");
    assert_eq!(followed.at, end);
    assert_eq!(
        moved.counted.taken(),
        [4096],
        "one block where the batches end"
    );
}

/// A place granted to a live layer whose writer never wrote its header (it
/// stopped between the grant and the header), on a pool that keeps a place's
/// bytes until it is written again (the file, NVMe), while the follower's
/// view lacks the segments the log went on into: the follower takes the
/// place for one not written, as before, reads again from the newest
/// checkpoint with the places the writer left, and the volume is taken over
/// whole. It never waits on such a place for its header.
#[test]
fn a_place_granted_and_never_written_holds_no_take_over_on_a_pool_that_keeps_bytes() {
    let place = Place::small();
    if !place.on_the_file() {
        return;
    }
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let destination = place.worker("worker-1");
    destination.follow(&volume, None).expect("a follow");
    scribble(&mut model, &disk, 9, 150);
    disk.flush().expect("a flush");
    destination
        .follow(&volume, Some(pushed(&place, "v-0")))
        .expect("a follow on");
    let before = contents(&place, &held_by(&place, "worker-0", "v-0"));
    for round in 0..12u64 {
        model.write(
            &disk,
            round * 2 * MIB,
            &pattern(20 + round, (2 * MIB) as usize),
        );
    }
    disk.flush().expect("a flush");
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    let written: Vec<(PoolName, u64)> = contents(&place, &released.held)
        .into_iter()
        .filter(|now| !before.contains(now))
        .map(|(on, at, _)| (on, at))
        .collect();
    assert!(!written.is_empty(), "the writer wrote places since");
    let withheld: Vec<_> = {
        let mut state = place.record.state.lock().expect("record");
        let (withheld, kept): (Vec<_>, Vec<_>) = state
            .segments
            .drain(..)
            .partition(|segment| written.contains(&(segment.on.clone(), segment.at)));
        state.segments = kept;
        withheld
    };
    // Granted to the layer, its header never written.
    let _ = held_stray(&place, "worker-0", "v-0");
    let followed = destination
        .follow(&volume, Some(released.tail.end))
        .expect("a follow that knows only its view");
    place
        .record
        .state
        .lock()
        .expect("record")
        .segments
        .extend(withheld);
    switched(&place, "v-0", "worker-0", "worker-1");
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .unwrap_or_else(|error| panic!("a take over after {followed:?}: {error}"));
    model.check(&taken);
}

/// A volume moved away, written by the worker it went to, and moved back to
/// the same worker, whose engine (and pool) went on meanwhile: that worker
/// writes its tail again from what the pool holds now, not from a copy it
/// kept, so it is not fenced and the disk holds the other worker's writes
/// with its own.
#[test]
fn a_volume_moved_away_and_back_is_written_on_what_the_other_worker_wrote() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    let mut model = Model::new(SIZE);
    let disk = first.warm(&volume).expect("warm");
    for at in 0..4u64 {
        model.write(&disk, at * MIB, &pattern(at + 1, 64 << 10));
        disk.flush().expect("a flush");
    }
    settle(&first);
    drop(disk);
    let second = place.worker("worker-1");
    second
        .follow(&volume, Some(pushed(&place, "v-0")))
        .expect("a follow");
    let away = first
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    super::sent::moved("worker-0", "released");
    second
        .follow(&volume, Some(away.tail.end))
        .expect("the release's follow");
    switched(&place, "v-0", "worker-0", "worker-1");
    let there = second
        .take_over(&volume, &away.tail, false)
        .expect("a take over there");
    first.give_up_volume(&volume).expect("given up");
    super::sent::moved("worker-0", "gave up");
    for at in 4..8u64 {
        model.write(&there, at * MIB, &pattern(at + 11, 64 << 10));
        there.flush().expect("a flush there");
    }
    settle(&second);
    drop(there);
    first
        .follow(&volume, Some(pushed(&place, "v-0")))
        .expect("a follow back");
    let back = second
        .release(&volume, Duration::from_secs(30))
        .expect("a release back");
    super::sent::moved("worker-1", "released");
    first
        .follow(&volume, Some(back.tail.end))
        .expect("the release's follow back");
    switched(&place, "v-0", "worker-1", "worker-0");
    let here = first
        .take_over(&volume, &back.tail, false)
        .expect("a take over back here");
    second.give_up_volume(&volume).expect("given up there");
    super::sent::moved("worker-1", "gave up");
    for at in 8..12u64 {
        model.write(&here, at * MIB, &pattern(at + 21, 64 << 10));
        here.flush().expect("a flush here, not fenced");
    }
    settle(&first);
    model.check(&here);
    let third = place.worker("worker-2");
    first
        .release(&volume, Duration::from_secs(30))
        .map(|released| {
            if let Err(error) = third.follow(&volume, Some(released.tail.end)) {
                super::proof_print(&place);
                panic!("a third follow: {error:?}");
            }
            switched(&place, "v-0", "worker-0", "worker-2");
            model.check(
                &third
                    .take_over(&volume, &released.tail, false)
                    .expect("a third take over"),
            );
        })
        .expect("a third release");
}

/// A file pool whose next checkpoint header, once armed, is held until let
/// go: the place is granted to the layer, and reads as nothing meanwhile.
struct CheckpointHeaderHeld {
    pool: Arc<dyn PoolIo>,
    armed: AtomicBool,
    holding: Mutex<bool>,
    let_go: std::sync::Condvar,
}

impl CheckpointHeaderHeld {
    fn new(pool: Arc<dyn PoolIo>) -> Self {
        Self {
            pool,
            armed: AtomicBool::new(false),
            holding: Mutex::new(false),
            let_go: std::sync::Condvar::new(),
        }
    }

    fn holds(&self) -> bool {
        *self.holding.lock().expect("holding")
    }

    fn release(&self) {
        *self.holding.lock().expect("holding") = false;
        self.let_go.notify_all();
    }
}

impl Through for CheckpointHeaderHeld {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn held_by(&self, holds: virtax_storage::bucket::Holds) {
        self.pool.held_by(holds);
    }
    fn size(&self) -> u64 {
        self.pool.size()
    }
    fn refresh(&self) -> Result<u64, PoolFailure> {
        self.pool.refresh()
    }
    fn block(&self) -> u32 {
        self.pool.block()
    }
    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.pool.read(at, into)
    }
    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        let checkpoint_header = data.len() > 6 && &data[..4] == b"VXSG" && data[6] == 5;
        if checkpoint_header && self.armed.swap(false, Ordering::SeqCst) {
            let mut holding = self.holding.lock().expect("holding");
            *holding = true;
            while *holding {
                holding = self.let_go.wait(holding).expect("holding");
            }
        }
        self.pool.write(at, data)
    }
    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        self.pool.write_zeroes(at, len)
    }
    fn flush(&self) -> Result<(), PoolFailure> {
        self.pool.flush()
    }
    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.pool.read_then(at, len, done);
    }
    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        self.pool.write_then(at, data, done);
    }
}

through!(CheckpointHeaderHeld);

/// A place granted to a live layer for a checkpoint slot is read by the
/// worker following it before the slot's header is written there: the
/// follower reads it again once it is, and when the volume passes to it, it
/// carries on in the same slot's place and begins no second one; a third
/// worker opens the layer and reads it as written.
#[test]
fn a_place_read_before_its_header_was_written_is_read_again_and_its_slot_carried_on() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let pool = Arc::new(CheckpointHeaderHeld::new(place.base()));
    let source = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let disk = source.warm(&volume).expect("warm");
    let destination = place.worker("worker-1");
    destination.follow(&volume, None).expect("a follow");
    pool.armed.store(true, Ordering::SeqCst);
    // Written a MiB at a time until the slot's header is held, and no more:
    // the follower is then as far as what is pushed.
    let writing = {
        let (disk, pool) = (Arc::clone(&disk), Arc::clone(&pool));
        thread::spawn(move || {
            let mut round = 0u64;
            while !pool.holds() && round < 400 {
                model.write(
                    &disk,
                    (round % 8) * MIB,
                    &pattern(300 + round, MIB as usize),
                );
                disk.flush().expect("a flush");
                round += 1;
            }
            model
        })
    };
    let since = Instant::now();
    while !pool.holds() {
        assert!(
            since.elapsed() < Duration::from_secs(60),
            "a checkpoint slot is granted and its header written"
        );
        thread::sleep(Duration::from_millis(5));
    }
    // The follower's read of the layer's places while the slot's header is
    // not written, its last before the take-over: the place reads as
    // nothing.
    destination
        .follow(&volume, Some(stats(&source, "v-0").pushed))
        .expect("a follow while the header is held");
    pool.release();
    let mut model = writing.join().expect("the writes");
    settle(&source);
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(&place, "v-0", "worker-0", "worker-1");
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    source.give_up_volume(&volume).expect("given up");
    // Written on until it has written checkpoints in both slots.
    let first = stats(&destination, "v-0").checkpoint;
    let mut written = BTreeSet::new();
    for round in 0..40u64 {
        scribble(&mut model, &taken, 500 + round, 150);
        overwrite(&mut model, &taken, 4, MIB);
        taken.flush().expect("a flush");
        settle(&destination);
        let now = stats(&destination, "v-0").checkpoint;
        if now != first {
            written.insert(now);
        }
        if written.len() >= 3 {
            break;
        }
    }
    assert!(
        written.len() >= 3,
        "it wrote checkpoints in both slots: {written:?}"
    );
    assert!(
        stats(&destination, "v-0").checkpoint > released.tail.end,
        "the worker it passed to wrote a checkpoint of its own"
    );
    model.check(&taken);
    let _ = destination.stop();
    let _ = source.stop();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-2"));
    let third = place.worker("worker-2");
    model.check(
        &third
            .warm(&volume)
            .expect("one place for each checkpoint slot"),
    );
}

/// A pool volume that counts reads of a segment's first block, a header, once
/// asked to.
struct HeadersCounted {
    pool: Arc<dyn PoolIo>,
    segment: u64,
    counting: AtomicBool,
    read: Mutex<BTreeSet<u64>>,
}

impl Through for HeadersCounted {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn held_by(&self, holds: virtax_storage::bucket::Holds) {
        self.pool.held_by(holds);
    }
    fn size(&self) -> u64 {
        self.pool.size()
    }
    fn refresh(&self) -> Result<u64, PoolFailure> {
        self.pool.refresh()
    }
    fn block(&self) -> u32 {
        self.pool.block()
    }
    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.pool.read(at, into)
    }
    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.pool.write(at, data)
    }
    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        self.pool.write_zeroes(at, len)
    }
    fn flush(&self) -> Result<(), PoolFailure> {
        self.pool.flush()
    }
    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        if self.counting.load(Ordering::SeqCst) && at.is_multiple_of(self.segment) && len == 4096 {
            self.read.lock().expect("read").insert(at);
        }
        self.pool.read_then(at, len, done);
    }
    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        self.pool.write_then(at, data, done);
    }
}

through!(HeadersCounted);

/// A worker that takes a volume over trusts nothing it read of the live
/// layer while another worker wrote it: the take-over reads the header of
/// every place the layer holds again, so that a place granted again since,
/// read under its life before's header as a segment of the log or another
/// checkpoint slot, is taken as it is now.
#[test]
fn a_take_over_reads_every_place_of_the_live_layer_again() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let counted = Arc::new(HeadersCounted {
        pool: place.base(),
        segment: place.segment,
        counting: AtomicBool::new(false),
        read: Mutex::new(BTreeSet::new()),
    });
    let destination = place.worker_on("worker-1", Arc::clone(&counted) as Arc<dyn PoolIo>);
    destination.follow(&volume, None).expect("a follow");
    for round in 0..4u64 {
        scribble(&mut model, &disk, 700 + round, 150);
        overwrite(&mut model, &disk, 4, MIB);
        disk.flush().expect("a flush");
        destination
            .follow(&volume, Some(pushed(&place, "v-0")))
            .expect("a follow on");
    }
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(&place, "v-0", "worker-0", "worker-1");
    let held: BTreeSet<u64> = held_by(&place, "worker-1", "v-0")
        .into_iter()
        .map(|(_, at)| at)
        .collect();
    counted.counting.store(true, Ordering::SeqCst);
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    counted.counting.store(false, Ordering::SeqCst);
    let read = counted.read.lock().expect("read").clone();
    assert!(
        held.is_subset(&read),
        "every place of the layer read again: held {held:?}, read {read:?}"
    );
    model.check(&taken);
    source.give_up_volume(&volume).expect("given up");
    let _ = destination.stop();
    let _ = source.stop();
}

/// A live layer left with two places for its checkpoint slot's first
/// segment (the newer checkpoint in the second) passes to the worker that
/// follows it: that worker, its writer from the take-over, settles the slot
/// from the newer, gives the other place back once it carries the layer on,
/// and a third worker opens it as written.
#[test]
fn a_take_over_settles_a_checkpoint_slot_with_two_places_from_the_newer() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(8 * MIB);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let destination = place.worker("worker-1");
    written_through_checkpoints(&source, &mut model, &disk, 2, 10);
    destination
        .follow(&volume, Some(pushed(&place, "v-0")))
        .expect("a follow");
    let (had, second) = source
        .checkpoint_slot_twice(&volume, virtax_storage::engine::Twice::Newer)
        .expect("a second place");
    written_through_checkpoints(&source, &mut model, &disk, 1, 40);
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(&place, "v-0", "worker-0", "worker-1");
    let told = place.record.told().len();
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over settles the slot");
    model.check(&taken);
    let given = given_back_since(&place, told);
    assert!(
        given.contains(&had),
        "the older checkpoint's place is given back: {given:?}"
    );
    assert!(
        !given.contains(&second),
        "the newer checkpoint's place is kept: {given:?}"
    );
    source.give_up_volume(&volume).expect("given up");
    settle(&destination);
    let _ = destination.stop();
    let _ = source.stop();
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-2"));
    let third = place.worker("worker-2");
    model.check(&third.warm(&volume).expect("opened elsewhere"));
    let _ = third.stop();
}

/// No two segments of `engine`'s log of v-0 name one place: a place is one
/// segment's at a time.
fn one_segment_a_place(engine: &Engine, when: &str) {
    let places = engine.log_places(&LayerName::from("v-0"));
    let mut seen: std::collections::BTreeMap<(PoolName, u64), u32> =
        std::collections::BTreeMap::new();
    for (ordinal, on, at) in &places {
        if let Some(other) = seen.insert((on.clone(), *at), *ordinal) {
            panic!(
                "{when}: segments {other} and {ordinal} of the log both name {on}@{at}: {places:?}"
            );
        }
    }
}

/// A pool that remembers the segments it was asked to read, in order.
struct LastRead {
    pool: Arc<dyn PoolIo>,
    segment: u64,
    read: Mutex<Vec<u64>>,
}

impl LastRead {
    fn seen(&self, at: u64) {
        self.read.lock().expect("read").push(at - at % self.segment);
    }
}

impl Through for LastRead {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn held_by(&self, holds: virtax_storage::bucket::Holds) {
        self.pool.held_by(holds);
    }

    fn size(&self) -> u64 {
        self.pool.size()
    }

    fn refresh(&self) -> Result<u64, PoolFailure> {
        self.pool.refresh()
    }

    fn block(&self) -> u32 {
        self.pool.block()
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.seen(at);
        self.pool.read(at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.pool.write(at, data)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        self.pool.write_zeroes(at, len)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        self.pool.flush()
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.seen(at);
        self.pool.read_then(at, len, done);
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        self.pool.write_then(at, data, done);
    }

    fn writes_in_flight(&self) -> u64 {
        self.pool.writes_in_flight()
    }

    fn reads_given_back_empty(&self) -> bool {
        self.pool.reads_given_back_empty()
    }

    fn fresh(&self, at: u64, len: u64) {
        self.pool.fresh(at, len);
    }

    fn unwritten(&self, at: u64, len: u64) {
        self.pool.unwritten(at, len);
    }

    fn shaped(&self, at: u64, len: u64, shape: virtax_storage::bucket::Shape) {
        self.pool.shaped(at, len, shape);
    }

    fn checkpoints_apart(&self) -> Option<std::time::Duration> {
        self.pool.checkpoints_apart()
    }

    fn give_back(
        &self,
        at: u64,
        len: u64,
    ) -> Result<virtax_storage::engine::LetGo, virtax_storage::engine::PoolFailure> {
        self.pool.give_back(at, len)
    }

    fn forget(&self, at: u64, len: u64) {
        self.pool.forget(at, len);
    }
}

through!(LastRead);

/// A segment the writer gives back after its follower's last look, the one
/// the follower read last, is granted again to the layer once the follower
/// has taken it over. The take-over keeps of what it read before only what
/// it reads again, so the old ordinal goes with the old life of the place:
/// when that ordinal is judged dead, nothing is given back for it, and the
/// segment that holds the place now stays the layer's. A third worker that
/// follows the layer and takes it over reads it as written.
#[test]
fn a_segment_given_back_after_the_followers_last_look_is_never_given_back_again_for_another() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    const DISK: u64 = 8 * MIB;
    place
        .record
        .put("v", DISK, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(DISK);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    let read = Arc::new(LastRead {
        pool: place.base(),
        segment: place.segment,
        read: Mutex::new(Vec::new()),
    });
    let destination = place.worker_on("worker-1", Arc::clone(&read) as Arc<dyn PoolIo>);
    let _watch = watch(
        "a segment given back after the follower's last look",
        Duration::from_secs(240),
        &place,
        &[],
    );
    // 1. The follower reads the log as it is.
    model.write(&disk, 0, &pattern(1, DISK as usize));
    disk.flush().expect("a flush");
    assert!(source.settle(Duration::from_secs(60)));
    destination
        .follow(&volume, Some(pushed(&place, "v-0")))
        .expect("a follow");
    let followed = std::mem::take(&mut *read.read.lock().expect("read"));
    assert!(!followed.is_empty(), "the follower read");
    // 2. The writer writes everything over and gives back what no read
    // reaches any more; the follower does not look again. The place given
    // back that the follower read last, a segment of the log near where its
    // replay ends (a checkpoint slot is never given back), is the stale one.
    let told = place.record.told().len();
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut round = 0;
    let stale = loop {
        let given: Vec<u64> = given_back_since(&place, told)
            .into_iter()
            .map(|(_, at)| at)
            .collect();
        if let Some(stale) = followed.iter().rev().find(|at| given.contains(at)) {
            break *stale;
        }
        assert!(
            Instant::now() < deadline,
            "the writer gives back a segment the follower read"
        );
        model.write(&disk, 0, &pattern(2 + round, DISK as usize));
        disk.flush().expect("a flush");
        assert!(source.settle(Duration::from_secs(60)));
        round += 1;
    };
    // 3. The follower takes the layer over.
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(&place, "v-0", "worker-0", "worker-1");
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    one_segment_a_place(&destination, "after the take-over");
    model.check(&taken);
    source.give_up_volume(&volume).expect("given up");
    // 4. The place given back is the lowest free one, which a grant takes
    // first: the new writer's next segment takes it.
    {
        let mut state = place.record.state.lock().expect("record");
        for segment in &mut state.segments {
            if segment.usage == Use::Free && segment.at < stale {
                segment.usage = Use::Held {
                    by: NodeName::from("worker-9"),
                    layer: AnyLayer::Disk(LayerName::from("other-0")),
                };
            }
        }
    }
    for round in 0..4u64 {
        model.write(&taken, 0, &pattern(20 + round, DISK as usize));
        taken.flush().expect("a flush");
        assert!(destination.settle(Duration::from_secs(60)));
    }
    model.check(&taken);
    one_segment_a_place(&destination, "after the new writer wrote on");
    let held = held_by(&place, "worker-1", "v-0");
    for (ordinal, on, at) in destination.log_places(&LayerName::from("v-0")) {
        assert!(
            held.contains(&(on.clone(), at)),
            "segment {ordinal} of the log at {on}@{at} is held for the layer: {held:?}"
        );
    }
    // 5. A third worker follows the layer from the pool and takes it over.
    let third = place.worker("worker-2");
    third
        .follow(&volume, Some(pushed(&place, "v-0")))
        .expect("the layer is followed from the pool");
    let released = destination
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(&place, "v-0", "worker-1", "worker-2");
    let again = third
        .take_over(&volume, &released.tail, false)
        .expect("the layer is taken over from the pool");
    model.check(&again);
    destination.give_up_volume(&volume).expect("given up");
    let _ = third.stop();
    let _ = destination.stop();
    let _ = source.stop();
}

/// v-0 written on worker-0 in distinct MiBs (every segment stays reached)
/// and checkpointed past its first segment, followed on worker-1, then let
/// go of for a switch to it: the model, the source, the follower, the tail
/// it was let go at, and segment 0's place with what the record has there.
#[allow(clippy::type_complexity)]
fn followed_then_let_go(
    place: &Place,
) -> (
    Model,
    Arc<Engine>,
    Arc<Engine>,
    virtax_storage::engine::Released,
    (PoolName, u64),
    Use,
) {
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    for at in 0..12u64 {
        model.write(&disk, at * MIB, &pattern(at + 1, MIB as usize));
    }
    disk.flush().expect("a flush");
    settle(&source);
    let deadline = Instant::now() + Duration::from_secs(30);
    while source
        .log_stats(&LayerName::from("v-0"))
        .is_none_or(|stats| stats.checkpoint < place.segment)
    {
        assert!(Instant::now() < deadline, "a checkpoint past segment 0");
        thread::sleep(Duration::from_millis(20));
    }
    let (_, on, at) = source
        .log_places(&LayerName::from("v-0"))
        .into_iter()
        .find(|(ordinal, _, _)| *ordinal == 0)
        .expect("segment 0 of the log has a place");
    let destination = place.worker("worker-1");
    destination
        .follow(&volume, Some(pushed(place, "v-0")))
        .expect("a follow");
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(place, "v-0", "worker-0", "worker-1");
    let usage = place
        .record
        .state
        .lock()
        .expect("record")
        .segments
        .iter()
        .find(|segment| segment.on == on && segment.at == at)
        .map(|segment| segment.usage.clone())
        .expect("the place in the record");
    (model, source, destination, released, (on, at), usage)
}

/// A take-over while segment 0 of the log, which the follower's map reaches
/// below where it read from, has no place in the worker's first answers (a
/// view behind): tried again, the volume asked again, it opens once a later
/// answer names it, and reads as written.
#[test]
fn a_take_over_whose_segment_has_no_place_in_the_first_answers_opens_once_a_later_one_names_it() {
    let place = Place::small();
    let (model, source, destination, released, lost, usage) = followed_then_let_go(&place);
    record_at(&place, &lost, Use::Free);
    let asked = place.record.state.lock().expect("record").volume_asks;
    let giving = {
        let state = Arc::clone(&place.record.state);
        let lost = lost.clone();
        thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(20);
            while state.lock().expect("record").volume_asks == asked {
                assert!(Instant::now() < deadline, "the volume is asked");
                thread::sleep(Duration::from_millis(5));
            }
            let mut state = state.lock().expect("record");
            for segment in &mut state.segments {
                if segment.on == lost.0 && segment.at == lost.1 {
                    segment.usage = usage.clone();
                }
            }
        })
    };
    let taken = destination
        .take_over(&VolumeName::from("v"), &released.tail, false)
        .expect("taken over once the place is named");
    giving.join().expect("the place given in a later answer");
    model.check(&taken);
    source
        .give_up_volume(&VolumeName::from("v"))
        .expect("given up");
}

/// The same take-over when the place is never named: refused at the bound,
/// naming the segment, and the follower is left as it was: once the place is
/// named, a second take-over opens and reads as written.
#[test]
fn a_take_over_whose_segment_never_has_a_place_is_refused_at_the_bound_and_can_be_taken_over_again()
{
    let place = Place::small();
    let (model, source, destination, released, lost, usage) = followed_then_let_go(&place);
    record_at(&place, &lost, Use::Free);
    destination.asking_again_at_most(Duration::from_secs(1));
    let asked = place.record.state.lock().expect("record").volume_asks;
    match destination.take_over(&VolumeName::from("v"), &released.tail, false) {
        Err(EngineError::Unplaced { layer, segments }) => {
            assert_eq!(layer, LayerName::from("v-0"));
            assert_eq!(segments, vec![0], "the segment is named");
        }
        Ok(_) => panic!("taken over with a segment no place holds"),
        Err(other) => panic!("refused, but not for what it lacks: {other}"),
    }
    assert!(
        place.record.state.lock().expect("record").volume_asks > asked + 1,
        "the volume is asked again before the take-over is refused"
    );
    record_at(&place, &lost, usage);
    let taken = destination
        .take_over(&VolumeName::from("v"), &released.tail, false)
        .expect("the follower, as it was, is taken over once the place is named");
    model.check(&taken);
    source
        .give_up_volume(&VolumeName::from("v"))
        .expect("given up");
}

/// v-0 written on worker-0 in distinct MiBs and frozen whole into v-1, which
/// is written a little too; segment 0 of v-0 then has no place in the record
/// (a view behind) when worker-1 follows, so the follow opens v-0 warned; the
/// volume is let go of for a switch to worker-1. The model, the source, the
/// follower, the tail, and segment 0's place with what the record had there.
#[allow(clippy::type_complexity)]
fn followed_with_a_frozen_layer_lacking(
    place: &Place,
) -> (
    Model,
    Arc<Engine>,
    Arc<Engine>,
    virtax_storage::engine::Released,
    (PoolName, u64),
    Use,
) {
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let source = place.worker("worker-0");
    let disk = source.warm(&volume).expect("warm");
    for at in 0..12u64 {
        model.write(&disk, at * MIB, &pattern(at + 1, MIB as usize));
    }
    disk.flush().expect("a flush");
    source
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    settle(&source);
    assert!(place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))));
    let (_, on, at) = source
        .log_places(&LayerName::from("v-0"))
        .into_iter()
        .find(|(ordinal, _, _)| *ordinal == 0)
        .expect("segment 0 of v-0 has a place");
    for at in 12..14u64 {
        model.write(&disk, at * MIB, &pattern(at + 1, MIB as usize));
    }
    disk.flush().expect("a flush");
    settle(&source);
    let lost = (on, at);
    let usage = place
        .record
        .state
        .lock()
        .expect("record")
        .segments
        .iter()
        .find(|segment| segment.on == lost.0 && segment.at == lost.1)
        .map(|segment| segment.usage.clone())
        .expect("the place in the record");
    record_at(place, &lost, Use::Free);
    let destination = place.worker("worker-1");
    destination
        .follow(&volume, Some(pushed(place, "v-1")))
        .expect("a follow, its frozen layer opened warned");
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(place, "v-1", "worker-0", "worker-1");
    (model, source, destination, released, lost, usage)
}

/// A take-over whose follower opened its frozen layer while a place of it
/// was missing from the worker's answers (a view behind): tried again, the
/// frozen layer learns the place once a later answer names it, and the
/// volume taken over reads as written.
#[test]
fn a_take_over_whose_frozen_layer_lacks_a_place_learns_it_from_a_later_answer() {
    let place = Place::small();
    let (model, source, destination, released, lost, usage) =
        followed_with_a_frozen_layer_lacking(&place);
    let asked = place.record.state.lock().expect("record").volume_asks;
    let giving = {
        let state = Arc::clone(&place.record.state);
        let lost = lost.clone();
        thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(20);
            while state.lock().expect("record").volume_asks == asked {
                assert!(Instant::now() < deadline, "the volume is asked");
                thread::sleep(Duration::from_millis(5));
            }
            let mut state = state.lock().expect("record");
            for segment in &mut state.segments {
                if segment.on == lost.0 && segment.at == lost.1 {
                    segment.usage = usage.clone();
                }
            }
        })
    };
    let taken = destination
        .take_over(&VolumeName::from("v"), &released.tail, false)
        .expect("taken over once the place is named");
    giving.join().expect("the place given in a later answer");
    assert!(
        place.record.state.lock().expect("record").volume_asks > asked + 1,
        "asked again"
    );
    model.check(&taken);
    source
        .give_up_volume(&VolumeName::from("v"))
        .expect("given up");
}

/// The same take-over when the place is never named: taken over at the
/// bound, the live layer whole and the frozen layer warned; a read of what
/// the segment with no place holds fails at once, and the rest reads as
/// written.
#[test]
fn a_take_over_whose_frozen_layer_never_has_its_place_opens_it_warned_at_the_bound() {
    let place = Place::small();
    let (model, source, destination, released, _, _) = followed_with_a_frozen_layer_lacking(&place);
    destination.asking_again_at_most(Duration::from_secs(1));
    let asked = place.record.state.lock().expect("record").volume_asks;
    let taken = destination
        .take_over(&VolumeName::from("v"), &released.tail, false)
        .expect("taken over at the bound, the frozen layer warned");
    assert!(
        place.record.state.lock().expect("record").volume_asks > asked + 1,
        "asked again before it opens warned"
    );
    let mut read = vec![0; MIB as usize];
    let reading = Instant::now();
    assert!(
        taken.read(0, &mut read).is_err(),
        "a read of what the segment with no place holds fails, and answers no zeros"
    );
    assert!(
        reading.elapsed() < Duration::from_secs(1),
        "and at once: {:?}",
        reading.elapsed()
    );
    for at in [8u64, 12, 13] {
        taken
            .read(at * MIB, &mut read)
            .expect("a read of what other segments hold");
        assert!(
            read[..] == model.bytes[(at * MIB) as usize..((at + 1) * MIB) as usize],
            "{at} MiB reads as written"
        );
    }
    source
        .give_up_volume(&VolumeName::from("v"))
        .expect("given up");
}

/// The same take-over on a pool so slow that one try takes longer than the
/// whole bound: the try that began before the bound and ended after it is not
/// the last, so it is tried once more, as the last, and taken over with the
/// frozen layer warned rather than refused.
#[test]
fn a_take_over_whose_frozen_layer_lacks_a_place_opens_it_warned_when_one_try_outlasts_the_bound() {
    let place = Place::small();
    let (model, source, destination, released, _, _) = followed_with_a_frozen_layer_lacking(&place);
    destination.asking_again_at_most(Duration::from_millis(20));
    place.set_delay(Duration::from_millis(100));
    let taken = destination.take_over(&VolumeName::from("v"), &released.tail, false);
    place.set_delay(Duration::ZERO);
    let taken = taken.expect("taken over on the last try, the frozen layer warned");
    let mut read = vec![0; MIB as usize];
    assert!(
        taken.read(0, &mut read).is_err(),
        "a read of what the segment with no place holds fails"
    );
    taken
        .read(12 * MIB, &mut read)
        .expect("a read of what other segments hold");
    assert!(read[..] == model.bytes[(12 * MIB) as usize..(13 * MIB) as usize]);
    source
        .give_up_volume(&VolumeName::from("v"))
        .expect("given up");
}

/// What a refused put asks the engine: whether this worker holds the place,
/// by the record. A place of a volume it writes is its own; once the volume
/// is taken over by another worker it is lost; granted again to another
/// volume this worker writes, it is its own again.
#[test]
fn a_place_is_held_while_its_volume_is_here_lost_once_moved_and_held_again_when_granted_to_another_volume_here()
 {
    use virtax_storage::bucket::Holding;
    let place = Place::small();
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-0"));
    place
        .record
        .put("w", 8 * MIB, &[], Some("w-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    let v = source.warm(&VolumeName::from("v")).expect("warm v");
    let w = source.warm(&VolumeName::from("w")).expect("warm w");
    v.write(0, &pattern(1, MIB as usize)).expect("a write");
    v.flush().expect("a flush");
    w.write(0, &pattern(2, MIB as usize)).expect("a write");
    w.flush().expect("a flush");
    assert!(source.settle(Duration::from_secs(60)));
    let (on, at) = held_by(&place, "worker-0", "v-0")
        .into_iter()
        .next()
        .expect("a place of v-0");
    assert_eq!(source.holds_place(&on, at), Holding::Holds, "v's own place");
    switched(&place, "v-0", "worker-0", "worker-1");
    assert_eq!(
        source.holds_place(&on, at),
        Holding::Lost,
        "v is taken over by worker-1"
    );
    {
        let mut state = place.record.state.lock().expect("record");
        let segment = state
            .segments
            .iter_mut()
            .find(|segment| segment.on == on && segment.at == at)
            .expect("the place");
        segment.usage = Use::Held {
            by: NodeName::from("worker-0"),
            layer: AnyLayer::Disk(LayerName::from("w-0")),
        };
    }
    assert_eq!(
        source.holds_place(&on, at),
        Holding::Holds,
        "granted again to w, which this worker writes"
    );
    let _ = source.stop();
}

/// A place of a layer of memory this worker is saving is its own while the
/// save goes on.
#[test]
fn a_place_of_a_layer_of_memory_being_saved_here_is_held() {
    use virtax_storage::bucket::Holding;
    let place = Place::small();
    let held = Arc::new(WritesHeld::new(place.base()));
    held.hold();
    let saver = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let size = 8 * MIB;
    let source = Source {
        pages: vec![Pages {
            from: Bytes(0),
            size: Bytes(size),
        }],
        memory: pattern(41, size as usize),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    let layer = MemoryLayerName::try_from("point-held").expect("a name");
    std::thread::scope(|scope| {
        let saving = scope.spawn(|| saver.save_memory(&layer, &source));
        let since = Instant::now();
        let (on, at) = loop {
            let found = {
                let state = place.record.state.lock().expect("record");
                state
                    .segments
                    .iter()
                    .find(|segment| {
                        matches!(&segment.usage, Use::Held { by, layer: AnyLayer::Memory(_) } if by.as_str() == "worker-0")
                    })
                    .map(|segment| (segment.on.clone(), segment.at))
            };
            if let Some(found) = found {
                break found;
            }
            assert!(
                since.elapsed() < Duration::from_secs(30),
                "the save takes a place"
            );
            thread::sleep(Duration::from_millis(5));
        };
        assert_eq!(
            saver.holds_place(&on, at),
            Holding::Holds,
            "the save's own place"
        );
        held.let_go();
        saving.join().expect("joined").expect("saved");
    });
    let _ = saver.stop();
}

/// A take-over refused (a segment of the live layer's log with no place)
/// leaves no volume warm on the destination: not in what it says it serves,
/// nor a slot in its map; and a drop of the volume there says dropped and
/// leaves none either.
#[test]
fn a_take_over_refused_leaves_no_warm_volume_and_a_drop_of_it_leaves_none() {
    let place = Place::small();
    let (_model, source, destination, released, lost, _usage) = followed_then_let_go(&place);
    record_at(&place, &lost, Use::Free);
    destination.asking_again_at_most(Duration::from_millis(300));
    let volume = VolumeName::from("v");
    assert!(
        matches!(
            destination.take_over(&volume, &released.tail, false),
            Err(EngineError::Unplaced { .. })
        ),
        "refused for the segment with no place"
    );
    assert!(
        !destination
            .warm_volumes()
            .expect("answered")
            .contains(&volume),
        "not said warm"
    );
    assert!(
        !destination.volume_slots().contains(&volume),
        "no slot of it is left: {:?}",
        destination.volume_slots()
    );
    destination.unfollow(&volume);
    destination.drop_volume(&volume).expect("dropped");
    assert!(told_dropped(&place, &volume), "said dropped");
    assert!(!destination.volume_slots().contains(&volume));
    drop(released);
    source.resume(&volume).expect("resumed on the source");
}

/// A place kept here for a put of the live layer's life before (a log
/// segment of v-0 given back), freed by the record as the volume moves to
/// worker-1 and granted there to the same layer as a new segment of its
/// log: following the volume back, this worker finds the place as that
/// other segment of v-0, another life of it. What was kept of it is let go
/// of then, and that alone; the place's give-back of the life before lets
/// go of nothing in the pool. (Writing on into it here needs the volume
/// taken over here, which waits for this worker to give the volume up, and
/// that waits for the layer's kept give-backs.)
#[test]
fn a_place_kept_for_a_put_and_found_again_as_another_segment_of_the_same_layer_is_another_life() {
    let place = super::on_a_memory_bucket();
    let volume = VolumeName::from("v");
    let v0 = AnyLayer::Disk(LayerName::from("v-0"));
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated.let_go();
    let here = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = here.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    let s = super::a_give_back_kept_of(&here, &gated, &disk, &mut model);
    let there = place.worker("worker-1");
    there.follow(&volume, None).expect("a follow");
    there
        .follow(&volume, Some(pushed(&place, "v-0")))
        .expect("a follow on");
    let released = here
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    switched(&place, "v-0", "worker-0", "worker-1");
    {
        let mut state = place.record.state.lock().expect("record");
        for segment in &mut state.segments {
            if segment.at == s {
                segment.usage = Use::Free;
            } else if segment.usage == Use::Free && segment.at < s {
                segment.usage = Use::Held {
                    by: NodeName::from("worker-9"),
                    layer: AnyLayer::Disk(LayerName::from("other-0")),
                };
            }
        }
    }
    let taken = there
        .take_over(&volume, &released.tail, false)
        .expect("a take over there");
    let until = Instant::now() + Duration::from_secs(30);
    let mut round = 0u64;
    loop {
        let granted = place
            .record
            .state
            .lock()
            .expect("record")
            .segments
            .iter()
            .any(|segment| {
                segment.at == s
                    && matches!(&segment.usage, Use::Held { by, layer } if by.as_str() == "worker-1" && *layer == v0)
            });
        if granted {
            break;
        }
        assert!(Instant::now() < until, "S granted to v-0 there");
        round += 1;
        model.write(&taken, 8 * MIB, &pattern(round + 300, MIB as usize));
        taken.flush().expect("a flush there");
    }
    taken.flush().expect("a flush there");
    settle(&there);
    let kept_before = here.kept_back();
    let life_before = PoolIo::life(gated.as_ref(), s);
    here.follow(&volume, Some(pushed(&place, "v-0")))
        .expect("a follow back");
    assert_eq!(
        here.kept_back(),
        kept_before - 1,
        "what was kept of S, found again as another segment of v-0, and that alone, is let go of"
    );
    assert_ne!(
        PoolIo::life(gated.as_ref(), s),
        life_before,
        "S begins another life here"
    );
    gated.let_held_give_backs_go();
    let _ = here.give_back_kept();
    model.check(&taken);
}

/// A write that waits for its live layer to take writes (a volume taken over
/// and held until resumed) waits no more once the session it was asked in
/// has ended, and is not written: nothing of the layer changes, and once
/// resumed the disk reads as it did.
#[test]
fn a_write_waiting_for_a_held_layer_whose_session_ends_is_not_written() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    let mut model = Model::new(SIZE);
    let (source, destination, tail) = let_go_to_worker_1(&place, &mut model);
    let taken = destination
        .take_over(&volume, &tail, true)
        .expect("a take over");
    assert!(taken.held(), "the live layer is held until it is resumed");
    let before = stats(&destination, "v-0");
    let ended = Arc::new(AtomicBool::new(false));
    let (done, written) = std::sync::mpsc::channel();
    let writing = {
        let taken = Arc::clone(&taken);
        let ended = Arc::clone(&ended);
        thread::spawn(move || {
            let _serving = virtax_storage::engine::serving::Serving::begin(ended);
            let _ = done.send(taken.write(0, &pattern(78, 64 * 1024)));
        })
    };
    assert!(
        written.recv_timeout(Duration::from_millis(500)).is_err(),
        "a write waits while the layer is held"
    );
    ended.store(true, Ordering::Release);
    assert!(
        matches!(
            written
                .recv_timeout(Duration::from_secs(1))
                .expect("the write waits no more"),
            Err(DiskError::Ended(_))
        ),
        "the write whose session ended is not written"
    );
    writing.join().expect("the writer");
    let after = stats(&destination, "v-0");
    assert_eq!(
        (after.end, after.pushed),
        (before.end, before.pushed),
        "nothing of the layer changes"
    );
    destination.resume(&volume).expect("resumed");
    model.check(&taken);
    source.give_up_volume(&volume).expect("given up");
    let _ = destination.stop();
    let _ = source.stop();
}
