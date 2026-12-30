//! A storage server that starts again goes on with each disk it had open at
//! the layer it was writing, whatever layers the record has named since: a
//! capture accepted while it was away freezes, at its own hold, what was
//! written up to then, and no layer the record names is left unmade.

use super::*;
use virtax_storage::engine::DropFor;

const SIZE: u64 = 16 * MIB;

/// How the storage server went away.
#[derive(Clone, Copy)]
enum Away {
    /// Stopped, its threads waited for.
    Stopped,
    /// Killed: halted at once, its work cut where it was. Its threads are let
    /// end before the next one starts, as a killed program's are gone: in one
    /// test program a halted engine's threads would else go on beside the
    /// next one's on the same disk and pool.
    Killed,
}

fn away(engine: &Engine, how: Away) {
    let _ = match how {
        Away::Stopped => engine.stop(),
        Away::Killed => {
            let _ = engine.stop_within(Duration::ZERO);
            let ended = engine.stop();
            assert!(ended, "the halted engine's threads have ended");
            ended
        }
    };
}

fn snapshot(model: &Model) -> Model {
    Model {
        bytes: model.bytes.clone(),
    }
}

/// What a point whose disk is `frozen` reads, on another worker, once each of
/// its layers is whole in the pool: a disk of its own over them.
fn point_reads(place: &Place, writer: &Engine, frozen: &[&str], copy: &str, model: &Model) {
    settle(writer);
    for layer in frozen {
        let whole = AnyLayer::Disk(LayerName::from(*layer));
        let deadline = Instant::now() + Duration::from_secs(60);
        while !place.record.whole(&whole) {
            assert!(Instant::now() < deadline, "{layer} is whole in the pool");
            thread::sleep(Duration::from_millis(20));
        }
    }
    let live = format!("{copy}-0");
    place
        .record
        .put(copy, SIZE, frozen, Some(&live), Some("worker-1"));
    let reader = place.worker("worker-1");
    let disk = reader
        .warm(&VolumeName::from(copy))
        .expect("the point's disk opens on another worker");
    model.check(&disk);
    drop(disk);
    let _ = reader.stop();
}

/// The machine writes on worker-0 into `v-0`, and its storage server goes
/// away; `captures` captures are accepted meanwhile, each freezing the disk's
/// live layer in the record and naming the next. It comes back, the machine
/// writes on, and each capture's hold freezes into the layer its capture
/// named. Each point reads every write acknowledged before its hold, and the
/// machine's disk every write.
fn captures_accepted_while_away(captures: usize, how: Away) {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 31, 200);
    disk.flush().expect("a flush");
    drop(disk);
    away(&first, how);
    let names: Vec<String> = (0..=captures).map(|at| format!("v-{at}")).collect();
    let frozen: Vec<&str> = names[..captures].iter().map(String::as_str).collect();
    place
        .record
        .put("v", SIZE, &frozen, Some(&names[captures]), Some("worker-0"));
    let again = place.worker("worker-0");
    let disk = again
        .warm(&volume)
        .expect("the disk is had back after its storage server started again");
    let mut points = Vec::new();
    for (at, next) in names[1..].iter().enumerate() {
        scribble(&mut model, &disk, 41 + at as u64, 100);
        disk.flush().expect("a flush");
        // The capture's hold: the machine held still, its disk frozen into
        // the layer the capture named.
        again
            .freeze(&volume, LayerName::from(next.as_str()))
            .expect("the capture's freeze");
        points.push((names[..=at].to_vec(), snapshot(&model)));
    }
    scribble(&mut model, &disk, 61, 100);
    disk.flush().expect("a flush");
    model.check(&disk);
    for (at, (frozen, model)) in points.iter().enumerate() {
        let frozen: Vec<&str> = frozen.iter().map(String::as_str).collect();
        point_reads(&place, &again, &frozen, &format!("p{at}"), model);
    }
    drop(disk);
    // Every layer the record names is made: the disk, let go here, opens on
    // another worker with every write.
    again.drop_volume(&volume).expect("the disk is let go");
    let _ = again.stop();
    let frozen: Vec<&str> = names[..captures].iter().map(String::as_str).collect();
    let_go_in_the_record(&place, &frozen, &names[captures], "worker-2");
    let elsewhere = place.worker("worker-2");
    let disk = elsewhere
        .warm(&volume)
        .expect("the disk opens on another worker");
    model.check(&disk);
    drop(disk);
    let _ = elsewhere.stop();
}

/// The record of `v` once its storage server let it go: a let-go freezes
/// the live layer `live` too, into the layer its last Frozen names, and the
/// disk is then open on `open`.
fn let_go_in_the_record(place: &Place, frozen: &[&str], live: &str, open: &str) {
    let named = place
        .record
        .told()
        .into_iter()
        .filter_map(|told| match told {
            Told::Frozen { volume, live, .. } if volume == VolumeName::from("v") => Some(live),
            _ => None,
        })
        .next_back()
        .expect("the let-go told its freeze");
    // As the worker answers its storage server: a frozen layer whole with
    // nothing in the pool (frozen with nothing written to it) is left out.
    let chain: Vec<&str> = frozen
        .iter()
        .copied()
        // A live layer with nothing in it is not frozen again at a let-go.
        .chain((named.as_str() != live).then_some(live))
        .filter(|layer| {
            !place
                .record
                .wholes_of(&AnyLayer::Disk(LayerName::from(*layer)))
                .iter()
                .any(|of| of.as_ref().is_some_and(BTreeSet::is_empty))
        })
        .collect();
    place
        .record
        .put("v", SIZE, &chain, Some(named.as_str()), Some(open));
}

#[test]
fn a_capture_accepted_while_the_storage_server_was_stopped_freezes_every_write_before_its_hold() {
    captures_accepted_while_away(1, Away::Stopped);
}

#[test]
fn a_capture_accepted_while_the_storage_server_was_killed_freezes_every_write_before_its_hold() {
    captures_accepted_while_away(1, Away::Killed);
}

#[test]
fn two_captures_accepted_while_the_storage_server_was_stopped_leave_the_disk_and_both_points_whole()
{
    captures_accepted_while_away(2, Away::Stopped);
}

#[test]
fn two_captures_accepted_while_the_storage_server_was_killed_leave_the_disk_and_both_points_whole()
{
    captures_accepted_while_away(2, Away::Killed);
}

/// A capture, a copy of the running disk and a capture again, each freezing
/// the disk's live layer in the record at its ask, all while the storage
/// server was away: three steps, each taken at its own hold.
#[test]
fn a_capture_a_copy_and_a_capture_accepted_while_the_storage_server_was_stopped_each_freeze_their_own()
 {
    captures_accepted_while_away(3, Away::Stopped);
}

#[test]
fn a_capture_a_copy_and_a_capture_accepted_while_the_storage_server_was_killed_each_freeze_their_own()
 {
    captures_accepted_while_away(3, Away::Killed);
}

/// A capture accepted while the storage server was away, and the disk let go
/// (a stop, or a move through a point) before any hold: the let-go takes the
/// step the record names (freeze_as_recorded), so the layer it freezes holds
/// every write before the let-go, and the disk opens on another worker.
#[test]
fn a_disk_let_go_before_the_hold_of_a_capture_accepted_while_away_freezes_every_write() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 101, 200);
    disk.flush().expect("a flush");
    drop(disk);
    away(&first, Away::Killed);
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    let again = place.worker("worker-0");
    let disk = again.warm(&volume).expect("warm again");
    scribble(&mut model, &disk, 102, 100);
    disk.flush().expect("a flush");
    drop(disk);
    again.drop_volume(&volume).expect("the disk is let go");
    point_reads(&place, &again, &["v-0"], "p", &model);
    let _ = again.stop();
    let_go_in_the_record(&place, &["v-0"], "v-1", "worker-2");
    let elsewhere = place.worker("worker-2");
    let disk = elsewhere
        .warm(&volume)
        .expect("the disk opens on another worker");
    model.check(&disk);
    drop(disk);
    let _ = elsewhere.stop();
}

/// A layer frozen here whose successor's dir a power loss took (removed by
/// hand: the model of a power loss keeps every directory entry). With the
/// freeze's record of where the layer ends, it is never written again; with
/// none but the layer whole in the pool, neither: the disk goes on in a fresh
/// successor, and the point over the frozen layer reads what it held.
fn frozen_here_its_successor_gone(recorded: bool) {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 111, 200);
    disk.flush().expect("a flush");
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze");
    let at_the_freeze = snapshot(&model);
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    let layers = place.dir.path().join("worker-0").join("layers");
    let frozen = layers.join("v-0").join("frozen");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !frozen.exists() {
        assert!(
            Instant::now() < deadline,
            "the freeze records where v-0 ends"
        );
        thread::sleep(Duration::from_millis(5));
    }
    if !recorded {
        settle(&first);
        let whole = AnyLayer::Disk(LayerName::from("v-0"));
        while !place.record.whole(&whole) {
            assert!(Instant::now() < deadline, "v-0 is whole in the pool");
            thread::sleep(Duration::from_millis(20));
        }
    }
    drop(disk);
    away(&first, Away::Killed);
    std::fs::remove_dir_all(layers.join("v-1")).expect("the successor's dir is gone");
    if !recorded {
        std::fs::remove_file(&frozen).expect("no record of where v-0 ends");
    }
    let again = place.worker("worker-0");
    let disk = again.warm(&volume).expect("warm again");
    assert_eq!(
        again.live_of(&volume),
        Some(LayerName::from("v-1")),
        "the disk goes on in the layer the record names, not in the frozen one"
    );
    scribble(&mut model, &disk, 112, 50);
    disk.flush().expect("a flush");
    drop(disk);
    point_reads(&place, &again, &["v-0"], "p", &at_the_freeze);
    let _ = again.stop();
}

#[test]
fn a_layer_frozen_here_with_its_record_is_never_written_again_though_its_successor_s_dir_is_gone() {
    frozen_here_its_successor_gone(true);
}

#[test]
fn a_whole_layer_frozen_here_is_never_written_again_though_its_successor_s_dir_and_its_record_are_gone()
 {
    frozen_here_its_successor_gone(false);
}

/// With no capture meanwhile, a storage server that starts again goes on
/// with the live layer the record names, which is the one it was writing.
#[test]
fn a_storage_server_started_again_with_nothing_accepted_meanwhile_goes_on_as_it_was() {
    captures_accepted_while_away(0, Away::Stopped);
}

/// A layer this worker froze before it stopped, its successor made and told,
/// is never written again: the disk goes on in the successor, and the point
/// over the frozen layer reads what it held at its freeze.
#[test]
fn a_layer_frozen_here_before_a_stop_is_never_written_again() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 71, 200);
    disk.flush().expect("a flush");
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze");
    let at_the_freeze = snapshot(&model);
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    drop(disk);
    away(&first, Away::Killed);
    let again = place.worker("worker-0");
    let disk = again.warm(&volume).expect("warm again");
    assert_eq!(
        again.live_of(&volume),
        Some(LayerName::from("v-1")),
        "the disk goes on in the layer that followed the freeze"
    );
    scribble(&mut model, &disk, 72, 100);
    disk.flush().expect("a flush");
    model.check(&disk);
    point_reads(&place, &again, &["v-0"], "p", &at_the_freeze);
    drop(disk);
    let _ = again.stop();
}

/// A disk opened on a worker that never had it open (a start, or a move's
/// arrival) opens at the record's live layer: a frozen layer the record names
/// is the pool's, whole, and nothing here is gone on with.
#[test]
fn a_disk_opened_for_the_first_time_here_opens_at_the_record_s_live_layer() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 81, 200);
    disk.flush().expect("a flush");
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze");
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    settle(&first);
    drop(disk);
    first.drop_volume(&volume).expect("a drop");
    let _ = first.stop();
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-1"));
    let second = place.worker("worker-1");
    let disk = second.warm(&volume).expect("warm on another worker");
    assert_eq!(second.live_of(&volume), Some(LayerName::from("v-1")));
    model.check(&disk);
    drop(disk);
    let _ = second.stop();
}

/// The operator's way out for a disk that two captures, accepted while its
/// storage server was away on a build before this one, left with a layer in
/// the middle that no storage server made, once the copy of the layer it was
/// writing is gone too: `virtax-control empty` records that layer whole and
/// empty, the worker leaves a layer whole with nothing in the pool out of the
/// chain it answers, and what is left opens with everything that was pushed.
#[test]
fn a_disk_whose_unmade_layer_was_recorded_empty_opens_with_all_that_was_pushed() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 91, 200);
    disk.flush().expect("a flush");
    settle(&first);
    drop(disk);
    let _ = first.stop();
    std::fs::remove_dir_all(place.dir.path().join("worker-0/layers/v-0"))
        .expect("the copy of the layer it was writing is gone");
    // Two captures accepted meanwhile froze v-0 and v-1 in the record; v-1,
    // never made, was then recorded empty, so the chain the worker answers
    // with leaves it out.
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-2"), Some("worker-0"));
    let again = place.worker("worker-0");
    let disk = again
        .warm(&volume)
        .expect("the disk opens once its unmade layer is recorded empty");
    assert_eq!(again.live_of(&volume), Some(LayerName::from("v-2")));
    model.check(&disk);
    scribble(&mut model, &disk, 92, 50);
    disk.flush().expect("a flush");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// Two captures accepted while the storage server was away, the copy of the
/// layer it was writing kept: the disk goes on in it, so a Drop just works,
/// each layer the record names made whole on the way.
#[test]
fn a_drop_after_two_captures_accepted_while_away_lets_the_disk_go_with_every_layer_made() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 121, 200);
    disk.flush().expect("a flush");
    drop(disk);
    away(&first, Away::Stopped);
    place
        .record
        .put("v", SIZE, &["v-0", "v-1"], Some("v-2"), Some("worker-0"));
    let again = place.worker("worker-0");
    again
        .drop_volume(&volume)
        .expect("the disk is let go, every layer the record names made");
    for layer in ["v-0", "v-1"] {
        assert!(
            place.record.whole(&AnyLayer::Disk(LayerName::from(layer))),
            "{layer} is whole"
        );
    }
    point_reads(&place, &again, &["v-0"], "p", &model);
    let _ = again.stop();
}

/// The disk of `captures_with_a_lower_layer`: worker-0 made `v-b` whole and
/// keeps its copy, then wrote `v-0` and pushed it, and went away; two
/// captures froze `v-0` and named `v-1` and `v-2` meanwhile.
fn a_cached_lower_layer_and_v0_pushed(place: &Place) -> Model {
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-b"), Some("worker-0"));
    let mut model = Model::new(SIZE);
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 131, 100);
    disk.flush().expect("a flush");
    first
        .freeze(&volume, LayerName::from("v-0"))
        .expect("a freeze");
    place
        .record
        .put("v", SIZE, &["v-b"], Some("v-0"), Some("worker-0"));
    scribble(&mut model, &disk, 132, 100);
    disk.flush().expect("a flush");
    settle(&first);
    drop(disk);
    away(&first, Away::Stopped);
    model
}

/// Two captures accepted while the storage server was away, and the copy of
/// the layer it was writing gone: the layer the second named was never made,
/// so the disk cannot open. A Drop lets it go as it is: what this server
/// wrote (v-0, in the pool) is made whole, the layer nobody made is not
/// asked for; recorded empty, it is left out, and the disk opens on another
/// worker with every write.
#[test]
fn a_drop_lets_a_disk_go_as_it_is_when_its_chain_names_a_layer_no_server_made() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    let model = a_cached_lower_layer_and_v0_pushed(&place);
    std::fs::remove_dir_all(place.dir.path().join("worker-0/layers/v-0"))
        .expect("the copy of the layer it was writing is gone");
    place.record.put(
        "v",
        SIZE,
        &["v-b", "v-0", "v-1"],
        Some("v-2"),
        Some("worker-0"),
    );
    let again = place.worker("worker-0");
    assert!(
        matches!(again.warm(&volume), Err(EngineError::NotWhole(_))),
        "the disk cannot open: v-1 was never made"
    );
    again
        .drop_volume(&volume)
        .expect("the disk is let go as it is");
    assert!(
        place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))),
        "what this server wrote is made whole"
    );
    let _ = again.stop();
    // `virtax-control empty v-1`: the worker leaves it out of the chain.
    place
        .record
        .put("v", SIZE, &["v-b", "v-0"], Some("v-2"), Some("worker-2"));
    let elsewhere = place.worker("worker-2");
    let disk = elsewhere
        .warm(&volume)
        .expect("the disk opens on another worker");
    model.check(&disk);
    drop(disk);
    let _ = elsewhere.stop();
}

/// A Drop of a disk whose lower layer is only not whole yet (another worker
/// wrote it, holds its places and has not finished it) is refused as before:
/// only a layer that no storage server began is not asked for.
#[test]
fn a_drop_of_a_disk_whose_lower_layer_is_only_not_whole_yet_is_refused() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    // worker-0 made v-b whole and keeps its copy.
    place
        .record
        .put("v", SIZE, &[], Some("v-b"), Some("worker-0"));
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 151, 100);
    disk.flush().expect("a flush");
    first
        .freeze(&volume, LayerName::from("v-0"))
        .expect("a freeze");
    settle(&first);
    drop(disk);
    away(&first, Away::Stopped);
    // worker-1 writes v-x, pushes it (its places held by worker-1) and goes
    // away before it is whole.
    place
        .record
        .put("w", SIZE, &[], Some("v-x"), Some("worker-1"));
    let other = place.worker("worker-1");
    let written = other
        .warm(&VolumeName::from("w"))
        .expect("warm on worker-1");
    scribble(&mut model, &written, 152, 100);
    written.flush().expect("a flush");
    settle(&other);
    drop(written);
    away(&other, Away::Stopped);
    assert!(
        !place.record.whole(&AnyLayer::Disk(LayerName::from("v-x"))),
        "v-x is not whole yet"
    );
    place.record.put(
        "v",
        SIZE,
        &["v-b", "v-x", "v-y"],
        Some("v-z"),
        Some("worker-0"),
    );
    let again = place.worker("worker-0");
    assert!(
        again.drop_volume(&volume).is_err(),
        "a Drop over a layer only not whole yet is refused"
    );
    let _ = again.stop();
}

/// The record's view for worker-0, deaf to every Frozen once `deaf` is set:
/// a freeze the cluster never hears of.
struct DeafToFrozen {
    inner: Arc<View>,
    deaf: Arc<AtomicBool>,
}

impl Cluster for DeafToFrozen {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }
    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.inner.segment(layer)
    }
    fn lend(&self, layer: AnyLayer, count: u32, returns: u32) -> Vec<Segment> {
        self.inner.lend(layer, count, returns)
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
        if matches!(told, Told::Frozen { .. }) && self.deaf.load(Ordering::SeqCst) {
            return;
        }
        self.inner.tell(told);
    }
}

/// worker-0's storage server over `pool`, its cluster deaf to Frozen while
/// `deaf` is set.
fn deaf_server(place: &Place, pool: Arc<dyn PoolIo>, deaf: &Arc<AtomicBool>) -> Arc<Engine> {
    Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: place.dir.path().join("worker-0"),
        pools: HashMap::from([(PoolName::from("pool-a"), pool)]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: Arc::new(DeafToFrozen {
            inner: place.record.view("worker-0"),
            deaf: Arc::clone(deaf),
        }),
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine")
}

/// The storage server freezes the disk's live layer and the cluster never
/// hears of it; the machine writes on and flushes; the storage server goes
/// away and starts again. Every flushed write reads back, on the disk had
/// again and, once it is let go, on another worker. `pushed`: the frozen
/// layer was all in the pool before the server went away, or not (its
/// pushes held).
fn a_freeze_the_cluster_missed(how: Away, pushed: bool) {
    a_freeze_the_cluster_missed_then(how, pushed, true, false);
}

/// As [`a_freeze_the_cluster_missed`]; `warm`: the disk is had again on
/// the storage server started again, or let go there without it;
/// `in_record`: the link is in the new layer's record and not in a file of
/// its own, as a later build writes it.
fn a_freeze_the_cluster_missed_then(how: Away, pushed: bool, warm: bool, in_record: bool) {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let deaf = Arc::new(AtomicBool::new(false));
    // Not pushed: the pool holds every push of this storage server.
    let gated = Arc::new(WritesHeld::new(place.base()));
    if pushed {
        gated.let_go();
    }
    let first = deaf_server(&place, Arc::clone(&gated) as Arc<dyn PoolIo>, &deaf);
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    // Few writes while nothing is pushed: each waits at the layer's bound.
    let writes = if pushed { 100 } else { 6 };
    scribble(&mut model, &disk, 71, writes);
    disk.flush().expect("a flush");
    deaf.store(true, Ordering::SeqCst);
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze the cluster does not hear of");
    scribble(&mut model, &disk, 73, writes);
    disk.flush()
        .expect("a flush: the writes after the freeze are answered");
    if pushed {
        settle(&first);
    }
    drop(disk);
    match pushed {
        true => away(&first, how),
        false => {
            let _ = first.stop_within(Duration::ZERO);
            gated.fail();
            assert!(first.stop(), "the halted engine's threads have ended");
        }
    }
    drop(first);
    if in_record {
        let layers = place.dir.path().join("worker-0").join("layers");
        assert!(
            virtax_storage::engine::link_into_record(&layers, "v-1").expect("the link moved"),
            "the new layer had its link"
        );
    }
    deaf.store(false, Ordering::SeqCst);
    let again = place.worker("worker-0");
    if warm {
        let disk = again
            .warm(&volume)
            .expect("the disk is had again after its storage server started again");
        model.check(&disk);
        scribble(&mut model, &disk, 74, 50);
        disk.flush().expect("a flush");
        model.check(&disk);
        drop(disk);
    }
    again.drop_volume(&volume).expect("the disk is let go");
    let _ = again.stop();
    // The record as the told-again freeze has it: v-0 frozen, v-1 live.
    let_go_in_the_record(&place, &["v-0"], "v-1", "worker-2");
    let elsewhere = place.worker("worker-2");
    let disk = elsewhere
        .warm(&volume)
        .expect("the disk opens on another worker");
    model.check(&disk);
    drop(disk);
    let _ = elsewhere.stop();
}

#[test]
fn a_write_flushed_after_a_freeze_the_cluster_missed_reads_back_after_a_stop() {
    a_freeze_the_cluster_missed(Away::Stopped, true);
}

#[test]
fn a_write_flushed_after_a_freeze_the_cluster_missed_reads_back_after_a_kill() {
    a_freeze_the_cluster_missed(Away::Killed, true);
}

#[test]
fn a_write_flushed_after_a_freeze_the_cluster_missed_reads_back_with_the_frozen_layer_not_yet_pushed()
 {
    a_freeze_the_cluster_missed(Away::Killed, false);
}

#[test]
fn a_write_flushed_after_a_freeze_the_cluster_missed_reads_back_after_a_let_go_with_no_warm() {
    a_freeze_the_cluster_missed_then(Away::Stopped, true, false, false);
}

/// The link in the new layer's record, as a later build writes it, is
/// read as the file is: every flushed write reads back after a kill.
#[test]
fn a_write_flushed_after_a_freeze_the_cluster_missed_reads_back_with_its_link_in_the_record() {
    a_freeze_the_cluster_missed_then(Away::Killed, true, true, true);
}

/// And so on a let-go with no warm.
#[test]
fn a_write_flushed_after_a_freeze_the_cluster_missed_reads_back_after_a_let_go_with_its_link_in_the_record()
 {
    a_freeze_the_cluster_missed_then(Away::Stopped, true, false, true);
}

/// worker-0's storage server, as [`deaf_server`] with its cluster hearing
/// everything: the start's refusal, if it is refused.
fn started(place: &Place) -> Result<Arc<Engine>, virtax_storage::engine::EngineError> {
    Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: place.dir.path().join("worker-0"),
        pools: HashMap::from([(PoolName::from("pool-a"), place.base())]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: Arc::new(DeafToFrozen {
            inner: place.record.view("worker-0"),
            deaf: Arc::new(AtomicBool::new(false)),
        }),
        pieces: virtax_storage::engine::PIECES,
    })
}

/// A freeze of v-0 into v-1 the cluster never hears of, writes flushed into
/// v-1 and pushed, and the storage server killed: what every flushed write
/// reads back as.
fn a_missed_freeze_killed(place: &Place) -> Model {
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let deaf = Arc::new(AtomicBool::new(false));
    let first = deaf_server(place, place.base(), &deaf);
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 61, 50);
    disk.flush().expect("a flush");
    deaf.store(true, Ordering::SeqCst);
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze the cluster does not hear of");
    scribble(&mut model, &disk, 62, 50);
    disk.flush().expect("a flush");
    settle(&first);
    drop(disk);
    away(&first, Away::Killed);
    model
}

/// The layer a missed freeze made, held aside by an open a kill cut short
/// (as an open holds a copy it may not read), is put back as the storage
/// server starts again and keeps its link: the disk goes on in it, and
/// every flushed write reads back.
#[test]
fn a_follower_an_open_held_aside_is_gone_on_in_once_it_is_put_back() {
    let place = Place::small();
    let model = a_missed_freeze_killed(&place);
    let layers = place.dir.path().join("worker-0").join("layers");
    std::fs::create_dir_all(layers.join("%held")).expect("the holding dir");
    std::fs::rename(layers.join("v-1"), layers.join("%held").join("v-1")).expect("v-1 held aside");
    let again = place.worker("worker-0");
    let disk = again
        .warm(&VolumeName::from("v"))
        .expect("the disk is had again");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// A layer's dir the start cannot read (its mode 000) is never taken as one
/// with no link: the start goes on, and the disk the missed freeze could
/// have gone on in that dir is refused, naming it; once it can be read, the
/// next open goes on in the layer the missed freeze made, every flushed
/// write read back.
#[test]
fn a_start_that_cannot_read_a_layers_dir_goes_on_and_the_disk_waits_for_it() {
    use std::os::unix::fs::PermissionsExt as _;
    let place = Place::small();
    let model = a_missed_freeze_killed(&place);
    let dir = place.dir.path().join("worker-0").join("layers").join("v-1");
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o000)).expect("unreadable");
    let again = started(&place).expect("the start goes on");
    let refused = again.warm(&VolumeName::from("v")).err();
    let unchanged = std::fs::read_dir(&dir).is_err();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).expect("readable");
    let said = refused.expect("the open is refused").to_string();
    assert!(said.contains("v-1"), "the refusal names the dir: {said}");
    assert!(unchanged, "the dir is left as it was");
    let disk = again
        .warm(&VolumeName::from("v"))
        .expect("the disk is had again");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// A link the table holds that cannot be read at an open (its dir's mode
/// 000) is kept, and that open fails naming it; the next open, the dir
/// readable again, goes on in the layer the missed freeze made.
#[test]
fn an_open_that_cannot_read_a_link_fails_and_the_next_goes_on_in_its_layer() {
    use std::os::unix::fs::PermissionsExt as _;
    let place = Place::small();
    let model = a_missed_freeze_killed(&place);
    let dir = place.dir.path().join("worker-0").join("layers").join("v-1");
    let again = place.worker("worker-0");
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o000)).expect("unreadable");
    let refused = again.warm(&VolumeName::from("v")).err();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).expect("readable");
    let said = refused.expect("the open is refused").to_string();
    assert!(said.contains("v-1"), "the refusal names the dir: {said}");
    let disk = again
        .warm(&VolumeName::from("v"))
        .expect("the disk is had again");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// A `follows` whose bytes are not text (a write cut inside a name, or a
/// power loss's leavings) is a torn link: no link, and the storage server
/// starts and opens the disk with every flushed write.
#[test]
fn a_link_that_is_not_text_is_no_link_and_the_start_goes_on() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    let disk = first.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 63, 50);
    disk.flush().expect("a flush");
    drop(disk);
    let _ = first.stop();
    drop(first);
    let torn = place.dir.path().join("worker-0").join("layers").join("v-7");
    std::fs::create_dir_all(&torn).expect("a dir");
    std::fs::write(torn.join("follows"), [0xff, 0xfe, 0x0a, 0x80, 0x0a]).expect("torn bytes");
    let again = started(&place).expect("the storage server starts");
    let disk = again
        .warm(&VolumeName::from("v"))
        .expect("the disk is had again");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// Two layers on the worker's disk say they follow the record's live layer
/// (a refused freeze's dir left behind, and a missed freeze's): which a
/// freeze made is not known, so the disk is refused in words naming both,
/// never opened at either.
#[test]
fn a_disk_two_layers_here_say_they_follow_is_refused_naming_both() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let deaf = Arc::new(AtomicBool::new(false));
    let first = deaf_server(&place, place.base() as Arc<dyn PoolIo>, &deaf);
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 81, 50);
    deaf.store(true, Ordering::SeqCst);
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze the cluster does not hear of");
    scribble(&mut model, &disk, 82, 50);
    drop(disk);
    let _ = first.stop();
    drop(first);
    // A second layer's dir that says it follows v-0, as one a refused
    // freeze could not remove would have.
    let layers = place.dir.path().join("worker-0").join("layers");
    let left = layers.join("v-9");
    std::fs::create_dir_all(&left).expect("a left dir");
    std::fs::write(left.join("follows"), "v-0\nv-9\n").expect("its record");
    let again = place.worker("worker-0");
    let refused = again.warm(&volume).err().expect("the disk is refused");
    let said = refused.to_string();
    assert!(
        said.contains("v-1") && said.contains("v-9") && said.contains("v-0"),
        "the refusal names both layers and the one they follow: {said}"
    );
    let _ = again.stop();
}

/// A freeze the cluster never hears of, and the program ended between its
/// link's making and its write, inside the hold: the new layer's `follows`
/// is empty, and it holds no write. It reads as no link, and the disk opens
/// with every flushed write, on the disk had again and on another worker.
#[test]
fn a_disk_whose_link_was_left_empty_opens_with_every_flushed_write() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let deaf = Arc::new(AtomicBool::new(false));
    let first = deaf_server(&place, place.base() as Arc<dyn PoolIo>, &deaf);
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 91, 50);
    disk.flush().expect("a flush");
    deaf.store(true, Ordering::SeqCst);
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze the cluster does not hear of");
    drop(disk);
    let _ = first.stop();
    drop(first);
    let link = place
        .dir
        .path()
        .join("worker-0")
        .join("layers")
        .join("v-1")
        .join("follows");
    std::fs::write(&link, "").expect("the link left empty");
    let again = place.worker("worker-0");
    let disk = again
        .warm(&volume)
        .expect("the disk is had again after its storage server started again");
    model.check(&disk);
    drop(disk);
    again.drop_volume(&volume).expect("the disk is let go");
    let _ = again.stop();
    let named = place
        .record
        .told()
        .into_iter()
        .filter_map(|told| match told {
            Told::Frozen { volume, live, top } if volume == VolumeName::from("v") => {
                Some((live, top))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    // As the record would have it: v-0 frozen under the layer the restart
    // told frozen again.
    let (live, _) = named
        .iter()
        .find(|(_, top)| top.as_ref().is_some_and(|top| top.as_str() == "v-0"))
        .cloned()
        .expect("v-0 told frozen again");
    let_go_in_the_record(&place, &["v-0"], live.as_str(), "worker-2");
    let elsewhere = place.worker("worker-2");
    let disk = elsewhere
        .warm(&volume)
        .expect("the disk opens on another worker");
    model.check(&disk);
    drop(disk);
    let _ = elsewhere.stop();
}

/// A write flushed on worker-0 while the pool does not answer; the record
/// then answers the disk open on `answered` (none: an unplug or a removal
/// as the cluster has it), and worker-0 lets it go for `dropping`, its
/// storage server started again in between with `restarted`. The pool
/// answers again before the let-go. Every flushed write reads back on
/// worker-1.
fn a_disk_let_go(answered: Option<&str>, restarted: bool, dropping: DropFor) {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    let mut server = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = server.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 91, 20);
    disk.flush().expect("a flush: the writes are answered");
    drop(disk);
    if restarted {
        let _ = server.stop_within(Duration::ZERO);
        gated.fail();
        assert!(server.stop(), "the halted server's threads have ended");
        drop(server);
        server = place.worker("worker-0");
    } else {
        gated.let_go();
    }
    place.record.put("v", SIZE, &[], Some("v-0"), answered);
    let before = place.record.told().len();
    server
        .drop_volume_for(&volume, dropping)
        .expect("the disk is let go");
    let mut layers = vec!["v-0".to_owned()];
    for told in &place.record.told()[before..] {
        if let Told::Frozen { live, .. } = told {
            layers.push(live.as_str().to_owned());
        }
    }
    let _ = server.stop();
    drop(server);
    let (live, frozen) = layers.split_last().expect("a live layer");
    let frozen: Vec<&str> = frozen.iter().map(String::as_str).collect();
    place
        .record
        .put("v", SIZE, &frozen, Some(live), Some("worker-1"));
    let elsewhere = place.worker("worker-1");
    let disk = elsewhere
        .warm(&volume)
        .expect("the disk opens on another worker");
    model.check(&disk);
    drop(disk);
    let _ = elsewhere.stop();
}

#[test]
fn an_unplugged_disk_let_go_by_the_storage_server_that_wrote_it_reads_back_elsewhere() {
    a_disk_let_go(None, false, DropFor::Stop);
}

/// An unplugged disk its worker still holds, answered open on that worker
/// as the worker answers a disk it holds: a storage server started again
/// before the write is in the pool opens it, puts the write in the pool,
/// and only then lets it go.
#[test]
fn a_held_disk_is_put_in_the_pool_by_a_storage_server_started_again_before_it_is_let_go() {
    a_disk_let_go(Some("worker-0"), true, DropFor::Stop);
}

/// The live layer written last by another worker, which took the disk
/// over, and the disk then open nowhere: this worker lets it go without
/// opening it, and tells no freeze of a layer that is not its own.
#[test]
fn a_disk_open_nowhere_whose_live_layer_another_worker_wrote_last_is_let_go_unopened() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 95, 30);
    disk.flush().expect("a flush");
    drop(disk);
    settle(&first);
    away(&first, Away::Killed);
    drop(first);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other.warm(&volume).expect("taken over on worker-1");
    scribble(&mut model, &disk, 96, 30);
    disk.flush().expect("a flush");
    drop(disk);
    settle(&other);
    away(&other, Away::Killed);
    drop(other);
    place.record.put("v", SIZE, &[], Some("v-0"), None);
    let before = place.record.told().len();
    let again = place.worker("worker-0");
    again.drop_volume(&volume).expect("the disk is let go");
    assert!(
        !place.record.told()[before..]
            .iter()
            .any(|told| matches!(told, Told::Frozen { .. })),
        "no freeze is told of a layer another worker wrote last"
    );
    let _ = again.stop();
}

/// This worker froze v-0 into v-1 and the cluster never heard of it;
/// another worker took v-0 over and wrote it; back here, v-0 is opened live
/// again, which forgets v-1's link, and written and flushed. A power loss
/// then: the link stays forgotten, and every flushed write reads back, not
/// what v-1 holds.
#[test]
fn a_link_forgotten_stays_forgotten_across_a_power_loss() {
    a_link_forgotten_then(false);
}

/// As [`a_link_forgotten_stays_forgotten_across_a_power_loss`], the sync
/// that makes the forgetting safe failing at the first open: that open is
/// refused, nothing opened, and the next goes on as the first would have.
#[test]
fn an_open_whose_forgetting_is_not_made_safe_is_refused_and_the_next_goes_on() {
    a_link_forgotten_then(true);
}

fn a_link_forgotten_then(sync_fails_first: bool) {
    use virtax_storage::durable::{fail_syncs, watch};
    let place = Place::small();
    let root = place.dir.path().join("worker-0");
    std::fs::create_dir_all(&root).expect("the worker's disk");
    watch(&root);
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let deaf = Arc::new(AtomicBool::new(false));
    // Nothing pushed: v-0 never whole, so another worker takes it over.
    let gated = Arc::new(WritesHeld::new(place.base()));
    let first = deaf_server(&place, Arc::clone(&gated) as Arc<dyn PoolIo>, &deaf);
    let disk = first.warm(&volume).expect("warm");
    let mut stale = Model::new(SIZE);
    scribble(&mut stale, &disk, 41, 4);
    deaf.store(true, Ordering::SeqCst);
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze the cluster does not hear of");
    scribble(&mut stale, &disk, 42, 4);
    disk.flush().expect("a flush");
    // The freeze's sync thread makes v-1's link safe meanwhile.
    thread::sleep(Duration::from_millis(500));
    drop(disk);
    let _ = first.stop_within(Duration::ZERO);
    gated.fail();
    assert!(first.stop(), "the halted engine's threads have ended");
    drop(first);
    let link = root.join("layers").join("v-1").join("follows");
    assert!(link.exists(), "v-1 says it follows v-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other.warm(&volume).expect("taken over on worker-1");
    let mut model = Model::new(SIZE);
    disk.read(0, &mut model.bytes).expect("what worker-1 has");
    scribble(&mut model, &disk, 43, 20);
    disk.flush().expect("a flush");
    drop(disk);
    settle(&other);
    away(&other, Away::Killed);
    drop(other);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let again = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    if sync_fails_first {
        let dir = root.join("layers").join("v-1");
        fail_syncs(&dir, true);
        let refused = again.warm(&volume).err();
        fail_syncs(&dir, false);
        let said = refused.expect("the open is refused").to_string();
        assert!(
            said.contains("v-1"),
            "the refusal names the follower: {said}"
        );
    }
    let disk = again.warm(&volume).expect("v-0 opened live here again");
    assert!(!link.exists(), "v-1's link is forgotten");
    scribble(&mut model, &disk, 44, 20);
    disk.flush().expect("a flush");
    drop(disk);
    // In the pool before the power goes: a flush makes nothing safe here.
    settle(&again);
    let loss = power.cut(&root);
    let _ = again.stop();
    drop(again);
    loss.come_back().expect("the worker's disk comes back");
    let after = place.worker("worker-0");
    let disk = after.warm(&volume).expect("the disk is had again");
    model.check(&disk);
    drop(disk);
    let _ = after.stop();
    assert!(
        !link.exists(),
        "a power loss does not put the forgotten link back"
    );
}

/// A freeze the cluster never hears of, writes into the new layer, and a
/// stop whose push deadline ends before the freeze's sync thread has made
/// the new layer's link safe: the stop writes the layer's log out to this
/// worker's disk, and its link with it. A power loss then: every write
/// reads back, in the layer the freeze made.
#[test]
fn a_stop_soon_after_a_missed_freeze_writes_out_the_new_layers_link_with_its_log() {
    use virtax_storage::durable::{slow_starts, watch};
    let place = Place::small();
    let root = place.dir.path().join("worker-0");
    std::fs::create_dir_all(&root).expect("the worker's disk");
    watch(&root);
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let deaf = Arc::new(AtomicBool::new(false));
    let power = Powered::new(place.base());
    let first = deaf_server(&place, Arc::clone(&power) as Arc<dyn PoolIo>, &deaf);
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 55, 8);
    settle(&first);
    let link = root.join("layers").join("v-1").join("follows");
    // The freeze's sync thread late: the link's bytes wait for it.
    slow_starts(&link, Duration::from_secs(3));
    deaf.store(true, Ordering::SeqCst);
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze the cluster does not hear of");
    scribble(&mut model, &disk, 56, 8);
    drop(disk);
    // A stop's push to its marks, its deadline passed before the link is
    // safe, and its write-out (as `push_to_then_stop`); the power goes
    // before the stop has waited for the freeze's sync thread.
    let marks = first.mark();
    let _ = first.settle_to(&marks, Duration::from_millis(200));
    first.write_out();
    let loss = power.cut(&root);
    away(&first, Away::Killed);
    drop(first);
    slow_starts(&link, Duration::ZERO);
    loss.come_back().expect("the worker's disk comes back");
    deaf.store(false, Ordering::SeqCst);
    let again = place.worker("worker-0");
    let disk = again
        .warm(&volume)
        .expect("the disk is had again after the power loss");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// A freeze the cluster never hears of, writes into the new layer, and its
/// link's own sync failing: nothing of the new layer is made safe ahead of
/// it. Its push waits past LINK_WAITS, and a stop's write-out leaves its log
/// as it is: a power loss then finds no log of it on the disk beside a torn
/// link, and the disk opens as it was before the freeze. Once the link's
/// sync answers, the push goes on.
#[test]
fn a_layer_whose_links_sync_fails_has_nothing_made_safe_ahead_of_it() {
    use virtax_storage::durable::{PowerLoss, fail_syncs, watch};
    let place = Place::small();
    let root = place.dir.path().join("worker-0");
    std::fs::create_dir_all(&root).expect("the worker's disk");
    watch(&root);
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let deaf = Arc::new(AtomicBool::new(false));
    let first = deaf_server(&place, place.base(), &deaf);
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 59, 8);
    settle(&first);
    let before_freeze = snapshot(&model);
    let link = root.join("layers").join("v-1").join("follows");
    fail_syncs(&link, true);
    deaf.store(true, Ordering::SeqCst);
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze the cluster does not hear of");
    let pushed = stats(&first, "v-1").pushed;
    scribble(&mut model, &disk, 60, 8);
    thread::sleep(Duration::from_secs(7));
    assert_eq!(
        stats(&first, "v-1").pushed,
        pushed,
        "the push waits for the link, past LINK_WAITS"
    );
    first.write_out();
    let loss = PowerLoss::cut(&root);
    fail_syncs(&link, false);
    let since = Instant::now();
    while stats(&first, "v-1").pushed == pushed {
        assert!(
            since.elapsed() < Duration::from_secs(10),
            "the push goes on once the link's sync answers"
        );
        thread::sleep(Duration::from_millis(20));
    }
    drop(disk);
    away(&first, Away::Killed);
    drop(first);
    loss.come_back().expect("the worker's disk comes back");
    let log = std::fs::read(root.join("layers").join("v-1").join("0")).unwrap_or_default();
    assert!(
        log.iter().all(|byte| *byte == 0),
        "the stop's write-out left the log of a layer whose link is not safe as it was"
    );
    deaf.store(false, Ordering::SeqCst);
    let again = place.worker("worker-0");
    let disk = again
        .warm(&volume)
        .expect("the disk is had again after the power loss");
    before_freeze.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// Two freezes the cluster never hears of, the second soon after the first
/// (v-0 into v-1, then v-1 into v-2), writes into v-1 between them, and v-1's
/// own link not made safe yet by the first freeze's sync thread: the second
/// freeze's sync thread writes v-1's log out, and its link with it. A power
/// loss then: every write before the second freeze reads back.
#[test]
fn a_layer_frozen_soon_after_its_freeze_has_its_link_safe_with_its_log() {
    use virtax_storage::durable::{slow_starts, watch};
    let place = Place::small();
    let root = place.dir.path().join("worker-0");
    std::fs::create_dir_all(&root).expect("the worker's disk");
    watch(&root);
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let deaf = Arc::new(AtomicBool::new(false));
    let power = Powered::new(place.base());
    let first = deaf_server(&place, Arc::clone(&power) as Arc<dyn PoolIo>, &deaf);
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 57, 8);
    settle(&first);
    let link = root.join("layers").join("v-1").join("follows");
    // The first freeze's sync thread late: v-1's link waits for it.
    slow_starts(&link, Duration::from_secs(3));
    deaf.store(true, Ordering::SeqCst);
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze the cluster does not hear of");
    scribble(&mut model, &disk, 58, 8);
    first
        .freeze(&volume, LayerName::from("v-2"))
        .expect("a second freeze the cluster does not hear of");
    // The second freeze's sync thread: v-2's link, then v-1's log.
    thread::sleep(Duration::from_millis(500));
    let loss = power.cut(&root);
    drop(disk);
    away(&first, Away::Killed);
    drop(first);
    slow_starts(&link, Duration::ZERO);
    loss.come_back().expect("the worker's disk comes back");
    deaf.store(false, Ordering::SeqCst);
    let again = place.worker("worker-0");
    let disk = again
        .warm(&volume)
        .expect("the disk is had again after the power loss");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// This worker froze its disk's live layer into another the cluster never
/// heard of, and went away before the layer was whole; another worker took
/// the layer over and wrote it, and the disk is then open nowhere. Back
/// here, nothing of the layer the freeze made is told frozen over the one
/// another worker wrote last.
#[test]
fn a_layer_another_worker_took_over_is_never_told_frozen_under_this_workers_follower() {
    for open in [None, Some("worker-0")] {
        taken_over_then(&[open]);
    }
    taken_over_then(&[None, Some("worker-0")]);
}

fn taken_over_then(opens: &[Option<&str>]) {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let deaf = Arc::new(AtomicBool::new(false));
    let gated = Arc::new(WritesHeld::new(place.base()));
    let first = deaf_server(&place, Arc::clone(&gated) as Arc<dyn PoolIo>, &deaf);
    let disk = first.warm(&volume).expect("warm");
    let mut lost = Model::new(SIZE);
    scribble(&mut lost, &disk, 97, 4);
    deaf.store(true, Ordering::SeqCst);
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze the cluster does not hear of");
    // Flushed into v-1, never pushed: lost when worker-1 takes v-0 over, as
    // a take-over loses what was not pushed.
    scribble(&mut lost, &disk, 98, 4);
    drop(disk);
    let _ = first.stop_within(Duration::ZERO);
    gated.fail();
    assert!(first.stop(), "the halted engine's threads have ended");
    drop(first);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other.warm(&volume).expect("taken over on worker-1");
    // What worker-1 has of the disk, and its writes: the newest answered.
    let mut model = Model::new(SIZE);
    disk.read(0, &mut model.bytes).expect("what worker-1 has");
    scribble(&mut model, &disk, 99, 30);
    disk.flush().expect("a flush");
    drop(disk);
    settle(&other);
    away(&other, Away::Killed);
    drop(other);
    for open in opens.iter().copied() {
        place.record.put("v", SIZE, &[], Some("v-0"), open);
        let before = place.record.told().len();
        let again = place.worker("worker-0");
        // Refused in words, or read as worker-1 wrote it: never older
        // over newer.
        if let Ok(disk) = again.warm(&volume) {
            model.check(&disk);
        }
        assert!(
            !place.record.told()[before..].iter().any(|told| matches!(
                told,
                Told::Frozen { live, .. } if live.as_str() == "v-1"
            )),
            "open {open:?}: the layer this worker's freeze made is not told frozen over one another worker wrote last"
        );
        let _ = again.stop();
    }
}

/// A layer taken over from the pool, its log 32 MiB long, makes no file of
/// its copy that its reads do not: the background thread that begins the
/// writeback of what the live log writes begins it only for what this run
/// wrote.
#[test]
fn a_layer_taken_over_makes_no_file_of_its_copy_its_reads_do_not() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    let disk = first.warm(&VolumeName::from("v")).expect("warm");
    for at in 0..32u64 {
        disk.write(at * MIB % SIZE, &pattern(at, MIB as usize))
            .expect("a write");
    }
    drop(disk);
    settle(&first);
    let _ = first.stop();
    drop(first);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other.warm(&VolumeName::from("v")).expect("taken over");
    let dir = place.dir.path().join("worker-1").join("layers").join("v-0");
    let segments = || -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(&dir)
            .map(|entries| {
                entries
                    .filter_map(Result::ok)
                    .filter_map(|entry| entry.file_name().into_string().ok())
                    .filter(|name| name.parse::<u32>().is_ok())
                    .collect()
            })
            .unwrap_or_default();
        names.sort();
        names
    };
    let at_warm = segments();
    let last = at_warm
        .iter()
        .filter_map(|name| name.parse::<u32>().ok())
        .max()
        .unwrap_or(0);
    thread::sleep(Duration::from_millis(300));
    // The log goes on past where it ended; nothing comes back below it.
    let made: Vec<String> = segments()
        .into_iter()
        .filter(|name| !at_warm.contains(name))
        .filter(|name| name.parse::<u32>().is_ok_and(|ordinal| ordinal < last))
        .collect();
    assert!(
        made.is_empty(),
        "no file of the copy below its log's end is made: {made:?}, at the warm {at_warm:?}"
    );
    drop(disk);
    let _ = other.stop();
}

/// A live layer taken over here follows nothing that a freeze here made of
/// an older life of it: a start after the take-over goes on in the layer
/// taken over, with every write made since, never in the layer the freeze
/// made.
#[test]
fn a_live_layer_taken_over_here_is_followed_by_nothing_an_older_freeze_here_made() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 71, 50);
    disk.flush().expect("a flush");
    settle(&first);
    drop(disk);
    away(&first, Away::Killed);
    // What a freeze of v-0 into v-1 here leaves when the power goes after
    // its link is safe and before the pool or the cluster has anything of
    // it: v-1's record, which follows v-0. Made by such a freeze elsewhere,
    // as its record names nothing of a pool.
    {
        let elsewhere = Place::small();
        let _ = a_missed_freeze_killed(&elsewhere);
        let made = elsewhere
            .dir
            .path()
            .join("worker-0")
            .join("layers")
            .join("v-1");
        let here = place.dir.path().join("worker-0").join("layers").join("v-1");
        std::fs::create_dir_all(&here).expect("a dir");
        for file in ["layer", "follows"] {
            if made.join(file).exists() {
                std::fs::copy(made.join(file), here.join(file)).expect("copied");
            }
        }
        assert!(
            here.join("layer").exists(),
            "the record of the layer the freeze made"
        );
    }
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let source = place.worker("worker-1");
    let disk = source.warm(&volume).expect("v-0 goes on on worker-1");
    model.check(&disk);
    scribble(&mut model, &disk, 72, 50);
    disk.flush().expect("a flush");
    settle(&source);
    let destination = place.worker("worker-0");
    destination.follow(&volume, None).expect("a follow");
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    {
        let mut state = place.record.state.lock().expect("record");
        let layer = AnyLayer::Disk(LayerName::from("v-0"));
        for segment in &mut state.segments {
            if let Use::Held { by, layer: held } = &mut segment.usage
                && by.as_str() == "worker-1"
                && *held == layer
            {
                *by = NodeName::from("worker-0");
            }
        }
        if let Some(volume) = state.volumes.get_mut(&volume) {
            volume.open = Some(NodeName::from("worker-0"));
        }
    }
    let taken = destination
        .take_over(&volume, &released.tail, false)
        .expect("a take over");
    source.give_up_volume(&volume).expect("given up");
    drop(disk);
    model.check(&taken);
    scribble(&mut model, &taken, 73, 50);
    taken.flush().expect("a flush");
    settle(&destination);
    drop(taken);
    away(&destination, Away::Stopped);
    let _ = source.stop();
    let again = place.worker("worker-0");
    let disk = again
        .warm(&volume)
        .expect("the disk is had again after a start");
    let gone_on_in: Vec<LayerName> = place
        .record
        .told()
        .into_iter()
        .filter_map(|told| match told {
            Told::Frozen { live, .. } if live.as_str() == "v-1" => Some(live),
            _ => None,
        })
        .collect();
    assert!(
        gone_on_in.is_empty(),
        "the start goes on in the layer taken over, not in the one the freeze made"
    );
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// The file of the log's next segment, made and not yet sized when its
/// storage server was killed (an empty file), is the end of what was written
/// there: the next start serves the disk with every flushed write, and the
/// file has its length again or is gone.
#[test]
fn a_part_of_the_log_made_and_not_yet_sized_when_its_server_ended_is_its_end() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 81, 20);
    disk.flush().expect("a flush");
    drop(disk);
    away(&first, Away::Killed);
    let dir = place.dir.path().join("worker-0").join("layers").join("v-0");
    let last = std::fs::read_dir(&dir)
        .expect("the layer's dir")
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse::<u32>().ok())
        .max()
        .expect("a segment of the log");
    let next = dir.join((last + 1).to_string());
    std::fs::File::create(&next).expect("the next segment, not yet sized");
    let again = place.worker("worker-0");
    let disk = again
        .warm(&volume)
        .expect("the disk is served after the start");
    model.check(&disk);
    if let Ok(found) = std::fs::metadata(&next) {
        assert_eq!(found.len(), place.segment, "the part has its length again");
    }
    drop(disk);
    let _ = again.stop();
}

/// The part of the log a cut at the log's end left short, its server ended
/// before it gave the part its length again: the next start takes where the
/// part ends for the end of what was written there, serves the disk with
/// every flushed write, and gives the part its length.
#[test]
fn a_part_of_the_log_cut_short_when_its_server_ended_is_its_end() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 82, 20);
    disk.flush().expect("a flush");
    let end = stats(&first, "v-0").end;
    drop(disk);
    away(&first, Away::Killed);
    // As `cut_past` leaves it between its two lengths.
    let part = place
        .dir
        .path()
        .join("worker-0")
        .join("layers")
        .join("v-0")
        .join((end / place.segment).to_string());
    std::fs::OpenOptions::new()
        .write(true)
        .open(&part)
        .and_then(|file| file.set_len(end % place.segment))
        .expect("the part cut short");
    let again = place.worker("worker-0");
    let disk = again
        .warm(&volume)
        .expect("the disk is served after the start");
    model.check(&disk);
    assert_eq!(
        std::fs::metadata(&part).expect("the part").len(),
        place.segment,
        "the part has its length again"
    );
    drop(disk);
    let _ = again.stop();
}

/// A part in the middle of the log that ends early (a power loss took its
/// end), parts after it holding batches: the read back stops there, and
/// what the pool has of the log is read from it, so that the disk reads as
/// written; nothing is made up.
#[test]
fn a_part_in_the_middle_of_the_log_that_ends_early_stops_its_read_back_and_the_pool_has_the_rest() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    // No part is given back while it writes, and no checkpoint is taken
    // past its first: the part cut below is there, and the log past the
    // checkpoint is read back from the copy, as after a power loss before
    // the next checkpoint (one the copy's parts were synced for).
    first.hold_cleaning(true);
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    while stats(&first, "v-0").end < 3 * place.segment {
        scribble(&mut model, &disk, 83 + stats(&first, "v-0").end, 20);
    }
    first.hold_checkpoints(true);
    while stats(&first, "v-0").end < 6 * place.segment {
        scribble(&mut model, &disk, 183 + stats(&first, "v-0").end, 20);
    }
    disk.flush().expect("a flush");
    let since = Instant::now();
    while {
        let now = stats(&first, "v-0");
        now.pushed < now.end
    } {
        assert!(
            since.elapsed() < Duration::from_secs(60),
            "the log is pushed"
        );
        thread::sleep(Duration::from_millis(10));
    }
    drop(disk);
    away(&first, Away::Killed);
    let middle = middle_part_past(&place, 3);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&middle)
        .and_then(|file| file.set_len(0))
        .expect("the middle part cut short");
    let again = place.worker("worker-0");
    let disk = again
        .warm(&volume)
        .expect("the disk is served after the start");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// The lowest part of v-0's log on worker-0's disk past its first: one in
/// the middle of the log.
fn middle_part(place: &Place) -> std::path::PathBuf {
    middle_part_past(place, 0)
}

/// The lowest part of v-0's log on worker-0's disk past part `from` and
/// past the first of those: one in the middle of what lies there.
fn middle_part_past(place: &Place, from: u32) -> std::path::PathBuf {
    let dir = place.dir.path().join("worker-0").join("layers").join("v-0");
    let mut parts: Vec<u32> = std::fs::read_dir(&dir)
        .expect("the layer's dir")
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse::<u32>().ok())
        .filter(|ordinal| *ordinal >= from)
        .collect();
    parts.sort_unstable();
    assert!(
        parts.len() >= 3,
        "parts before, in and after the middle: {parts:?}"
    );
    dir.join(parts[1].to_string())
}

/// A part in the middle of the log that ends early, the pool having nothing
/// of what follows it (its writes never pushed, as a power loss before the
/// push leaves them): the disk is served from where that part ends, and the
/// parts after it that hold batches are set aside under names no part has,
/// never read as parts, and not removed.
#[test]
fn parts_past_a_part_that_ends_early_are_set_aside_and_not_read() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let failing = Arc::new(AtomicBool::new(true));
    let pool = Arc::new(PushesFail {
        pool: place.base(),
        failing: Arc::clone(&failing),
    });
    let first = place.worker_on("worker-0", pool as Arc<dyn PoolIo>);
    first.hold_cleaning(true);
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    while stats(&first, "v-0").end < 3 * place.segment {
        scribble(&mut model, &disk, 91 + stats(&first, "v-0").end, 20);
    }
    disk.flush().expect("a flush");
    drop(disk);
    away(&first, Away::Killed);
    let middle = middle_part(&place);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&middle)
        .and_then(|file| file.set_len(0))
        .expect("the middle part cut short");
    let dir = middle.parent().expect("the layer's dir").to_path_buf();
    let again = place.worker("worker-0");
    let disk = again
        .warm(&volume)
        .expect("the disk is served after the start");
    let names: Vec<String> = std::fs::read_dir(&dir)
        .expect("the layer's dir")
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .collect();
    let middle_ordinal: u32 = middle
        .file_name()
        .and_then(|name| name.to_str()?.parse().ok())
        .expect("a part's name");
    assert!(
        names.iter().any(|name| name.ends_with(".past-the-end")),
        "the parts after it are set aside: {names:?}"
    );
    assert!(
        !names
            .iter()
            .filter_map(|name| name.parse::<u32>().ok())
            .any(|ordinal| ordinal > middle_ordinal),
        "no part past it is left to be read: {names:?}"
    );
    drop(disk);
    let _ = again.stop();
}

/// A part of the log that cannot be opened (its mode 000, as for any
/// failure to open it or read its length) is no part that ends early: the
/// start fails, naming it, and every part is left as it was; once it can be
/// read, the next start serves the disk with every flushed write.
#[test]
fn a_part_of_the_log_that_cannot_be_opened_fails_the_start_and_nothing_is_cut() {
    use std::os::unix::fs::PermissionsExt as _;
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let failing = Arc::new(AtomicBool::new(true));
    let pool = Arc::new(PushesFail {
        pool: place.base(),
        failing: Arc::clone(&failing),
    });
    let first = place.worker_on("worker-0", pool as Arc<dyn PoolIo>);
    first.hold_cleaning(true);
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    while stats(&first, "v-0").end < 3 * place.segment {
        scribble(&mut model, &disk, 97 + stats(&first, "v-0").end, 20);
    }
    disk.flush().expect("a flush");
    drop(disk);
    away(&first, Away::Killed);
    let middle = middle_part(&place);
    let dir = middle.parent().expect("the layer's dir").to_path_buf();
    let names = || {
        let mut names: Vec<String> = std::fs::read_dir(&dir)
            .expect("the layer's dir")
            .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
            .collect();
        names.sort();
        names
    };
    let before = names();
    std::fs::set_permissions(&middle, std::fs::Permissions::from_mode(0o000)).expect("unreadable");
    let refused = place.worker("worker-0").warm(&volume).err();
    std::fs::set_permissions(&middle, std::fs::Permissions::from_mode(0o644)).expect("readable");
    assert!(
        refused.is_some(),
        "the start fails while the part cannot be opened"
    );
    assert_eq!(names(), before, "every part is left as it was");
    let again = place.worker("worker-0");
    let disk = again
        .warm(&volume)
        .expect("the disk is served once the part can be read");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// A copy whose record cannot be read once the storage server has started
/// (its mode 000, as for any failure to read it) is no copy of another
/// layer: the open fails and the copy is left as it was, never replaced from
/// the pool and removed; once the record can be read, the disk is served
/// with every flushed write.
#[test]
fn a_copy_whose_record_cannot_be_read_fails_the_open_and_is_left_as_it_was() {
    use std::os::unix::fs::PermissionsExt as _;
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let failing = Arc::new(AtomicBool::new(true));
    let pool = Arc::new(PushesFail {
        pool: place.base(),
        failing: Arc::clone(&failing),
    });
    let first = place.worker_on("worker-0", pool as Arc<dyn PoolIo>);
    first.hold_cleaning(true);
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    while stats(&first, "v-0").end < 3 * place.segment {
        scribble(&mut model, &disk, 131 + stats(&first, "v-0").end, 20);
    }
    disk.flush().expect("a flush");
    drop(disk);
    away(&first, Away::Killed);
    let dir = place.dir.path().join("worker-0").join("layers").join("v-0");
    let names = || {
        let mut names: Vec<String> = std::fs::read_dir(&dir)
            .expect("the layer's dir")
            .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
            .collect();
        names.sort();
        names
    };
    let before = names();
    let again = place.worker("worker-0");
    let record = dir.join("layer");
    std::fs::set_permissions(&record, std::fs::Permissions::from_mode(0o000)).expect("unreadable");
    let refused = again.warm(&volume).err();
    std::fs::set_permissions(&record, std::fs::Permissions::from_mode(0o644)).expect("readable");
    assert!(
        refused.is_some(),
        "the open fails while the record cannot be read"
    );
    assert_eq!(names(), before, "the copy is left as it was");
    let disk = again
        .warm(&volume)
        .expect("the disk is served once the record can be read");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// Two volumes this worker had open, written and killed, on a worker whose
/// pushes fail (what is written is only in its copies): the place, the
/// models of both disks, and the layers' root.
fn two_open_and_killed(place: &Place) -> (Model, Model, std::path::PathBuf) {
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    place
        .record
        .put("w", SIZE, &[], Some("w-0"), Some("worker-0"));
    let pool = Arc::new(PushesFail {
        pool: place.base(),
        failing: Arc::new(AtomicBool::new(true)),
    });
    let first = place.worker_on("worker-0", pool as Arc<dyn PoolIo>);
    first.hold_cleaning(true);
    let mut models = Vec::new();
    for (volume, layer) in [("v", "v-0"), ("w", "w-0")] {
        let disk = first.warm(&VolumeName::from(volume)).expect("warm");
        let mut model = Model::new(SIZE);
        while stats(&first, layer).end < 2 * place.segment {
            scribble(&mut model, &disk, 131 + stats(&first, layer).end, 20);
        }
        disk.flush().expect("a flush");
        models.push(model);
    }
    away(&first, Away::Killed);
    let w = models.pop().expect("w's model");
    let v = models.pop().expect("v's model");
    (v, w, place.dir.path().join("worker-0").join("layers"))
}

/// Every name and length under `dir`, to see nothing in it changed.
fn listed(dir: &std::path::Path) -> Vec<(String, u64)> {
    let mut found: Vec<(String, u64)> = std::fs::read_dir(dir)
        .expect("the dir")
        .filter_map(|entry| {
            let entry = entry.ok()?;
            Some((
                entry.file_name().into_string().ok()?,
                entry.metadata().ok()?.len(),
            ))
        })
        .collect();
    found.sort();
    found
}

/// A layer's dir whose link cannot be read keeps the storage server from
/// starting no more: the server starts, a disk new to it is served, the
/// dir is left as it is, and a disk the server had open, which a freeze here
/// that the cluster did not hear of could have gone on in that dir, is not
/// opened again (nothing is gone on in on the word that nothing follows it)
/// and says why, until the dir reads. Then it is served as it was.
#[test]
fn a_dir_whose_link_cannot_be_read_holds_only_the_disks_it_may_matter_to() {
    use std::os::unix::fs::PermissionsExt as _;
    let place = Place::small();
    let (v, w, root) = two_open_and_killed(&place);
    let stray = root.join("x-1");
    std::fs::create_dir(&stray).expect("a dir");
    std::fs::write(stray.join("follows"), "z-0\nx-1\n").expect("a link");
    let link = stray.join("follows");
    std::fs::set_permissions(&link, std::fs::Permissions::from_mode(0o000)).expect("unreadable");
    let before = listed(&stray);
    let again = place.worker("worker-0");
    place.record.put("n", SIZE, &[], Some("n-0"), None);
    let new = again
        .warm(&VolumeName::from("n"))
        .expect("a disk new to the server is served");
    let mut fresh = Model::new(SIZE);
    scribble(&mut fresh, &new, 7, 20);
    fresh.check(&new);
    let refused = again
        .warm(&VolumeName::from("v"))
        .err()
        .expect("a disk the server had open is not opened while a link cannot be read");
    let said = refused.to_string();
    assert!(
        said.contains("x-1") && said.contains("cannot be read") && said.contains("tried again"),
        "it says why: {said}"
    );
    assert_eq!(listed(&stray), before, "nothing in the dir changed");
    std::fs::set_permissions(&link, std::fs::Permissions::from_mode(0o644)).expect("readable");
    for (volume, model) in [("v", &v), ("w", &w)] {
        let disk = again
            .warm(&VolumeName::from(volume))
            .expect("served once the link reads");
        model.check(&disk);
    }
    fresh.check(&new);
    let _ = again.stop();
}

/// The record of a disk's own layer that cannot be read: the server starts,
/// that disk is refused saying which layer, nothing of its copy changes,
/// and once it reads it is served as it was.
#[test]
fn a_layer_whose_record_cannot_be_read_holds_its_disk_and_the_server_starts() {
    use std::os::unix::fs::PermissionsExt as _;
    let place = Place::small();
    let (v, w, root) = two_open_and_killed(&place);
    let dir = root.join("v-0");
    let record = dir.join("layer");
    let before = listed(&dir);
    std::fs::set_permissions(&record, std::fs::Permissions::from_mode(0o000)).expect("unreadable");
    let again = place.worker("worker-0");
    place.record.put("n", SIZE, &[], Some("n-0"), None);
    again
        .warm(&VolumeName::from("n"))
        .expect("a disk new to the server is served");
    let refused = again
        .warm(&VolumeName::from("v"))
        .err()
        .expect("the disk whose layer cannot be read is refused");
    let said = refused.to_string();
    assert!(
        said.contains("v-0") && said.contains("cannot be read"),
        "it says which layer: {said}"
    );
    assert!(
        again.warm(&VolumeName::from("w")).is_err(),
        "a disk the server had open is not opened again while any layer's dir cannot be read"
    );
    std::fs::set_permissions(&record, std::fs::Permissions::from_mode(0o644)).expect("readable");
    assert_eq!(listed(&dir), before, "nothing in its copy changed");
    for (volume, model) in [("v", &v), ("w", &w)] {
        let disk = again
            .warm(&VolumeName::from(volume))
            .expect("served once the record reads");
        model.check(&disk);
    }
    let _ = again.stop();
}

/// The layer a missed freeze made, held aside by an open a kill cut short,
/// that cannot be put back as the server starts: its link moved with it, so
/// what follows which here is not known, and the start fails naming it, as
/// before, with nothing of the copy changed and nothing made in its place.
/// Once it can be put back, the start puts it back and the disk goes on in
/// it, every flushed write read back.
#[test]
fn a_held_copy_that_cannot_be_put_back_fails_the_start_naming_it() {
    use std::os::unix::fs::PermissionsExt as _;
    let place = Place::small();
    let model = a_missed_freeze_killed(&place);
    let layers = place.dir.path().join("worker-0").join("layers");
    let holding = layers.join("%held");
    std::fs::create_dir_all(&holding).expect("the holding dir");
    std::fs::rename(layers.join("v-1"), holding.join("v-1")).expect("v-1 held aside");
    let before = listed(&holding.join("v-1"));
    std::fs::set_permissions(&holding, std::fs::Permissions::from_mode(0o500)).expect("fixed");
    let failed = started(&place).err();
    std::fs::set_permissions(&holding, std::fs::Permissions::from_mode(0o755)).expect("free");
    let said = failed
        .expect("the start fails while a held copy cannot be put back")
        .to_string();
    assert!(
        said.contains("v-1") && said.contains("putting"),
        "it says which: {said}"
    );
    assert_eq!(
        listed(&holding.join("v-1")),
        before,
        "nothing of the copy changed"
    );
    assert!(!layers.join("v-1").exists(), "nothing is made in its place");
    let again = started(&place).expect("the start puts it back");
    let disk = again
        .warm(&VolumeName::from("v"))
        .expect("the disk is had again");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// The record of what was opened live while a dir could not be read that
/// cannot be written: a live open it holds already goes on, as nothing is
/// to be added; one that would add to it is refused saying so, and goes on
/// once it can be written.
#[test]
fn a_record_of_live_opens_that_cannot_be_written_refuses_only_the_opens_it_must_take() {
    use std::os::unix::fs::PermissionsExt as _;
    let place = Place::small();
    let root = place.dir.path().join("worker-0").join("layers");
    let first = place.worker("worker-0");
    let stray = root.join("x-1");
    std::fs::create_dir(&stray).expect("a dir");
    std::fs::write(stray.join("follows"), "z-0\nx-1\n").expect("a link");
    let link = stray.join("follows");
    std::fs::set_permissions(&link, std::fs::Permissions::from_mode(0o000)).expect("unreadable");
    let _ = first.stop();
    let first = place.worker("worker-0");
    place.record.put("n", SIZE, &[], Some("n-0"), None);
    let disk = first
        .warm(&VolumeName::from("n"))
        .expect("a disk new to the server is served, recorded");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 9, 20);
    disk.flush().expect("a flush");
    drop(disk);
    away(&first, Away::Killed);
    let blocked = root.join("%opened-while-unread.new");
    std::fs::create_dir(&blocked).expect("the record cannot be rewritten");
    let again = place.worker("worker-0");
    let disk = again
        .warm(&VolumeName::from("n"))
        .expect("a live open the record holds already goes on");
    model.check(&disk);
    place.record.put("m", SIZE, &[], Some("m-0"), None);
    let refused = again
        .warm(&VolumeName::from("m"))
        .err()
        .expect("a live open the record must take is refused while it cannot be written");
    let said = refused.to_string();
    assert!(
        said.contains("m-0") && said.contains("%opened-while-unread"),
        "it says why: {said}"
    );
    std::fs::remove_dir(&blocked).expect("written again");
    again
        .warm(&VolumeName::from("m"))
        .expect("served once the record can be written");
    std::fs::set_permissions(&link, std::fs::Permissions::from_mode(0o644)).expect("readable");
    let _ = again.stop();
}

/// A layer opened live here while a dir could not be read, which that dir
/// is found to say it follows once it reads: the link is of an older life
/// of the layer (a freeze here the cluster did not hear of, the layer gone
/// on with since), and is taken away for good. A start after never goes on
/// in that dir over what was written to the layer since.
#[test]
fn a_link_read_late_to_a_layer_opened_live_meanwhile_is_never_gone_on_in() {
    use std::os::unix::fs::PermissionsExt as _;
    let place = Place::small();
    let volume = VolumeName::from("n");
    let pool = Arc::new(PushesFail {
        pool: place.base(),
        failing: Arc::new(AtomicBool::new(true)),
    });
    let worker = || place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    place
        .record
        .put("n", SIZE, &[], Some("n-0"), Some("worker-0"));
    // An older life: frozen here into x-1, which takes a write the cluster
    // never hears of.
    let first = worker();
    first.hold_cleaning(true);
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    model.write(&disk, 0, &pattern(1, 64 << 10));
    disk.flush().expect("a flush");
    first
        .freeze(&volume, LayerName::from("x-1"))
        .expect("a freeze");
    disk.write(0, &pattern(2, 64 << 10))
        .expect("a write to x-1");
    disk.flush().expect("a flush");
    drop(disk);
    away(&first, Away::Killed);
    // The cluster goes on with n-0 as if the freeze never was; x-1 cannot be
    // read as the server starts.
    place.record.put("n", SIZE, &[], Some("n-0"), None);
    let root = place.dir.path().join("worker-0").join("layers");
    let link = root.join("x-1").join("follows");
    std::fs::set_permissions(&link, std::fs::Permissions::from_mode(0o000)).expect("unreadable");
    let again = worker();
    again.hold_cleaning(true);
    let disk = again
        .warm(&volume)
        .expect("opened live while x-1 cannot be read");
    model.write(&disk, 0, &pattern(3, 64 << 10));
    disk.flush().expect("a flush");
    drop(disk);
    std::fs::set_permissions(&link, std::fs::Permissions::from_mode(0o644)).expect("readable");
    place.record.put("m", SIZE, &[], Some("m-0"), None);
    again
        .warm(&VolumeName::from("m"))
        .expect("an open reads the dir again");
    away(&again, Away::Killed);
    let into_x1 = || {
        place
            .record
            .told()
            .iter()
            .filter(|told| matches!(told, Told::Frozen { live, .. } if live.as_str() == "x-1"))
            .count()
    };
    let before = into_x1();
    place
        .record
        .put("n", SIZE, &[], Some("n-0"), Some("worker-0"));
    let last = worker();
    let disk = last.warm(&volume).expect("the disk it had open is served");
    assert_eq!(
        into_x1(),
        before,
        "the disk is not gone on in the layer an older life of its live layer was frozen into"
    );
    model.check(&disk);
    drop(disk);
    let _ = last.stop();
}

/// A frozen layer's copy held aside here by an open that did not finish (a
/// made-up copy here, one marker in it): a frozen open of that layer, a disk
/// whose chain holds it, is refused while it is held, and nothing of the
/// layer is made in the root, or the next start would put the older copy
/// over it. The start puts it back; the copy does not fit, is set aside,
/// and the disk is served from the pool as written.
#[test]
fn a_frozen_layer_held_aside_is_not_opened_until_the_start_puts_it_back() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place.record.put("v", SIZE, &[], Some("v-0"), None);
    let first = place.worker("worker-0");
    let disk = first.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 71, 50);
    disk.flush().expect("a flush");
    first
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze");
    place.record.put("v", SIZE, &["v-0"], Some("v-1"), None);
    settle(&first);
    drop(disk);
    first.drop_volume(&volume).expect("drop");
    let _ = first.stop();
    let root = place.dir.path().join("worker-0").join("layers");
    let again = place.worker("worker-0");
    // As an open whose last step and whose putting back both failed leaves
    // it.
    let _ = std::fs::remove_dir_all(root.join("v-0"));
    let held = root.join("%held").join("v-0");
    std::fs::create_dir_all(&held).expect("held aside");
    std::fs::write(held.join("marker"), b"the older copy").expect("a marker");
    place.record.put("c", SIZE, &["v-0"], Some("c-0"), None);
    let refused = again
        .warm(&VolumeName::from("c"))
        .err()
        .expect("a disk over a frozen layer held aside is refused");
    let said = refused.to_string();
    assert!(
        said.contains("v-0") && said.contains("held aside"),
        "it says why: {said}"
    );
    assert!(
        !root.join("v-0").exists(),
        "nothing of v-0 is made in the root"
    );
    assert!(held.join("marker").exists(), "the held copy is as it was");
    let _ = again.stop();
    let last = place.worker("worker-0");
    let disk = last
        .warm(&VolumeName::from("c"))
        .expect("served once the start has put the copy back");
    model.check(&disk);
    drop(disk);
    let _ = last.stop();
}

/// A dir unread in one life, with a layer opened live meanwhile, that
/// reads at the next start: what was recorded of it is applied, and its
/// lines leave the record, so they never count toward its bound.
#[test]
fn a_dir_unread_in_a_life_that_reads_at_the_next_start_leaves_the_record() {
    use std::os::unix::fs::PermissionsExt as _;
    let place = Place::small();
    let root = place.dir.path().join("worker-0").join("layers");
    let _ = place.worker("worker-0").stop();
    let stray = root.join("x-1");
    std::fs::create_dir(&stray).expect("a dir");
    std::fs::write(stray.join("follows"), "z-0\nx-1\n").expect("a link");
    let link = stray.join("follows");
    std::fs::set_permissions(&link, std::fs::Permissions::from_mode(0o000)).expect("unreadable");
    let first = place.worker("worker-0");
    place.record.put("n", SIZE, &[], Some("n-0"), None);
    drop(
        first
            .warm(&VolumeName::from("n"))
            .expect("a disk new to the server is served, recorded"),
    );
    away(&first, Away::Killed);
    let record = root.join("%opened-while-unread");
    assert!(record.exists(), "the live open is recorded");
    std::fs::set_permissions(&link, std::fs::Permissions::from_mode(0o644)).expect("readable");
    let again = place.worker("worker-0");
    assert!(
        !record.exists(),
        "the dir read at the start leaves the record"
    );
    let _ = again.stop();
}

/// The layer a missed freeze made, held aside by an open a kill cut short,
/// put back as the server starts with a link that cannot be read (its
/// `follows` 0o000): the start goes on, the dir held as unread like any
/// found so at the start; the disk the server had open waits, naming it,
/// and nothing of the copy changes. Once the link reads, the disk goes on
/// in the follower, every flushed write read back.
#[test]
fn a_held_copy_put_back_with_a_link_that_cannot_be_read_is_waited_for() {
    use std::os::unix::fs::PermissionsExt as _;
    let place = Place::small();
    let model = a_missed_freeze_killed(&place);
    let layers = place.dir.path().join("worker-0").join("layers");
    let holding = layers.join("%held");
    std::fs::create_dir_all(&holding).expect("the holding dir");
    std::fs::rename(layers.join("v-1"), holding.join("v-1")).expect("v-1 held aside");
    let link = layers.join("v-1").join("follows");
    std::fs::set_permissions(
        holding.join("v-1").join("follows"),
        std::fs::Permissions::from_mode(0o000),
    )
    .expect("unreadable");
    let again = started(&place).expect("the start goes on");
    assert!(link.exists(), "the copy is put back under its own name");
    let before = listed(&layers.join("v-1"));
    let refused = again
        .warm(&VolumeName::from("v"))
        .err()
        .expect("the disk the server had open waits while the link cannot be read");
    let said = refused.to_string();
    assert!(
        said.contains("v-1") && said.contains("cannot be read"),
        "it says which: {said}"
    );
    assert_eq!(
        listed(&layers.join("v-1")),
        before,
        "nothing of the copy changed"
    );
    std::fs::set_permissions(&link, std::fs::Permissions::from_mode(0o644)).expect("readable");
    let disk = again
        .warm(&VolumeName::from("v"))
        .expect("the disk goes on once the link reads");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}
