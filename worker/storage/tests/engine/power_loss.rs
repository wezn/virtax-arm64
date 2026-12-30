//! A worker whose host loses its power, not only its program: what it had on
//! its own disk and had not made safe there is gone (see
//! `virtax_storage::durable`). The pool loses nothing.

use super::*;
use virtax_storage::durable::{
    PowerLoss, copy_syncs, fail_records, fail_syncs, reclaims, slow_copies, slow_starts,
    slow_syncs, watch,
};

const SIZE: u64 = 32 * MIB;

/// The worker's own disk in `place`, watched for what is made safe on it
/// from now on: before the worker first starts.
fn watched(place: &Place, node: &str) -> std::path::PathBuf {
    let root = place.dir.path().join(node);
    std::fs::create_dir_all(&root).expect("the worker's disk");
    watch(&root);
    root
}

/// The power of the worker with `engine`, whose disk is `root`, goes now;
/// its program ends with it, and it comes back with what was made safe.
fn power_lost(root: &std::path::Path, engine: Arc<Engine>, power: &Powered) -> usize {
    let loss = power.cut(root);
    let _ = engine.stop();
    drop(engine);
    comes_back(loss)
}

/// What the power loss took: with VIRTAX_TEST_NO_POWER_LOSS, nothing (a
/// control: the program ended, the kernel kept its cache).
fn comes_back(loss: PowerLoss) -> usize {
    match std::env::var_os("VIRTAX_TEST_NO_POWER_LOSS") {
        Some(_) => 1,
        None => loss.come_back().expect("the worker's disk comes back"),
    }
}

/// What a power loss can take of a whole layer's copy that an older build
/// left: its own log past the newest checkpoint, which synced what lies
/// before it. Each of the copy's segment files is zeroed from there on.
fn taken_past(copy: &std::path::Path, checkpoint: u64, segment: u64) {
    for entry in std::fs::read_dir(copy).expect("the copy") {
        let entry = entry.expect("an entry");
        let Ok(ordinal) = entry.file_name().to_string_lossy().parse::<u64>() else {
            continue;
        };
        let from = checkpoint.max(ordinal * segment) - ordinal * segment;
        if from < segment {
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(entry.path())
                .expect("a segment");
            std::os::unix::fs::FileExt::write_all_at(
                &file,
                &vec![0; (segment - from) as usize],
                from,
            )
            .expect("taken past the checkpoint");
        }
    }
}

/// How many 4 KiB blocks of `disk` read otherwise than the model says.
fn differing(model: &Model, disk: &Disk) -> usize {
    let mut read = vec![0; model.bytes.len()];
    disk.read(0, &mut read).expect("a read");
    read.chunks(4096)
        .zip(model.bytes.chunks(4096))
        .filter(|(read, model)| read != model)
        .count()
}

fn until_whole(place: &Place, layer: &str) {
    let since = Instant::now();
    while !place.record.whole(&AnyLayer::Disk(LayerName::from(layer))) {
        assert!(
            since.elapsed() < Duration::from_secs(60),
            "{layer} is told whole"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

/// Claim 1 of the issue: a frozen layer told whole, read on the worker that
/// wrote it after its power came back, reads as the pool has it.
#[test]
fn a_layer_whole_in_the_pool_reads_as_written_on_its_writer_after_a_power_loss() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    // Less than a segment of log: no checkpoint is due, as a machine that
    // wrote a file and was captured soon after.
    scribble(&mut model, &disk, 31, 12);
    disk.flush().expect("a flush");
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("a freeze");
    until_whole(&place, "v-0");
    drop(disk);
    let lost = power_lost(&root, engine, &power);
    assert!(lost > 0, "the power loss took something");
    // A disk of the whole layer, on the other worker and on this one.
    place
        .record
        .put("elsewhere", SIZE, &["v-0"], Some("e-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let elsewhere = other.warm(&VolumeName::from("elsewhere")).expect("warm");
    assert_eq!(
        differing(&model, &elsewhere),
        0,
        "the other worker reads the layer as written"
    );
    place
        .record
        .put("here", SIZE, &["v-0"], Some("h-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let here = engine.warm(&VolumeName::from("here")).expect("warm");
    assert_eq!(
        differing(&model, &here),
        0,
        "its writer reads the layer as written"
    );
    let _ = engine.stop();
    let _ = other.stop();
}

/// Writes to a live layer, all of them in the pool, with too little log for
/// a checkpoint, as a machine that flushed a line a second: the worker's own
/// copy of them is not made safe yet.
fn written_and_pushed(place: &Place, engine: &Engine, model: &mut Model) -> u64 {
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    scribble(model, &disk, 41, 12);
    disk.flush().expect("a flush");
    settle(engine);
    let now = stats(engine, "v-0");
    assert!(
        now.pushed >= now.end,
        "all of the log is in the pool: {now:?}"
    );
    let _ = place;
    now.end
}

/// Claim 2 of the issue: a live layer whose writes are in the pool is
/// carried on, after its worker's power came back, with all of them.
#[test]
fn a_live_layer_is_carried_on_with_what_the_pool_has_after_a_power_loss() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    let mut model = Model::new(SIZE);
    let end = written_and_pushed(&place, &engine, &mut model);
    assert!(
        power_lost(&root, engine, &power) > 0,
        "the power loss took something"
    );
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    assert_eq!(differing(&model, &disk), 0, "the disk reads as written");
    // The layer's log ends no shorter than it did, though the copy was cut
    // below it: a freeze that asks whether the layer was written finds what
    // the pool has.
    assert!(
        stats(&engine, "v-0").end >= end,
        "the log ends at {end} at least, as it did: {}",
        stats(&engine, "v-0").end
    );
    drop(disk);
    let _ = engine.stop();
}

/// Claim 2, for a layer frozen and not yet told whole when the power went:
/// told whole after, it has every write the pool had, on every worker.
#[test]
fn a_layer_frozen_before_a_power_loss_is_told_whole_with_every_write_in_the_pool() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let gated = Arc::new(WritesHeld::new(Arc::clone(&power) as Arc<dyn PoolIo>));
    gated.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let mut model = Model::new(SIZE);
    written_and_pushed(&place, &engine, &mut model);
    // The pool takes nothing more: the frozen layer's map does not reach it
    // before the power goes.
    gated.hold();
    let freezing = {
        let engine = Arc::clone(&engine);
        thread::spawn(move || {
            let _ = engine.freeze(&VolumeName::from("v"), LayerName::from("v-1"));
        })
    };
    let since = Instant::now();
    while !place
        .record
        .told()
        .iter()
        .any(|told| matches!(told, Told::Frozen { volume, .. } if volume.as_str() == "v"))
    {
        assert!(since.elapsed() < Duration::from_secs(30), "v is frozen");
        thread::sleep(Duration::from_millis(10));
    }
    assert!(!place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))));
    // The cluster agrees the freeze it was told.
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    let loss = power.cut(&root);
    gated.fail();
    let _ = engine.stop();
    drop(engine);
    freezing.join().expect("the freeze");
    assert!(comes_back(loss) > 0, "the power loss took something");
    let engine = place.worker("worker-0");
    let _ = engine.warm(&VolumeName::from("v")).expect("warm");
    until_whole(&place, "v-0");
    place
        .record
        .put("elsewhere", SIZE, &["v-0"], Some("e-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let elsewhere = other.warm(&VolumeName::from("elsewhere")).expect("warm");
    assert_eq!(
        differing(&model, &elsewhere),
        0,
        "the layer told whole has every write the pool had"
    );
    let _ = engine.stop();
    let _ = other.stop();
}

/// Claim 3 of the issue: a volume whose worker's power came back is let go
/// for a switch at the furthest the pool has of its live layer, and another
/// worker reads it up to there.
#[test]
fn a_volume_let_go_after_a_power_loss_is_read_by_another_worker_up_to_where_it_was_let_go() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    let mut model = Model::new(SIZE);
    written_and_pushed(&place, &engine, &mut model);
    assert!(
        power_lost(&root, engine, &power) > 0,
        "the power loss took something"
    );
    let source = place.worker("worker-0");
    let _ = source.warm(&volume).expect("warm");
    let destination = place.worker("worker-1");
    destination.follow(&volume, None).expect("a follow");
    let released = source
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    let handed = destination
        .follow(&volume, Some(released.tail.end))
        .expect("read up to where it was let go");
    // As the worker asks of a switch: read exactly to the batch let go at.
    assert_eq!(
        handed.seq, released.tail.seq,
        "the other worker reads the live layer to the batch it was let go at"
    );
    assert!(
        released.tail.seq >= 12,
        "it was let go with every batch the pool has ({})",
        released.tail.seq
    );
    let _ = source.stop();
    let _ = destination.stop();
}

/// The case the issue left: a layer frozen while nothing of its log had
/// reached the pool, and the power gone after the freeze was told. Where it
/// ends was recorded safe before the freeze was told, so it is never told
/// whole short of it: whole with every write, or never whole.
#[test]
fn a_layer_frozen_with_nothing_pushed_is_never_told_whole_short_after_a_power_loss() {
    let (place, model, engine) = frozen_with_nothing_pushed(true);
    let since = Instant::now();
    while since.elapsed() < Duration::from_secs(5)
        && !place.record.whole(&AnyLayer::Disk(LayerName::from("v-0")))
    {
        thread::sleep(Duration::from_millis(20));
    }
    if place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))) {
        place
            .record
            .put("elsewhere", SIZE, &["v-0"], Some("e-0"), Some("worker-1"));
        let other = place.worker("worker-1");
        let elsewhere = other.warm(&VolumeName::from("elsewhere")).expect("warm");
        assert_eq!(
            differing(&model, &elsewhere),
            0,
            "told whole, the layer has every write"
        );
        let _ = other.stop();
    }
    let _ = engine.stop();
}

/// A layer frozen with nothing of its log in the pool, whose copy the power
/// loss took whole (none of it synced yet): neither the copy nor the pool
/// reaches where the freeze recorded it ends, and it is never told whole.
#[test]
fn a_layer_whose_recorded_end_nothing_reaches_is_never_told_whole() {
    let (place, _, engine) = frozen_with_nothing_pushed(false);
    thread::sleep(Duration::from_secs(3));
    assert!(
        !place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))),
        "the layer is not told whole"
    );
    let _ = engine.stop();
}

/// v-0 written with the pool holding every push back, frozen, and the power
/// lost; then worker-0 back with the pool whole, v warmed again. With
/// `as_modelled`, the power loss takes what was not made safe; otherwise it
/// takes the copy's log whole, though the record of where it ends stays.
fn frozen_with_nothing_pushed(as_modelled: bool) -> (Place, Model, Arc<Engine>) {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let gated = Arc::new(WritesHeld::new(Arc::clone(&power) as Arc<dyn PoolIo>));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 51, 12);
    disk.flush().expect("a flush");
    let now = stats(&engine, "v-0");
    assert!(
        now.pushed < now.end,
        "the pool has not all of the log: {now:?}"
    );
    drop(disk);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("a freeze");
    assert!(!place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))));
    // The cluster agrees the freeze it was told.
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    let loss = power.cut(&root);
    gated.fail();
    let _ = engine.stop();
    drop(engine);
    comes_back(loss);
    if !as_modelled {
        let copy = root.join("layers").join("v-0");
        for entry in std::fs::read_dir(&copy).expect("the copy") {
            let entry = entry.expect("an entry");
            if entry.file_name().to_string_lossy().parse::<u32>().is_ok() {
                let len = entry.metadata().expect("its length").len();
                std::fs::write(entry.path(), vec![0; len as usize]).expect("taken");
            }
        }
    }
    let engine = place.worker("worker-0");
    let _ = engine.warm(&VolumeName::from("v")).expect("warm");
    (place, model, engine)
}

/// A copy that holds more of a live layer than the pool (written out at a
/// clean stop, with the push behind) is still the one the layer is carried
/// on from: the pool is read in its place only where it has more.
#[test]
fn a_copy_written_out_past_the_pool_is_kept_at_a_restart() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 61, 12);
    disk.flush().expect("a flush");
    let now = stats(&engine, "v-0");
    assert!(
        now.pushed < now.end,
        "the pool has not all of the log: {now:?}"
    );
    drop(disk);
    engine.write_out();
    gated.fail();
    let _ = engine.stop();
    drop(engine);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    assert_eq!(differing(&model, &disk), 0, "the disk reads as written");
    drop(disk);
    let _ = engine.stop();
}

/// A copy held aside by an open that the power loss cut short is put back as
/// the engine starts: it is no safer than any copy, and the layer is carried
/// on from the pool where the pool has more.
#[test]
fn a_copy_held_aside_when_the_power_went_is_not_read_past_what_the_pool_has() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    let mut model = Model::new(SIZE);
    written_and_pushed(&place, &engine, &mut model);
    assert!(
        power_lost(&root, engine, &power) > 0,
        "the power loss took something"
    );
    let layers = root.join("layers");
    std::fs::create_dir_all(layers.join("%held")).expect("the holding");
    std::fs::rename(layers.join("v-0"), layers.join("%held").join("v-0"))
        .expect("the copy held aside");
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    assert_eq!(differing(&model, &disk), 0, "the disk reads as written");
    drop(disk);
    let _ = engine.stop();
}

/// A copy read back after a crash of the program alone (the kernel's cache
/// kept, nothing of it made safe yet) is made safe before its layer is told
/// whole: a power loss after that leaves the layer reading as written on
/// this worker too.
#[test]
fn a_copy_read_back_after_a_crash_is_made_safe_before_its_layer_is_told_whole() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let mut model = Model::new(SIZE);
    written_and_pushed(&place, &engine, &mut model);
    // The program ends; the host keeps its power.
    let _ = engine.stop();
    drop(engine);
    let power = Powered::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    let _ = engine.warm(&VolumeName::from("v")).expect("warm");
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("a freeze");
    until_whole(&place, "v-0");
    power_lost(&root, engine, &power);
    place
        .record
        .put("here", SIZE, &["v-0"], Some("h-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let here = engine.warm(&VolumeName::from("here")).expect("warm");
    assert_eq!(
        differing(&model, &here),
        0,
        "its writer reads the layer as written"
    );
    drop(here);
    let _ = engine.stop();
}

/// The median of `runs`, in milliseconds.
fn median(mut runs: Vec<Duration>) -> f64 {
    runs.sort();
    runs[runs.len() / 2].as_secs_f64() * 1000.0
}

/// A bench, run by hand, for what making a frozen layer's end safe costs:
/// a capture's hold (the freeze, up to Frozen told), a point's readiness (up
/// to Whole told), and a disk's write throughput with a freeze every 2 s. The
/// segments and chunks are the storage server's own.
#[test]
#[ignore = "a bench, run by hand"]
fn the_costs_of_a_frozen_layers_end_made_safe() {
    let place = Place::new(
        16 << 30,
        virtax_storage::engine::SEGMENT,
        virtax_storage::engine::CHUNK,
    );
    // With VIRTAX_TEST_FILE_MS, each command of the file pool takes that
    // long: a pool the push falls behind on.
    if let Some(ms) = std::env::var("VIRTAX_TEST_FILE_MS")
        .ok()
        .and_then(|ms| ms.parse().ok())
    {
        place.pool.set_delay(Duration::from_millis(ms));
    }
    let disk_size: u64 = 1 << 30;
    place
        .record
        .put("v", disk_size, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut frozen: Vec<String> = Vec::new();
    let mut next = 0u32;
    let freeze = |frozen: &mut Vec<String>, next: &mut u32| -> (Duration, String) {
        let old = format!("v-{next}");
        *next += 1;
        let live = format!("v-{next}");
        let started = Instant::now();
        engine
            .freeze(&VolumeName::from("v"), LayerName::from(live.as_str()))
            .expect("a freeze");
        let took = started.elapsed();
        frozen.push(old.clone());
        let chain: Vec<&str> = frozen.iter().map(String::as_str).collect();
        place
            .record
            .put("v", disk_size, &chain, Some(&live), Some("worker-0"));
        (took, old)
    };
    let write_mb = |disk: &Disk, mb: u64, seed: u64| {
        for at in 0..mb {
            disk.write((at * MIB) % disk_size, &pattern(seed + at, MIB as usize))
                .expect("a write");
        }
    };
    let mut table = Vec::new();
    // (a) the hold, the disk idle and all of it pushed.
    let mut held = Vec::new();
    for round in 0..5 {
        write_mb(&disk, 4, 100 + round);
        settle(&engine);
        held.push(freeze(&mut frozen, &mut next).0);
    }
    table.push(("hold, idle", median(held)));
    eprintln!("BENCH hold, idle: {:.1} ms", table[table.len() - 1].1);
    // (a) the hold under a writer as fast as it can, the push behind.
    let mut held = Vec::new();
    for round in 0..5 {
        let stop = Arc::new(AtomicBool::new(false));
        let writing = {
            let disk = Arc::clone(&disk);
            let stop = Arc::clone(&stop);
            thread::spawn(move || {
                let mut at = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let _ = disk.write((at * MIB) % disk_size, &pattern(at + round, MIB as usize));
                    at += 1;
                }
            })
        };
        thread::sleep(Duration::from_secs(2));
        held.push(freeze(&mut frozen, &mut next).0);
        stop.store(true, Ordering::Relaxed);
        writing.join().expect("the writer");
        settle(&engine);
    }
    table.push(("hold, a fast writer", median(held)));
    eprintln!(
        "BENCH hold, a fast writer: {:.1} ms",
        table[table.len() - 1].1
    );
    // (b) the readiness, after 0, 20 and 200 MB written just before.
    for mb in [0u64, 20, 200] {
        let mut ready = Vec::new();
        for round in 0..5 {
            settle(&engine);
            write_mb(&disk, mb, 1000 + round);
            let started = Instant::now();
            let (_, old) = freeze(&mut frozen, &mut next);
            until_whole(&place, &old);
            ready.push(started.elapsed());
        }
        table.push((
            match mb {
                0 => "ready, 0 MB",
                20 => "ready, 20 MB",
                _ => "ready, 200 MB",
            },
            median(ready),
        ));
        eprintln!("BENCH ready, {mb} MB: {:.1} ms", table[table.len() - 1].1);
    }
    // (c) throughput, a freeze every 2 s for 20 s.
    let written = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let writing = {
        let disk = Arc::clone(&disk);
        let stop = Arc::clone(&stop);
        let written = Arc::clone(&written);
        thread::spawn(move || {
            let mut at = 0u64;
            while !stop.load(Ordering::Relaxed) {
                if disk
                    .write((at * MIB) % disk_size, &pattern(at, MIB as usize))
                    .is_ok()
                {
                    written.fetch_add(1, Ordering::Relaxed);
                }
                at += 1;
            }
        })
    };
    // At most 20 s, and at most VIRTAX_BENCH_BYTES (4 GiB) written: every
    // layer frozen stays in the pool, which a fast disk would fill.
    let most: u64 = std::env::var("VIRTAX_BENCH_BYTES")
        .ok()
        .and_then(|bytes| bytes.parse().ok())
        .unwrap_or(4 << 30);
    let started = Instant::now();
    let mut frozen_at = Instant::now();
    while started.elapsed() < Duration::from_secs(20)
        && written.load(Ordering::Relaxed) * MIB < most
    {
        thread::sleep(Duration::from_millis(50));
        if frozen_at.elapsed() >= Duration::from_secs(2) {
            freeze(&mut frozen, &mut next);
            frozen_at = Instant::now();
        }
    }
    stop.store(true, Ordering::Relaxed);
    writing.join().expect("the writer");
    let mbps = written.load(Ordering::Relaxed) as f64 / started.elapsed().as_secs_f64();
    eprintln!("BENCH throughput, a freeze every 2 s: {mbps:.0} MB/s");
    drop(disk);
    let _ = engine.stop();
}

/// A whole layer's copy that an older build left, never recorded made safe,
/// is not read past what it fetched: after a power loss took it, the layer
/// reads on its writer as the pool has it.
#[test]
fn a_whole_copy_an_older_build_left_is_read_from_the_pool_after_a_power_loss() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 71, 12);
    drop(disk);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("a freeze");
    until_whole(&place, "v-0");
    // A checkpoint the push took (one at the layer's end, on a loaded host)
    // synced what lies before it: a power loss takes only what lies past it.
    let checkpoint = stats(&engine, "v-0").checkpoint;
    let _ = engine.stop();
    drop(engine);
    // As an older build left it: no record that the copy was made safe, and
    // nothing of its log past the newest checkpoint made safe either.
    let copy = root.join("layers").join("v-0");
    std::fs::remove_file(copy.join("safe")).expect("the record of the copy made safe");
    std::fs::remove_file(copy.join("frozen")).expect("the record of where it ends");
    taken_past(&copy, checkpoint, 4 * MIB);
    place
        .record
        .put("here", SIZE, &["v-0"], Some("h-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let here = engine.warm(&VolumeName::from("here")).expect("warm");
    assert_eq!(
        differing(&model, &here),
        0,
        "its writer reads the layer as written"
    );
    drop(here);
    let _ = engine.stop();
}

/// A bench, run by hand, for what the healing of copies an older build left
/// costs: a worker with `LAYERS` frozen layers it wrote, each whole, kept on
/// its disk; its first and second read of each, after the upgrade, of copies
/// recorded made safe and of copies an older build left unrecorded.
#[test]
#[ignore = "a bench, run by hand"]
fn the_costs_of_healing_copies_an_older_build_left() {
    const LAYERS: usize = 8;
    const WRITTEN: u64 = 256 * MIB;
    for older in [false, true] {
        let place = Place::new(
            16 << 30,
            virtax_storage::engine::SEGMENT,
            virtax_storage::engine::CHUNK,
        );
        let root = place.dir.path().join("worker-0");
        let engine = place.worker("worker-0");
        for index in 0..LAYERS {
            let volume = format!("v{index}");
            let live = format!("v{index}-0");
            place
                .record
                .put(&volume, WRITTEN, &[], Some(&live), Some("worker-0"));
            let disk = engine
                .warm(&VolumeName::from(volume.as_str()))
                .expect("warm");
            for at in 0..WRITTEN / MIB {
                disk.write(at * MIB, &pattern(at + index as u64, MIB as usize))
                    .expect("a write");
            }
            drop(disk);
            let next = format!("v{index}-1");
            engine
                .freeze(
                    &VolumeName::from(volume.as_str()),
                    LayerName::from(next.as_str()),
                )
                .expect("a freeze");
            place.record.put(
                &volume,
                WRITTEN,
                &[live.as_str()],
                Some(&next),
                Some("worker-0"),
            );
            until_whole(&place, &live);
        }
        let _ = engine.stop();
        drop(engine);
        if older {
            for index in 0..LAYERS {
                let copy = root.join("layers").join(format!("v{index}-0"));
                std::fs::remove_file(copy.join("safe")).expect("the record of the copy made safe");
                std::fs::remove_file(copy.join("frozen")).expect("the record of where it ends");
            }
        }
        let engine = place.worker("worker-0");
        let mut first = Duration::ZERO;
        let mut second = Duration::ZERO;
        let mut from_pool = 0u64;
        for index in 0..LAYERS {
            let volume = format!("r{index}");
            place.record.put(
                &volume,
                WRITTEN,
                &[format!("v{index}-0").as_str()],
                None,
                Some("worker-0"),
            );
            let disk = engine
                .warm(&VolumeName::from(volume.as_str()))
                .expect("warm");
            let mut read = vec![0; WRITTEN as usize];
            let started = Instant::now();
            disk.read(0, &mut read).expect("a read");
            first += started.elapsed();
            let started = Instant::now();
            disk.read(0, &mut read).expect("a read");
            second += started.elapsed();
            from_pool += disk
                .chunks()
                .iter()
                .map(|chunks| chunks.pool_bytes)
                .sum::<u64>();
        }
        eprintln!(
            "BENCH heal, {LAYERS} layers of {} MB kept, {}: first reads {:.0} ms, second {:.0} ms, {} MB read from the pool",
            WRITTEN / MIB,
            match older {
                true => "an older build's copies",
                false => "copies recorded safe",
            },
            first.as_secs_f64() * 1000.0,
            second.as_secs_f64() * 1000.0,
            from_pool / MIB,
        );
        let _ = engine.stop();
    }
}

/// A sync of a frozen layer's copy that fails (a disk's writeback error) is
/// said once, and a later sync answers well with nothing of it on the disk:
/// the copy is never recorded safe. The layer goes whole all the same, and
/// reads as written on its writer at once and after a power loss.
#[test]
fn a_copy_whose_sync_failed_is_never_recorded_safe() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 91, 12);
    drop(disk);
    fail_syncs(&root, true);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("a freeze, its end in the pool");
    thread::sleep(Duration::from_millis(300));
    fail_syncs(&root, false);
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    until_whole(&place, "v-0");
    let copy = root.join("layers").join("v-0");
    assert!(!copy.join("safe").exists(), "the copy is not recorded safe");
    place
        .record
        .put("here", SIZE, &["v-0"], None, Some("worker-0"));
    let here = engine.warm(&VolumeName::from("here")).expect("warm");
    assert_eq!(differing(&model, &here), 0, "it reads as written at once");
    drop(here);
    power_lost(&root, engine, &power);
    let engine = place.worker("worker-0");
    let here = engine.warm(&VolumeName::from("here")).expect("warm");
    assert_eq!(
        differing(&model, &here),
        0,
        "it reads as written after a power loss"
    );
    drop(here);
    let _ = engine.stop();
}

/// A part whose sync fails while its pages are dirty (a disk that answered
/// EIO), then a checkpoint whose own sync of it answers well: no slot ever
/// speaks for those pages, and after a power loss the layer reads as written
/// on its worker.
#[test]
fn a_part_whose_sync_failed_is_never_spoken_for_by_a_slot() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    engine.hold_checkpoints(true);
    let volume = VolumeName::from("v");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    fail_syncs(&root, true);
    // Past a segment: the filled one's sync, behind the writes, fails with
    // its pages dirty.
    for index in 0..5u64 {
        model.write(&disk, index * MIB, &pattern(index + 1, MIB as usize));
    }
    let _ = disk.flush();
    settle(&engine);
    thread::sleep(Duration::from_millis(300));
    fail_syncs(&root, false);
    // A checkpoint: its own sync of the same parts answers well.
    assert!(engine.checkpoint_turn(&volume));
    settle(&engine);
    drop(disk);
    power_lost(&root, engine, &power);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm after the power loss");
    assert_eq!(
        differing(&model, &disk),
        0,
        "it reads as written after a power loss"
    );
    drop(disk);
    let _ = engine.stop();
}

/// A freeze whose end can be made safe neither on the worker's disk (its
/// record fails) nor in the pool (the push held back) within its bounds is
/// refused: nothing of it is told, and the layer takes writes on.
#[test]
fn a_freeze_whose_end_is_made_safe_nowhere_is_refused_and_the_layer_writes_on() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 92, 12);
    fail_syncs(&root, true);
    let started = Instant::now();
    let refused = engine.freeze(&VolumeName::from("v"), LayerName::from("v-1"));
    assert!(refused.is_err(), "the freeze is refused: {refused:?}");
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "within its bounds: {:?}",
        started.elapsed()
    );
    assert!(
        !place
            .record
            .told()
            .iter()
            .any(|told| matches!(told, Told::Frozen { .. })),
        "nothing of the freeze is told"
    );
    fail_syncs(&root, false);
    let before = stats(&engine, "v-0").end;
    model.write(&disk, 0, &pattern(93, 4096));
    assert!(stats(&engine, "v-0").end > before, "v-0 takes writes on");
    gated.let_go();
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("a freeze once its end can be made safe");
    model.check(&disk);
    drop(disk);
    let _ = engine.stop();
}

/// A copy whose disk kept later batches past the one a power loss tore (the
/// kernel writes back in any order) carries on where its log reads back to,
/// and the later batches are never read on into: once the layer has written
/// there again, a loss before a sync replays nothing of before the first
/// loss over what came after.
#[test]
fn a_later_batch_kept_past_a_torn_one_is_never_read_on_into() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let segment = 4 * MIB;
    let held = |place: &Place| {
        let gated = Arc::new(WritesHeld::new(place.base()));
        let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
        (gated, engine)
    };
    let (gated, engine) = held(&place);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    // One 4 KiB write a batch, each at a sector of its own, until a few lie
    // in the second segment of the log.
    let mut written: Vec<(u64, Vec<u8>, u64)> = Vec::new();
    let mut index = 0u64;
    while stats(&engine, "v-0").end < segment + 8 * 8192 {
        let data = pattern(index + 500, 4096);
        disk.write(index * 4096, &data).expect("a write");
        written.push((index * 4096, data, stats(&engine, "v-0").end));
        index += 1;
    }
    drop(disk);
    gated.fail();
    let _ = engine.stop();
    drop(engine);
    // The power loss tore the first batch of the second segment; the disk
    // kept those after it.
    let copy = place.dir.path().join("worker-0").join("layers").join("v-0");
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(copy.join("1"))
        .expect("the second segment");
    std::os::unix::fs::FileExt::write_all_at(&file, &[0; 4096], 4096).expect("torn");
    drop(file);
    let mut model = Model::new(SIZE);
    for (at, data, end) in &written {
        if *end <= segment + 4096 {
            model.wrote(*at, data);
        }
    }
    let (gated, engine) = held(&place);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    assert_eq!(
        differing(&model, &disk),
        0,
        "it reads back to the torn batch"
    );
    model.write(&disk, index * 4096, &pattern(999, 4096));
    drop(disk);
    gated.fail();
    let _ = engine.stop();
    drop(engine);
    let (gated, engine) = held(&place);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut read = vec![0; model.bytes.len()];
    disk.read(0, &mut read).expect("a read");
    let wrong: Vec<usize> = read
        .chunks(4096)
        .zip(model.bytes.chunks(4096))
        .enumerate()
        .filter(|(_, (read, model))| read != model)
        .map(|(block, _)| block)
        .collect();
    assert!(
        wrong.is_empty(),
        "nothing from before the loss is read on into: blocks {wrong:?} differ; written {}, the new one at {index}, log {:?}",
        written.len(),
        (stats(&engine, "v-0").end, stats(&engine, "v-0").live)
    );
    drop(disk);
    gated.fail();
    let _ = engine.stop();
}

/// A whole layer's copy an older build left (no record of it made safe, nor
/// of where it ends), harmed by a power loss past its last checkpoint: it
/// keeps what the checkpoint made safe and reads the rest from the pool,
/// reading as written.
#[test]
fn a_whole_copy_an_older_build_left_keeps_what_a_checkpoint_made_safe() {
    let place = Place::small();
    let segment = 4 * MIB;
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    for at in 0..12u64 {
        model.write(&disk, at * MIB, &pattern(at + 600, MIB as usize));
    }
    settle(&engine);
    // The push settled; the checkpoint its turn takes may come after it,
    // under load.
    let since = Instant::now();
    let checkpoint = loop {
        let checkpoint = stats(&engine, "v-0").checkpoint;
        if checkpoint > segment {
            break checkpoint;
        }
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "a checkpoint was taken: {checkpoint}"
        );
        thread::sleep(Duration::from_millis(20));
    };
    drop(disk);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("a freeze");
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    until_whole(&place, "v-0");
    let _ = engine.stop();
    drop(engine);
    let copy = place.dir.path().join("worker-0").join("layers").join("v-0");
    std::fs::remove_file(copy.join("safe")).expect("the record of the copy made safe");
    std::fs::remove_file(copy.join("frozen")).expect("the record of where it ends");
    taken_past(&copy, checkpoint, segment);
    place
        .record
        .put("here", SIZE, &["v-0"], None, Some("worker-0"));
    let engine = place.worker("worker-0");
    let here = engine.warm(&VolumeName::from("here")).expect("warm");
    assert_eq!(differing(&model, &here), 0, "it reads as written");
    // Every chunk wholly below the checkpoint is read from the copy; what
    // lies past it, from the pool. (A pool that holds checkpoints apart, as
    // the zonal store does, has an older one, and reads more from the pool.)
    // Where the open took the copy as read back whole and recorded it safe
    // again, it is read as the layer, and no chunk of it counts as found:
    // that it reads as written is then the whole of it.
    if !copy.join("safe").exists() {
        let found: u64 = here.chunks().iter().map(|chunks| chunks.found).sum();
        assert!(
            found >= checkpoint / (2 * MIB),
            "what the checkpoint at {checkpoint} made safe is read from the copy: {found} chunks"
        );
    }
    drop(here);
    let _ = engine.stop();
}

/// A whole layer's copy an older build left, sound (no power loss took it):
/// after the upgrade it reads back whole, every batch's checksum read, and is
/// kept, synced and recorded safe: nothing of it is read from the pool.
#[test]
fn a_sound_whole_copy_an_older_build_left_is_kept_and_recorded_safe() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    for at in 0..12u64 {
        model.write(&disk, at * MIB, &pattern(at + 700, MIB as usize));
    }
    scribble(&mut model, &disk, 701, 30);
    drop(disk);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("a freeze");
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    until_whole(&place, "v-0");
    let _ = engine.stop();
    drop(engine);
    let copy = place.dir.path().join("worker-0").join("layers").join("v-0");
    std::fs::remove_file(copy.join("safe")).expect("the record of the copy made safe");
    std::fs::remove_file(copy.join("frozen")).expect("the record of where it ends");
    place
        .record
        .put("here", SIZE, &["v-0"], None, Some("worker-0"));
    let engine = place.worker("worker-0");
    let here = engine.warm(&VolumeName::from("here")).expect("warm");
    assert_eq!(differing(&model, &here), 0, "it reads as written");
    let from_pool: u64 = here.chunks().iter().map(|chunks| chunks.pool_bytes).sum();
    assert_eq!(from_pool, 0, "nothing of it is read from the pool");
    assert!(copy.join("safe").exists(), "the copy is recorded safe");
    drop(here);
    let _ = engine.stop();
}

/// A freeze refused while the record of where its layer ends was only slow
/// to be written (a disk slower than the freeze's bound) leaves no record of
/// a freeze once the write ends: the record means a freeze that was told.
#[test]
fn a_freeze_refused_while_its_record_was_slow_leaves_no_record_of_a_freeze() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 94, 12);
    slow_syncs(&root, Duration::from_secs(7));
    let refused = engine.freeze(&VolumeName::from("v"), LayerName::from("v-1"));
    assert!(refused.is_err(), "the freeze is refused: {refused:?}");
    slow_syncs(&root, Duration::ZERO);
    let copy = root.join("layers").join("v-0");
    let since = Instant::now();
    while copy.join("frozen").exists() || since.elapsed() < Duration::from_secs(1) {
        assert!(
            since.elapsed() < Duration::from_secs(10),
            "the refused freeze's record is taken away"
        );
        thread::sleep(Duration::from_millis(50));
    }
    model.write(&disk, 0, &pattern(95, 4096));
    model.check(&disk);
    drop(disk);
    gated.fail();
    let _ = engine.stop();
}

/// A refused freeze of `v`, whose record's write is slowed by `slow`: the
/// freeze is refused, the layer takes a write on, and once `after` has
/// passed no record of a freeze is left. Then this worker's program starts
/// again and reads every write as written.
fn refused_with_its_record_late(what: &str, slow: impl FnOnce(&std::path::Path), after: Duration) {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 96, 12);
    slow(&root);
    let refused = engine.freeze(&VolumeName::from("v"), LayerName::from("v-1"));
    assert!(
        refused.is_err(),
        "{what}: the freeze is refused: {refused:?}"
    );
    let since = Instant::now();
    // The record's write already waits as it was told to.
    slow_syncs(&root, Duration::ZERO);
    slow_starts(&root, Duration::ZERO);
    model.write(&disk, 0, &pattern(97, 4096));
    disk.flush().expect("a flush");
    let copy = root.join("layers").join("v-0");
    while since.elapsed() < after {
        thread::sleep(Duration::from_millis(50));
    }
    assert!(
        !copy.join("frozen").exists(),
        "{what}: no record of the refused freeze is left"
    );
    model.check(&disk);
    drop(disk);
    gated.let_go();
    let _ = engine.stop();
    drop(engine);
    let again = place.worker("worker-0");
    let disk = again.warm(&VolumeName::from("v")).expect("warm again");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// The record of where a frozen layer ends is still being written when its
/// freeze is refused (a sync of 12 s, past both of the freeze's bounds): it
/// is taken away once its write ends, and the layer reads as written.
#[test]
fn a_freeze_refused_while_its_record_is_still_being_written_leaves_no_record() {
    refused_with_its_record_late(
        "a record still being written at the refusal",
        |root| slow_syncs(root, Duration::from_secs(12)),
        Duration::from_secs(5),
    );
}

/// The thread that records where a frozen layer ends begins only after its
/// freeze was refused, and after the refusal's taking away had nothing to
/// take: it writes no record, and the layer reads as written.
#[test]
fn a_freeze_refused_before_its_record_began_leaves_no_record() {
    refused_with_its_record_late(
        "a record begun after the refusal",
        |root| slow_starts(root, Duration::from_secs(11)),
        Duration::from_secs(4),
    );
}

/// The freeze's sync thread held past LINK_WAITS (5 s) before it makes the
/// new layer's link safe: the new layer's push makes it safe itself and goes
/// on, no sooner, and a power loss then leaves the link whole.
#[test]
fn a_new_layers_push_makes_its_link_safe_itself_when_the_sync_thread_is_late() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 98, 12);
    disk.flush().expect("a flush");
    let link = root.join("layers").join("v-1").join("follows");
    slow_starts(&link, Duration::from_secs(9));
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("a freeze");
    let since = Instant::now();
    let before = stats(&engine, "v-1").pushed;
    model.write(&disk, 0, &pattern(99, 4096));
    disk.flush().expect("a flush");
    while stats(&engine, "v-1").pushed == before {
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "the new layer's push goes on"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let after = since.elapsed();
    assert!(
        after >= Duration::from_millis(4900) && after < Duration::from_secs(9),
        "the push waits for the link, and makes it safe itself after 5 s: {after:?}"
    );
    drop(disk);
    power_lost(&root, engine, &power);
    slow_starts(&link, Duration::ZERO);
    assert_eq!(
        std::fs::read_to_string(&link).expect("the link"),
        "v-0\nv-1\n",
        "the link was made safe before the push went on"
    );
}

/// Whether any layer's dir under `root` holds a `follows` naming `frozen`.
fn a_link_to(root: &std::path::Path, frozen: &str) -> bool {
    std::fs::read_dir(root.join("layers"))
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .filter_map(|entry| std::fs::read_to_string(entry.path().join("follows")).ok())
        .any(|link| link.lines().next() == Some(frozen))
}

/// A refused freeze removes its new layer's link for good: after a power
/// loss no dir says it follows the layer, and the disk reads as written.
#[test]
fn a_refused_freeze_leaves_no_link_across_a_power_loss() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let gated = Arc::new(WritesHeld::new(Arc::clone(&power) as Arc<dyn PoolIo>));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 94, 12);
    // Only the frozen layer's own record fails: the new layer's removal is
    // made safe as it would be.
    let frozen = root.join("layers").join("v-0");
    fail_syncs(&frozen, true);
    let refused = engine.freeze(&VolumeName::from("v"), LayerName::from("v-1"));
    fail_syncs(&frozen, false);
    assert!(refused.is_err(), "the freeze is refused: {refused:?}");
    assert!(!a_link_to(&root, "v-0"), "no dir says it follows v-0");
    disk.flush().expect("a flush");
    drop(disk);
    // The syncs that failed made nothing of the copy safe again: what the
    // disk holds is read from the pool after the power loss.
    gated.let_go();
    settle(&engine);
    power_lost(&root, engine, &power);
    assert!(!a_link_to(&root, "v-0"), "nor after the power loss");
    let before = place.record.told().len();
    let again = place.worker("worker-0");
    let disk = again.warm(&VolumeName::from("v")).expect("warm again");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
    assert!(
        !place.record.told()[before..].iter().any(|told| matches!(
            told,
            Told::Frozen { live, .. } if live.as_str() == "v-1"
        )),
        "no freeze into v-1 is told: none was made"
    );
}

/// A freeze whose new layer's record cannot be written fails, and removes
/// the link it had written for good: no dir says it follows the layer, and
/// after a power loss the disk reads as written.
#[test]
fn a_freeze_that_cannot_make_its_new_layer_leaves_no_link() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 95, 12);
    let new = root.join("layers").join("v-1");
    fail_records(&new, true);
    let failed = engine.freeze(&VolumeName::from("v"), LayerName::from("v-1"));
    fail_records(&new, false);
    assert!(failed.is_err(), "the freeze fails: {failed:?}");
    assert!(!a_link_to(&root, "v-0"), "no dir says it follows v-0");
    scribble(&mut model, &disk, 96, 12);
    disk.flush().expect("a flush");
    drop(disk);
    // What the power loss may take is what is not pushed yet: in the pool
    // first, the disk reads as written after it.
    settle(&engine);
    power_lost(&root, engine, &power);
    assert!(!a_link_to(&root, "v-0"), "nor after the power loss");
    let before = place.record.told().len();
    let again = place.worker("worker-0");
    let disk = again.warm(&VolumeName::from("v")).expect("warm again");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
    assert!(
        !place.record.told()[before..].iter().any(|told| matches!(
            told,
            Told::Frozen { live, .. } if live.as_str() == "v-1"
        )),
        "no freeze into v-1 is told: none was made"
    );
}

/// A disk written, pushed and frozen into v-1, the copy of v-0 slow to sync
/// (`slow` for each of its segments' syncs): the record has v-1 live, and the place,
/// its worker, the copy's dir and the model are given back.
fn frozen_with_a_slow_copy(
    slow: Duration,
) -> (Place, std::path::PathBuf, Arc<Engine>, Model, Arc<Powered>) {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 81, 12);
    drop(disk);
    // The push at the end: the hold makes nothing of the copy safe, and its
    // sync is all behind its Whole.
    settle(&engine);
    let copy = root.join("layers").join("v-0");
    slow_copies(&copy, slow);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("a freeze");
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    (place, copy, engine, model, power)
}

/// Whole does not wait for the frozen layer's copy to be made safe: it is
/// told while the copy's sync is still under way, and the copy is recorded
/// safe only after that sync answered.
#[test]
fn a_layer_is_told_whole_before_its_copy_is_made_safe_and_recorded_safe_only_after() {
    let slow = Duration::from_secs(3);
    let began = Instant::now();
    let (place, copy, engine, _, _) = frozen_with_a_slow_copy(slow);
    until_whole(&place, "v-0");
    let whole = began.elapsed();
    assert!(
        !copy.join("safe").exists(),
        "told whole before the copy is recorded safe"
    );
    assert!(
        whole < slow,
        "Whole does not wait for the copy's sync: {whole:?}"
    );
    while !copy.join("safe").exists() {
        assert!(
            began.elapsed() < Duration::from_secs(30),
            "the copy is recorded safe"
        );
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        began.elapsed() >= slow,
        "recorded safe only after its sync: {:?}",
        began.elapsed()
    );
    slow_copies(&copy, Duration::ZERO);
    let _ = engine.stop();
}

/// A sync of the copy that fails after Whole: the copy is never recorded
/// safe, and the layer reads as written, here and after a restart.
#[test]
fn a_copy_whose_sync_fails_after_whole_is_never_recorded_safe() {
    let (place, copy, engine, model, _) = frozen_with_a_slow_copy(Duration::from_millis(500));
    fail_syncs(&copy, true);
    until_whole(&place, "v-0");
    thread::sleep(Duration::from_secs(2));
    fail_syncs(&copy, false);
    slow_copies(&copy, Duration::ZERO);
    assert!(!copy.join("safe").exists(), "never recorded safe");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.check(&disk);
    drop(disk);
    let _ = engine.stop();
    drop(engine);
    let again = place.worker("worker-0");
    let disk = again.warm(&VolumeName::from("v")).expect("warm again");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// A stop between Whole and the copy's sync waits for the sync, and the
/// copy synced well is recorded safe: the restart reads the layer as
/// written.
#[test]
fn a_stop_before_a_whole_layers_copy_is_safe_waits_for_its_sync_and_records_it() {
    let (place, copy, engine, model, _) = frozen_with_a_slow_copy(Duration::from_secs(2));
    until_whole(&place, "v-0");
    assert!(
        !copy.join("safe").exists(),
        "told whole before the copy is safe"
    );
    let _ = engine.stop();
    drop(engine);
    slow_copies(&copy, Duration::ZERO);
    assert!(
        copy.join("safe").exists(),
        "recorded safe once its sync answered"
    );
    let again = place.worker("worker-0");
    let disk = again.warm(&VolumeName::from("v")).expect("warm again");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// A power loss after Whole and before the copy's sync: the copy is not
/// recorded safe, and every write reads back, from the pool.
#[test]
fn a_power_loss_after_whole_before_the_copy_is_safe_loses_nothing() {
    let (place, copy, engine, model, power) = frozen_with_a_slow_copy(Duration::from_secs(3));
    until_whole(&place, "v-0");
    let root = place.dir.path().join("worker-0");
    power_lost(&root, engine, &power);
    slow_copies(&copy, Duration::ZERO);
    // A record written after the power went comes back with none of its
    // bytes, which is no record.
    let safe = std::fs::read(copy.join("safe")).unwrap_or_default();
    assert!(
        safe.iter().all(|byte| *byte == 0),
        "not recorded safe before the power went: {safe:?}"
    );
    let again = place.worker("worker-0");
    let disk = again.warm(&VolumeName::from("v")).expect("warm again");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// A freeze with the push behind (its pool's writes held): where the frozen
/// layer ends is recorded on the hold, and the layer's last writes are on
/// this worker's disk only. A power loss half a second after the freeze,
/// the push still held: after it, the layer still reaches where its freeze
/// recorded it ends, is told whole once the pool takes writes again, and
/// every write reads back.
#[test]
fn a_power_loss_while_the_push_is_behind_a_freeze_leaves_the_layer_to_be_whole() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let gated = Arc::new(WritesHeld::new(Arc::clone(&power) as Arc<dyn PoolIo>));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 61, 12);
    drop(disk);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("a freeze, its end recorded on this worker's disk");
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    thread::sleep(Duration::from_millis(500));
    let loss = power.cut(&root);
    let _ = engine.stop_within(Duration::ZERO);
    gated.fail();
    assert!(engine.stop(), "the halted engine's threads have ended");
    drop(engine);
    comes_back(loss);
    let again = place.worker("worker-0");
    let disk = again.warm(&VolumeName::from("v")).expect("warm again");
    until_whole(&place, "v-0");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// Nothing between a freeze and its Whole syncs the frozen layer's copy, the
/// push having it all at the freeze: with the pool's writes held, Whole
/// waits, and no sync of the copy begins; once the pool takes writes, Whole
/// is told, and then the copy is synced and recorded safe.
#[test]
fn a_frozen_layers_copy_is_synced_only_after_its_whole() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 62, 12);
    drop(disk);
    settle(&engine);
    let copy = root.join("layers").join("v-0");
    let before = copy_syncs(&copy);
    gated.hold();
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("a freeze");
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    thread::sleep(Duration::from_secs(2));
    assert!(
        !place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))),
        "Whole waits for the pool"
    );
    assert_eq!(
        copy_syncs(&copy),
        before,
        "no sync of the copy before Whole"
    );
    gated.let_go();
    until_whole(&place, "v-0");
    let since = Instant::now();
    while !copy.join("safe").exists() {
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "the copy is recorded safe"
        );
        thread::sleep(Duration::from_millis(10));
    }
    assert!(copy_syncs(&copy) > before, "the copy is synced after Whole");
    let _ = engine.stop();
}

/// A freeze with the push behind: what the pool does not have of the layer
/// is made safe in the copy before its end is recorded, on the hold. The
/// copy's syncs slow (1.5 s each) and the power cut 500 ms after the freeze
/// answered: the copy still reaches the end recorded, the layer becomes
/// whole once the pool takes writes again, and every write reads back.
#[test]
fn what_the_pool_lacks_at_a_freeze_is_safe_before_its_end_is_recorded() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let gated = Arc::new(WritesHeld::new(Arc::clone(&power) as Arc<dyn PoolIo>));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 63, 12);
    drop(disk);
    let copy = root.join("layers").join("v-0");
    slow_copies(&copy, Duration::from_millis(1500));
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("a freeze, its end recorded on this worker's disk");
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    thread::sleep(Duration::from_millis(500));
    let loss = power.cut(&root);
    let _ = engine.stop_within(Duration::ZERO);
    gated.fail();
    assert!(engine.stop(), "the halted engine's threads have ended");
    drop(engine);
    slow_copies(&copy, Duration::ZERO);
    comes_back(loss);
    let again = place.worker("worker-0");
    let disk = again.warm(&VolumeName::from("v")).expect("warm again");
    until_whole(&place, "v-0");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// A layer written a sector at a time, as a file system of 512-byte blocks
/// writes, on a pool whose blocks are 4096 bytes: once its local copies are
/// let go, the cleaner reads what is still read of its log from the pool
/// wherever it lies, the segments it was in are given back, and the disk
/// reads as written after the cleaning and after a power loss.
#[test]
fn a_layer_written_a_sector_at_a_time_is_cleaned_from_a_pool_of_larger_blocks() {
    let place = Place::small_of_blocks(4096);
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    const SECTOR: u64 = 512;
    let sectors = MIB / SECTOR;
    // A log that cannot be cleaned stays over its bound, and the guest's
    // writes wait for good: past the limit the run ends, saying what waits.
    let _watch = crate::watch(
        "a log written a sector at a time, cleaned",
        Duration::from_secs(120),
        &place,
        &[(&engine, "v-0")],
    );
    // Every sector of the first MiB, one write each; then seven of each eight
    // written again: what the first writes left read lies a sector here and
    // there in the log's first segments.
    // Nothing is cleaned until the first writes are only in the pool: none
    // of them is dead yet, so the log stays within its bound meanwhile.
    engine.hold_cleaning(true);
    for sector in 0..sectors {
        model.write(
            &disk,
            sector * SECTOR,
            &pattern(sector + 1, SECTOR as usize),
        );
    }
    disk.flush().expect("a flush");
    settle(&engine);
    let first: Vec<u32> = stats(&engine, "v-0").live.keys().copied().collect();
    // In the pool, and no longer on this worker's disk: the cleaner reads
    // them from the pool.
    assert!(
        engine.make_room(u64::MAX) > 0,
        "its local copies are let go"
    );
    engine.hold_cleaning(false);
    for sector in (0..sectors).filter(|sector| sector % 8 != 0) {
        model.write(
            &disk,
            sector * SECTOR,
            &pattern(sector + 7_000, SECTOR as usize),
        );
    }
    disk.flush().expect("a flush");
    // Written on, a sector at a time, until the cleaner has emptied the
    // first segments: it reads what they still hold from the pool.
    let since = Instant::now();
    let mut more = 0u64;
    loop {
        let now = stats(&engine, "v-0");
        if first.iter().all(|ordinal| !now.live.contains_key(ordinal)) {
            break;
        }
        assert!(
            since.elapsed() < Duration::from_secs(60),
            "the segments the first writes filled are cleaned: {first:?} {now:?}"
        );
        let at = 2 * MIB + (more % sectors) * SECTOR;
        model.write(&disk, at, &pattern(more + 20_000, SECTOR as usize));
        more += 1;
        if more.is_multiple_of(64) {
            disk.flush().expect("a flush");
            settle(&engine);
        }
    }
    model.check(&disk);
    disk.flush().expect("a flush");
    drop(disk);
    // What the power loss may take is what is not pushed yet: in the pool
    // first, the disk reads as written after it.
    settle(&engine);
    power_lost(&root, engine, &power);
    let again = place.worker("worker-0");
    let disk = again.warm(&VolumeName::from("v")).expect("warm again");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// A write laid while a freeze's sync of its segment still runs (a disk
/// slower than the freeze's bounds: the freeze is refused and the layer
/// writes on), then a freeze whose end is recorded on this worker's disk,
/// and the power lost with nothing pushed: the later freeze made the
/// write's segment safe before it recorded the end, so the copy reads back
/// every flushed write and the layer is told whole once the pool can have
/// it.
#[test]
fn a_write_laid_while_its_segment_is_synced_is_safe_before_a_later_freeze_records_its_end() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let volume = VolumeName::from("v");
    let power = Powered::new(place.base());
    let gated = Arc::new(WritesHeld::new(Arc::clone(&power) as Arc<dyn PoolIo>));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 101, 12);
    disk.flush().expect("a flush");
    slow_copies(&root, Duration::from_secs(14));
    let started = Instant::now();
    let refused = engine.freeze(&volume, LayerName::from("v-1"));
    assert!(refused.is_err(), "the freeze is refused: {refused:?}");
    slow_copies(&root, Duration::ZERO);
    assert!(
        started.elapsed() < Duration::from_secs(14),
        "the refused freeze's sync still runs"
    );
    model.write(&disk, 0, &pattern(102, 4096));
    disk.flush().expect("a flush");
    while started.elapsed() < Duration::from_secs(15) {
        thread::sleep(Duration::from_millis(50));
    }
    drop(disk);
    engine
        .freeze(&volume, LayerName::from("v-2"))
        .expect("a freeze whose end is recorded on this worker's disk");
    // The cluster agrees the freeze it was told.
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-2"), Some("worker-0"));
    let loss = power.cut(&root);
    gated.fail();
    let _ = engine.stop();
    drop(engine);
    comes_back(loss);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm again");
    assert_eq!(
        differing(&model, &disk),
        0,
        "every flushed write reads back"
    );
    drop(disk);
    let since = Instant::now();
    while !place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))) {
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "the frozen layer is told whole"
        );
        thread::sleep(Duration::from_millis(50));
    }
    let _ = engine.stop();
}

/// What [`a_part_whose_sync_failed_waits_to_be_pushed`] leaves: the model
/// as it stood after each of the first two writes too.
struct FailedPart {
    engine: Arc<Engine>,
    disk: Arc<Disk>,
    held: Arc<WritesHeld>,
    model: Model,
    first: Vec<u8>,
    second: Vec<u8>,
}

/// A part of worker-0's copy whose sync fails while its pages are dirty,
/// while the pool takes none of the push's writes: the push of what came
/// before it waits at the pool, and the rest of the part is read only after
/// the sync failed. Answers the engine, its disk, the place's gate, and the
/// model as it stood after each of the first two writes.
fn a_part_whose_sync_failed_waits_to_be_pushed(
    place: &Place,
    root: &std::path::Path,
) -> FailedPart {
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    engine.hold_checkpoints(true);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(SIZE);
    model.write(&disk, 0, &pattern(1, MIB as usize));
    disk.flush().expect("a flush");
    settle(&engine);
    let first = model.bytes.clone();
    fail_syncs(root, true);
    held.hold();
    model.write(&disk, MIB, &pattern(2, MIB as usize));
    let since = Instant::now();
    while held.holds() == 0 {
        assert!(
            since.elapsed() < Duration::from_secs(10),
            "the push of the second write waits at the pool"
        );
        thread::sleep(Duration::from_millis(5));
    }
    let second = model.bytes.clone();
    // Past the first segment: its sync, behind the writes, fails with its
    // pages dirty.
    for index in 2..6u64 {
        model.write(&disk, index * MIB, &pattern(index + 1, MIB as usize));
    }
    let _ = disk.flush();
    thread::sleep(Duration::from_millis(300));
    fail_syncs(root, false);
    FailedPart {
        engine,
        disk,
        held,
        model,
        first,
        second,
    }
}

/// Whether each 4 KiB of `disk` reads as one of `models` had it there: no
/// block holds bytes no machine wrote.
fn as_written_by_one_of(disk: &Disk, models: &[&[u8]]) -> usize {
    let mut read = vec![0; models[0].len()];
    disk.read(0, &mut read).expect("a read");
    read.chunks(4096)
        .enumerate()
        .filter(|(index, block)| {
            !models
                .iter()
                .any(|model| &model[index * 4096..(index + 1) * 4096] == *block)
        })
        .count()
}

/// The pages of a part whose sync failed are reclaimed before the push reads
/// them, so the part no longer reads back what was written there: the push
/// puts nothing of it, the volume is served there no longer and says why,
/// nothing of the copy is let go, and another worker carries the layer on
/// from what the pool has, every block as some write left it.
#[test]
fn a_failed_part_that_no_longer_reads_as_written_is_never_put_in_the_pool() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    reclaims(&root, true);
    let FailedPart {
        engine,
        disk,
        held,
        first,
        second,
        ..
    } = a_part_whose_sync_failed_waits_to_be_pushed(&place, &root);
    held.let_go();
    let since = Instant::now();
    let refused = loop {
        let mut block = vec![0; 4096];
        if let Err(error) = disk.read(0, &mut block) {
            break error;
        }
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "the disk is served there no longer"
        );
        thread::sleep(Duration::from_millis(20));
    };
    reclaims(&root, false);
    assert!(
        matches!(refused, DiskError::Corrupt(_)),
        "a read is refused, saying why: {refused}"
    );
    assert!(
        disk.write(0, &[1; 4096]).is_err(),
        "and a write is refused too"
    );
    let told = place.record.told();
    assert!(
        told.iter().any(|told| matches!(
            told,
            Told::Behind { volume, why: Some(why), .. }
                if volume.as_str() == "v" && why.contains("failed a sync")
        )),
        "the worker is told why: {told:?}"
    );
    let part = place.dir.path().join("worker-0/layers/v-0/0");
    assert!(part.exists(), "nothing of the copy is let go");
    drop(disk);
    let _ = engine.stop();
    drop(engine);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    other.asking_again_at_most(Duration::from_secs(1));
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("carried on from what the pool has");
    assert_eq!(
        as_written_by_one_of(&disk, &[&first, &second]),
        0,
        "every block as a write left it, none of the part that failed"
    );
    drop(disk);
    let _ = other.stop();
}

/// The same failed sync with every page still reading as written: the part
/// is pushed and served as any, the volume goes on, and another worker reads
/// it as written.
#[test]
fn a_failed_part_that_still_reads_as_written_is_pushed_as_any() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    let FailedPart {
        engine,
        disk,
        held,
        model,
        ..
    } = a_part_whose_sync_failed_waits_to_be_pushed(&place, &root);
    held.let_go();
    settle(&engine);
    assert_eq!(differing(&model, &disk), 0, "it reads as written here");
    assert!(
        !place
            .record
            .told()
            .iter()
            .any(|told| matches!(told, Told::Behind { .. })),
        "nothing is said lost"
    );
    drop(disk);
    let _ = engine.stop();
    drop(engine);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other.warm(&VolumeName::from("v")).expect("warm elsewhere");
    assert_eq!(differing(&model, &disk), 0, "and as written from the pool");
    drop(disk);
    let _ = other.stop();
}

/// A freeze while a part of the copy that failed a sync is ahead of the
/// push: the freeze's own sync of it answers well, but nothing on this
/// worker's disk speaks for the part, so its end is not recorded there and
/// the pool is waited for instead. With the pool taking none of the push's
/// writes, the freeze is refused; once the pool takes them, the layer goes on
/// and reads as written, here and on another worker.
#[test]
fn a_freeze_over_a_part_whose_sync_failed_waits_for_the_pool() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    let FailedPart {
        engine,
        disk,
        held,
        model,
        ..
    } = a_part_whose_sync_failed_waits_to_be_pushed(&place, &root);
    let frozen = engine.freeze(&VolumeName::from("v"), LayerName::from("v-1"));
    assert!(
        frozen.is_err(),
        "refused: its end is not recorded on the disk, and the pool lacks it: {frozen:?}"
    );
    held.let_go();
    settle(&engine);
    assert_eq!(differing(&model, &disk), 0, "it reads as written here");
    drop(disk);
    let _ = engine.stop();
    drop(engine);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other.warm(&VolumeName::from("v")).expect("warm elsewhere");
    assert_eq!(differing(&model, &disk), 0, "and as written from the pool");
    drop(disk);
    let _ = other.stop();
}

/// As a_part_whose_sync_failed_is_never_spoken_for_by_a_slot, with the
/// storage server stopped and started again between the failed sync and the
/// checkpoint: the started one finds the part's failure noted, so no slot of
/// its speaks for those pages either, and after a power loss the layer reads
/// as written.
#[test]
fn a_part_whose_sync_failed_is_never_spoken_for_by_a_slot_after_a_start() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    engine.hold_checkpoints(true);
    let volume = VolumeName::from("v");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    fail_syncs(&root, true);
    for index in 0..5u64 {
        model.write(&disk, index * MIB, &pattern(index + 1, MIB as usize));
    }
    let _ = disk.flush();
    settle(&engine);
    thread::sleep(Duration::from_millis(300));
    fail_syncs(&root, false);
    drop(disk);
    let _ = engine.stop();
    drop(engine);
    // Started again, the host still up: the kernel still hands back what was
    // written, though the disk does not hold it.
    let again = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    again.hold_checkpoints(true);
    let disk = again.warm(&volume).expect("warm after the start");
    assert!(again.checkpoint_turn(&volume));
    settle(&again);
    drop(disk);
    power_lost(&root, again, &power);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm after the power loss");
    assert_eq!(
        differing(&model, &disk),
        0,
        "it reads as written after a power loss"
    );
    drop(disk);
    let _ = engine.stop();
}

/// A part whose sync fails while the record of that failure cannot be made
/// safe either: the copy cannot be trusted past a start, so its volume is
/// served there no longer and the worker is told why.
#[test]
fn a_failed_part_whose_note_cannot_be_made_safe_is_served_no_longer() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    engine.hold_checkpoints(true);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    fail_syncs(&root, true);
    fail_records(&root, true);
    // Past the first segment, whose sync fails and whose note cannot be made
    // safe: the layer may be lost while these writes go on, and a write it
    // refuses ends them.
    for index in 0..5u64 {
        if disk
            .write(index * MIB, &pattern(index + 1, MIB as usize))
            .is_err()
        {
            break;
        }
    }
    let _ = disk.flush();
    let since = Instant::now();
    let refused = loop {
        let mut block = vec![0; 4096];
        if let Err(error) = disk.read(0, &mut block) {
            break error;
        }
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "the disk is served there no longer"
        );
        thread::sleep(Duration::from_millis(20));
    };
    fail_syncs(&root, false);
    fail_records(&root, false);
    assert!(
        matches!(refused, DiskError::Corrupt(_)),
        "a read is refused, saying why: {refused}"
    );
    let told = place.record.told();
    assert!(
        told.iter().any(|told| matches!(
            told,
            Told::Behind { volume, why: Some(why), .. }
                if volume.as_str() == "v" && why.contains("could not be made safe")
        )),
        "the worker is told why: {told:?}"
    );
    drop(disk);
    let _ = engine.stop();
}

/// A part whose sync failed, put in the pool as its machine wrote it, whose
/// pages the disk then hands back as they were before (a reclaim, here every
/// byte of the part's file made zero): while the copy still holds it, a
/// guest's read of it is read from the pool, and so is the cleaner's copy of
/// what it still holds, so the disk reads as written before and after the
/// cleaner has emptied it.
#[test]
fn a_failed_part_the_push_has_passed_is_read_from_the_pool() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    let FailedPart {
        engine,
        disk,
        held,
        mut model,
        ..
    } = a_part_whose_sync_failed_waits_to_be_pushed(&place, &root);
    held.let_go();
    settle(&engine);
    let part = place.dir.path().join("worker-0/layers/v-0/0");
    {
        use std::os::unix::fs::FileExt;
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&part)
            .expect("the failed part");
        let len = file.metadata().expect("its size").len();
        file.write_all_at(&vec![0; len as usize], 0)
            .expect("its pages handed back as zeros");
    }
    assert_eq!(
        differing(&model, &disk),
        0,
        "a guest's read of the failed part is the pool's"
    );
    let first = 0u32;
    // Two of the three MiB the part holds written again elsewhere: the
    // cleaner takes it, and copies the one it still holds.
    for index in 0..2u64 {
        model.write(&disk, index * MIB, &pattern(index + 100, MIB as usize));
    }
    let since = Instant::now();
    let mut more = 0u64;
    loop {
        settle(&engine);
        if !stats(&engine, "v-0").live.contains_key(&first) {
            break;
        }
        assert!(
            since.elapsed() < Duration::from_secs(60),
            "the cleaner empties the failed part"
        );
        let at = 8 * MIB + (more % 64) * 4096;
        model.write(&disk, at, &pattern(more + 30_000, 4096));
        more += 1;
    }
    assert_eq!(
        differing(&model, &disk),
        0,
        "what the cleaner copied of the failed part is the pool's"
    );
    drop(disk);
    let _ = engine.stop();
}

/// As a_failed_part_the_push_has_passed_is_read_from_the_pool, with the
/// storage server stopped and started again between the failed sync and the
/// read: the started one finds the part's failure noted, and a guest's read
/// of the part is still the pool's.
#[test]
fn a_failed_part_the_push_has_passed_is_read_from_the_pool_after_a_start() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    let FailedPart {
        engine,
        disk,
        held,
        model,
        ..
    } = a_part_whose_sync_failed_waits_to_be_pushed(&place, &root);
    held.let_go();
    settle(&engine);
    drop(disk);
    let _ = engine.stop();
    drop(engine);
    let engine = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    engine.hold_checkpoints(true);
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after the start");
    let part = place.dir.path().join("worker-0/layers/v-0/0");
    if part.exists() {
        use std::os::unix::fs::FileExt;
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&part)
            .expect("the failed part");
        let len = file.metadata().expect("its size").len();
        file.write_all_at(&vec![0; len as usize], 0)
            .expect("its pages handed back as zeros");
    }
    assert_eq!(
        differing(&model, &disk),
        0,
        "a guest's read of the failed part is the pool's after a start"
    );
    drop(disk);
    let _ = engine.stop();
}

/// Two syncs of the tail part at once: a write-out's, which fails, and a
/// checkpoint's, begun after it and through its look at the failed parts
/// before the failure came. The disk tells the error to one sync of the file
/// alone, so the checkpoint's own sync of the part answers well; still no
/// slot speaks for the pages the failure lost, and after a power loss the
/// layer reads as written.
#[test]
fn a_checkpoint_begun_before_another_syncs_failure_never_speaks_for_its_part() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    engine.hold_checkpoints(true);
    let volume = VolumeName::from("v");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    // Past the first segment, the log ending in the second, all pushed.
    for index in 0..6u64 {
        model.write(&disk, index * MIB, &pattern(index + 1, MIB as usize));
    }
    settle(&engine);
    let before = stats(&engine, "v-0").checkpoint;
    let copy = root.join("layers").join("v-0");
    let slow = Duration::from_secs(4);
    slow_copies(&copy, slow);
    fail_syncs(&root, true);
    let begun = Instant::now();
    thread::scope(|threads| {
        // The write-out's sync of the tail begins first, and fails once
        // its slow sync answers.
        threads.spawn(|| engine.write_out());
        thread::sleep(Duration::from_secs(2));
        // The checkpoint's turn begins while it is under way.
        threads.spawn(|| assert!(engine.checkpoint_turn(&volume)));
        // After the write-out's sync has failed (at `slow`), before the
        // checkpoint's own first sync answers (at two seconds and `slow`):
        // a second each side, as a loaded host may start a thread late.
        thread::sleep(
            (begun + slow + Duration::from_secs(1)).saturating_duration_since(Instant::now()),
        );
        fail_syncs(&root, false);
    });
    slow_copies(&copy, Duration::ZERO);
    settle(&engine);
    // A checkpoint is written only once the failed tail part is no longer
    // the copy's own: its segment ended early and pushed past, the part let
    // go of, so the slot speaks for the pool alone. Before that, none is.
    let after = stats(&engine, "v-0");
    let part = copy.join("1");
    assert!(
        after.checkpoint == before || !part.exists(),
        "no checkpoint is written over the tail part its sync failed in while the copy holds it: {after:?}, the part here: {}",
        part.exists()
    );
    drop(disk);
    power_lost(&root, engine, &power);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm after the power loss");
    assert_eq!(
        differing(&model, &disk),
        0,
        "it reads as written after a power loss"
    );
    drop(disk);
    let _ = engine.stop();
}

/// A quiet layer whose tail part fails a sync, with no write after it: the
/// segment its log ends in is ended early, so the push passes the part and a
/// checkpoint is written within seconds, not when writes have filled the
/// segment. The layer goes on in the next segment, and reads as written
/// after a power loss.
#[test]
fn a_quiet_layers_failed_tail_part_is_ended_early_and_its_checkpoints_come_back() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let power = Powered::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&power) as Arc<dyn PoolIo>);
    engine.hold_checkpoints(true);
    let volume = VolumeName::from("v");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    // Past the first segment, the log ending in the second.
    for index in 0..6u64 {
        model.write(&disk, index * MIB, &pattern(index + 1, MIB as usize));
    }
    settle(&engine);
    let before = stats(&engine, "v-0");
    // The tail's sync fails, its pages dirty: nothing is written after.
    fail_syncs(&root, true);
    engine.write_out();
    fail_syncs(&root, false);
    let since = Instant::now();
    loop {
        assert!(engine.checkpoint_turn(&volume));
        let now = stats(&engine, "v-0");
        if now.checkpoint > before.checkpoint {
            break;
        }
        assert!(
            since.elapsed() < Duration::from_secs(10),
            "a checkpoint is written within seconds of the failed sync: {now:?}"
        );
        thread::sleep(Duration::from_millis(100));
    }
    // It goes on in the next segment.
    model.write(&disk, 8 * MIB, &pattern(50, MIB as usize));
    settle(&engine);
    assert_eq!(differing(&model, &disk), 0, "it reads as written here");
    drop(disk);
    power_lost(&root, engine, &power);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm after the power loss");
    assert_eq!(
        differing(&model, &disk),
        0,
        "it reads as written after a power loss"
    );
    drop(disk);
    let _ = engine.stop();
}

/// What a segment holds, past its header block, as a batch of
/// writes of this test lay it: three writes of a MiB and one of the
/// rest fill the first segment of a `Place::small` exactly.
const LAST_OF_A_SEGMENT: usize = 4 * MIB as usize - 4096 - 3 * (MIB as usize + 4096) - 4096;

/// The first segment filled exactly, its last batch ending at the segment's
/// end; then a freeze with the pool taking none of the push's writes, and a
/// stop before the frozen layer is whole. Opened again, the frozen layer
/// reaches where its freeze recorded it ends, is told whole, and reads as
/// written.
#[test]
fn a_freeze_of_a_log_that_filled_its_segment_exactly_is_told_whole_after_a_stop() {
    let place = Place::small();
    let _root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let volume = VolumeName::from("v");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    for index in 0..3u64 {
        model.write(&disk, index * MIB, &pattern(index + 1, MIB as usize));
    }
    model.write(&disk, 3 * MIB, &pattern(4, LAST_OF_A_SEGMENT));
    settle(&engine);
    assert_eq!(
        stats(&engine, "v-0").end,
        4 * MIB + 4096,
        "the first segment is filled exactly"
    );
    gated.hold();
    drop(disk);
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze, its end recorded on this worker's disk");
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    let _ = engine.stop_within(Duration::ZERO);
    gated.fail();
    assert!(engine.stop(), "the engine's threads have ended");
    drop(engine);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm again");
    let since = Instant::now();
    while !place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))) {
        assert!(
            since.elapsed() < Duration::from_secs(20),
            "the frozen layer is told whole"
        );
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(differing(&model, &disk), 0, "it reads as written");
    drop(disk);
    let _ = engine.stop();
}

/// A tail part whose sync failed, its segment ended early; then a freeze
/// with the pool taking none of the push's writes, and a stop before the
/// frozen layer is whole. Where the freeze recorded the layer ends is the
/// end of its last batch, which a replay reaches: opened again, it is told
/// whole and reads as written.
#[test]
fn a_freeze_after_a_failed_tail_was_ended_early_is_told_whole_after_a_stop() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    engine.hold_checkpoints(true);
    let volume = VolumeName::from("v");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    for index in 0..6u64 {
        model.write(&disk, index * MIB, &pattern(index + 1, MIB as usize));
    }
    settle(&engine);
    fail_syncs(&root, true);
    engine.write_out();
    fail_syncs(&root, false);
    let since = Instant::now();
    while stats(&engine, "v-0").end != 8 * MIB + 4096 {
        assert!(
            since.elapsed() < Duration::from_secs(10),
            "the failed tail's segment is ended early"
        );
        thread::sleep(Duration::from_millis(20));
    }
    settle(&engine);
    gated.hold();
    drop(disk);
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze, its end recorded on this worker's disk");
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    let _ = engine.stop_within(Duration::ZERO);
    gated.fail();
    assert!(engine.stop(), "the engine's threads have ended");
    drop(engine);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm again");
    let since = Instant::now();
    while !place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))) {
        assert!(
            since.elapsed() < Duration::from_secs(20),
            "the frozen layer is told whole"
        );
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(differing(&model, &disk), 0, "it reads as written");
    drop(disk);
    let _ = engine.stop();
}

/// As a_failed_part_that_no_longer_reads_as_written_is_never_put_in_the_pool,
/// with the volume's slot held when the layer is lost (a warm, a drop or a
/// take-over of it under way): once the slot is let go, the volume is still
/// refused here and the worker told why.
#[test]
fn a_volume_whose_slot_is_held_when_its_layer_is_lost_is_still_said_served_no_longer() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    reclaims(&root, true);
    let FailedPart {
        engine, disk, held, ..
    } = a_part_whose_sync_failed_waits_to_be_pushed(&place, &root);
    engine.hold_slot_for(&VolumeName::from("v"), Duration::from_millis(1500));
    held.let_go();
    let since = Instant::now();
    let told = || {
        place.record.told().iter().any(|told| {
            matches!(
                told,
                Told::Behind { volume, why: Some(why), .. }
                    if volume.as_str() == "v" && why.contains("failed a sync")
            )
        })
    };
    while !told() {
        assert!(
            since.elapsed() < Duration::from_secs(15),
            "the worker is told why once the slot is let go"
        );
        thread::sleep(Duration::from_millis(20));
    }
    reclaims(&root, false);
    drop(disk);
    let _ = engine.stop();
}

/// A part whose sync failed, its push read from the copy and held at the
/// pool; then the copy's pages handed back as they were before (here every
/// byte of the part's file made zero). A machine's read of the part's write
/// the pool does not have yet waits for the push, and is read from the pool
/// once it has it: what the machine wrote, never the copy's zeros.
#[test]
fn a_read_of_a_failed_part_the_pool_lacks_waits_for_the_push_and_reads_as_written() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    let FailedPart {
        engine,
        disk,
        held,
        second,
        ..
    } = a_part_whose_sync_failed_waits_to_be_pushed(&place, &root);
    let part = place.dir.path().join("worker-0/layers/v-0/0");
    {
        use std::os::unix::fs::FileExt;
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&part)
            .expect("the failed part");
        let len = file.metadata().expect("its size").len();
        file.write_all_at(&vec![0; len as usize], 0)
            .expect("its pages handed back as zeros");
    }
    let reading = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            let mut read = vec![0; MIB as usize];
            disk.read(MIB, &mut read).map(|()| read)
        })
    };
    thread::sleep(Duration::from_millis(300));
    assert!(
        !reading.is_finished(),
        "the read waits for the push to put what the pool lacks"
    );
    held.let_go();
    let read = reading
        .join()
        .expect("joins")
        .expect("read once the pool has it");
    assert!(
        read == second[MIB as usize..2 * MIB as usize],
        "what the machine wrote, from the pool"
    );
    drop(disk);
    let _ = engine.stop();
}

/// A read of what the push reads from the part only after the failed sync
/// lost its pages (the third write, whose push comes after the second's):
/// the push finds it no longer as written, and the read is refused, the
/// volume served here no longer, never answered with the copy's bytes.
#[test]
fn a_read_of_a_failed_part_the_push_finds_torn_is_refused() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    reclaims(&root, true);
    let FailedPart {
        engine, disk, held, ..
    } = a_part_whose_sync_failed_waits_to_be_pushed(&place, &root);
    let reading = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            let mut read = vec![0; MIB as usize];
            disk.read(2 * MIB, &mut read)
        })
    };
    thread::sleep(Duration::from_millis(300));
    held.let_go();
    let read = reading.join().expect("joins");
    reclaims(&root, false);
    assert!(
        matches!(read, Err(DiskError::Corrupt(_))),
        "the read is refused, saying why: {read:?}"
    );
    drop(disk);
    let _ = engine.stop();
}

/// The same read while the pool takes none of the push's writes for longer
/// than a read waits: the read fails with the wait, never answered from the
/// copy.
#[test]
fn a_read_of_a_failed_part_the_push_does_not_put_within_the_bound_fails() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    let FailedPart {
        engine, disk, held, ..
    } = a_part_whose_sync_failed_waits_to_be_pushed(&place, &root);
    let since = Instant::now();
    let mut read = vec![0; MIB as usize];
    let read = disk.read(MIB, &mut read);
    assert!(
        matches!(&read, Err(DiskError::Io { source, .. }) if source.kind() == std::io::ErrorKind::TimedOut),
        "the read fails with the wait: {read:?}"
    );
    assert!(
        since.elapsed() >= Duration::from_secs(9),
        "after the bound: {:?}",
        since.elapsed()
    );
    held.let_go();
    drop(disk);
    let _ = engine.stop();
}

/// A read of a failed part waits for the push holding none of the layer's
/// read guards: a let-go that takes them for writing meanwhile (the room
/// keeper's, as the push's give-back does) goes on at once, a read of a part
/// the pool has is answered meanwhile in well under a second, and the
/// waiting read is answered with what the machine wrote once the pool has it.
#[test]
fn a_read_waiting_for_the_push_holds_up_neither_a_let_go_nor_another_read() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    let FailedPart {
        engine,
        disk,
        held,
        first,
        second,
        ..
    } = a_part_whose_sync_failed_waits_to_be_pushed(&place, &root);
    let waiting = {
        let disk = Arc::clone(&disk);
        thread::spawn(move || {
            let mut read = vec![0; MIB as usize];
            disk.read(MIB, &mut read).map(|()| read)
        })
    };
    thread::sleep(Duration::from_millis(300));
    assert!(!waiting.is_finished(), "the read waits for the push");
    let letting_go = {
        let engine = Arc::clone(&engine);
        thread::spawn(move || engine.make_room(u64::MAX))
    };
    thread::sleep(Duration::from_millis(200));
    let since = Instant::now();
    let mut healthy = vec![0; 4096];
    disk.read(0, &mut healthy)
        .expect("a read of what the pool has");
    assert!(
        since.elapsed() < Duration::from_secs(1),
        "answered while the other read waits: {:?}",
        since.elapsed()
    );
    assert!(healthy == first[..4096], "as written");
    let _ = letting_go.join().expect("joins");
    held.let_go();
    let read = waiting
        .join()
        .expect("joins")
        .expect("read once the pool has it");
    assert!(
        read == second[MIB as usize..2 * MIB as usize],
        "what the machine wrote, from the pool"
    );
    drop(disk);
    let _ = engine.stop();
}

/// As a_failed_part_that_no_longer_reads_as_written_is_never_put_in_the_pool,
/// then the volume dropped for its machine's removal: its live layer can be
/// frozen nowhere, so its copy is given up as it is, at once, and that drop
/// is refused, the volume behind, so that the worker asks again only once
/// the record marks the disk lost; the drop asked again is told. A drop for
/// anything else is refused, the disk held here.
#[test]
fn a_volume_whose_live_layer_is_lost_is_let_go_at_its_machines_removal() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    reclaims(&root, true);
    let FailedPart {
        engine, disk, held, ..
    } = a_part_whose_sync_failed_waits_to_be_pushed(&place, &root);
    held.let_go();
    let since = Instant::now();
    while disk.read(0, &mut [0u8; 4096]).is_ok() {
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "the layer is lost"
        );
        thread::sleep(Duration::from_millis(20));
    }
    reclaims(&root, false);
    drop(disk);
    let volume = VolumeName::from("v");
    assert!(
        engine.drop_volume_for(&volume, DropFor::Stop).is_err(),
        "a drop for a stop is refused: the disk stays held here"
    );
    let dropped = |place: &Place| {
        place
            .record
            .told()
            .iter()
            .any(|told| matches!(told, Told::Dropped(dropped) if *dropped == volume))
    };
    let started = Instant::now();
    assert!(
        matches!(
            engine.drop_volume_for(&volume, DropFor::Removal),
            Err(EngineError::Behind { .. })
        ),
        "the drop for its machine's removal is refused, the volume behind"
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "at once, no freeze tried: {:?}",
        started.elapsed()
    );
    assert!(
        engine.disk(&volume).is_none(),
        "nothing of it is served here"
    );
    assert!(
        !dropped(&place),
        "no drop is told before the worker asks again"
    );
    engine
        .drop_volume_for(&volume, DropFor::Removal)
        .expect("asked again, it is let go");
    assert!(dropped(&place), "the drop asked again is told");
    let _ = engine.stop();
}

/// A layer lost while nothing else says it (as when a drop held the volume's
/// slot until its disk was gone): the drop that finds it says it itself,
/// whatever it is for. A drop for a stop is refused, and the worker is told
/// the volume is served here no longer, and why.
#[test]
fn a_drop_that_finds_a_lost_layer_says_it_itself() {
    let place = Place::small();
    let root = watched(&place, "worker-0");
    reclaims(&root, true);
    let FailedPart {
        engine, disk, held, ..
    } = a_part_whose_sync_failed_waits_to_be_pushed(&place, &root);
    engine.leave_losses_untold(true);
    held.let_go();
    let since = Instant::now();
    while disk.read(0, &mut [0u8; 4096]).is_ok() {
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "the layer is lost"
        );
        thread::sleep(Duration::from_millis(20));
    }
    reclaims(&root, false);
    drop(disk);
    let behind = |place: &Place| {
        place.record.told().iter().any(|told| {
            matches!(
                told,
                Told::Behind { volume, why: Some(why), .. }
                    if volume.as_str() == "v" && why.contains("failed a sync")
            )
        })
    };
    assert!(!behind(&place), "nothing has said it yet");
    assert!(
        engine
            .drop_volume_for(&VolumeName::from("v"), DropFor::Stop)
            .is_err(),
        "a drop for a stop is refused"
    );
    assert!(behind(&place), "the drop said it, with its why");
    engine.leave_losses_untold(false);
    let _ = engine.stop();
}

/// A frozen layer whose push has not reached its end, lost (as a push loses
/// any layer whose failed parts' note could not be made safe): the drop for
/// a stop is refused and keeps the volume here, never waiting for the layer
/// to be whole (its push held at the pool meanwhile); the drop for its machine's removal gives the copy up at once
/// and is refused, the volume behind, until the worker asks again.
#[test]
fn a_volume_whose_frozen_layer_is_lost_is_let_go_at_its_machines_removal() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let held = Arc::new(WritesHeld::new(place.base()));
    held.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&held) as Arc<dyn PoolIo>);
    let volume = VolumeName::from("v");
    let disk = engine.warm(&volume).expect("warm");
    disk.write(0, &pattern(1, MIB as usize)).expect("a write");
    disk.flush().expect("a flush");
    settle(&engine);
    held.hold();
    disk.write(MIB, &pattern(2, MIB as usize)).expect("a write");
    disk.flush().expect("a flush");
    let since = Instant::now();
    while held.holds() == 0 {
        assert!(
            since.elapsed() < Duration::from_secs(10),
            "the push waits at the pool"
        );
        thread::sleep(Duration::from_millis(5));
    }
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("frozen, its end made safe here");
    assert!(engine.lose_layer(&LayerName::from("v-0"), "lost for the test"));
    drop(disk);
    let ask = |dropping: DropFor| {
        let engine = Arc::clone(&engine);
        let volume = volume.clone();
        let (done, answered) = std::sync::mpsc::channel();
        thread::spawn(move || {
            let _ = done.send(engine.drop_volume_for(&volume, dropping));
        });
        answered
            .recv_timeout(Duration::from_secs(5))
            .expect("the drop answers at once, waiting for no lost layer")
    };
    let dropped = |place: &Place| {
        place
            .record
            .told()
            .iter()
            .any(|told| matches!(told, Told::Dropped(dropped) if *dropped == volume))
    };
    assert!(
        matches!(ask(DropFor::Stop), Err(EngineError::Behind { .. })),
        "a drop for a stop is refused"
    );
    assert!(engine.disk(&volume).is_some(), "the stop keeps it here");
    // The push that loses a layer ends with it; this one, lost by the test,
    // is let go at the pool so that it ends as the copy is given up.
    held.let_go();
    assert!(
        matches!(ask(DropFor::Removal), Err(EngineError::Behind { .. })),
        "the drop for its machine's removal is refused, the volume behind"
    );
    assert!(engine.disk(&volume).is_none(), "its copy is given up");
    assert!(
        !dropped(&place),
        "no drop is told before the worker asks again"
    );
    ask(DropFor::Removal).expect("asked again, it is let go");
    assert!(dropped(&place), "the drop asked again is told");
    let _ = engine.stop();
}
