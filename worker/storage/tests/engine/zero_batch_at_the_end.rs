//! A batch with no payload in the last block of its segment, the log's
//! last: an open reads it and nothing past it.

use super::*;

const SIZE: u64 = 16 * MIB;
const SEGMENT: u64 = 4 * MIB;

/// Writes `v` on worker-0 until its log's last batch is a batch of zeros
/// (no payload) in the last block of its first segment, settled: the next
/// segment is never made.
fn written_to_a_zero_batch(place: &Place, model: &mut Model) -> (Arc<Engine>, Arc<Disk>) {
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    engine.hold_checkpoints(true);
    // Over its bound (the map reaches half the log), the log would be
    // cleaned: a copy into its tail would make the next segment and move
    // the end, sooner or later as the pool answers.
    engine.hold_cleaning(true);
    let disk = engine.warm(&volume).expect("warm");
    // Batches of one block of data each (its descriptor and its block): the
    // segment's blocks after its header, but its last.
    for index in 0..511u64 {
        model.write(&disk, index * 4096, &pattern(index + 1, 4096));
        disk.flush().expect("a flush");
    }
    assert_eq!(
        stats(&engine, "v-0").end,
        SEGMENT - 4096,
        "the log ends at its segment's last block"
    );
    // A batch of zeros: its descriptor alone, in that last block.
    disk.write_zeroes(SIZE - 4096, 4096).expect("zeros");
    model.bytes[(SIZE - 4096) as usize..].fill(0);
    disk.flush().expect("a flush");
    // Its last batch ends at the segment's end: the log goes on past the
    // next segment's header block, which is not made until it is written.
    assert_eq!(
        stats(&engine, "v-0").end,
        SEGMENT + 4096,
        "the log's last batch ends at its segment's end"
    );
    settle(&engine);
    (engine, disk)
}

fn stopped(place: &Place, engine: Arc<Engine>, disk: Arc<Disk>) {
    drop(disk);
    let _ = engine.stop();
    drop(engine);
    let next = place.dir.path().join("worker-0/layers/v-0/1");
    assert!(!next.exists(), "the next segment was never made");
}

fn ended_in_a_zero_batch(place: &Place, model: &mut Model) {
    let (engine, disk) = written_to_a_zero_batch(place, model);
    stopped(place, engine, disk);
}

fn pushed_through(place: &Place, layer: &str) -> u64 {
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

fn opens_and_writes_on(place: &Place, model: &mut Model, worker: &str) {
    let again = place.worker(worker);
    let disk = again
        .warm(&VolumeName::from("v"))
        .expect("a log ending in a zero batch at its segment's end opens");
    model.check(&disk);
    model.write(&disk, 0, &pattern(900, 4096));
    disk.flush().expect("a write after");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}

/// Opened again on the same worker, from its own copy, it opens, reads as
/// written, and takes writes after.
#[test]
fn a_log_ending_in_a_zero_batch_in_its_segment_s_last_block_opens() {
    let place = Place::small();
    let mut model = Model::new(SIZE);
    ended_in_a_zero_batch(&place, &mut model);
    opens_and_writes_on(&place, &mut model, "worker-0");
}

/// Opened on another worker, read from the pool, the same.
#[test]
fn a_log_ending_in_a_zero_batch_in_its_segment_s_last_block_opens_from_the_pool() {
    let place = Place::small();
    let mut model = Model::new(SIZE);
    ended_in_a_zero_batch(&place, &mut model);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    opens_and_writes_on(&place, &mut model, "worker-1");
}

/// Followed on another worker while it is written, and taken over there
/// after its writer stopped: the follow reads to its end, and the take over
/// opens it.
#[test]
fn a_log_ending_in_a_zero_batch_in_its_segment_s_last_block_is_followed() {
    let place = Place::small();
    let mut model = Model::new(SIZE);
    let (engine, disk) = written_to_a_zero_batch(&place, &mut model);
    let follower = place.worker("worker-1");
    follower
        .follow(&VolumeName::from("v"), Some(pushed_through(&place, "v-0")))
        .expect("a follow reads a log ending in a zero batch");
    stopped(&place, engine, disk);
    drop(follower);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    opens_and_writes_on(&place, &mut model, "worker-1");
}

/// Frozen with that batch its last, the frozen layer opens under the next
/// live one on the same worker, and under a disk made of it on another.
#[test]
fn a_frozen_layer_ending_in_a_zero_batch_in_its_segment_s_last_block_opens() {
    let place = Place::small();
    let mut model = Model::new(SIZE);
    let (engine, disk) = written_to_a_zero_batch(&place, &mut model);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("a freeze");
    settle(&engine);
    stopped(&place, engine, disk);
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    let mut frozen = Model::new(SIZE);
    frozen.bytes.copy_from_slice(&model.bytes);
    opens_and_writes_on(&place, &mut model, "worker-0");
    place
        .record
        .put("copy", SIZE, &["v-0"], Some("copy-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let copy = other
        .warm(&VolumeName::from("copy"))
        .expect("a disk made of the frozen layer opens on another worker");
    frozen.check(&copy);
    drop(copy);
    let _ = other.stop();
}
