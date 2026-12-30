//! A live layer whose log does not read back whole is not opened: what the
//! pool or this worker's push marker holds goes on past where its log reads
//! back to. Every normal state near it opens as before.

use super::*;
use std::collections::BTreeMap;

const SIZE: u64 = 32 * MIB;
const SEGMENT: u64 = 4 * MIB;

fn v() -> VolumeName {
    VolumeName::from("v")
}

/// v-0 written on `node` across several segments, its checkpoints held so
/// that a replay reads its log from the start, pushed and stopped: the model
/// of it, and its log's places by ordinal.
fn written_on(place: &Place, node: &str, rounds: u64) -> (Model, BTreeMap<u32, u64>) {
    place.record.put("v", SIZE, &[], Some("v-0"), Some(node));
    let engine = place.worker(node);
    engine.hold_checkpoints(true);
    let disk = engine.warm(&v()).expect("warm");
    let mut model = Model::new(SIZE);
    for round in 0..rounds {
        model.write(&disk, (round % 8) * MIB, &pattern(round + 1, MIB as usize));
        disk.flush().expect("a flush");
    }
    settle(&engine);
    let places: BTreeMap<u32, u64> = engine
        .log_places(&LayerName::from("v-0"))
        .into_iter()
        .map(|(ordinal, _, at)| (ordinal, at))
        .collect();
    drop(disk);
    let _ = engine.stop();
    (model, places)
}

/// The first batch of the segment at `at` in the pool, as a pool that lost
/// it would read it: zeros where its descriptor was.
fn first_batch_lost(place: &Place, at: u64) {
    let pool = place.base();
    pool.write(at + 4096, &vec![0; 4096]).expect("zeroed");
    pool.flush().expect("flushed");
}

fn read_pool(place: &Place, at: u64, len: usize) -> Vec<u8> {
    let mut read = vec![0; len];
    place.base().read(at, &mut read).expect("read");
    read
}

fn told_behind_why(place: &Place) -> Option<String> {
    place.record.told().into_iter().find_map(|told| match told {
        Told::Behind { volume, why, .. } if volume == v() => why,
        _ => None,
    })
}

/// A batch of the log lost in the pool before batches after it: the layer
/// opened live on another worker from the pool is refused, told Behind
/// with why, and nothing of it is written over.
#[test]
fn a_live_layer_whose_log_has_a_hole_in_the_pool_is_refused_and_told() {
    let place = Place::small();
    let (_, places) = written_on(&place, "worker-0", 14);
    assert!(places.len() >= 3, "three segments at least: {places:?}");
    first_batch_lost(&place, places[&1]);
    let after = read_pool(&place, places[&2], SEGMENT as usize);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    other.asking_again_at_most(Duration::from_secs(1));
    let refused = other.warm(&v()).err().expect("not opened");
    assert!(
        refused.to_string().contains("does not read back whole"),
        "{refused}"
    );
    let why = told_behind_why(&place).expect("told Behind, with why");
    assert!(why.contains("segment 2"), "{why}");
    assert!(
        read_pool(&place, places[&2], SEGMENT as usize) == after,
        "nothing of the log after the hole is written over"
    );
    let _ = other.stop();
}

/// The last batches lost in the pool, and this worker's push marker past
/// what the pool still holds: refused, though no later segment says so.
#[test]
fn a_live_layer_pushed_past_what_the_pool_holds_is_refused() {
    let place = Place::small();
    let (_, places) = written_on(&place, "worker-0", 14);
    let last = *places.keys().next_back().expect("a last segment");
    first_batch_lost(&place, places[&last]);
    // This worker's copy cannot be opened as it is (its record gone), so
    // the layer is read from the pool, its push marker kept aside with it.
    let dir = place.dir.path().join("worker-0/layers/v-0");
    assert!(dir.join("pushed").exists(), "a push marker");
    std::fs::remove_file(dir.join("layer")).expect("the record gone");
    let again = place.worker("worker-0");
    again.asking_again_at_most(Duration::from_secs(1));
    let refused = again.warm(&v()).err().expect("not opened");
    assert!(
        refused.to_string().contains("pushed it through"),
        "{refused}"
    );
    let _ = again.stop();
}

/// A place the log took for its next segment, its header in the pool and
/// nothing after it (its first batch never landed): the layer opens as
/// before, on another worker.
#[test]
fn a_place_taken_ahead_with_its_header_alone_opens() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    engine.hold_checkpoints(true);
    let disk = engine.warm(&v()).expect("warm");
    for round in 0..3 {
        disk.write(round * MIB, &pattern(round + 1, MIB as usize))
            .expect("a write");
    }
    disk.flush().expect("a flush");
    settle(&engine);
    let before = engine.log_places(&LayerName::from("v-0")).len();
    // Its headers pass, its batches are held: the next segment's place is
    // taken and its header written, and nothing more lands.
    gated.passes_headers_of.store(SEGMENT, Ordering::SeqCst);
    gated.hold();
    for round in 3..6 {
        disk.write(round * MIB, &pattern(round + 1, MIB as usize))
            .expect("a write");
    }
    disk.flush().expect("a flush");
    let until = Instant::now() + Duration::from_secs(20);
    while engine.log_places(&LayerName::from("v-0")).len() <= before {
        assert!(Instant::now() < until, "a place taken ahead");
        thread::sleep(Duration::from_millis(20));
    }
    gated.fail();
    drop(disk);
    let _ = engine.stop();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    other
        .warm(&v())
        .expect("a place with its header alone is no lost log");
    assert_eq!(told_behind_why(&place), None);
    let _ = other.stop();
}

/// A layer moved to another worker, written there, and moved back: this
/// worker's older copy and push marker are of a life the pool has gone past,
/// and the layer opens from the pool with every write.
#[test]
fn a_layer_moved_away_and_back_opens_with_every_write() {
    let place = Place::small();
    let (mut model, _) = written_on(&place, "worker-0", 6);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other.warm(&v()).expect("warm on worker-1");
    for round in 0..6 {
        model.write(&disk, round * MIB, &pattern(round + 50, MIB as usize));
        disk.flush().expect("a flush");
    }
    settle(&other);
    drop(disk);
    let _ = other.stop();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let back = place.worker("worker-0");
    let disk = back.warm(&v()).expect("opened again where it was");
    model.check(&disk);
    assert_eq!(told_behind_why(&place), None);
    drop(disk);
    let _ = back.stop();
}

/// A layer whose log the pool holds whole, opened on another worker: as
/// before.
#[test]
fn a_whole_log_opens_on_another_worker() {
    let place = Place::small();
    let (model, _) = written_on(&place, "worker-0", 14);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other.warm(&v()).expect("opened");
    model.check(&disk);
    assert_eq!(told_behind_why(&place), None);
    drop(disk);
    let _ = other.stop();
}

/// A copy on this worker torn at its end (a power loss took the last part's
/// batches) while the pool lost them too, and the push marker past both:
/// refused, and the copy's parts are as they were. Nothing past where it
/// reads back is set aside or cut before the refusal.
#[test]
fn a_local_copy_refused_keeps_its_parts_as_they_were() {
    let place = Place::small();
    let (_, places) = written_on(&place, "worker-0", 14);
    let last = *places.keys().next_back().expect("a last segment");
    first_batch_lost(&place, places[&last]);
    let dir = place.dir.path().join("worker-0/layers/v-0");
    let part = dir.join(last.to_string());
    // The part's batches lost to a power loss: its header block alone.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&part)
        .expect("the last part")
        .set_len(4096)
        .expect("cut to its header");
    let before = std::fs::read(&part).expect("the part");
    let again = place.worker("worker-0");
    again.asking_again_at_most(Duration::from_secs(1));
    let refused = again.warm(&v()).err().expect("not opened");
    assert!(
        refused.to_string().contains("pushed it through"),
        "{refused}"
    );
    assert!(
        std::fs::read(&part).ok() == Some(before),
        "the last part is as it was: not set aside, not cut"
    );
    assert!(told_behind_why(&place).is_some(), "told Behind, with why");
    let _ = again.stop();
}

/// A copy that ends before the pool's log (its part before the last cut
/// short, as by a power loss), with the pool's tail lost past what this
/// worker pushed: the open, and every open after it, is refused, and the
/// copy that holds the push marker is kept as it was.
#[test]
fn a_copy_the_pool_goes_on_past_is_kept_while_the_pool_read_is_refused() {
    let place = Place::small();
    let (_, places) = written_on(&place, "worker-0", 14);
    let last = *places.keys().next_back().expect("a last segment");
    first_batch_lost(&place, places[&last]);
    let dir = place.dir.path().join("worker-0/layers/v-0");
    let part = dir.join((last - 1).to_string());
    std::fs::OpenOptions::new()
        .write(true)
        .open(&part)
        .expect("the part before the last")
        .set_len(SEGMENT / 2)
        .expect("cut to half");
    let before = files_of(&dir);
    assert!(
        before.contains_key("pushed"),
        "the copy holds its push marker"
    );
    for round in 0..2 {
        let again = place.worker("worker-0");
        again.asking_again_at_most(Duration::from_secs(1));
        let refused = again
            .warm(&v())
            .err()
            .unwrap_or_else(|| panic!("open {round} is refused, not opened short"));
        assert!(
            refused.to_string().contains("pushed it through"),
            "{refused}"
        );
        let _ = again.stop();
        drop(again);
        assert!(
            files_of(&dir) == before,
            "the copy is as it was after open {round}"
        );
    }
}

fn files_of(dir: &std::path::Path) -> BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .filter(|entry| {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    name == "pushed" || name.chars().all(|c| c.is_ascii_digit())
                })
                .map(|entry| {
                    (
                        entry.file_name().to_string_lossy().into_owned(),
                        std::fs::read(entry.path()).unwrap_or_default(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// A pool that answers the reads of one range as zeros, the first time it
/// is read, as a bucket answering an object absent once does.
struct AbsentOnce {
    pool: Arc<dyn PoolIo>,
    at: u64,
    len: u64,
    answered: AtomicBool,
}

impl AbsentOnce {
    fn zeroed(&self, at: u64, len: usize) -> bool {
        at < self.at + self.len
            && self.at < at + len as u64
            && !self.answered.swap(true, Ordering::SeqCst)
    }
}

impl Through for AbsentOnce {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }
    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        if self.zeroed(at, into.len()) {
            into.fill(0);
            return Ok(());
        }
        self.pool.read(at, into)
    }
    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        if self.zeroed(at, len) {
            done(Ok(vec![0; len]));
            return;
        }
        self.pool.read_then(at, len, done);
    }
}

through!(AbsentOnce);

/// A batch the pool answers as zeros once (a bucket's object read absent
/// once), whole the next time: the open reads the log again before it
/// refuses, and the layer opens with every write.
#[test]
fn a_batch_read_absent_once_is_read_again_and_the_layer_opens() {
    let place = Place::small();
    let (model, places) = written_on(&place, "worker-0", 14);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let absent = Arc::new(AbsentOnce {
        pool: place.base(),
        at: places[&1] + 4096,
        len: 4096,
        answered: AtomicBool::new(false),
    });
    let other = place.worker_on("worker-1", Arc::clone(&absent) as Arc<dyn PoolIo>);
    other.asking_again_at_most(Duration::from_secs(5));
    let disk = other.warm(&v()).expect("opened, read again");
    assert!(
        absent.answered.load(Ordering::SeqCst),
        "the batch was read absent once"
    );
    model.check(&disk);
    assert_eq!(told_behind_why(&place), None, "nothing is told");
    drop(disk);
    let _ = other.stop();
}

/// A pool whose reads of one range fail while `failing` is set.
struct FailsWhile {
    pool: Arc<dyn PoolIo>,
    at: u64,
    len: u64,
    failing: AtomicBool,
}

impl FailsWhile {
    fn fails(&self, at: u64, len: usize) -> bool {
        at < self.at + self.len && self.at < at + len as u64 && self.failing.load(Ordering::SeqCst)
    }
}

impl Through for FailsWhile {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }
    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        if self.fails(at, into.len()) {
            return Err(PoolFailure(String::from("a read the pool did not answer")));
        }
        self.pool.read(at, into)
    }
    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        if self.fails(at, len) {
            done(Err(PoolFailure(String::from(
                "a read the pool did not answer",
            ))));
            return;
        }
        self.pool.read_then(at, len, done);
    }
}

through!(FailsWhile);

/// A read of the log from the pool that fails part way leaves nothing this
/// worker takes as its own copy: with a hole in the pool's log, the open
/// after it is refused as one with no read before it is.
#[test]
fn a_pool_read_that_failed_leaves_no_copy_of_the_layer() {
    let place = Place::small();
    let (_, places) = written_on(&place, "worker-0", 14);
    assert!(places.len() >= 3, "three segments at least: {places:?}");
    first_batch_lost(&place, places[&1]);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let pool = Arc::new(FailsWhile {
        pool: place.base(),
        at: places[&2] + 4096,
        len: SEGMENT - 4096,
        failing: AtomicBool::new(true),
    });
    let other = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    other.asking_again_at_most(Duration::from_secs(1));
    let failed = other
        .warm(&v())
        .err()
        .expect("not opened while the pool fails");
    assert!(
        !failed.to_string().contains("does not read back whole"),
        "failed on the pool's read, not refused: {failed}"
    );
    pool.failing.store(false, Ordering::SeqCst);
    let refused = other
        .warm(&v())
        .err()
        .expect("refused, not opened from what the failed read left");
    assert!(
        refused.to_string().contains("does not read back whole"),
        "{refused}"
    );
    let _ = other.stop();
}

/// A pool whose store may answer an object as not there for `patience`
/// (as a bucket does), answering the reads of one range as zeros until
/// `until`.
struct AbsentUntil {
    pool: Arc<dyn PoolIo>,
    at: u64,
    len: u64,
    until: Instant,
    patience: Duration,
}

impl AbsentUntil {
    fn zeroed(&self, at: u64, len: usize) -> bool {
        at < self.at + self.len && self.at < at + len as u64 && Instant::now() < self.until
    }
}

impl Through for AbsentUntil {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }
    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        if self.zeroed(at, into.len()) {
            into.fill(0);
            return Ok(());
        }
        self.pool.read(at, into)
    }
    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        if self.zeroed(at, len) {
            done(Ok(vec![0; len]));
            return;
        }
        self.pool.read_then(at, len, done);
    }
    fn patience(&self) -> Option<Duration> {
        Some(self.patience)
    }
}

through!(AbsentUntil);

/// A batch the pool answers as zeros for longer than the warm asks again,
/// but within the pool's patience: the log is read again until the patience
/// has passed, and the layer opens with every write, refused for nothing.
#[test]
fn a_batch_absent_past_the_asking_but_within_the_pool_s_patience_opens() {
    let place = Place::small();
    let (model, places) = written_on(&place, "worker-0", 14);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-1"));
    let absent = Arc::new(AbsentUntil {
        pool: place.base(),
        at: places[&1] + 4096,
        len: 4096,
        until: Instant::now() + Duration::from_secs(3),
        patience: Duration::from_secs(6),
    });
    let other = place.worker_on("worker-1", Arc::clone(&absent) as Arc<dyn PoolIo>);
    other.asking_again_at_most(Duration::from_secs(1));
    let disk = other
        .warm(&v())
        .expect("opened once the batch is read, within the pool's patience");
    model.check(&disk);
    assert_eq!(told_behind_why(&place), None, "nothing is told");
    drop(disk);
    let _ = other.stop();
}

/// A frozen layer not yet whole in the pool, whose copy ends before the
/// pool's log (its part before the last cut to half) while the pool lost the
/// first batch of its last segment, past where the copy ends: it opens from
/// the pool, as far as the pool reads back, and the copy's parts from where
/// that read ended are kept beside it to be looked at, as they were.
#[test]
fn a_frozen_copy_the_pool_reads_short_of_keeps_its_parts_past_the_read() {
    let place = Place::small();
    // The worker's disk watched for what is made safe on it, for the power
    // loss at the end.
    let root = place.dir.path().join("worker-0");
    std::fs::create_dir_all(&root).expect("the worker's disk");
    virtax_storage::durable::watch(&root);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    engine.hold_checkpoints(true);
    let disk = engine.warm(&v()).expect("warm");
    let mut model = Model::new(SIZE);
    for round in 0..14u64 {
        model.write(&disk, (round % 8) * MIB, &pattern(round + 1, MIB as usize));
        disk.flush().expect("a flush");
    }
    settle(&engine);
    // Frozen, and kept sealed in the pool across the stop and the start
    // after it: its whole map held back until the warm below.
    virtax_storage::engine::hold_whole_under(place.dir.path(), true);
    engine.freeze(&v(), LayerName::from("v-1")).expect("frozen");
    let places: BTreeMap<u32, u64> = engine
        .log_places(&LayerName::from("v-0"))
        .into_iter()
        .map(|(ordinal, _, at)| (ordinal, at))
        .collect();
    drop(disk);
    let _ = engine.stop();
    drop(engine);
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    let last = *places.keys().next_back().expect("a last segment");
    first_batch_lost(&place, places[&last]);
    let dir = place.dir.path().join("worker-0/layers/v-0");
    let part = dir.join((last - 1).to_string());
    std::fs::OpenOptions::new()
        .write(true)
        .open(&part)
        .expect("the part before the last")
        .set_len(SEGMENT / 2)
        .expect("cut to half");
    let parts = files_of(&dir);
    let again = place.worker("worker-0");
    again.asking_again_at_most(Duration::from_secs(1));
    let opened = again.warm(&v());
    virtax_storage::engine::hold_whole_under(place.dir.path(), false);
    // The power goes once the open has let the held copy go: what is kept
    // of it must be safe already.
    let loss = virtax_storage::durable::PowerLoss::cut(&root);
    let _ = again.stop();
    drop(again);
    loss.come_back().expect("the worker's disk comes back");
    let kept: Vec<(String, Vec<u8>)> = std::fs::read_dir(&dir)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .filter_map(|entry| {
                    let name = entry.file_name().to_string_lossy().into_owned();
                    name.ends_with(".past-the-end")
                        .then(|| (name, std::fs::read(entry.path()).unwrap_or_default()))
                })
                .collect()
        })
        .unwrap_or_default();
    assert!(
        !kept.is_empty(),
        "the copy's parts past the pool's read are kept: {:?}",
        opened.as_ref().err()
    );
    for (name, bytes) in &kept {
        let ordinal = name.split('.').next().unwrap_or_default();
        assert!(
            parts.get(ordinal) == Some(bytes),
            "{name} is the copy's part {ordinal} as it was, after a power loss"
        );
    }
}

/// As above on a bucket, the first piece of the pool's last segment hidden
/// for a few reads, not lost (a store that answers an object it has as not
/// there a while): the warm asks again while the pool's patience lasts, and
/// opens the layer whole, reading as written, nothing of the copy kept aside.
#[test]
fn a_frozen_copy_the_pool_hides_a_piece_of_is_read_whole_once_it_shows() {
    let (place, objects) = Place::small_on_memory(false);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    engine.hold_checkpoints(true);
    let disk = engine.warm(&v()).expect("warm");
    let mut model = Model::new(SIZE);
    for round in 0..14u64 {
        model.write(&disk, (round % 8) * MIB, &pattern(round + 1, MIB as usize));
        disk.flush().expect("a flush");
    }
    settle(&engine);
    virtax_storage::engine::hold_whole_under(place.dir.path(), true);
    engine.freeze(&v(), LayerName::from("v-1")).expect("frozen");
    let places: BTreeMap<u32, u64> = engine
        .log_places(&LayerName::from("v-0"))
        .into_iter()
        .map(|(ordinal, _, at)| (ordinal, at))
        .collect();
    drop(disk);
    let _ = engine.stop();
    drop(engine);
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    let last = *places.keys().next_back().expect("a last segment");
    let dir = place.dir.path().join("worker-0/layers/v-0");
    std::fs::OpenOptions::new()
        .write(true)
        .open(dir.join((last - 1).to_string()))
        .expect("the part before the last")
        .set_len(SEGMENT / 2)
        .expect("cut to half");
    // The last segment's first piece hidden for its next reads.
    let key = format!("test/pool-a/{:08x}/00", places[&last] / SEGMENT);
    assert!(objects.piece(&key).is_some(), "the piece {key} is there");
    objects.missing_reads_next_at(&key, 2);
    let again = place.worker("worker-0");
    again.asking_again_at_most(Duration::from_secs(1));
    let disk = again.warm(&v()).expect("opened once the piece shows");
    virtax_storage::engine::hold_whole_under(place.dir.path(), false);
    model.check(&disk);
    let kept = std::fs::read_dir(&dir)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .filter(|entry| {
                    entry
                        .file_name()
                        .to_string_lossy()
                        .ends_with(".past-the-end")
                })
                .count()
        })
        .unwrap_or(0);
    assert_eq!(kept, 0, "nothing kept aside: the read was whole");
    drop(disk);
    let _ = again.stop();
}

/// A pool whose first `slow` reads each take `delay`.
struct SlowFirst {
    pool: Arc<dyn PoolIo>,
    delay: Duration,
    slow: AtomicU64,
}

impl SlowFirst {
    fn wait(&self) {
        let left = self
            .slow
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            });
        if left.is_ok() {
            thread::sleep(self.delay);
        }
    }
}

impl Through for SlowFirst {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }
    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.wait();
        self.pool.read(at, into)
    }
    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.wait();
        self.pool.read_then(at, len, done);
    }
}

through!(SlowFirst);

/// The frozen copy of the lost case, its open's first try refused (read
/// short of what this worker pushed) only after the warm's deadline, as a
/// slow pool's read ends it: the warm takes one more try, reads it short,
/// and opens, the copy's parts past the read kept; never refused for good.
#[test]
fn a_frozen_read_refused_past_the_deadline_is_tried_once_more_and_read_short() {
    let place = Place::small();
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    engine.hold_checkpoints(true);
    let disk = engine.warm(&v()).expect("warm");
    let mut model = Model::new(SIZE);
    for round in 0..14u64 {
        model.write(&disk, (round % 8) * MIB, &pattern(round + 1, MIB as usize));
        disk.flush().expect("a flush");
    }
    settle(&engine);
    virtax_storage::engine::hold_whole_under(place.dir.path(), true);
    engine.freeze(&v(), LayerName::from("v-1")).expect("frozen");
    let places: BTreeMap<u32, u64> = engine
        .log_places(&LayerName::from("v-0"))
        .into_iter()
        .map(|(ordinal, _, at)| (ordinal, at))
        .collect();
    drop(disk);
    let _ = engine.stop();
    drop(engine);
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    let last = *places.keys().next_back().expect("a last segment");
    first_batch_lost(&place, places[&last]);
    let dir = place.dir.path().join("worker-0/layers/v-0");
    std::fs::OpenOptions::new()
        .write(true)
        .open(dir.join((last - 1).to_string()))
        .expect("the part before the last")
        .set_len(SEGMENT / 2)
        .expect("cut to half");
    let slow = Arc::new(SlowFirst {
        pool: place.base(),
        delay: Duration::from_millis(150),
        slow: AtomicU64::new(4),
    });
    let again = place.worker_on("worker-0", Arc::clone(&slow) as Arc<dyn PoolIo>);
    again.asking_again_at_most(Duration::from_millis(100));
    let opened = again.warm(&v());
    virtax_storage::engine::hold_whole_under(place.dir.path(), false);
    assert!(
        opened.is_ok(),
        "read short at the try after the deadline, not refused: {:?}",
        opened.as_ref().err()
    );
    let kept = std::fs::read_dir(&dir)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .filter(|entry| {
                    entry
                        .file_name()
                        .to_string_lossy()
                        .ends_with(".past-the-end")
                })
                .count()
        })
        .unwrap_or(0);
    assert!(kept > 0, "the copy's parts past the read are kept");
    drop(opened);
    let _ = again.stop();
}

/// As the hidden piece above, after the storage server started again on the
/// same worker, and the piece hidden one past the segment's first: its new
/// pool keeps no mark of what was written (no tag, nothing said written),
/// and the open reads a segment's header again but not a piece of its body,
/// so the bucket alone answers that piece as empty. Only the copy's own push
/// marker says the pool has it: the warm asks again while the pool's patience
/// lasts, and opens the layer whole once the piece shows, nothing of the
/// copy kept aside.
#[test]
fn a_frozen_copy_read_short_after_a_start_is_asked_again_by_its_own_push() {
    let (place, objects) = Place::small_on_memory(false);
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    engine.hold_checkpoints(true);
    let disk = engine.warm(&v()).expect("warm");
    let mut model = Model::new(SIZE);
    for round in 0..14u64 {
        model.write(&disk, (round % 8) * MIB, &pattern(round + 1, MIB as usize));
        disk.flush().expect("a flush");
    }
    settle(&engine);
    virtax_storage::engine::hold_whole_under(place.dir.path(), true);
    engine.freeze(&v(), LayerName::from("v-1")).expect("frozen");
    let places: BTreeMap<u32, u64> = engine
        .log_places(&LayerName::from("v-0"))
        .into_iter()
        .map(|(ordinal, _, at)| (ordinal, at))
        .collect();
    drop(disk);
    let _ = engine.stop();
    drop(engine);
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    let last = *places.keys().next_back().expect("a last segment");
    let dir = place.dir.path().join("worker-0/layers/v-0");
    std::fs::OpenOptions::new()
        .write(true)
        .open(dir.join((last - 1).to_string()))
        .expect("the part before the last")
        .set_len(SEGMENT / 2)
        .expect("cut to half");
    // The last piece of the last segment past its first, hidden for its
    // next reads: a piece of the body, not the header's.
    let segment = places[&last] / SEGMENT;
    let key = (1..16u32)
        .rev()
        .map(|piece| format!("test/pool-a/{segment:08x}/{piece:02x}"))
        .find(|key| objects.piece(key).is_some())
        .expect("a piece of the last segment past its first");
    objects.missing_reads_next_at(&key, 3);
    let again = place.worker("worker-0");
    again.asking_again_at_most(Duration::from_secs(1));
    let disk = again.warm(&v()).expect("opened once the piece shows");
    virtax_storage::engine::hold_whole_under(place.dir.path(), false);
    let kept = std::fs::read_dir(&dir)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .filter(|entry| {
                    entry
                        .file_name()
                        .to_string_lossy()
                        .ends_with(".past-the-end")
                })
                .count()
        })
        .unwrap_or(0);
    assert_eq!(kept, 0, "nothing kept aside: the read was whole ({key})");
    model.check(&disk);
    drop(disk);
    let _ = again.stop();
}
