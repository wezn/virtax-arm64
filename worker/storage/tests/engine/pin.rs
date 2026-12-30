use super::*;
use virtax_storage::engine::SeenFile;

/// The pool under test, whose reads fail once it is gone.
struct Going {
    pool: Arc<dyn PoolIo>,
    gone: AtomicBool,
    reads: AtomicU64,
    /// The bytes asked of the pool.
    bytes: AtomicU64,
}

impl Going {
    fn new(pool: Arc<dyn PoolIo>) -> Arc<Self> {
        Arc::new(Self {
            pool,
            gone: AtomicBool::new(false),
            reads: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        })
    }

    fn failure(&self) -> Option<PoolFailure> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.gone
            .load(Ordering::SeqCst)
            .then(|| PoolFailure("the pool is gone".to_owned()))
    }
}

impl crate::through::Through for Going {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.bytes.fetch_add(into.len() as u64, Ordering::SeqCst);
        match self.failure() {
            Some(failure) => Err(failure),
            None => self.pool.read(at, into),
        }
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.bytes.fetch_add(len as u64, Ordering::SeqCst);
        match self.failure() {
            Some(failure) => done(Err(failure)),
            None => self.pool.read_then(at, len, done),
        }
    }
}

through!(Going);

const SIZE: u64 = 16 * MIB;

/// Volume `v` written on worker-0 into layer `v-0`, frozen and whole in the
/// pool, and the volume dropped there: what it holds is in the model.
fn written_and_whole(place: &Place) -> Model {
    let volume = VolumeName::from("v");
    place.record.put("v", SIZE, &[], Some("v-0"), None);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 61, 300);
    disk.flush().expect("a flush");
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    place.record.put("v", SIZE, &["v-0"], Some("v-1"), None);
    settle(&engine);
    drop(disk);
    engine.drop_volume(&volume).expect("drop");
    let _ = engine.stop();
    assert!(
        place.record.whole(&v0()),
        "the frozen layer is whole in the pool"
    );
    model
}

fn v0() -> AnyLayer {
    AnyLayer::Disk(LayerName::from("v-0"))
}

/// What the record was told of pin `of`, in order: whole, and what it lacks.
fn pinned(place: &Place, of: &AnyLayer) -> Vec<(bool, u64)> {
    place
        .record
        .told()
        .into_iter()
        .filter_map(|told| match told {
            Told::Pinned {
                of: pinned,
                whole,
                lacks,
            } if pinned == *of => Some((whole, lacks)),
            _ => None,
        })
        .collect()
}

fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        thread::sleep(Duration::from_millis(20));
    }
}

fn layer_dir(place: &Place, node: &str) -> std::path::PathBuf {
    place.dir.path().join(node).join("layers").join("v-0")
}

#[test]
fn a_pinned_layer_comes_whole_to_a_worker_that_never_read_it_and_reads_from_there_with_the_pool_gone()
 {
    let place = Place::small();
    let model = written_and_whole(&place);
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);

    engine.pin(&[v0()]);
    until("the pinned layer is told whole", || {
        pinned(&place, &v0()).last() == Some(&(true, 0))
    });
    assert!(
        on_disk(&layer_dir(&place, "worker-1")) >= SIZE / 2,
        "the layer's bytes are on the worker's own disk"
    );

    let total = 1 << 40;
    engine.room_seen(0, 0, total);
    engine.make_room(u64::MAX);
    assert_eq!(
        engine
            .forget(&[LocalLayer::Disk(LayerName::from("v-0"))])
            .expect("a forget"),
        vec![Refused {
            layer: LocalLayer::Disk(LayerName::from("v-0")),
            by: InUse::Pinned,
        }],
        "a pinned layer is not forgotten"
    );
    pool.gone.store(true, Ordering::SeqCst);
    let reads = pool.reads.load(Ordering::SeqCst);
    place
        .record
        .put("v", SIZE, &["v-0"], None, Some("worker-1"));
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.check(&disk);
    assert_eq!(
        pool.reads.load(Ordering::SeqCst),
        reads,
        "nothing is read from the pool"
    );
}

#[test]
fn an_unpinned_layer_is_let_go_of_for_room_again() {
    let place = Place::small();
    written_and_whole(&place);
    let engine = place.worker("worker-1");
    engine.pin(&[v0()]);
    until("the pinned layer is told whole", || {
        pinned(&place, &v0()).last() == Some(&(true, 0))
    });
    let dir = layer_dir(&place, "worker-1");
    let kept = on_disk(&dir);
    assert_eq!(engine.make_room(u64::MAX), 0, "nothing pinned is let go of");
    assert_eq!(on_disk(&dir), kept);
    assert!(
        engine.disk_usage().cached < kept / 2,
        "a pinned layer's bytes are not told as a cache's"
    );

    engine.unpin(&[v0()]);
    // Unpinned, what its pin kept of its open goes with the pin: the rest is
    // a cache's.
    assert!(
        engine.disk_usage().cached >= on_disk(&dir),
        "unpinned, they are a cache's again"
    );
    assert!(engine.make_room(u64::MAX) > 0, "unpinned, it is let go of");
    assert!(on_disk(&dir) < kept / 2);
}

#[test]
fn a_pin_on_a_short_disk_says_what_it_lacks_and_comes_whole_once_there_is_room() {
    let place = Place::small();
    written_and_whole(&place);
    let engine = place.worker("worker-1");
    let total = 1 << 40;
    engine.room_seen(0, 0, total);
    engine.pin(&[v0()]);
    until("the pin is told short", || {
        !pinned(&place, &v0()).is_empty()
    });
    let (whole, lacks) = pinned(&place, &v0())[0];
    assert!(!whole);
    assert!(
        lacks >= SIZE / 2,
        "it lacks what the layer holds that is not here: {lacks}"
    );

    engine.room_seen(total, 0, total);
    until("with room, the pinned layer is told whole", || {
        pinned(&place, &v0()).last() == Some(&(true, 0))
    });
}

#[test]
fn a_layer_pinned_again_is_told_again_as_it_is() {
    let place = Place::small();
    written_and_whole(&place);
    let engine = place.worker("worker-1");
    engine.pin(&[v0()]);
    until("the pinned layer is told whole", || {
        pinned(&place, &v0()).last() == Some(&(true, 0))
    });
    let told = pinned(&place, &v0()).len();
    engine.pin(&[v0()]);
    assert_eq!(pinned(&place, &v0()).len(), told + 1);
    assert_eq!(pinned(&place, &v0()).last(), Some(&(true, 0)));
}

/// The name of assets holding `bytes`, as the vmm names them: their
/// SHA-256.
fn named(bytes: &[u8]) -> String {
    use sha2::Digest as _;
    sha2::Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Point `p-0`'s state kept on worker-0 with the assets it was taken on:
/// the state, and the assets' bytes.
fn state_kept(place: &Place) -> (Vec<u8>, Vec<u8>) {
    let state = pattern(71, 3 * MIB as usize + 5);
    let mut assets = vec![0; 6 * MIB as usize];
    assets[..MIB as usize].copy_from_slice(&pattern(72, MIB as usize));
    assets[5 * MIB as usize..].copy_from_slice(&pattern(73, MIB as usize));
    let file = place.dir.path().join("taken-on.assets");
    std::fs::write(&file, &assets).expect("the assets");
    let engine = place.worker("worker-0");
    engine
        .keep_state_seeing(
            &point(),
            &state,
            Some(&SeenFile {
                assets: named(&assets),
                file,
            }),
        )
        .expect("keep");
    let _ = engine.stop();
    (state, assets)
}

fn point() -> PointId {
    PointId::from("p-0")
}

fn pinned_state() -> AnyLayer {
    AnyLayer::State(point())
}

#[test]
fn a_pinned_state_comes_with_its_assets_and_is_fetched_from_here_with_the_pool_gone() {
    let place = Place::small();
    let (state, assets) = state_kept(&place);
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);

    engine.pin(&[pinned_state()]);
    until("the pinned state is told whole", || {
        pinned(&place, &pinned_state()).last() == Some(&(true, 0))
    });
    pool.gone.store(true, Ordering::SeqCst);
    let reads = pool.reads.load(Ordering::SeqCst);
    let (fetched, seen) = engine
        .fetch_state_seeing(&point(), true)
        .expect("fetched from here");
    assert_eq!(fetched, state);
    let seen = seen.expect("the assets it was taken on");
    assert_eq!(seen.assets, named(&assets));
    assert!(std::fs::read(&seen.file).expect("the assets here") == assets);
    assert_eq!(
        pool.reads.load(Ordering::SeqCst),
        reads,
        "nothing is read from the pool"
    );

    engine.unpin(&[pinned_state()]);
    assert!(
        engine.fetch_state(&point()).is_err(),
        "unpinned, it is read from the pool again"
    );
}

#[test]
fn a_state_pinned_on_a_short_disk_says_what_it_lacks_and_comes_whole_once_there_is_room() {
    let place = Place::small();
    let (state, assets) = state_kept(&place);
    let engine = place.worker("worker-1");
    let total = 1 << 40;
    engine.room_seen(0, 0, total);
    engine.pin(&[pinned_state()]);
    until("the pin is told short", || {
        !pinned(&place, &pinned_state()).is_empty()
    });
    let (whole, lacks) = pinned(&place, &pinned_state())[0];
    assert!(!whole);
    assert!(
        lacks > state.len() as u64 && lacks < (state.len() + assets.len()) as u64,
        "it lacks the state and its assets as the pool keeps them: {lacks}"
    );

    engine.room_seen(total, 0, total);
    until("with room, the pinned state is told whole", || {
        pinned(&place, &pinned_state()).last() == Some(&(true, 0))
    });
}

const MEMORY: u64 = 40 * MIB;

fn memory_layer() -> MemoryLayerName {
    MemoryLayerName::try_from("point-pinned".to_owned()).expect("a name")
}

/// A layer of memory of `size` bytes saved on worker-0: its bytes.
fn memory_saved(place: &Place, size: u64) -> Vec<u8> {
    let memory = pattern(81, size as usize);
    let source = Source {
        pages: vec![Pages {
            from: Bytes(0),
            size: Bytes(size),
        }],
        memory: memory.clone(),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    let saver = place.worker("worker-0");
    saver.save_memory(&memory_layer(), &source).expect("save");
    let _ = saver.stop();
    memory
}

fn brought(engine: &Engine, size: u64) -> Result<Vec<u8>, EngineError> {
    let sink = Sink {
        memory: Mutex::new(vec![0; size as usize]),
        written: Mutex::new(Vec::new()),
        finished: AtomicBool::new(false),
    };
    engine.bring_memory(&memory_layer(), &sink)?;
    assert!(sink.finished.load(Ordering::SeqCst));
    Ok(sink.memory.into_inner().expect("sink"))
}

fn pinned_memory() -> AnyLayer {
    AnyLayer::Memory(memory_layer())
}

fn pinned_memory_dir(place: &Place, node: &str) -> std::path::PathBuf {
    place.dir.path().join(node).join("pinned-memory")
}

/// A pinned layer of memory that this worker is told to forget, as a merge of
/// the layers of a machine's memory has it forget those it merged away, keeps
/// its pin's copy here: the pin stays whole here, nothing of it is fetched
/// from the pool again, and a start from the pinned point is brought from
/// this worker, with the pool gone.
#[test]
fn a_pinned_layer_of_memory_told_forgotten_keeps_its_copy_here() {
    let place = Place::small();
    let memory = memory_saved(&place, MEMORY);
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    engine.pin(std::slice::from_ref(&pinned_memory()));
    until("the pinned layer of memory is told whole", || {
        pinned(&place, &pinned_memory()).last() == Some(&(true, 0))
    });
    let reads = pool.reads.load(Ordering::SeqCst);
    engine
        .forget(&[LocalLayer::Memory(memory_layer())])
        .expect("forgotten");
    // Past the time the pinner looks again at a pin.
    std::thread::sleep(std::time::Duration::from_secs(3));
    assert_eq!(
        pinned(&place, &pinned_memory()).last(),
        Some(&(true, 0)),
        "the pin is still whole here"
    );
    assert_eq!(
        pool.reads.load(Ordering::SeqCst),
        reads,
        "nothing of it is fetched from the pool again"
    );
    assert!(
        on_disk(&pinned_memory_dir(&place, "worker-1")) >= MEMORY,
        "the pin's copy stays"
    );
    pool.gone.store(true, Ordering::SeqCst);
    assert!(
        brought(&engine, MEMORY).expect("brought from here") == memory,
        "what is brought is what was saved"
    );
}

#[test]
fn a_pinned_layer_of_memory_is_brought_from_this_worker_with_the_pool_gone_and_unpinned_from_the_pool()
 {
    let place = Place::small();
    let memory = memory_saved(&place, MEMORY);
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);

    engine.pin(std::slice::from_ref(&pinned_memory()));
    until("the pinned layer of memory is told whole", || {
        pinned(&place, &pinned_memory()).last() == Some(&(true, 0))
    });
    assert!(on_disk(&pinned_memory_dir(&place, "worker-1")) >= MEMORY);
    pool.gone.store(true, Ordering::SeqCst);
    let reads = pool.reads.load(Ordering::SeqCst);
    assert!(
        brought(&engine, MEMORY).expect("brought from here") == memory,
        "what is brought is what was saved"
    );
    assert_eq!(
        pool.reads.load(Ordering::SeqCst),
        reads,
        "nothing is read from the pool"
    );

    engine.unpin(std::slice::from_ref(&pinned_memory()));
    assert_eq!(
        on_disk(&pinned_memory_dir(&place, "worker-1")),
        0,
        "unpinned, its copy is let go of"
    );
    assert!(
        brought(&engine, MEMORY).is_err(),
        "unpinned, it is brought from the pool"
    );
    pool.gone.store(false, Ordering::SeqCst);
    assert!(brought(&engine, MEMORY).expect("from the pool") == memory);
}

#[test]
fn a_layer_of_memory_pinned_on_a_short_disk_lacks_its_bytes_and_comes_whole_once_there_is_room() {
    let place = Place::small();
    memory_saved(&place, MEMORY);
    let engine = place.worker("worker-1");
    let total = 1 << 40;
    engine.room_seen(0, 0, total);
    engine.pin(std::slice::from_ref(&pinned_memory()));
    until("the pin is told short", || {
        !pinned(&place, &pinned_memory()).is_empty()
    });
    let (whole, lacks) = pinned(&place, &pinned_memory())[0];
    assert!(!whole);
    assert!(
        lacks > MEMORY,
        "it lacks the layer as the pool keeps it: {lacks}"
    );
    assert_eq!(on_disk(&pinned_memory_dir(&place, "worker-1")), 0);

    engine.room_seen(total, 0, total);
    until("with room, it is told whole", || {
        pinned(&place, &pinned_memory()).last() == Some(&(true, 0))
    });
}

/// Lets go of what the page cache holds of `file`, so that the next read of
/// it comes from the disk.
fn uncached(file: &std::path::Path) {
    use std::os::fd::AsRawFd;
    let opened = std::fs::File::open(file).expect("the file");
    opened.sync_all().expect("synced");
    // SAFETY: the descriptor is open for the call.
    let advised =
        unsafe { libc::posix_fadvise(opened.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    assert_eq!(advised, 0, "the page cache lets go of {}", file.display());
}

fn median(mut took: Vec<Duration>) -> Duration {
    took.sort();
    took[took.len() / 2]
}

/// How long a bring of a pinned layer of memory takes from this worker's
/// copy, against one from the pool: seven of each, with both files in the
/// page cache and with neither, at each delay of the pool's commands.
#[test]
#[ignore = "a measurement: run alone, with --nocapture"]
fn how_long_a_pinned_layer_of_memory_takes_to_bring_from_here_and_from_the_pool() {
    const RUNS: usize = 7;
    let size = 512 * MIB;
    let place = Place::new(4 << 30, 64 * MIB, 16 * MIB);
    memory_saved(&place, size);
    let engine = place.worker("worker-1");
    // The pool's own file is dropped from the page cache only when the pool
    // under test is the file: a bucket's bytes are behind its latency.
    let pool_file = place.dir.path().join("pool");
    let pool_files: Vec<&std::path::Path> = match place.on_the_file() {
        true => vec![&pool_file],
        false => Vec::new(),
    };
    let copy = pinned_memory_dir(&place, "worker-1").join("point-pinned");
    let bring = |cold: bool, files: &[&std::path::Path]| {
        (0..RUNS)
            .map(|_| {
                if cold {
                    files.iter().for_each(|file| uncached(file));
                }
                let started = Instant::now();
                brought(&engine, size).expect("brought");
                started.elapsed()
            })
            .collect::<Vec<_>>()
    };
    for delay in [0, 10] {
        for cold in [false, true] {
            place.set_delay(Duration::from_millis(delay));
            let pool = bring(cold, &pool_files);
            place.set_delay(Duration::ZERO);
            let told = pinned(&place, &pinned_memory()).len();
            engine.pin(std::slice::from_ref(&pinned_memory()));
            until("whole here", || {
                let now = pinned(&place, &pinned_memory());
                now.len() > told && now.last() == Some(&(true, 0)) && copy.exists()
            });
            place.set_delay(Duration::from_millis(delay));
            let here = bring(cold, &[pool_files.as_slice(), &[copy.as_path()]].concat());
            engine.unpin(std::slice::from_ref(&pinned_memory()));
            eprintln!(
                "FIGURE bring {} MiB, pool commands delayed {delay} ms, {}: median from the pool {:?}, from here {:?}; all from the pool {pool:?}, from here {here:?}",
                size / MIB,
                if cold {
                    "page cache dropped"
                } else {
                    "page cache warm"
                },
                median(pool.clone()),
                median(here.clone()),
            );
        }
    }
}

/// Waits for a whole told of `of` after the first `before` tells of it.
fn told_whole_after(place: &Place, of: &AnyLayer, before: usize) {
    until("told whole", || {
        let told = pinned(place, of);
        told.len() > before && told.last() == Some(&(true, 0))
    });
}

fn pinned_states_dir(place: &Place, node: &str) -> std::path::PathBuf {
    place.dir.path().join(node).join("pinned-states")
}

fn files(dir: &std::path::Path) -> Vec<String> {
    let mut files: Vec<String> = std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .filter_map(|entry| entry.file_name().to_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    files.sort();
    files
}

/// worker-1 with a layer of memory and a point's state pinned and whole,
/// stopped: their copies are left on its disk.
fn copies_left(place: &Place) -> Vec<u8> {
    let memory = memory_saved(place, MEMORY);
    state_kept(place);
    let engine = place.worker("worker-1");
    let before = (
        pinned(place, &pinned_memory()).len(),
        pinned(place, &pinned_state()).len(),
    );
    engine.pin(&[pinned_memory(), pinned_state()]);
    told_whole_after(place, &pinned_memory(), before.0);
    told_whole_after(place, &pinned_state(), before.1);
    let _ = engine.stop();
    assert_eq!(files(&pinned_memory_dir(place, "worker-1")).len(), 1);
    assert_eq!(files(&pinned_states_dir(place, "worker-1")).len(), 1);
    memory
}

#[test]
fn a_copy_kept_across_a_restart_is_claimed_by_its_pin_without_a_fetch_and_one_no_pin_claims_goes() {
    let place = Place::small();
    let memory = copies_left(&place);
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    assert!(
        engine.disk_usage().cached >= MEMORY,
        "unclaimed, the copies are room that can be freed"
    );
    engine.conversation_began();
    pool.gone.store(true, Ordering::SeqCst);
    let reads = pool.reads.load(Ordering::SeqCst);
    let before = pinned(&place, &pinned_memory()).len();
    engine.pin(std::slice::from_ref(&pinned_memory()));
    told_whole_after(&place, &pinned_memory(), before);
    until("the copy no pin claimed goes", || {
        files(&pinned_states_dir(&place, "worker-1")).is_empty()
    });
    assert!(
        brought(&engine, MEMORY).expect("brought from the copy kept") == memory,
        "the copy kept is the layer"
    );
    assert_eq!(
        pool.reads.load(Ordering::SeqCst),
        reads,
        "claimed, nothing is fetched again"
    );
    assert_eq!(files(&pinned_memory_dir(&place, "worker-1")).len(), 1);
}

#[test]
fn copies_kept_across_a_restart_that_no_pin_claims_go_once_the_first_conversation_has_waited() {
    let place = Place::small();
    copies_left(&place);
    let engine = place.worker("worker-1");
    engine.copies_claimed_within(Duration::from_millis(200));
    thread::sleep(Duration::from_millis(500));
    assert_eq!(
        files(&pinned_memory_dir(&place, "worker-1")).len(),
        1,
        "kept until the worker's first conversation"
    );
    engine.conversation_began();
    until("the copies no pin claimed go", || {
        files(&pinned_memory_dir(&place, "worker-1")).is_empty()
            && files(&pinned_states_dir(&place, "worker-1")).is_empty()
    });
    assert!(engine.disk_usage().cached < MEMORY);
}

#[test]
fn copies_kept_across_a_restart_are_the_first_room_made() {
    let place = Place::small();
    copies_left(&place);
    let engine = place.worker("worker-1");
    assert!(engine.make_room(1) >= MEMORY, "freed first");
    assert!(files(&pinned_memory_dir(&place, "worker-1")).is_empty());
    assert!(files(&pinned_states_dir(&place, "worker-1")).is_empty());
}

#[test]
fn what_a_copy_in_the_making_left_is_removed_at_start() {
    let place = Place::small();
    copies_left(&place);
    let (memory, states) = (
        pinned_memory_dir(&place, "worker-1"),
        pinned_states_dir(&place, "worker-1"),
    );
    std::fs::write(memory.join(".point-pinned.making"), vec![7; 4096]).expect("a leftover");
    std::fs::write(states.join(".4242.99"), vec![7; 4096]).expect("a leftover");
    let engine = place.worker("worker-1");
    assert_eq!(files(&memory), vec!["point-pinned".to_owned()]);
    assert_eq!(files(&states), vec!["p-0".to_owned()]);
    let _ = engine.stop();
}

#[test]
fn a_copy_that_reads_wrong_is_let_go_of_and_the_layer_brought_from_the_pool_then_fetched_again() {
    let place = Place::small();
    let memory = memory_saved(&place, MEMORY);
    let engine = place.worker("worker-1");
    engine.pin(std::slice::from_ref(&pinned_memory()));
    told_whole_after(&place, &pinned_memory(), 0);
    let copy = pinned_memory_dir(&place, "worker-1").join("point-pinned");
    {
        use std::os::unix::fs::FileExt;
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&copy)
            .expect("the copy");
        let at = file.metadata().expect("its size").len() / 2;
        file.write_all_at(&[0x5a; 512], at).expect("a page spoiled");
    }
    let told = pinned(&place, &pinned_memory()).len();
    assert!(
        brought(&engine, MEMORY).expect("the wake is served all the same") == memory,
        "from the pool"
    );
    told_whole_after(&place, &pinned_memory(), told);
    assert!(
        brought(&engine, MEMORY).expect("from the copy fetched again") == memory,
        "the copy fetched again is the layer"
    );
}

/// A sink that unpins the layer as its first page comes.
struct Unpinning {
    sink: Sink,
    engine: Arc<Engine>,
    unpinned: AtomicBool,
}

impl PageSink for Unpinning {
    fn write(&self, from: u64, data: &[u8]) -> std::io::Result<()> {
        if !self.unpinned.swap(true, Ordering::SeqCst) {
            self.engine.unpin(std::slice::from_ref(&pinned_memory()));
        }
        self.sink.write(from, data)
    }

    fn finish(&self) -> std::io::Result<()> {
        self.sink.finish()
    }
}

#[test]
fn an_unpin_while_a_bring_reads_the_copy_lets_the_bring_end_whole() {
    let place = Place::small();
    let memory = memory_saved(&place, MEMORY);
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    engine.pin(std::slice::from_ref(&pinned_memory()));
    told_whole_after(&place, &pinned_memory(), 0);
    pool.gone.store(true, Ordering::SeqCst);
    let sink = Unpinning {
        sink: Sink {
            memory: Mutex::new(vec![0; MEMORY as usize]),
            written: Mutex::new(Vec::new()),
            finished: AtomicBool::new(false),
        },
        engine: Arc::clone(&engine),
        unpinned: AtomicBool::new(false),
    };
    engine
        .bring_memory(&memory_layer(), &sink)
        .expect("the bring reads on from the copy it opened");
    assert!(sink.unpinned.load(Ordering::SeqCst));
    assert!(sink.sink.memory.into_inner().expect("sink") == memory);
    assert!(files(&pinned_memory_dir(&place, "worker-1")).is_empty());
}

#[test]
fn a_copy_gone_when_a_bring_looks_for_it_is_not_made_again_empty() {
    let place = Place::small();
    let memory = memory_saved(&place, MEMORY);
    let engine = place.worker("worker-1");
    engine.pin(std::slice::from_ref(&pinned_memory()));
    told_whole_after(&place, &pinned_memory(), 0);
    // No room: the pin cannot fetch it again meanwhile.
    engine.room_seen(0, 0, 1 << 40);
    let copy = pinned_memory_dir(&place, "worker-1").join("point-pinned");
    std::fs::remove_file(&copy).expect("removed under the pin");
    assert!(brought(&engine, MEMORY).expect("from the pool") == memory);
    assert!(!copy.exists(), "no empty copy is made in its place");
}

/// The bytes a fetched chunk's record of being kept takes in a layer's `have`
/// file.
const HAVE_RECORD: u64 = 16;

#[test]
fn a_pins_fetch_stops_short_of_making_room_from_what_a_machine_reads() {
    let place = Place::small();
    memory_saved(&place, MEMORY);
    let model = written_and_whole(&place);
    let engine = place.worker("worker-1");
    place
        .record
        .put("v", SIZE, &["v-0"], None, Some("worker-1"));
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.check(&disk);
    // What the machine read is kept on the disk after it is read, the
    // keeper writing on behind the reads: measured once every chunk the
    // reads fetched is recorded kept. Its size holding still a while is no
    // sign of that: under load the keeper can pause longer than any while.
    let layers = place.dir.path().join("worker-1").join("layers");
    let fetched: u64 = disk.chunks().iter().map(|chunks| chunks.fetched).sum();
    let have = layers.join("v-0").join("have");
    let kept = || std::fs::metadata(&have).map_or(0, |have| have.len()) / HAVE_RECORD;
    until("every chunk the reads fetched is kept", || {
        kept() >= fetched
    });
    let cache = on_disk(&layers);
    assert!(cache > 0, "what the machine read is kept");
    // Room above the line under which the disk is tight, less than a step
    // of the copy: the room keeper has nothing to make.
    let (reserve, total) = (0, 64 << 30);
    let line = reserve + 2 * (total / 64);
    engine.room_seen(line + MIB, reserve, total);
    let turns = engine.room_kept().turns;
    engine.pin(std::slice::from_ref(&pinned_memory()));
    until("the pin is told short", || {
        !pinned(&place, &pinned_memory()).is_empty()
    });
    let (whole, lacks) = pinned(&place, &pinned_memory())[0];
    assert!(!whole && lacks >= MEMORY, "{lacks}");
    thread::sleep(Duration::from_millis(500));
    assert_eq!(engine.room_kept().turns, turns, "no room is made for it");
    assert_eq!(
        on_disk(&place.dir.path().join("worker-1").join("layers")),
        cache,
        "the machine's cache is as it was"
    );
    assert!(files(&pinned_memory_dir(&place, "worker-1")).is_empty());
}

/// v-0 frozen whole in the pool, pinned on worker-1 while the place of its
/// log's segment 0, which its map reaches, is missing from the worker's
/// answers (a view behind): the layer opens warned, and every chunk it has
/// a place for comes, but it is not told whole: only COMING, until a later
/// answer names the place, which the pin's next turn learns. Then it is
/// whole, and the volume reads as written.
#[test]
fn a_pinned_layer_whose_map_reaches_a_segment_with_no_place_is_whole_only_once_a_later_answer_names_it()
 {
    let place = Place::small();
    let (model, lost, usage) = frozen_then_left(&place);
    record_at(&place, &lost, Use::Free);
    let engine = place.worker("worker-1");
    engine.pin(&[v0()]);
    until("the pin is told coming", || {
        pinned(&place, &v0()).contains(&(false, 0))
    });
    thread::sleep(Duration::from_secs(3));
    assert!(
        pinned(&place, &v0()).iter().all(|(whole, _)| !whole),
        "never told whole while a segment it reaches has no place: {:?}",
        pinned(&place, &v0())
    );
    record_at(&place, &lost, usage);
    until(
        "the pinned layer is told whole once the place is named",
        || pinned(&place, &v0()).last() == Some(&(true, 0)),
    );
    place
        .record
        .put("v", 32 * MIB, &["v-0"], Some("v-2"), Some("worker-1"));
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.check(&disk);
}

/// The same pin when the place is never named: it stays COMING, and is
/// never told whole.
#[test]
fn a_pinned_layer_whose_map_reaches_a_segment_never_named_is_never_told_whole() {
    let place = Place::small();
    let (_, lost, _) = frozen_then_left(&place);
    record_at(&place, &lost, Use::Free);
    let engine = place.worker("worker-1");
    engine.pin(&[v0()]);
    until("the pin is told coming", || {
        pinned(&place, &v0()).contains(&(false, 0))
    });
    thread::sleep(Duration::from_secs(5));
    assert_eq!(
        pinned(&place, &v0()),
        vec![(false, 0)],
        "told coming once, and never whole"
    );
}

/// A point's state copy kept across a restart is claimed by its pin with
/// the pool gone: told whole, fetched from here as it was kept, and the
/// copy no pin claims goes.
#[test]
fn a_state_copy_kept_across_a_restart_is_claimed_by_its_pin_without_a_fetch() {
    let place = Place::small();
    copies_left(&place);
    let state = pattern(71, 3 * MIB as usize + 5);
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    engine.conversation_began();
    pool.gone.store(true, Ordering::SeqCst);
    let reads = pool.reads.load(Ordering::SeqCst);
    let before = pinned(&place, &pinned_state()).len();
    engine.pin(std::slice::from_ref(&pinned_state()));
    told_whole_after(&place, &pinned_state(), before);
    until("the copy no pin claimed goes", || {
        files(&pinned_memory_dir(&place, "worker-1")).is_empty()
    });
    let (fetched, _) = engine
        .fetch_state_seeing(&point(), true)
        .expect("fetched from the copy kept");
    assert!(fetched == state, "the copy kept is the state");
    assert_eq!(
        pool.reads.load(Ordering::SeqCst),
        reads,
        "claimed, nothing is fetched again"
    );
    assert_eq!(files(&pinned_states_dir(&place, "worker-1")).len(), 1);
}

/// v-0 pinned whole on worker-1, which restarts. Pinned again, it is told
/// whole from the chunks kept here: opening it reads its segments' headers
/// from the pool, and none of its chunks; or, its chunks made room of before
/// the pin comes again, they are fetched again. Either way it then reads as
/// written with the pool gone.
fn pinned_again_after_a_restart(room_made: bool) {
    let place = Place::small();
    let model = written_and_whole(&place);
    let engine = place.worker("worker-1");
    engine.pin(&[v0()]);
    until("the pinned layer is told whole", || {
        pinned(&place, &v0()).last() == Some(&(true, 0))
    });
    let _ = engine.stop();
    drop(engine);
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    engine.conversation_began();
    if room_made {
        let total = 1 << 40;
        engine.room_seen(0, 0, total);
        engine.make_room(u64::MAX);
        engine.room_seen(total, 0, total);
    }
    let bytes = pool.bytes.load(Ordering::SeqCst);
    let before = pinned(&place, &v0()).len();
    engine.pin(&[v0()]);
    told_whole_after(&place, &v0(), before);
    let read = pool.bytes.load(Ordering::SeqCst) - bytes;
    match room_made {
        true => assert!(
            read >= SIZE / 2,
            "made room of, it is fetched again: {read}"
        ),
        false => assert!(read < MIB, "kept, only headers are read: {read}"),
    }
    pool.gone.store(true, Ordering::SeqCst);
    place
        .record
        .put("v", SIZE, &["v-0"], None, Some("worker-1"));
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.check(&disk);
}

#[test]
fn a_pinned_layer_whose_chunks_were_kept_across_a_restart_is_whole_again_without_a_fetch() {
    pinned_again_after_a_restart(false);
}

#[test]
fn a_pinned_layer_whose_chunks_were_made_room_of_after_a_restart_is_fetched_whole_again() {
    pinned_again_after_a_restart(true);
}

fn pin_record(place: &Place, node: &str) -> std::path::PathBuf {
    layer_dir(place, node).join("pinned")
}

/// v-0 pinned whole on worker-1, opened there from the pool: its open as
/// it is, and the record its pin kept of it.
fn pinned_and_kept(place: &Place) -> (Model, String) {
    let model = written_and_whole(place);
    let engine = place.worker("worker-1");
    engine.pin(&[v0()]);
    until("the pinned layer is told whole and its open kept", || {
        pinned(place, &v0()).last() == Some(&(true, 0))
            && engine.keeps_pinned_open(&LayerName::from("v-0"))
    });
    let opened = engine
        .opened_as(&LayerName::from("v-0"))
        .expect("v-0 open here");
    let _ = engine.stop();
    (model, opened)
}

/// A pinned layer whole here opens after a restart from what its pin kept,
/// with the pool gone: told whole again, opened as the pool's headers opened
/// it (its log's places, its whole places and its map the same), and read
/// as written, all with nothing read from the pool.
#[test]
fn a_pinned_layer_opens_after_a_restart_from_what_its_pin_kept_and_reads_nothing_from_the_pool() {
    let place = Place::small();
    let (model, opened) = pinned_and_kept(&place);
    let pool = Going::new(place.base());
    pool.gone.store(true, Ordering::SeqCst);
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    engine.conversation_began();
    let before = pinned(&place, &v0()).len();
    engine.pin(&[v0()]);
    told_whole_after(&place, &v0(), before);
    assert_eq!(
        engine.opened_as(&LayerName::from("v-0")),
        Some(opened),
        "opened from what the pin kept as from the pool"
    );
    place
        .record
        .put("v", SIZE, &["v-0"], None, Some("worker-1"));
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.check(&disk);
    assert_eq!(
        pool.reads.load(Ordering::SeqCst),
        0,
        "nothing is read from the pool"
    );
}

/// The same, when a place the record keeps is no longer sealed for the
/// layer in the cluster's answer: the record is not used, nor kept; the
/// layer is opened from the pool as it is today, here with a segment it
/// reaches that has no place, so not whole: coming. The place named again,
/// it is whole, its open kept again.
#[test]
fn a_pinned_layer_whose_kept_place_is_no_longer_its_own_opens_from_the_pool_as_today() {
    let place = Place::small();
    // Every segment of v-0's log reached: segment 0's place is one its map
    // needs.
    let (_, lost, usage) = frozen_then_left(&place);
    let engine = place.worker("worker-1");
    engine.pin(&[v0()]);
    until("the pinned layer is told whole and its open kept", || {
        pinned(&place, &v0()).last() == Some(&(true, 0))
            && engine.keeps_pinned_open(&LayerName::from("v-0"))
    });
    let _ = engine.stop();
    record_at(&place, &lost, Use::Free);
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    engine.conversation_began();
    let before = pinned(&place, &v0()).len();
    engine.pin(&[v0()]);
    let deadline = Instant::now() + Duration::from_secs(30);
    while engine.keeps_pinned_open(&LayerName::from("v-0"))
        || pool.reads.load(Ordering::SeqCst) == 0
    {
        assert!(
            Instant::now() < deadline,
            "the record is not used, and read from the pool: kept {}, reads {}, told {:?}, lost {lost:?}",
            engine.keeps_pinned_open(&LayerName::from("v-0")),
            pool.reads.load(Ordering::SeqCst),
            pinned(&place, &v0())
        );
        thread::sleep(Duration::from_millis(20));
    }
    thread::sleep(Duration::from_secs(2));
    assert!(
        pinned(&place, &v0())[before..]
            .iter()
            .all(|(whole, _)| !whole),
        "not whole while a place it reaches is not named: {:?}",
        pinned(&place, &v0())
    );
    record_at(&place, &lost, usage);
    told_whole_after(&place, &v0(), before);
    until("its open kept again", || {
        engine.keeps_pinned_open(&LayerName::from("v-0"))
    });
}

/// A record that does not decode is not used: the layer is opened from the
/// pool as today, told whole, opened as before, and its open kept anew.
#[test]
fn a_pinned_layer_whose_kept_open_does_not_decode_opens_from_the_pool_as_today() {
    let place = Place::small();
    let (model, opened) = pinned_and_kept(&place);
    std::fs::write(pin_record(&place, "worker-1"), b"not a record").expect("a bad record");
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    engine.conversation_began();
    let before = pinned(&place, &v0()).len();
    engine.pin(&[v0()]);
    told_whole_after(&place, &v0(), before);
    assert!(pool.reads.load(Ordering::SeqCst) > 0, "read from the pool");
    assert_eq!(engine.opened_as(&LayerName::from("v-0")), Some(opened));
    until("its open kept anew", || {
        std::fs::read(pin_record(&place, "worker-1")).is_ok_and(|kept| kept != b"not a record")
    });
    place
        .record
        .put("v", SIZE, &["v-0"], None, Some("worker-1"));
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.check(&disk);
}

/// Unpinned, a layer kept here no longer keeps what its pin read of its
/// open: after a restart it is opened from the pool, as any layer is.
#[test]
fn an_unpinned_layer_no_longer_keeps_its_open_and_is_opened_from_the_pool() {
    let place = Place::small();
    let model = written_and_whole(&place);
    let engine = place.worker("worker-1");
    engine.pin(&[v0()]);
    until("its open kept", || {
        engine.keeps_pinned_open(&LayerName::from("v-0"))
    });
    engine.unpin(&[v0()]);
    assert!(
        !pin_record(&place, "worker-1").exists(),
        "unpinned, what its pin kept goes"
    );
    let _ = engine.stop();
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    place
        .record
        .put("v", SIZE, &["v-0"], None, Some("worker-1"));
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    assert!(
        pool.reads.load(Ordering::SeqCst) > 0,
        "opened from the pool"
    );
    model.check(&disk);
}

/// What its pin kept is not used for a layer this worker no longer holds
/// whole: one chunk file lost since, the layer is opened from the pool as
/// today (its headers read), told whole, and reads as written.
#[test]
fn a_pinned_layer_missing_a_chunk_here_is_opened_from_the_pool_as_today() {
    let place = Place::small();
    let (model, opened) = pinned_and_kept(&place);
    let dir = layer_dir(&place, "worker-1");
    let chunk = std::fs::read_dir(&dir)
        .expect("the layer's dir")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.parse::<u64>().is_ok())
        })
        .expect("a chunk file");
    std::fs::remove_file(&chunk).expect("a chunk lost");
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    engine.conversation_began();
    let before = pinned(&place, &v0()).len();
    engine.pin(&[v0()]);
    told_whole_after(&place, &v0(), before);
    // Today's open reads every place's header; the record's would read only
    // the lost chunk.
    let places = place
        .record
        .state
        .lock()
        .expect("record")
        .segments
        .iter()
        .filter(|segment| segment.layer() == Some(&v0()))
        .count() as u64;
    assert!(
        pool.reads.load(Ordering::SeqCst) >= places,
        "opened from the pool, its {places} places' headers read: {} reads",
        pool.reads.load(Ordering::SeqCst)
    );
    assert_eq!(engine.opened_as(&LayerName::from("v-0")), Some(opened));
    place
        .record
        .put("v", SIZE, &["v-0"], None, Some("worker-1"));
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.check(&disk);
}

/// Overwrites every file in `dir` with zeros at its length, as a power loss
/// leaves what was never made safe.
fn zeroed(dir: &std::path::Path, only: impl Fn(&str) -> bool) {
    for entry in std::fs::read_dir(dir).expect("the dir") {
        let entry = entry.expect("an entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if entry.file_type().expect("a type").is_file() && only(&name) {
            let len = entry.metadata().expect("its length").len();
            std::fs::write(entry.path(), vec![0; len as usize]).expect("zeroed");
        }
    }
}

/// Whether the record was told pin `of` whole since `before` tells.
fn told_whole_since(place: &Place, of: &AnyLayer, before: usize) -> bool {
    place.record.told()[before..]
        .iter()
        .any(|told| matches!(told, Told::Pinned { of: pinned, whole: true, .. } if pinned == of))
}

/// A pinned layer kept on the worker that wrote it, by an older build that
/// never recorded its copy made safe, and harmed since (a power loss): after
/// the upgrade the pin is told whole only once the copy is whole again, and
/// it then reads as written with the pool gone.
#[test]
fn a_pinned_layer_whose_copy_was_never_made_safe_is_whole_only_once_fetched_again() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", SIZE, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 81, 300);
    drop(disk);
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    place
        .record
        .put("v", SIZE, &["v-0"], Some("v-1"), Some("worker-0"));
    until("the frozen layer is whole", || place.record.whole(&v0()));
    engine.pin(&[v0()]);
    until("the pinned layer is told whole", || {
        pinned(&place, &v0()).last() == Some(&(true, 0))
    });
    let _ = engine.stop();
    drop(engine);
    let copy = layer_dir(&place, "worker-0");
    std::fs::remove_file(copy.join("safe")).expect("the record of the copy made safe");
    zeroed(&copy, |name| name.parse::<u32>().is_ok());
    let before = place.record.told().len();
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    engine.pin(&[v0()]);
    until("the pinned layer is told whole again", || {
        told_whole_since(&place, &v0(), before)
    });
    pool.gone.store(true, Ordering::SeqCst);
    let reads = pool.reads.load(Ordering::SeqCst);
    place
        .record
        .put("v", SIZE, &["v-0"], None, Some("worker-0"));
    let disk = engine.warm(&volume).expect("warm");
    model.check(&disk);
    assert_eq!(
        pool.reads.load(Ordering::SeqCst),
        reads,
        "told whole, it reads nothing from the pool"
    );
    drop(disk);
    let _ = engine.stop();
}

/// A pinned state whose copy here reads wrong (zeros, as a power loss leaves
/// what was never made safe) is told whole only once it is fetched again,
/// and is then fetched from here as it was kept.
#[test]
fn a_pinned_state_whose_copy_reads_wrong_is_whole_only_once_fetched_again() {
    let place = Place::small();
    let (state, _) = state_kept(&place);
    let engine = place.worker("worker-1");
    engine.pin(&[pinned_state()]);
    until("the pinned state is told whole", || {
        pinned(&place, &pinned_state()).last() == Some(&(true, 0))
    });
    let _ = engine.stop();
    drop(engine);
    zeroed(&pinned_states_dir(&place, "worker-1"), |name| name == "p-0");
    let before = place.record.told().len();
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    engine.pin(&[pinned_state()]);
    until("the pinned state is told whole again", || {
        told_whole_since(&place, &pinned_state(), before)
    });
    pool.gone.store(true, Ordering::SeqCst);
    let reads = pool.reads.load(Ordering::SeqCst);
    assert_eq!(
        engine.fetch_state(&point()).expect("fetched from here"),
        state
    );
    assert_eq!(
        pool.reads.load(Ordering::SeqCst),
        reads,
        "told whole, it reads nothing from the pool"
    );
    let _ = engine.stop();
}

/// A state whose header in the pool, sealed, says its assets reach past the
/// end of a stream: fetching it with its assets is refused as damaged,
/// nothing allocated for them, and the server goes on.
#[test]
fn assets_said_to_reach_past_the_end_of_a_stream_are_refused_as_damaged() {
    let place = Place::small();
    let _ = state_kept(&place);
    // The state's header, by the places the record holds for it: its first
    // block after each segment's own header, read through the pool (a file's
    // offset and a bucket's alike).
    let held: Vec<u64> = {
        let state = place.record.state.lock().expect("record");
        state
            .segments
            .iter()
            .filter(|segment| segment.layer() == Some(&AnyLayer::State(point())))
            .map(|segment| segment.at)
            .collect()
    };
    let headers: Vec<(u64, Vec<u8>)> = held
        .into_iter()
        .filter_map(|at| {
            let mut block = vec![0; 4096];
            place.pool_read(at + 4096, &mut block);
            block.starts_with(b"VXSV").then_some((at + 4096, block))
        })
        .collect();
    assert_eq!(headers.len(), 1, "one header");
    let (header, block) = headers
        .into_iter()
        .next()
        .expect("the state's header in the pool");
    // As a writer of the pool would: the block sealed again over the change.
    let mut block = block;
    block[32..40].copy_from_slice(&(u64::MAX - 4096).to_le_bytes());
    let sum = crc32c::crc32c(&block[..4092]);
    block[4092..].copy_from_slice(&sum.to_le_bytes());
    place.pool_write(header, &block);
    let engine = place.worker("worker-1");
    let refused = engine
        .fetch_state_seeing(&point(), true)
        .expect_err("refused");
    assert!(
        refused.to_string().contains("reach past"),
        "it says why: {refused}"
    );
    engine
        .fetch_state(&point())
        .expect("the state itself is still read");
    let _ = engine.stop();
}

/// A copy of the assets a state was taken on, on a worker's disk under
/// their name, that does not hold what the name says (some of it zeros,
/// at its full size): it is never taken as them only because it is there;
/// the next fetch with them makes it again from the pool, whole.
#[test]
fn a_copy_of_assets_that_does_not_hold_what_its_name_says_is_made_again() {
    let place = Place::small();
    let (_, assets) = state_kept(&place);
    let engine = place.worker("worker-1");
    let (_, seen) = engine.fetch_state_seeing(&point(), true).expect("fetched");
    let file = seen.expect("the assets").file;
    let _ = engine.stop();
    drop(engine);
    {
        use std::os::unix::fs::{FileExt as _, PermissionsExt as _};
        let mut permissions = std::fs::metadata(&file).expect("the file").permissions();
        permissions.set_mode(0o644);
        std::fs::set_permissions(&file, permissions).expect("writable");
        std::fs::OpenOptions::new()
            .write(true)
            .open(&file)
            .expect("the file")
            .write_all_at(&vec![0; 4096 * 16], 4096 * 4)
            .expect("torn");
    }
    assert!(std::fs::read(&file).expect("the file") != assets, "torn");
    let again = place.worker("worker-1");
    let (_, seen) = again
        .fetch_state_seeing(&point(), true)
        .expect("fetched again");
    assert!(
        std::fs::read(seen.expect("the assets").file).expect("the file") == assets,
        "made again whole"
    );
    let _ = again.stop();
}

/// Fetches of one state with its assets at once on a worker that has none
/// of it: each ends with the assets whole, and the assets are read from the
/// pool once, the fetches after the first finding them made.
#[test]
fn fetches_of_one_state_with_its_assets_at_once_read_the_assets_once() {
    let place = Place::small();
    let (state, assets) = state_kept(&place);
    let read_by = |node: &str, with_assets: usize| {
        let pool = Going::new(place.base());
        let engine = place.worker_on(node, Arc::clone(&pool) as Arc<dyn PoolIo>);
        let before = pool.bytes.load(Ordering::SeqCst);
        let start = std::sync::Barrier::new(with_assets.max(1));
        std::thread::scope(|scope| {
            let fetches: Vec<_> = (0..with_assets.max(1))
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        engine.fetch_state_seeing(&point(), with_assets > 0)
                    })
                })
                .collect();
            for fetch in fetches {
                let (fetched, seen) = fetch.join().expect("joined").expect("fetched");
                assert_eq!(fetched, state);
                if with_assets > 0 {
                    let file = seen.expect("the assets").file;
                    assert!(std::fs::read(file).expect("the file") == assets, "whole");
                }
            }
        });
        let read = pool.bytes.load(Ordering::SeqCst) - before;
        let _ = engine.stop();
        read
    };
    let state_alone = read_by("worker-1", 0);
    let with_assets = read_by("worker-2", 1);
    let assets_alone = with_assets - state_alone;
    let at_once = read_by("worker-3", 4);
    assert_eq!(
        at_once,
        4 * state_alone + assets_alone,
        "the assets are read once: {at_once} bytes for four, {state_alone} for the state, {assets_alone} for the assets"
    );
}

/// Tears the pool's copy of point p-0's assets (a byte of their data) and
/// writes the checksum the torn bytes have into the state's header, sealed
/// again: as a keep of a torn copy on its worker left it in the pool.
fn tear_the_pools_assets(place: &Place) {
    use virtax_storage::engine::BLOCK;
    let room = place.segment - BLOCK as u64;
    let mut at_of = std::collections::BTreeMap::new();
    for (_, at) in place.record.places_of(&AnyLayer::State(point())) {
        let mut block = vec![0; BLOCK];
        place.pool_read(at, &mut block);
        let header =
            virtax_storage::engine::SegmentHeader::decode(&block).expect("a segment's header");
        at_of.insert(header.ordinal, at);
    }
    let spans = |from: u64, len: u64| {
        let mut spans = Vec::new();
        let mut at = from;
        while at < from + len {
            let step = (room - at % room).min(from + len - at);
            let ordinal = u32::try_from(at / room).expect("an ordinal");
            spans.push((at_of[&ordinal] + BLOCK as u64 + at % room, step));
            at += step;
        }
        spans
    };
    let read = |from: u64, len: u64| {
        let mut bytes = Vec::new();
        for (at, step) in spans(from, len) {
            let mut part = vec![0; usize::try_from(step).expect("a length")];
            place.pool_read(at, &mut part);
            bytes.extend_from_slice(&part);
        }
        bytes
    };
    let write = |from: u64, bytes: &[u8]| {
        let mut done = 0;
        for (at, step) in spans(from, bytes.len() as u64) {
            let step = usize::try_from(step).expect("a length");
            place.pool_write(at, &bytes[done..done + step]);
            done += step;
        }
    };
    let mut head = read(0, BLOCK as u64);
    assert_eq!(&head[..4], b"VXSV", "the state's header");
    let state_len = u64::from_le_bytes(head[16..24].try_into().expect("eight bytes"));
    let assets_len = u64::from_le_bytes(head[32..40].try_into().expect("eight bytes"));
    let at = BLOCK as u64 + state_len.next_multiple_of(BLOCK as u64);
    let mut packed = read(at, assets_len);
    assert_eq!(&packed[..4], b"VXAS", "the packed assets");
    packed[BLOCK + 10] ^= 0xff;
    write(at, &packed);
    head[40..44].copy_from_slice(&crc32c::crc32c(&packed).to_le_bytes());
    let sum = crc32c::crc32c(&head[..BLOCK - 4]);
    head[BLOCK - 4..].copy_from_slice(&sum.to_le_bytes());
    write(0, &head);
}

/// The files of assets anywhere under `dir`.
fn assets_files_under(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    let mut looking = vec![dir.to_path_buf()];
    while let Some(dir) = looking.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                looking.push(path);
            } else if path
                .extension()
                .is_some_and(|extension| extension == "assets")
            {
                found.push(path);
            }
        }
    }
    found
}

/// The pool's copy of a state's assets torn, with the checksum it has in
/// the state's header (as a keep of a torn copy left it): fetching the
/// state with its assets is refused as not holding what their name says,
/// no file of them is made or served, and asked again it is refused
/// without the copy being read again.
#[test]
fn a_pool_copy_of_assets_that_does_not_hold_what_its_name_says_is_refused() {
    let place = Place::small();
    let _ = state_kept(&place);
    tear_the_pools_assets(&place);
    let pool = Going::new(place.base());
    let engine = place.worker_on("worker-1", Arc::clone(&pool) as Arc<dyn PoolIo>);
    let before = pool.bytes.load(Ordering::SeqCst);
    let refused = engine
        .fetch_state_seeing(&point(), true)
        .expect_err("refused");
    let first = pool.bytes.load(Ordering::SeqCst) - before;
    assert!(
        refused
            .to_string()
            .contains("do not hold what their name says"),
        "it says why: {refused}"
    );
    let worker = place.dir.path().join("worker-1");
    assert!(assets_files_under(&worker).is_empty(), "nothing is made");
    let before = pool.bytes.load(Ordering::SeqCst);
    engine
        .fetch_state_seeing(&point(), true)
        .expect_err("refused again");
    let again = pool.bytes.load(Ordering::SeqCst) - before;
    let before = pool.bytes.load(Ordering::SeqCst);
    engine
        .fetch_state(&point())
        .expect("the state itself is still read");
    let state_alone = pool.bytes.load(Ordering::SeqCst) - before;
    assert!(first > state_alone, "the first time, the copy is read");
    assert_eq!(
        again, state_alone,
        "the copy refused is not read again: {again} bytes, {first} the first time"
    );
    let _ = engine.stop();
}

/// A copy of assets here whose hash was found wrong, and which the pool
/// cannot make again: it is not read whole again while it is the same
/// file, fetch after fetch.
#[test]
fn a_copy_here_whose_hash_was_found_wrong_is_not_read_again_while_it_is_the_same() {
    let place = Place::small();
    let _ = state_kept(&place);
    let engine = place.worker("worker-1");
    let (_, seen) = engine.fetch_state_seeing(&point(), true).expect("fetched");
    let file = seen.expect("the assets").file;
    let _ = engine.stop();
    drop(engine);
    {
        use std::os::unix::fs::{FileExt as _, PermissionsExt as _};
        let mut permissions = std::fs::metadata(&file).expect("the file").permissions();
        permissions.set_mode(0o644);
        std::fs::set_permissions(&file, permissions).expect("writable");
        std::fs::OpenOptions::new()
            .write(true)
            .open(&file)
            .expect("the file")
            .write_all_at(&[0xff; 64], 4096 * 4)
            .expect("torn");
    }
    tear_the_pools_assets(&place);
    let again = place.worker("worker-1");
    for _ in 0..3 {
        again
            .fetch_state_seeing(&point(), true)
            .expect_err("neither copy holds what the name says");
    }
    assert_eq!(again.assets_hashed(), 1, "read whole for its hash once");
    let _ = again.stop();
}

/// Every entry under `root` whose mode gives its group or others anything:
/// its path and mode.
fn readable_by_others(root: &std::path::Path) -> Vec<(std::path::PathBuf, u32)> {
    use std::os::unix::fs::PermissionsExt;
    let mut open = Vec::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.filter_map(Result::ok) {
            let Ok(metadata) = std::fs::symlink_metadata(entry.path()) else {
                continue;
            };
            if metadata.file_type().is_symlink() {
                continue;
            }
            let mode = metadata.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                open.push((entry.path(), mode));
            }
            if metadata.is_dir() {
                dirs.push(entry.path());
            }
        }
    }
    open
}

/// What the storage server makes of machines on the host's disk, as its
/// program makes it (its mask set first): a disk written and pushed, a
/// machine's memory saved, a point's state kept, and on another worker that
/// state fetched and the disk read from the pool, kept there: no file or
/// directory of either worker's store gives its group or others anything.
#[test]
fn what_the_storage_server_makes_on_the_host_is_root_s_alone() {
    if !super::follow::in_a_process_of_its_own(
        "pin::what_the_storage_server_makes_on_the_host_is_root_s_alone",
    ) {
        return;
    }
    virtax_storage::private::from_now_on();
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", 32 * MIB, &[], Some("v-0"), Some("worker-0"));
    let (state, _) = state_kept(&place);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&volume).expect("warm");
        disk.write(0, &pattern(3, (2 * MIB) as usize))
            .expect("a write");
        disk.flush().expect("a flush");
        let size = 16 * MIB;
        let saved = Source {
            pages: vec![Pages {
                from: Bytes(0),
                size: Bytes(size),
            }],
            memory: pattern(4, size as usize),
            fail_after: None,
            reads: AtomicU64::new(0),
        };
        engine
            .save_memory(
                &MemoryLayerName::try_from("point-1").expect("a name"),
                &saved,
            )
            .expect("the memory saved");
        settle(&engine);
        drop(disk);
        let _ = engine.stop();
    }
    place
        .record
        .put("v", 32 * MIB, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let (fetched, _) = other
        .fetch_state_seeing(&point(), true)
        .expect("the state fetched");
    assert_eq!(fetched, state);
    let disk = other.warm(&volume).expect("warm on another worker");
    let mut read = vec![0; (2 * MIB) as usize];
    disk.read(0, &mut read).expect("a read from the pool");
    drop(disk);
    let _ = other.stop();
    for worker in ["worker-0", "worker-1"] {
        let store = place.dir.path().join(worker);
        assert!(store.exists(), "{worker}'s store");
        assert_eq!(
            readable_by_others(&store),
            Vec::new(),
            "nothing of {worker}'s store open to another user"
        );
    }
}
