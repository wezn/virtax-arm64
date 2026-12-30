use std::collections::{BTreeMap, BTreeSet};

use super::*;

const SECTOR: u64 = 512;
const SEGMENT: u64 = 4 * MIB;
const CHAIN: usize = 8;
const VOLUME: &str = "v";

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound.max(1)
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    fn sectors(&mut self) -> u64 {
        let power = self.below(14);
        let base = 1u64 << power;
        (base + self.below(base)).min(8192)
    }

    fn range(&mut self, size: u64) -> (u64, u64) {
        let len = self.sectors() * SECTOR;
        let (from, to) = match self.below(20) {
            0..12 => (0, size / 16),
            12..17 => (size / 16, size / 16 + size / 4),
            _ => (0, size),
        };
        let len = len.min(to - from);
        let at = from + self.below((to - from - len) / SECTOR + 1) * SECTOR;
        (at, len)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Known {
    MadeTwice,
    EarlyOpen,
}

impl Known {
    fn named(name: &str) -> Self {
        match name.trim() {
            "made-twice" => Self::MadeTwice,
            "early-open" => Self::EarlyOpen,
            other => panic!("VIRTAX_STRESS_KNOWN names made-twice and early-open, not {other}"),
        }
    }
}

struct Halting {
    at: usize,
    seen: usize,
    lose: bool,
}

#[derive(Default)]
struct Faults {
    losing: AtomicBool,
    lost: AtomicU64,
    halting: Mutex<Option<Halting>>,
    halt: AtomicBool,
    away: AtomicU64,
    unanswered: AtomicU64,
    asked: Mutex<u64>,
    granted: Mutex<HashMap<AnyLayer, BTreeSet<NodeName>>>,
}

impl Faults {
    fn away_now(&self) -> bool {
        let percent = self.away.load(Ordering::Acquire);
        if percent == 0 {
            return false;
        }
        let mut asked = self.asked.lock().expect("asked");
        let mut random = Random(*asked);
        let away = random.chance(percent);
        *asked = random.0;
        if away {
            self.unanswered.fetch_add(1, Ordering::AcqRel);
        }
        away
    }
}

struct Control {
    inner: Arc<View>,
    record: Record,
    node: NodeName,
    faults: Arc<Faults>,
}

impl Cluster for Control {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        if self.faults.away_now() {
            return Err(Asking::Unanswered("control is away".to_owned()));
        }
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        if self.faults.away_now() {
            return Err(Asking::Unanswered("control is away".to_owned()));
        }
        let segment = self.inner.segment(layer.clone())?;
        self.faults
            .granted
            .lock()
            .expect("granted")
            .entry(layer)
            .or_default()
            .insert(self.node.clone());
        Ok(segment)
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
        if let Some(halting) = self.faults.halting.lock().expect("halting").as_mut() {
            let now = halting.seen;
            halting.seen += 1;
            if now == halting.at {
                self.faults.halt.store(true, Ordering::Release);
            }
            if now >= halting.at && halting.lose {
                return;
            }
        }
        if matches!(told, Told::GivenBack { .. }) && self.faults.losing.load(Ordering::Acquire) {
            self.faults.lost.fetch_add(1, Ordering::AcqRel);
            return;
        }
        {
            let mut state = self.record.state.lock().expect("record");
            match &told {
                Told::Frozen { volume, live, .. } => {
                    if let Some(found) = state.volumes.get_mut(volume)
                        && let Some(top) = found.chain.live.clone()
                        && top != *live
                    {
                        found.chain.frozen.push(top);
                        found.chain.live = Some(live.clone());
                    }
                }
                Told::Dropped(volume) => {
                    if let Some(found) = state.volumes.get_mut(volume)
                        && found.open.as_ref() == Some(&self.node)
                    {
                        found.open = None;
                    }
                }
                _ => {}
            }
        }
        self.inner.tell(told);
    }
}

fn engine_for(place: &Place, node: &str, faults: &Arc<Faults>) -> Arc<Engine> {
    let pools: HashMap<PoolName, Arc<dyn PoolIo>> =
        HashMap::from([(PoolName::from("pool-a"), place.base() as Arc<dyn PoolIo>)]);
    Engine::new(EngineConfig {
        node: NodeName::from(node),
        local: place.dir.path().join(node),
        pools,
        chunk: place.chunk,
        segment: place.segment,
        cluster: Arc::new(Control {
            inner: place.record.view(node),
            record: place.record.clone(),
            node: NodeName::from(node),
            faults: Arc::clone(faults),
        }),
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine")
}

fn warm_through(engine: &Engine, volume: &str) -> Result<Arc<Disk>, EngineError> {
    let mut tries = 0;
    loop {
        match engine.warm(&VolumeName::from(volume)) {
            Err(EngineError::Unanswered(_)) if tries < 500 => {
                tries += 1;
                thread::sleep(Duration::from_millis(5));
            }
            warmed => return warmed,
        }
    }
}

/// The name of `layer`'s dir in a worker's layers, as the engine escapes
/// it: every byte but a letter, a digit, `-` and `_` as `%xx`.
fn layer_dir(layer: &str) -> String {
    let mut dir = String::with_capacity(layer.len());
    for byte in layer.bytes() {
        match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' => dir.push(char::from(byte)),
            other => dir.push_str(&format!("%{other:02x}")),
        }
    }
    dir
}

/// A layer's dir is named as the engine names it, for a name with a dot.
#[test]
fn a_layers_dir_is_named_as_the_engine_escapes_it() {
    assert_eq!(layer_dir("v.18f5600b1acad8af"), "v%2e18f5600b1acad8af");
    assert_eq!(layer_dir("v-0_a"), "v-0_a");
}

fn kept_but_gone(dir: &Path, chunk: u64, reached: &BTreeMap<u32, u64>) -> Vec<u64> {
    let records = std::fs::read(dir.join("have")).unwrap_or_default();
    records
        .as_chunks::<16>()
        .0
        .iter()
        .take_while(|record| &record[8..12] == b"VXHV")
        .map(|record| u64::from_le_bytes(record[..8].try_into().expect("eight bytes")))
        .filter(|kept| {
            let ordinal = kept * chunk / SEGMENT;
            reached.contains_key(&u32::try_from(ordinal).expect("an ordinal"))
                && !dir.join(ordinal.to_string()).exists()
        })
        .collect()
}

fn first_difference(read: &[u8], model: &[u8]) -> Option<(usize, usize)> {
    let from = read
        .iter()
        .zip(model)
        .position(|(one, other)| one != other)?;
    let len = read[from..]
        .iter()
        .zip(&model[from..])
        .position(|(one, other)| one == other)
        .unwrap_or(read.len() - from);
    Some((from, len))
}

struct Run {
    seed: u64,
    size: u64,
    place: Place,
    random: Random,
    model: Model,
    node: u64,
    engine: Arc<Engine>,
    disk: Arc<Disk>,
    faults: Arc<Faults>,
    known: Vec<Known>,
    names: u64,
    moved: u64,
    workers: u64,
    step: usize,
    history: Vec<(usize, u64, u64, Option<u64>)>,
    done: HashMap<&'static str, (u64, Duration)>,
    listings: std::collections::VecDeque<String>,
}

impl Run {
    fn new(seed: u64, size: u64, known: Vec<Known>) -> Self {
        let place = Place::new(24 * size, SEGMENT, 2 * MIB);
        place
            .record
            .put(VOLUME, size, &[], Some("v-0"), Some("worker-0"));
        let faults = Arc::new(Faults {
            asked: Mutex::new(seed),
            ..Faults::default()
        });
        let engine = engine_for(&place, "worker-0", &faults);
        let disk = engine.warm(&VolumeName::from(VOLUME)).expect("warm");
        Self {
            seed,
            size,
            place,
            random: Random(seed),
            model: Model::new(size),
            node: 0,
            engine,
            disk,
            faults,
            known,
            names: 0,
            moved: 0,
            workers: 1,
            step: 0,
            history: Vec::new(),
            done: HashMap::new(),
            listings: std::collections::VecDeque::new(),
        }
    }

    /// Stops `engine` and says how long its stop took, as one line of the
    /// step: a stop whose threads did not all end within the engine's bound
    /// fails the run, for the next engine on this disk would else run beside
    /// what is left of it, as no storage server does.
    fn stopped(&self, engine: &Engine, why: &str) {
        let began = Instant::now();
        let ended = engine.stop();
        self.stop_took(why, ended, began.elapsed());
    }

    fn stop_took(&self, why: &str, ended: bool, took: Duration) {
        eprintln!(
            "seed {} step {}: a stop ({why}) took {took:?}, its threads ended: {ended}",
            self.seed, self.step
        );
        if !ended {
            self.fail(&format!(
                "a stop ({why}) left threads of the engine running after {took:?}"
            ));
        }
    }

    /// What the live layer's dir held after each of the last steps, kept to
    /// be said when a step's check fails.
    fn listed(&mut self, what: &'static str) {
        let dir = self
            .place
            .dir
            .path()
            .join(self.node())
            .join("layers")
            .join(layer_dir(&self.live()));
        let mut files: Vec<String> = std::fs::read_dir(&dir)
            .map(|entries| {
                entries
                    .filter_map(Result::ok)
                    .map(|entry| entry.file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_else(|error| vec![format!("<{error}>")]);
        files.sort();
        let have: Vec<u64> = std::fs::read(dir.join("have"))
            .unwrap_or_default()
            .as_chunks::<16>()
            .0
            .iter()
            .take_while(|record| &record[8..12] == b"VXHV")
            .map(|record| u64::from_le_bytes(record[..8].try_into().expect("eight bytes")))
            .collect();
        let segment = self.place.segment;
        let checkpoint =
            match virtax_storage::engine::newest_checkpoint_names(&dir, &self.live(), segment) {
                Ok(Some((at, seq, names))) => {
                    format!(
                        "newest checkpoint at {at} (segment {}), batch {seq}, names {names:?}",
                        at / segment
                    )
                }
                Ok(None) => String::from("no checkpoint"),
                Err(error) => format!("the checkpoint does not read: {error}"),
            };
        self.listings.push_back(format!(
            "step {} ({what}) on {}: {} {files:?}, have {have:?}; {checkpoint}",
            self.step,
            self.node(),
            dir.display()
        ));
        if self.listings.len() > 6 {
            self.listings.pop_front();
        }
    }

    fn fail(&self, what: &str) -> ! {
        for listing in &self.listings {
            eprintln!("seed {}: {listing}", self.seed);
        }
        panic!(
            "seed {} step {}: {what}; rerun with VIRTAX_STRESS_SEED={}",
            self.seed, self.step, self.seed
        )
    }

    fn node(&self) -> String {
        format!("worker-{}", self.node)
    }

    fn volume(&self) -> Volume {
        self.place
            .record
            .state
            .lock()
            .expect("record")
            .volumes
            .get(&VolumeName::from(VOLUME))
            .cloned()
            .expect("the volume is in the record")
    }

    fn live(&self) -> String {
        self.volume()
            .chain
            .live
            .map(|live| live.as_str().to_owned())
            .expect("the volume has a live layer")
    }

    fn open(&self, node: Option<&str>) {
        if let Some(volume) = self
            .place
            .record
            .state
            .lock()
            .expect("record")
            .volumes
            .get_mut(&VolumeName::from(VOLUME))
        {
            volume.open = node.map(NodeName::from);
        }
    }

    fn name(&mut self, prefix: &str) -> String {
        self.names += 1;
        format!("{prefix}-{}", self.names)
    }

    fn diverged(&self, what: &str, at: u64, read: &[u8]) {
        let model = &self.model.bytes[at as usize..at as usize + read.len()];
        if let Some((from, len)) = first_difference(read, model) {
            self.fail(&format!(
                "{what}: {len} bytes at {} differ from the model (a read of {} bytes at {at}); the writes there, newest first: {}",
                at + from as u64,
                read.len(),
                self.whence(at + from as u64, &read[from..]),
            ));
        }
    }

    fn compare_disk(&self, what: &str, disk: &Disk) {
        let mut whole = vec![0; self.size as usize];
        if let Err(error) = disk.read(0, &mut whole) {
            self.fail(&format!("{what}: the whole volume does not read: {error}"));
        }
        self.diverged(what, 0, &whole);
    }

    fn compare(&self, what: &str) {
        self.compare_disk(what, &self.disk);
    }

    fn write(&mut self) {
        let (at, len) = self.random.range(self.size);
        let seed = self.random.next();
        let data = pattern(seed, len as usize);
        self.model.write(&self.disk, at, &data);
        self.history.push((self.step, at, len, Some(seed)));
    }

    fn zero(&mut self) {
        let (at, len) = self.random.range(self.size);
        self.model.zero(&self.disk, at, len);
        self.history.push((self.step, at, len, None));
    }

    fn whence(&self, at: u64, read: &[u8]) -> String {
        let byte = read[0];
        let mut found = Vec::new();
        for (step, from, len, seed) in self.history.iter().rev() {
            if at < *from || at >= from + len {
                continue;
            }
            let written = match seed {
                Some(seed) => pattern(*seed, (at - from + 1) as usize)[(at - from) as usize],
                None => 0,
            };
            let what = if seed.is_some() { "write" } else { "zero" };
            found.push(format!(
                "step {step} {what} of {len} at {from}{}",
                if written == byte {
                    " (matches the read)"
                } else {
                    ""
                }
            ));
            if found.len() >= 12 {
                break;
            }
        }
        found.join("; ")
    }

    fn read(&mut self) {
        let (at, len) = self.random.range(self.size);
        let mut read = vec![0; len as usize];
        self.disk.read(at, &mut read).expect("a read");
        self.diverged("a read", at, &read);
    }

    fn settle(&self) {
        self.settle_within(Duration::from_secs(120));
    }

    fn settle_within(&self, within: Duration) {
        if !self.engine.settle(within) {
            let (free, held) = {
                let state = self.place.record.state.lock().expect("record");
                let free = state
                    .segments
                    .iter()
                    .filter(|segment| segment.usage == Use::Free)
                    .count();
                (free, state.segments.len() - free)
            };
            self.fail(&format!(
                "the engine did not settle: the pool has {free} free segments, {held} held or sealed; left to push: {:?}",
                self.engine.left_to_push()
            ));
        }
    }

    fn burst(&mut self) {
        for _ in 0..self.random.below(40) + 1 {
            match self.random.chance(90) {
                true => self.write(),
                false => self.zero(),
            }
        }
        self.disk.flush().expect("a flush");
    }

    fn reopen(&mut self, node: u64) {
        self.node = node;
        self.open(Some(&self.node()));
        self.engine = engine_for(&self.place, &self.node(), &self.faults);
        self.disk = warm_through(&self.engine, VOLUME)
            .unwrap_or_else(|error| self.fail(&format!("warm on {}: {error}", self.node())));
    }

    fn restart(&mut self) {
        self.disk.flush().expect("a flush");
        self.compare("read before a stop");
        self.stopped(&Arc::clone(&self.engine), "of the engine");
        self.reopen(self.node);
        self.compare("replayed after a stop");
    }

    fn stop_while_cleaning(&mut self) {
        self.burst();
        self.place
            .set_delay(Duration::from_micros(self.random.below(3000)));
        let after = Duration::from_millis(self.random.below(60));
        let engine = Arc::clone(&self.engine);
        let stopping = thread::spawn(move || {
            thread::sleep(after);
            let began = Instant::now();
            let ended = engine.stop();
            (ended, began.elapsed())
        });
        let (ended, took) = stopping.join().expect("a stop");
        self.stop_took("while cleaning", ended, took);
        self.place.set_delay(Duration::ZERO);
        // What the stop left on this worker's disk, before the warm reads it.
        self.listed("stopped while cleaning, before the warm");
        self.reopen(self.node);
        self.compare("replayed after a stop in the middle of pushing and cleaning");
    }

    fn stop_after_giving_back(&mut self) {
        self.faults.losing.store(true, Ordering::Release);
        let before = self.faults.lost.load(Ordering::Acquire);
        for _ in 0..4 {
            self.burst();
            self.settle();
            if self.faults.lost.load(Ordering::Acquire) > before {
                break;
            }
        }
        self.stopped(&Arc::clone(&self.engine), "of the engine");
        self.faults.losing.store(false, Ordering::Release);
        self.reopen(self.node);
        self.compare("replayed after a stop between giving segments back and telling it");
    }

    fn make_room(&mut self) {
        self.disk.flush().expect("a flush");
        if self.random.chance(50) {
            self.settle();
        }
        let want = match self.random.chance(30) {
            true => u64::MAX,
            false => (self.random.below(64) + 1) * MIB,
        };
        let seeds: Vec<u64> = (0..3).map(|_| self.random.next()).collect();
        let stop = AtomicBool::new(false);
        let run = &*self;
        thread::scope(|scope| {
            let readers: Vec<_> = seeds
                .iter()
                .map(|seed| {
                    let stop = &stop;
                    scope.spawn(move || {
                        let mut random = Random(*seed);
                        let mut rounds = 0;
                        while !stop.load(Ordering::Acquire) || rounds < 8 {
                            let (at, len) = random.range(run.size);
                            let mut read = vec![0; len as usize];
                            run.disk.read(at, &mut read).expect("a read");
                            run.diverged("a read while local copies are dropped", at, &read);
                            rounds += 1;
                        }
                    })
                })
                .collect();
            run.engine.make_room(want);
            stop.store(true, Ordering::Release);
            for reader in readers {
                if let Err(panic) = reader.join() {
                    std::panic::resume_unwind(panic);
                }
            }
        });
        self.compare("read after local copies were dropped");
    }

    fn target(&mut self) -> u64 {
        let earlier: Vec<u64> = (0..self.workers)
            .filter(|node| {
                *node != self.node
                    && self
                        .place
                        .dir
                        .path()
                        .join(format!("worker-{node}"))
                        .exists()
            })
            .collect();
        if !earlier.is_empty() && self.random.chance(50) {
            return earlier[self.random.below(earlier.len() as u64) as usize];
        }
        self.workers += 1;
        self.workers - 1
    }

    fn chain_is_long(&self) -> bool {
        self.volume().chain.frozen.len() >= CHAIN
    }

    fn read_elsewhere(&mut self, frozen: &[LayerName], model: &[u8], what: &str) {
        let copy = self.name("copy");
        let reader = self.name("reader");
        let frozen: Vec<&str> = frozen.iter().map(LayerName::as_str).collect();
        self.place.record.put(
            &copy,
            model.len() as u64,
            &frozen,
            Some(&format!("{copy}-0")),
            Some(&reader),
        );
        let other = engine_for(&self.place, &reader, &self.faults);
        let disk = warm_through(&other, &copy)
            .unwrap_or_else(|error| self.fail(&format!("{what}: warm elsewhere: {error}")));
        let mut whole = vec![0; model.len()];
        disk.read(0, &mut whole)
            .unwrap_or_else(|error| self.fail(&format!("{what}: a read elsewhere: {error}")));
        if let Some((from, len)) = first_difference(&whole, model) {
            self.fail(&format!(
                "{what}: {len} bytes at {from} differ when read on another worker"
            ));
        }
        drop(disk);
        let _ = other.stop();
        drop(other);
        let _ = std::fs::remove_dir_all(self.place.dir.path().join(&reader));
    }

    fn freeze(&mut self) {
        let next = self.name("v");
        let at_freeze = self.model.bytes.clone();
        self.engine
            .freeze(&VolumeName::from(VOLUME), LayerName::from(next.as_str()))
            .expect("freeze");
        if self.live() != next {
            self.fail("the record does not have the new live layer after a freeze");
        }
        self.burst();
        self.settle();
        let frozen = self.volume().chain.frozen;
        let top = frozen.last().expect("a frozen layer").clone();
        if !self.place.record.whole(&AnyLayer::Disk(top.clone())) {
            self.fail(&format!(
                "the frozen layer {top} is not whole after a settle"
            ));
        }
        self.read_elsewhere(&frozen, &at_freeze, "the frozen chain");
        self.compare("read after a freeze");
    }

    fn take_over(&mut self, what: &str) {
        let volume = self.volume();
        if volume.open.is_some() {
            self.fail(&format!(
                "{what}: the volume is still open on {:?} after its drop",
                volume.open
            ));
        }
        let left = self.node();
        let to = self.target();
        self.reopen(to);
        let leftover: Vec<String> = volume
            .chain
            .frozen
            .iter()
            .chain(&volume.chain.live)
            .filter(|layer| {
                self.place
                    .dir
                    .path()
                    .join(&left)
                    .join("layers")
                    .join(layer_dir(layer.as_str()))
                    .exists()
            })
            .map(|layer| layer.as_str().to_owned())
            .collect();
        if !leftover.is_empty() {
            self.fail(&format!(
                "{what}: {left} still has {leftover:?} on its disk after the volume's drop"
            ));
        }
        self.compare(what);
    }

    fn drop_halted(&mut self) {
        self.disk.flush().expect("a flush");
        let at = self.random.below(14) as usize;
        let lose = self.random.chance(30);
        self.place
            .set_delay(Duration::from_micros(self.random.below(1500)));
        *self.faults.halting.lock().expect("halting") = Some(Halting { at, seen: 0, lose });
        self.faults.halt.store(false, Ordering::Release);
        let engine = Arc::clone(&self.engine);
        let faults = Arc::clone(&self.faults);
        let dropped = thread::scope(|scope| {
            let dropping = scope.spawn(|| engine.drop_volume(&VolumeName::from(VOLUME)));
            while !dropping.is_finished() {
                if faults.halt.load(Ordering::Acquire) {
                    let _ = engine.stop();
                }
                thread::sleep(Duration::from_millis(1));
            }
            dropping.join().expect("a drop does not panic")
        });
        let seen = self
            .faults
            .halting
            .lock()
            .expect("halting")
            .take()
            .map_or(0, |halting| halting.seen);
        self.place.set_delay(Duration::ZERO);
        let halted = self.faults.halt.swap(false, Ordering::AcqRel);
        eprintln!(
            "seed {} step {}: a drop that told {seen} things, stopped at tell {at} ({}, the tells from there on {}): {dropped:?}",
            self.seed,
            self.step,
            if halted { "stopped" } else { "not reached" },
            if lose { "lost" } else { "kept" },
        );
        if halted || dropped.is_err() {
            self.stopped(&Arc::clone(&self.engine), "of the engine");
            self.engine = engine_for(&self.place, &self.node(), &self.faults);
            let mut tries = 0;
            loop {
                match self.engine.drop_volume(&VolumeName::from(VOLUME)) {
                    Ok(()) => break,
                    Err(EngineError::Unanswered(_)) if tries < 500 => tries += 1,
                    Err(error) => {
                        let here: Vec<String> = std::fs::read_dir(
                            self.place.dir.path().join(self.node()).join("layers"),
                        )
                        .map(|entries| {
                            entries
                                .filter_map(Result::ok)
                                .map(|entry| entry.file_name().to_string_lossy().into_owned())
                                .collect()
                        })
                        .unwrap_or_default();
                        self.fail(&format!(
                            "the drop after a restart fails: {error} (the record has {:?}; this worker's disk has {here:?})",
                            self.volume()
                        ))
                    }
                }
            }
        }
        self.stopped(&Arc::clone(&self.engine), "of the engine");
        self.take_over("warm on another worker after a drop");
    }

    fn handover(&mut self, early: bool) {
        self.burst();
        let at_drop = self.model.bytes.clone();
        let from = self.node();
        let to_node = self.target();
        let to = format!("worker-{to_node}");
        self.place
            .set_delay(Duration::from_micros(self.random.below(1500)));
        let wait = Duration::from_millis(self.random.below(40));
        let writes: Vec<(u64, u64, u64)> = (0..self.random.below(20) + 1)
            .map(|_| {
                let (at, len) = self.random.range(self.size);
                (at, len, self.random.next())
            })
            .collect();
        if early {
            self.open(None);
        }
        let engine = Arc::clone(&self.engine);
        let other = engine_for(&self.place, &to, &self.faults);
        let mut refused = 0;
        let run = &*self;
        let (dropped, taken) = thread::scope(|scope| {
            let dropping = scope.spawn(|| engine.drop_volume(&VolumeName::from(VOLUME)));
            thread::sleep(wait);
            let taken = loop {
                let finished = dropping.is_finished();
                let open = run.volume().open;
                if open.is_none() {
                    run.open(Some(&to));
                }
                match other.warm(&VolumeName::from(VOLUME)) {
                    Ok(disk) => break (disk, finished),
                    Err(EngineError::OpenElsewhere { .. }) if open.is_some() => refused += 1,
                    Err(error) => run.fail(&format!(
                        "a warm on {to} while {from} drops the volume fails: {error} (the record has it open on {open:?})"
                    )),
                }
                if finished && run.volume().open.is_some() {
                    run.fail(&format!(
                        "{from}'s drop has ended and the volume is still open on {:?}",
                        run.volume().open
                    ));
                }
                thread::sleep(Duration::from_millis(2));
            };
            (dropping.join().expect("a drop does not panic"), taken)
        });
        self.place.set_delay(Duration::ZERO);
        let (disk, after) = taken;
        eprintln!(
            "seed {} step {}: {to} was refused {refused} times while {from} dropped the volume, and warmed it {} the drop ended: {dropped:?}",
            self.seed,
            self.step,
            if after { "after" } else { "before" }
        );
        if let Err(error) = dropped {
            self.fail(&format!("{from}'s drop fails: {error}"));
        }
        self.stopped(&Arc::clone(&self.engine), "of the engine");
        self.engine = other;
        self.disk = disk;
        self.node = to_node;
        self.compare("read on the worker that took the volume over");
        for (at, len, seed) in writes {
            self.model
                .write(&self.disk, at, &pattern(seed, len as usize));
            self.history.push((self.step, at, len, Some(seed)));
        }
        let frozen = self.volume().chain.frozen;
        if !frozen.is_empty() {
            self.read_elsewhere(&frozen, &at_drop, "the chain frozen by a drop");
        }
        self.disk.flush().expect("a flush");
        self.settle();
        self.stopped(&Arc::clone(&self.engine), "of the engine");
        self.open(None);
        self.moved += 1;
        let to = self.target();
        self.reopen(to);
        self.compare("read after a handover and a stop");
    }

    fn fail_over_to(&mut self, to: u64, what: &str) {
        self.disk.flush().expect("a flush");
        self.settle();
        self.stopped(&Arc::clone(&self.engine), "of the engine");
        self.moved += 1;
        self.reopen(to);
        self.compare(what);
    }

    fn failover(&mut self) {
        let to = self.target();
        self.fail_over_to(to, "opened on another worker after a failover");
    }

    fn bounce(&mut self) {
        let back = self.node;
        self.workers += 1;
        let to = self.workers - 1;
        self.fail_over_to(to, "opened on another worker before going back");
        for _ in 0..self.random.below(4) + 1 {
            match self.random.chance(85) {
                true => self.write(),
                false => self.zero(),
            }
        }
        if self.random.chance(50) {
            self.disk.flush().expect("a flush");
            self.settle();
        }
        self.fail_over_to(
            back,
            "opened again on a worker that still has its old copy of the layer",
        );
    }

    fn squeeze(&mut self) {
        let squeezer = AnyLayer::Disk(LayerName::from("squeeze"));
        for _ in 0..self.random.below(4) + 1 {
            let taken: Vec<(PoolName, u64)> = {
                let mut state = self.place.record.state.lock().expect("record");
                state
                    .segments
                    .iter_mut()
                    .filter(|segment| segment.usage == Use::Free)
                    .map(|segment| {
                        segment.usage = Use::Held {
                            by: NodeName::from("squeezer"),
                            layer: squeezer.clone(),
                        };
                        (segment.on.clone(), segment.at)
                    })
                    .collect()
            };
            let held = Duration::from_millis(self.random.below(300) + 20);
            let record = self.place.record.clone();
            let freeing = thread::spawn(move || {
                thread::sleep(held);
                let mut state = record.state.lock().expect("record");
                for segment in &mut state.segments {
                    if taken.contains(&(segment.on.clone(), segment.at)) {
                        segment.usage = Use::Free;
                    }
                }
            });
            self.burst();
            self.settle();
            freeing.join().expect("the pool is freed");
        }
        self.compare("read after the pool filled and freed");
    }

    fn away(&mut self) {
        self.faults
            .away
            .store(self.random.below(40) + 10, Ordering::Release);
        self.burst();
        self.settle_within(Duration::from_secs(600));
        if self.random.chance(40) {
            self.restart();
        }
        self.faults.away.store(0, Ordering::Release);
        self.compare("read after control was away");
    }

    fn made_twice(&mut self) {
        let layer = self.name("made");
        let size = 8 * MIB;
        let mut content = vec![0u8; size as usize];
        for _ in 0..self.random.below(6) + 1 {
            let (at, len) = self.random.range(size);
            let seed = self.random.next();
            content[at as usize..(at + len) as usize].copy_from_slice(&pattern(seed, len as usize));
        }
        let image = self.place.dir.path().join(format!("{layer}.img"));
        std::fs::write(&image, &content).expect("an image");
        let wait = Duration::from_millis(self.random.below(30));
        self.place
            .set_delay(Duration::from_micros(self.random.below(1500)));
        let makers = [self.name("maker"), self.name("maker")];
        let engines: Vec<Arc<Engine>> = makers
            .iter()
            .map(|maker| engine_for(&self.place, maker, &self.faults))
            .collect();
        let name = LayerName::from(layer.as_str());
        let made: Vec<Result<u64, String>> = thread::scope(|scope| {
            let first = scope.spawn(|| engines[0].import(&name, &image));
            thread::sleep(wait);
            let second = engines[1].import(&name, &image);
            [first.join().expect("a making does not panic"), second]
                .into_iter()
                .map(|made| {
                    made.map(|made| made.data)
                        .map_err(|error| error.to_string())
                })
                .collect()
        });
        self.place.set_delay(Duration::ZERO);
        for engine in engines {
            self.stopped(&engine, "of an engine beside");
        }
        let writers = self
            .faults
            .granted
            .lock()
            .expect("granted")
            .get(&AnyLayer::Disk(name.clone()))
            .cloned()
            .unwrap_or_default();
        if writers.len() > 1 {
            self.fail(&format!(
                "the layer {layer} was written by {writers:?}, each making it ({made:?})"
            ));
        }
        self.read_elsewhere(&[name], &content, "a layer made twice");
        for maker in makers {
            let _ = std::fs::remove_dir_all(self.place.dir.path().join(maker));
        }
    }

    fn act(&mut self) -> &'static str {
        let long = self.chain_is_long();
        match self.random.below(1000) {
            0..560 => {
                self.write();
                "write"
            }
            560..600 => {
                self.zero();
                "zero"
            }
            600..660 => {
                self.disk.flush().expect("a flush");
                "flush"
            }
            660..760 => {
                self.read();
                "read"
            }
            760..800 => {
                self.disk.flush().expect("a flush");
                self.settle();
                "settle"
            }
            800..820 => {
                self.restart();
                "restart"
            }
            820..840 => {
                self.stop_while_cleaning();
                "stop while cleaning"
            }
            840..852 => {
                self.stop_after_giving_back();
                "stop after giving back"
            }
            852..870 => {
                self.make_room();
                "make room"
            }
            870..878 if !long => {
                self.freeze();
                "freeze"
            }
            878..898 if !long => {
                self.drop_halted();
                "drop"
            }
            898..912 if !long => {
                self.handover(false);
                "handover"
            }
            912..918 if moves() => {
                self.failover();
                "failover"
            }
            918..922 if moves() => {
                self.bounce();
                "bounce"
            }
            922..942 => {
                self.squeeze();
                "squeeze"
            }
            942..958 => {
                self.away();
                "control away"
            }
            958..968 if self.known.contains(&Known::MadeTwice) => {
                self.made_twice();
                "made twice"
            }
            968..976 if !long && self.known.contains(&Known::EarlyOpen) => {
                self.handover(true);
                "handover opened early"
            }
            _ => {
                self.write();
                "write"
            }
        }
    }
}

fn setting(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn seeds() -> Vec<u64> {
    let Some(seeds) = setting("VIRTAX_STRESS_SEED") else {
        return (1..=10).collect();
    };
    let number = |text: &str| -> u64 {
        text.trim()
            .parse()
            .expect("VIRTAX_STRESS_SEED is a list of seeds and ranges, such as 7 or 1-200,512")
    };
    seeds
        .split(',')
        .flat_map(|part| match part.split_once('-') {
            Some((from, to)) => (number(from)..=number(to)).collect::<Vec<_>>(),
            None => vec![number(part)],
        })
        .collect()
}

fn bounded() -> bool {
    setting("VIRTAX_STRESS_BOUND").is_some_and(|bound| bound == "1")
}

fn moves() -> bool {
    setting("VIRTAX_STRESS_MOVES").is_none_or(|moves| moves != "0")
}

fn known() -> Vec<Known> {
    setting("VIRTAX_STRESS_KNOWN").map_or_else(Vec::new, |known| {
        known.split(',').map(Known::named).collect()
    })
}

fn steps() -> usize {
    setting("VIRTAX_STRESS_STEPS").map_or(100, |steps| {
        steps.parse().expect("VIRTAX_STRESS_STEPS is a number")
    })
}

fn size() -> u64 {
    setting("VIRTAX_STRESS_MIB").map_or(64, |mib| {
        mib.parse::<u64>().expect("VIRTAX_STRESS_MIB is a number")
    }) * MIB
}

fn one(seed: u64, steps: usize, size: u64) {
    eprintln!(
        "seed {seed}; rerun it alone with VIRTAX_STRESS_SEED={seed} VIRTAX_STRESS_STEPS={steps} VIRTAX_STRESS_MIB={} VIRTAX_STRESS_MOVES={} VIRTAX_STRESS_KNOWN={}",
        size / MIB,
        u8::from(moves()),
        setting("VIRTAX_STRESS_KNOWN").unwrap_or_default()
    );
    let mut run = Run::new(seed, size, known());
    let started = Instant::now();
    for step in 0..steps {
        run.step = step;
        let began = Instant::now();
        let what = run.act();
        let took = began.elapsed();
        run.listed(what);
        let live = run.live();
        let dir = run
            .place
            .dir
            .path()
            .join(run.node())
            .join("layers")
            .join(layer_dir(&live));
        // The engine's cleaner goes on while this looks: a segment the map
        // reached when it was taken may be cleaned and given back, its file
        // removed, before its file is looked for. A segment the map reaches
        // again after the look was reached all along, and no cleaning gives
        // back a segment the map reaches.
        let gone = kept_but_gone(&dir, run.place.chunk, &stats(&run.engine, &live).live);
        let reached_after = stats(&run.engine, &live).live;
        let gone: Vec<u64> = gone
            .into_iter()
            .filter(|kept| {
                let ordinal = kept * run.place.chunk / SEGMENT;
                reached_after.contains_key(&u32::try_from(ordinal).expect("an ordinal"))
            })
            .collect();
        if !gone.is_empty() {
            run.fail(&format!(
                "({what}) chunks {gone:?} of segments the map reaches are recorded kept but their files are gone"
            ));
        }
        if !matches!(what, "write" | "zero" | "read" | "flush") {
            eprintln!(
                "seed {seed} step {step}: {what}: {live} {:?}",
                stats(&run.engine, &live)
            );
        }
        let done = run.done.entry(what).or_default();
        *done = (done.0 + 1, done.1 + took);
    }
    run.disk.flush().expect("a flush");
    run.settle();
    run.compare("read at the end");
    let live = run.live();
    let found = stats(&run.engine, &live);
    let reached: u64 = found.live.values().sum();
    let layer = AnyLayer::Disk(LayerName::from(live.as_str()));
    let node = NodeName::from(run.node().as_str());
    let (here, elsewhere) = {
        let state = run.place.record.state.lock().expect("record");
        let held: Vec<&Segment> = state
            .segments
            .iter()
            .filter(|segment| segment.layer() == Some(&layer))
            .collect();
        let here = held
            .iter()
            .filter(|segment| !matches!(&segment.usage, Use::Held { by, .. } if *by != node))
            .count() as u64;
        (here * SEGMENT, (held.len() as u64 - here) * SEGMENT)
    };
    let lost = run.faults.lost.load(Ordering::Acquire);
    let unanswered = run.faults.unanswered.load(Ordering::Acquire);
    let mut done: Vec<_> = run.done.iter().collect();
    done.sort();
    eprintln!(
        "seed {seed}: {steps} steps in {:?}: {done:?}; the live layer {live} reaches {} MiB; the pool holds {} MiB of it for this worker and {} MiB left held by workers it moved from; {lost} given-back tells lost, {unanswered} questions unanswered",
        started.elapsed(),
        reached / MIB,
        here / MIB,
        elsewhere / MIB,
    );
    let most = reached + reached / 4 + (4 + 2 * 4 + 2 + 2) * SEGMENT;
    match (run.moved, lost) {
        (0, 0) if bounded() => {
            if here + elsewhere > most {
                run.fail(&format!(
                    "the pool holds {} MiB of the live layer's log for {} MiB its map reaches, over the {} MiB it may",
                    (here + elsewhere) / MIB,
                    reached / MIB,
                    most / MIB
                ));
            }
        }
        _ => eprintln!(
            "seed {seed}: the pool's bound is not asserted (VIRTAX_STRESS_BOUND=1 asserts it where no worker failed over and no tell was lost): {} MiB over the {} MiB it may",
            (here + elsewhere).saturating_sub(most) / MIB,
            most / MIB
        ),
    }
    let _ = run.engine.stop();
}

fn parallel() -> usize {
    setting("VIRTAX_STRESS_PARALLEL").map_or_else(
        || thread::available_parallelism().map_or(4, usize::from),
        |parallel| {
            parallel
                .parse()
                .expect("VIRTAX_STRESS_PARALLEL is a number")
        },
    )
}

#[test]
fn a_live_layer_written_frozen_cleaned_stopped_dropped_and_moved_at_random_reads_as_written() {
    let (steps, size) = (steps(), size());
    let seeds = Mutex::new(seeds().into_iter());
    thread::scope(|scope| {
        let runners: Vec<_> = (0..parallel())
            .map(|_| {
                scope.spawn(|| {
                    loop {
                        let next = seeds.lock().expect("the seeds").next();
                        let Some(seed) = next else {
                            return;
                        };
                        one(seed, steps, size);
                    }
                })
            })
            .collect();
        for runner in runners {
            if let Err(panic) = runner.join() {
                std::panic::resume_unwind(panic);
            }
        }
    });
}
