use std::collections::BTreeSet;

use super::*;

/// The segments' size: a MiB, or VIRTAX_BOUND_SEGMENT_MIB.
static SEGMENT: std::sync::LazyLock<u64> = std::sync::LazyLock::new(|| {
    std::env::var("VIRTAX_BOUND_SEGMENT_MIB")
        .ok()
        .and_then(|mib| mib.parse().ok())
        .unwrap_or(1)
        * MIB
});
const LAYER: &str = "v-0";
/// The segments the pool may hold over the bound for a moment, whatever the
/// volume's size: those the cleaner emptied while writes waited, which the
/// next checkpoint gives back (up to ten in a release build at 128 MiB to
/// 2 GiB), and the one a write opens as it crosses the bound.
const SLACK: u64 = 12;

#[derive(Default)]
struct Peak {
    most: u64,
    at_most: Option<Vec<u64>>,
    samples: u64,
}

struct Watching {
    inner: Arc<View>,
    record: Record,
    peak: Arc<Mutex<Peak>>,
}

impl Watching {
    fn sample(&self) {
        let held = held(&self.record, LAYER) as u64;
        let mut peak = self.peak.lock().expect("peak");
        peak.samples += 1;
        if held > peak.most {
            peak.most = held;
            peak.at_most = None;
        }
    }
}

impl Cluster for Watching {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        let granted = self.inner.segment(layer);
        self.sample();
        granted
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
        let given_back = matches!(told, Told::GivenBack { .. });
        self.inner.tell(told);
        if given_back {
            self.sample();
        }
    }
}

struct Made {
    held: u64,
    live: u64,
    reached: u64,
    pinned: u64,
    givable: u64,
    waiting: u64,
    checkpoints: u64,
    unpushed: u64,
}

fn made_of(stats: &virtax_storage::engine::LogStats, held: u64) -> Made {
    let last = stats.end.saturating_sub(1) / *SEGMENT;
    let written: BTreeSet<u32> = (0..=last as u32)
        .filter(|ordinal| !stats.given_back.contains(ordinal))
        .collect();
    let live = stats.live.len() as u64;
    let older = stats.older_checkpoint.map_or(0, |at| at / *SEGMENT);
    let dead: Vec<u32> = written
        .iter()
        .copied()
        .filter(|ordinal| !stats.live.contains_key(ordinal))
        .collect();
    let pinned = dead
        .iter()
        .filter(|ordinal| stats.pinned.contains(ordinal))
        .count() as u64;
    let givable = dead
        .iter()
        .filter(|ordinal| u64::from(**ordinal) < older && !stats.pinned.contains(ordinal))
        .count() as u64;
    let waiting = dead.len() as u64 - pinned - givable;
    Made {
        held,
        live,
        reached: stats.live.values().sum(),
        pinned,
        givable,
        waiting,
        checkpoints: stats.checkpoint_segments,
        unpushed: (stats.end - stats.pushed.min(stats.end)).div_ceil(*SEGMENT),
    }
}

/// Stops the sampler when the writes end, also when one fails, so that a
/// failed write fails the test instead of leaving it waiting for the sampler.
struct Stops<'a>(&'a AtomicBool);

impl Drop for Stops<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn a_volume_rewritten_over_and_over_at_full_speed_holds_its_bound_in_the_pool_at_every_instant() {
    let size: u64 = std::env::var("VIRTAX_BOUND_MIB")
        .ok()
        .and_then(|mib| mib.parse().ok())
        .unwrap_or(128)
        * MIB;
    let place = Place::new(6 * size, *SEGMENT, MIB / 2);
    let rounds: u64 = std::env::var("VIRTAX_BOUND_ROUNDS")
        .ok()
        .and_then(|rounds| rounds.parse().ok())
        .unwrap_or(4);
    place
        .record
        .put("v", size, &[], Some(LAYER), Some("worker-0"));
    let peak = Arc::new(Mutex::new(Peak::default()));
    let engine = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: place.dir.path().join("worker-0"),
        pools: HashMap::from([(PoolName::from("pool-a"), place.base() as Arc<dyn PoolIo>)]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: Arc::new(Watching {
            inner: place.record.view("worker-0"),
            record: place.record.clone(),
            peak: Arc::clone(&peak),
        }),
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let stop = AtomicBool::new(false);
    let mut worst: Option<Made> = None;
    let started = Instant::now();
    let mut written = 0u64;
    thread::scope(|scope| {
        let sampler = scope.spawn(|| {
            let mut worst: Option<Made> = None;
            while !stop.load(Ordering::Acquire) {
                let held = held(&place.record, LAYER) as u64;
                if let Some(stats) = engine.log_stats(&LayerName::from(LAYER)) {
                    if std::env::var_os("VIRTAX_BOUND_TRACE").is_some() && stats.end % 64 == 0 {
                        eprintln!(
                            "held {held} live {} reached {} MiB end {} MiB pushed {} MiB throttled {} escapes {} given back {} pinned {} checkpoint at {:?}",
                            stats.live.len(),
                            stats.live.values().sum::<u64>() / MIB,
                            stats.end / MIB,
                            stats.pushed / MIB,
                            stats.throttled,
                            stats.escapes,
                            stats.given_back.len(),
                            stats.pinned.len(),
                            stats.older_checkpoint.map(|at| at / MIB),
                        );
                    }
                    let made = made_of(&stats, held);
                    if worst.as_ref().is_none_or(|worst| made.held > worst.held) {
                        worst = Some(made);
                    }
                }
                thread::sleep(Duration::from_millis(if std::env::var_os("VIRTAX_BOUND_TRACE").is_some() { 500 } else { 1 }));
            }
            worst
        });
        let _stops = Stops(&stop);
        let chunk = MIB as usize;
        for at in (0..size).step_by(chunk) {
            disk.write(at, &pattern(at + 1, chunk)).expect("a write");
            written += chunk as u64;
        }
        let sequential =
            std::env::var("VIRTAX_BOUND_PATTERN").is_ok_and(|pattern| pattern == "sequential");
        for round in 1..=rounds {
            if !sequential {
                break;
            }
            for at in (0..size).step_by(chunk) {
                disk.write(at, &pattern(round * size + at + 1, chunk))
                    .expect("a write");
                written += chunk as u64;
            }
        }
        let mut state = 17u64;
        while written < (rounds + 1) * size {
            state = next(state);
            let len = (4096u64 << ((state >> 20) % 9)).min(size);
            let hot = !(state >> 40).is_multiple_of(4);
            let span = if hot { size / 8 } else { size };
            let at = (state >> 8) % ((span - len) / 4096 + 1) * 4096;
            disk.write(at, &pattern(state, len as usize))
                .expect("a write");
            written += len;
        }
        disk.flush().expect("a flush");
        settle(&engine);
        stop.store(true, Ordering::Release);
        worst = sampler.join().expect("the sampler does not panic");
    });
    let took = started.elapsed();
    let peak = peak.lock().expect("peak");
    let bound = (size / 100 * LOG_BOUND_PERCENT).div_ceil(*SEGMENT) + 2 + 2;
    let worst = worst.expect("samples");
    let last = engine
        .log_stats(&LayerName::from(LAYER))
        .expect("the layer");
    let spent = last.spent;
    eprintln!(
        "{} writes waited their longest and went on over the bound",
        last.escapes
    );
    eprintln!(
        "slots written {} (copies of the newest {}), {} bytes, in {:.1} s: {:.0} slot writes and {:.1} MiB of slots an hour; pushed {:.1} MiB/s",
        last.slot_writes,
        last.slot_copies,
        last.slot_bytes,
        took.as_secs_f64(),
        last.slot_writes as f64 * 3600.0 / took.as_secs_f64(),
        last.slot_bytes as f64 * 3600.0 / took.as_secs_f64() / MIB as f64,
        last.pushed as f64 / MIB as f64 / took.as_secs_f64(),
    );
    eprintln!(
        "the push thread spent {:?} pushing, {:?} on checkpoints, {:?} giving back, {:?} cleaning",
        spent[0], spent[1], spent[2], spent[3]
    );
    eprintln!(
        "a {} MiB volume written {} times over at {:.0} MiB/s: the pool held at most {} segments of its log ({} MiB, {:.2}x the volume) over {} grants and give-backs, against a bound of {bound}; at the sampled worst {} segments: {} live (reaching {} MiB), {} dead but reached by a checkpoint, {} dead and givable now, {} dead after the older checkpoint, {} for checkpoints, {} unpushed",
        size / MIB,
        rounds + 1,
        written as f64 / MIB as f64 / took.as_secs_f64(),
        peak.most,
        peak.most * *SEGMENT / MIB,
        (peak.most * *SEGMENT) as f64 / size as f64,
        peak.samples,
        worst.held,
        worst.live,
        worst.reached / MIB,
        worst.pinned,
        worst.givable,
        worst.waiting,
        worst.checkpoints,
        worst.unpushed,
    );
    assert_eq!(last.escapes, 0, "no write gave up waiting");
    assert!(
        peak.most <= bound + SLACK,
        "the pool held {} segments of the log at its most, over the bound of {bound} and {SLACK} for what the cleaner emptied that the next checkpoint gives back and the segment a write opens",
        peak.most
    );
}
