use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

use super::cluster::{LayerName, VolumeName};
use super::extents::{Piece, Place};
use super::layer::{AppendError, Layer, Write};
use super::store::{Came, StoreError};
use super::{DiskError, SECTOR};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunks {
    pub layer: LayerName,
    pub fetched: u64,
    pub found: u64,
    pub pool_bytes: u64,
}

pub struct Chain {
    pub live: Option<Arc<Layer>>,
    pub frozen: Vec<Arc<Layer>>,
    counts: HashMap<LayerName, Arc<Counts>>,
}

struct Counts {
    touched: Box<[AtomicU64]>,
    fetched: AtomicU64,
    found: AtomicU64,
    pool_bytes: AtomicU64,
    waits: Mutex<Vec<Duration>>,
    logged: AtomicU64,
}

impl Counts {
    fn new(layer: &Layer) -> Self {
        Self {
            touched: (0..layer.store.pooled_chunks().div_ceil(64))
                .map(|_| AtomicU64::new(0))
                .collect(),
            fetched: AtomicU64::new(0),
            found: AtomicU64::new(0),
            pool_bytes: AtomicU64::new(0),
            waits: Mutex::new(Vec::new()),
            logged: AtomicU64::new(0),
        }
    }

    fn first_touch(&self, chunk: u64) -> bool {
        let bit = 1u64 << (chunk % 64);
        self.touched
            .get((chunk / 64) as usize)
            .is_some_and(|word| word.fetch_or(bit, Ordering::Relaxed) & bit == 0)
    }

    fn came(&self, chunk: u64, came: Came, chunk_size: u64) {
        match came {
            Came::Fetched(wait) => {
                self.first_touch(chunk);
                self.fetched.fetch_add(1, Ordering::Relaxed);
                self.pool_bytes.fetch_add(chunk_size, Ordering::Relaxed);
                self.waits
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(wait);
            }
            Came::Here | Came::Joined => {
                if self.first_touch(chunk) {
                    self.found.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    fn line(&self, volume: &VolumeName, layer: &LayerName) -> String {
        let fetched = self.fetched.load(Ordering::Relaxed);
        let found = self.found.load(Ordering::Relaxed);
        let mut waits = self
            .waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        waits.sort();
        let mut line = format!(
            "chunks volume={volume} layer={layer} fetched={fetched} found={found} pool_bytes={} first_read_ms=",
            self.pool_bytes.load(Ordering::Relaxed)
        );
        match (waits.first(), waits.get(waits.len() / 2), waits.last()) {
            (Some(min), Some(median), Some(max)) => {
                let ms = |wait: &Duration| wait.as_secs_f64() * 1000.0;
                let _ = write!(line, "{:.2}/{:.2}/{:.2}", ms(min), ms(median), ms(max));
            }
            _ => line.push('-'),
        }
        line
    }
}

impl Chain {
    pub fn new(live: Option<Arc<Layer>>, frozen: Vec<Arc<Layer>>) -> Self {
        Self {
            live,
            frozen,
            counts: HashMap::new(),
        }
    }

    fn counted(mut self, previous: Option<&Chain>) -> Self {
        let layers: Vec<Arc<Layer>> = self.top_down().cloned().collect();
        for layer in layers {
            let counts = previous
                .and_then(|chain| chain.counts.get(&layer.name).cloned())
                .unwrap_or_else(|| Arc::new(Counts::new(&layer)));
            self.counts.insert(layer.name.clone(), counts);
        }
        self
    }

    pub(super) fn top_down(&self) -> impl Iterator<Item = &Arc<Layer>> {
        self.live.iter().chain(self.frozen.iter().rev())
    }
}

pub struct Disk {
    volume: VolumeName,
    size: AtomicU64,
    chain: RwLock<Arc<Chain>>,
    /// Whether the end of the latest wait for the live layer to take writes
    /// was said yet.
    wait_told: AtomicBool,
}

/// How long a write that waits for its live layer to take writes waits
/// between two warnings that it still does.
const WAITING_WARNED_EVERY: Duration = Duration::from_secs(5);

/// How long a write that waits for its live layer yields before it sleeps:
/// a freeze puts a new live layer in place within this.
const WAITING_YIELDS: Duration = Duration::from_micros(200);

impl From<StoreError> for DiskError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Pool(failure) => DiskError::Pool(failure),
            StoreError::Io { what, source } => DiskError::Io { what, source },
            other => DiskError::Corrupt(other.to_string()),
        }
    }
}

enum Step {
    Read {
        layer: Arc<Layer>,
        counts: Option<Arc<Counts>>,
        offset: usize,
        len: usize,
        place: u64,
    },
    Zero {
        offset: usize,
        len: usize,
    },
}

impl Disk {
    pub(super) fn new(volume: VolumeName, size: u64, chain: Chain) -> Self {
        Self {
            volume,
            size: AtomicU64::new(size),
            chain: RwLock::new(Arc::new(chain.counted(None))),
            wait_told: AtomicBool::new(true),
        }
    }

    pub fn volume(&self) -> &VolumeName {
        &self.volume
    }

    pub fn size(&self) -> u64 {
        self.size.load(Ordering::Acquire)
    }

    pub(super) fn grow(&self, to: u64) -> Result<u64, u64> {
        let from = self.size.fetch_max(to, Ordering::AcqRel);
        match to < from {
            true => Err(from),
            false => Ok(from),
        }
    }

    /// Whether the live layer was taken over and is held until its machine
    /// runs here (not one let go for a switch).
    pub fn held(&self) -> bool {
        self.chain()
            .live
            .as_ref()
            .is_some_and(|live| live.is_held())
    }

    /// Holds a live layer that takes writes as one taken over, until it is
    /// resumed: for a volume warm here already when its machine comes.
    pub fn hold(&self) {
        if let Some(live) = &self.chain().live {
            live.hold_released();
        }
    }

    /// Marks a released live layer given up, so that a write waiting on it
    /// ends at once.
    pub fn end_waiting(&self) {
        if let Some(live) = self.chain().live.as_ref().filter(|live| live.is_released()) {
            live.dropped();
        }
    }

    pub(super) fn chain(&self) -> Arc<Chain> {
        match self.chain.read() {
            Ok(chain) => Arc::clone(&chain),
            Err(poisoned) => Arc::clone(&poisoned.into_inner()),
        }
    }

    pub(super) fn replace(&self, chain: Chain) {
        let chain = Arc::new(chain.counted(Some(&self.chain())));
        match self.chain.write() {
            Ok(mut held) => *held = chain,
            Err(poisoned) => *poisoned.into_inner() = chain,
        }
    }

    fn check(&self, at: u64, len: u64) -> Result<(), DiskError> {
        if !at.is_multiple_of(SECTOR) || !len.is_multiple_of(SECTOR) {
            return Err(DiskError::Unaligned { at, len });
        }
        let size = self.size();
        match at.checked_add(len) {
            Some(end) if end <= size => Ok(()),
            _ => Err(DiskError::OutOfRange { at, len, size }),
        }
    }

    pub fn read(&self, at: u64, into: &mut [u8]) -> Result<(), DiskError> {
        self.check(at, into.len() as u64)?;
        if into.is_empty() {
            return Ok(());
        }
        // A read of a part whose sync failed that the pool lacks yet waits
        // for the push holding none of the layers' read guards, which the
        // push's give-back and let-go take for writing; then it is resolved
        // again from the start, as the map and its places may have moved
        // meanwhile. One deadline for the whole read.
        let until = Instant::now() + super::layer::FAILED_READ_WAITS;
        loop {
            let Some((layer, end)) = self.read_once(at, into)? else {
                return Ok(());
            };
            layer
                .wait_for_push(end, until)
                .map_err(|not| self.not_pushed(not))?;
        }
    }

    /// Why a read of a part whose sync failed is not answered, as the disk
    /// says it.
    fn not_pushed(&self, not: super::layer::NotPushed) -> DiskError {
        match not {
            super::layer::NotPushed::Lost(why) => DiskError::Corrupt(format!(
                "volume {} is served here no longer: {why}",
                self.volume
            )),
            super::layer::NotPushed::Waited => DiskError::Io {
                what: format!("reading volume {}", self.volume),
                source: std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!(
                        "a part of this worker's copy whose sync failed was not in the pool within {} s",
                        super::layer::FAILED_READ_WAITS.as_secs()
                    ),
                ),
            },
        }
    }

    /// Reads `into` from `at` once, the layers' read guards held throughout;
    /// or, before reading anything, the layer and the end its push must reach
    /// first, where a step lies in a part whose sync failed that the pool
    /// lacks yet.
    fn read_once(&self, at: u64, into: &mut [u8]) -> Result<Option<(Arc<Layer>, u64)>, DiskError> {
        let chain = self.chain();
        if let Some(why) = chain.top_down().find_map(|layer| layer.lost()) {
            return Err(DiskError::Corrupt(format!(
                "volume {} is served here no longer: {why}",
                self.volume
            )));
        }
        let _reading: Vec<_> = chain.top_down().map(|layer| layer.reading()).collect();
        let first = at / SECTOR;
        let mut holes = vec![(first, into.len() as u64 / SECTOR)];
        let mut steps = Vec::new();
        let mut pieces = Vec::new();
        for layer in chain.top_down() {
            if holes.is_empty() {
                break;
            }
            let mut left = Vec::new();
            for (sector, sectors) in holes.drain(..) {
                pieces.clear();
                layer.pieces(sector, sectors, &mut pieces);
                for piece in &pieces {
                    match *piece {
                        Piece::Found {
                            sector,
                            sectors,
                            place,
                        } => {
                            let offset = ((sector - first) * SECTOR) as usize;
                            let len = (sectors * SECTOR) as usize;
                            steps.push(match place {
                                Place::Data(place) => Step::Read {
                                    layer: Arc::clone(layer),
                                    counts: chain.counts.get(&layer.name).cloned(),
                                    offset,
                                    len,
                                    place,
                                },
                                Place::Zero => Step::Zero { offset, len },
                            });
                        }
                        Piece::Hole { sector, sectors } => left.push((sector, sectors)),
                    }
                }
            }
            holes = left;
        }
        for (sector, sectors) in holes {
            steps.push(Step::Zero {
                offset: ((sector - first) * SECTOR) as usize,
                len: (sectors * SECTOR) as usize,
            });
        }
        let awaited = steps.iter().find_map(|step| match step {
            Step::Read {
                layer, len, place, ..
            } => layer
                .awaits_push(*place, *len as u64)
                .map(|end| (Arc::clone(layer), end)),
            Step::Zero { .. } => None,
        });
        if awaited.is_some() {
            return Ok(awaited);
        }
        for step in steps {
            match step {
                Step::Read {
                    layer,
                    counts,
                    offset,
                    len,
                    place,
                } => {
                    let pushed = layer.pushed_where_failed();
                    match counts {
                        Some(counts) => {
                            let size = layer.store.chunk_size();
                            layer.store.read_counted(
                                place,
                                &mut into[offset..offset + len],
                                pushed,
                                &mut |chunk, came| counts.came(chunk, came, size),
                            )?
                        }
                        None => layer.store.read_counted(
                            place,
                            &mut into[offset..offset + len],
                            pushed,
                            &mut |_, _| {},
                        )?,
                    }
                }
                Step::Zero { offset, len } => into[offset..offset + len].fill(0),
            }
        }
        Ok(None)
    }

    /// Appends `write` to the live layer. While the layer takes no write (a
    /// freeze puts a new one in place, it is let go for a switch, or it was
    /// taken over and is held until its machine runs here) the write waits,
    /// saying so every few seconds; it fails only once the layer is given up
    /// here, or once the session the write was asked in has ended.
    fn append(&self, write: Write<'_>) -> Result<(), DiskError> {
        let mut waiting: Option<(Instant, Instant)> = None;
        loop {
            let chain = self.chain();
            let Some(live) = &chain.live else {
                return Err(DiskError::ReadOnly(self.volume.clone()));
            };
            if let Some(why) = chain.top_down().find_map(|layer| layer.lost()) {
                return Err(DiskError::Corrupt(format!(
                    "volume {} is served here no longer: {why}",
                    self.volume
                )));
            }
            match live.append(&[write]) {
                Ok(()) => {
                    if let Some((since, _)) = waiting
                        && !self.wait_told.swap(true, Ordering::AcqRel)
                    {
                        tracing::info!(volume = %self.volume, layer = %live.name, waited_us = since.elapsed().as_micros(), "a write that waited for the live layer to take writes is written");
                    }
                    return Ok(());
                }
                Err(AppendError::Sealed) if live.is_dropped() => {
                    return Err(DiskError::GivenUp(self.volume.clone()));
                }
                Err(AppendError::Ended) => return Err(DiskError::Ended(self.volume.clone())),
                // A write that waits for its live layer to take writes waits
                // no more once the session it was asked in has ended.
                Err(AppendError::Sealed) if super::serving::ended() => {
                    return Err(DiskError::Ended(self.volume.clone()));
                }
                Err(AppendError::Sealed) => {
                    let (since, warned) = waiting.get_or_insert_with(|| {
                        self.wait_told.store(false, Ordering::Release);
                        let now = Instant::now();
                        (now, now)
                    });
                    match (since.elapsed() < WAITING_YIELDS, live.is_released()) {
                        (true, _) => std::thread::yield_now(),
                        (false, true) => live.wait_released(Duration::from_millis(100)),
                        (false, false) => std::thread::sleep(Duration::from_millis(1)),
                    }
                    if warned.elapsed() >= WAITING_WARNED_EVERY {
                        *warned = Instant::now();
                        tracing::warn!(volume = %self.volume, layer = %live.name, waited_ms = since.elapsed().as_millis(), "a write waits: the volume's live layer takes no write here yet (let go for a switch, or held since it was taken over until its machine runs here)");
                    }
                }
                Err(AppendError::Store(error)) => return Err(error.into()),
            }
        }
    }

    pub fn write(&self, at: u64, data: &[u8]) -> Result<(), DiskError> {
        self.check(at, data.len() as u64)?;
        if data.is_empty() {
            return Ok(());
        }
        self.append(Write::Data {
            sector: at / SECTOR,
            data,
        })
    }

    pub fn write_zeroes(&self, at: u64, len: u64) -> Result<(), DiskError> {
        self.check(at, len)?;
        if len == 0 {
            return Ok(());
        }
        self.append(Write::Zero {
            sector: at / SECTOR,
            sectors: len / SECTOR,
        })
    }

    pub fn discard(&self, at: u64, len: u64) -> Result<(), DiskError> {
        self.write_zeroes(at, len)
    }

    pub fn unpushed(&self) -> u64 {
        self.chain().live.as_ref().map_or(0, |live| live.unpushed())
    }

    pub fn flush(&self) -> Result<(), DiskError> {
        Ok(())
    }

    pub fn chunks(&self) -> Vec<Chunks> {
        let chain = self.chain();
        chain
            .top_down()
            .filter_map(|layer| {
                let counts = chain.counts.get(&layer.name)?;
                Some(Chunks {
                    layer: layer.name.clone(),
                    fetched: counts.fetched.load(Ordering::Relaxed),
                    found: counts.found.load(Ordering::Relaxed),
                    pool_bytes: counts.pool_bytes.load(Ordering::Relaxed),
                })
            })
            .collect()
    }

    pub fn log_chunks(&self) {
        self.chunk_lines(false);
    }

    pub(super) fn chunk_lines(&self, changed_only: bool) {
        let chain = self.chain();
        for layer in chain.top_down() {
            let Some(counts) = chain.counts.get(&layer.name) else {
                continue;
            };
            let seen =
                counts.fetched.load(Ordering::Relaxed) + counts.found.load(Ordering::Relaxed);
            if seen == 0 || (changed_only && counts.logged.swap(seen, Ordering::Relaxed) == seen) {
                continue;
            }
            counts.logged.store(seen, Ordering::Relaxed);
            tracing::info!("{}", counts.line(&self.volume, &layer.name));
        }
    }

    pub fn layers(&self) -> Vec<String> {
        let chain = self.chain();
        chain
            .frozen
            .iter()
            .chain(chain.live.iter())
            .map(|layer| layer.name.to_string())
            .collect()
    }
}
