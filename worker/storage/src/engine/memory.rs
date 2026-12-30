use std::collections::BTreeMap;
use std::fs;
use std::mem::DropGuard;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use virtax_host_module::Pages;

use super::cluster::{AnyLayer, Asking, MemoryLayerName, PoolName, Segment, Told};
use super::engine::{Engine, InUse};
use super::format::{
    BLOCK, BLOCK_U64, FormatError, MemoryHeader, MemoryIndex, PIECE, Saving, SavingPlace,
    SegmentKind, data_crc, tag,
};
use super::pin::Said;
use super::place::{PoolPlace, Stream, flush_all};
use super::pool::{FilePool, PoolIo};
use super::store::escaped;
use super::{EngineError, PageSink, PageSource};

const IN_FLIGHT: usize = 16;
const BRING_IN_FLIGHT: u64 = 1024;
/// Writers handing a brought layer in to the host module: the module lays
/// each write's pages in one pass, and its rate grows up to eight of them.
const BRING_WRITERS: usize = 8;

/// Time summed into a counter many threads add to.
#[derive(Default)]
struct Spent(AtomicU64);

impl Spent {
    fn since(&self, at: Instant) {
        let nanos = u64::try_from(at.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.0.fetch_add(nanos, Ordering::Relaxed);
    }

    /// The time summed, shared out over `ways` threads that ran side by side.
    fn ms(&self, ways: usize) -> u64 {
        self.0.load(Ordering::Relaxed) / 1_000_000 / ways.max(1) as u64
    }
}

fn ms(spent: Duration) -> u64 {
    u64::try_from(spent.as_millis()).unwrap_or(u64::MAX)
}

struct Gathering {
    data: Vec<u8>,
    missing: usize,
    failed: bool,
}
const FLUSH_EVERY: u64 = 64 << 20;
const SAVING_EVERY: std::time::Duration = std::time::Duration::from_secs(1);

/// One save of a layer of memory, whose answer every order to save the same
/// layer meanwhile gets.
#[derive(Default)]
pub struct OneSave {
    answer: Mutex<Option<Result<(), String>>>,
    answered: Condvar,
}

impl OneSave {
    fn answer(&self, answer: Result<(), String>) {
        let mut held = self.answer.lock().unwrap_or_else(PoisonError::into_inner);
        held.get_or_insert(answer);
        drop(held);
        self.answered.notify_all();
    }

    fn wait(&self) -> Result<(), String> {
        let mut held = self.answer.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if let Some(answer) = held.as_ref() {
                return answer.clone();
            }
            held = self
                .answered
                .wait(held)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }
}

/// What the pool holds of a layer of memory.
enum InThePool {
    Nothing(Vec<PoolPlace>),
    Whole(Vec<PoolPlace>),
    Begun(BTreeMap<u32, PoolPlace>, Vec<PoolPlace>),
}
const MAX_INDEX: u64 = 1 << 30;

struct Runs {
    pages: Vec<Pages>,
    starts: Vec<u64>,
    total: u64,
}

impl Runs {
    /// The runs of `pages` one after another: none where they add up to
    /// more than a count of bytes can be.
    fn new(pages: Vec<Pages>) -> Option<Self> {
        let mut starts = Vec::with_capacity(pages.len());
        let mut total = 0u64;
        for run in &pages {
            starts.push(total);
            total = total.checked_add(run.size.0)?;
        }
        Some(Self {
            pages,
            starts,
            total,
        })
    }

    fn parts(&self, from: u64, len: u64) -> Vec<(u64, usize, usize)> {
        let mut parts = Vec::new();
        let end = from + len;
        let first = self
            .starts
            .partition_point(|start| *start <= from)
            .saturating_sub(1);
        for index in first..self.pages.len() {
            let start = self.starts[index];
            if start >= end {
                break;
            }
            let run_end = start + self.pages[index].size.0;
            let lo = from.max(start);
            let hi = end.min(run_end);
            if lo < hi {
                parts.push((
                    self.pages[index].from.0 + (lo - start),
                    (lo - from) as usize,
                    (hi - lo) as usize,
                ));
            }
        }
        parts
    }

    fn piece_len(&self, piece: u64) -> u64 {
        PIECE.min(self.total - piece * PIECE)
    }
}

fn check_pages(layer: &MemoryLayerName, pages: &[Pages]) -> Result<(), EngineError> {
    let mut sorted: Vec<&Pages> = pages.iter().collect();
    sorted.sort_by_key(|run| run.from.0);
    let mut end = 0;
    for run in sorted {
        if !run.from.0.is_multiple_of(BLOCK_U64)
            || !run.size.0.is_multiple_of(BLOCK_U64)
            || run.size.0 == 0
            || run.from.0 < end
        {
            return Err(EngineError::Invalid(format!(
                "layer of memory {layer} gives pages that are not whole, apart and in place: {} bytes at {}",
                run.size.0, run.from.0
            )));
        }
        end = run.from.0.checked_add(run.size.0).ok_or_else(|| {
            EngineError::Invalid(format!(
                "layer of memory {layer} gives pages that end past any place: {} bytes at {}",
                run.size.0, run.from.0
            ))
        })?;
    }
    Ok(())
}

impl Engine {
    fn saving_path(&self, layer: &MemoryLayerName) -> std::path::PathBuf {
        self.shared.memory_root.join(escaped(layer.as_str()))
    }

    fn working_on<'a>(
        &'a self,
        layer: &'a MemoryLayerName,
        work: InUse,
    ) -> Result<DropGuard<&'a MemoryLayerName, impl FnOnce(&'a MemoryLayerName) + 'a>, EngineError>
    {
        self.memory_work
            .lock()
            .map_err(|_| EngineError::Stopped)?
            .entry(layer.clone())
            .or_default()
            .push(work);
        Ok(DropGuard::new(layer, move |layer| {
            let mut works = self
                .memory_work
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(under_way) = works.get_mut(layer) {
                if let Some(at) = under_way.iter().position(|one| *one == work) {
                    under_way.remove(at);
                }
                if under_way.is_empty() {
                    works.remove(layer);
                }
            }
        }))
    }

    pub(super) fn forget_memory(
        &self,
        layer: &MemoryLayerName,
    ) -> Result<Option<InUse>, EngineError> {
        let work = self.memory_work.lock().map_err(|_| EngineError::Stopped)?;
        if let Some(by) = work.get(layer).and_then(|works| works.last()) {
            return Ok(Some(*by));
        }
        let saving = self.saving_path(layer);
        for path in [saving.with_extension("new"), saving] {
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(source) => {
                    return Err(EngineError::Io {
                        what: format!("removing {}", path.display()),
                        source,
                    });
                }
            }
        }
        Ok(None)
    }

    fn saving(&self, layer: &MemoryLayerName, sum: u32) -> Option<(u64, BTreeMap<u32, PoolPlace>)> {
        let record = fs::read(self.saving_path(layer)).ok()?;
        let saving = Saving::decode(&record).ok()?;
        if saving.tag != tag(layer.as_str()) || saving.pages != sum {
            return None;
        }
        let mut places = BTreeMap::new();
        for place in &saving.places {
            let segment = Segment {
                on: PoolName::from(place.pool.as_str()),
                at: place.at,
                usage: super::cluster::Use::Free,
            };
            let placed = self.shared.pools.place(&segment).ok()?;
            if places.insert(place.ordinal, placed).is_some() {
                return None;
            }
        }
        Some((saving.done, places))
    }

    fn save_saving(
        &self,
        layer: &MemoryLayerName,
        sum: u32,
        done: u64,
        places: &BTreeMap<u32, PoolPlace>,
    ) -> Result<(), EngineError> {
        let record = Saving {
            tag: tag(layer.as_str()),
            pages: sum,
            done,
            places: places
                .iter()
                .map(|(ordinal, place)| SavingPlace {
                    ordinal: *ordinal,
                    pool: place.name.to_string(),
                    at: place.at,
                })
                .collect(),
        };
        let path = self.saving_path(layer);
        let temporary = path.with_extension("new");
        fs::write(&temporary, record.encode())
            .and_then(|()| fs::rename(&temporary, &path))
            .map_err(|source| EngineError::Io {
                what: format!("recording how far layer of memory {layer} is saved"),
                source,
            })
    }

    /// Saves `layer` into the pool once: a layer that is whole there already
    /// is not written again, and orders to save a layer that is being saved
    /// get that save's answer.
    pub fn save_memory(
        &self,
        layer: &MemoryLayerName,
        source: &dyn PageSource,
    ) -> Result<(), EngineError> {
        let (one, first) = {
            let mut saves = self.saves.lock().map_err(|_| EngineError::Stopped)?;
            match saves.get(layer) {
                Some(one) => (Arc::clone(one), false),
                None => {
                    let one = Arc::new(OneSave::default());
                    saves.insert(layer.clone(), Arc::clone(&one));
                    (one, true)
                }
            }
        };
        if !first {
            tracing::info!(%layer, "a layer of memory is being saved already; this order gets that save's answer");
            return one.wait().map_err(EngineError::Invalid);
        }
        let _answered = DropGuard::new((), |()| {
            self.saves
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(layer);
            one.answer(Err(format!("the save of {layer} stopped")));
        });
        let saved = self.save_memory_alone(layer, source);
        one.answer(saved.as_ref().map(|_| ()).map_err(ToString::to_string));
        saved
    }

    fn save_memory_alone(
        &self,
        layer: &MemoryLayerName,
        source: &dyn PageSource,
    ) -> Result<(), EngineError> {
        let _saving = self.working_on(layer, InUse::Saved)?;
        let begun = match self.in_the_pool(layer)? {
            InThePool::Whole(strays) => {
                tracing::info!(%layer, "a layer of memory is whole in the pool already; it is not saved again");
                let any = AnyLayer::Memory(layer.clone());
                self.give_back_unused(&any, &strays);
                self.shared.kept_gone_before(&any, "whole")?;
                self.shared.tell(Told::Whole {
                    layer: any,
                    of: None,
                });
                return Ok(());
            }
            InThePool::Begun(places, strays) => (places, strays),
            InThePool::Nothing(strays) => (BTreeMap::new(), strays),
        };
        let (mut begun, mut strays) = begun;
        let mut tries = 0;
        loop {
            match self.save_memory_once(layer, source, &mut begun, &mut strays) {
                Err(EngineError::Pool(failure)) if tries < 3 => {
                    tracing::warn!(%layer, %failure, "saving a layer of memory failed; carrying on from what is safe");
                    tries += 1;
                }
                saved => return saved,
            }
        }
    }

    fn in_the_pool(&self, layer: &MemoryLayerName) -> Result<InThePool, EngineError> {
        let segments = match self.shared.cluster.layer_to_write(layer) {
            Ok(segments) => segments,
            Err(Asking::No(_)) => return Ok(InThePool::Nothing(Vec::new())),
            Err(Asking::Unanswered(why)) => return Err(EngineError::Unanswered(why)),
        };
        let found = self
            .shared
            .find(&AnyLayer::Memory(layer.clone()), &segments)?;
        let strays = found.stray_places(&self.shared.pools)?;
        if !strays.is_empty() {
            tracing::warn!(%layer, places = ?strays, "places granted to the layer of memory hold no header of it; it writes them as its own");
        }
        let places = found.memory;
        if places.is_empty() {
            return Ok(InThePool::Nothing(strays));
        }
        Ok(match self.whole_index(layer, &places) {
            Ok(_) => InThePool::Whole(strays),
            Err(EngineError::NotWhole(_)) => InThePool::Begun(places, strays),
            Err(error) => return Err(error),
        })
    }

    /// The index of `layer` in the pool, once it and every segment its data
    /// lies in are there.
    fn whole_index(
        &self,
        layer: &MemoryLayerName,
        places: &BTreeMap<u32, PoolPlace>,
    ) -> Result<(MemoryHeader, MemoryIndex), EngineError> {
        let any = AnyLayer::Memory(layer.clone());
        let layout = Stream {
            segment: self.shared.segment,
        };
        let not_whole = || EngineError::NotWhole(any.clone());
        if !places.contains_key(&0) {
            return Err(not_whole());
        }
        let mut head = vec![0; BLOCK];
        layout.read(places, 0, &mut head)?;
        let header = MemoryIndex::decode_header(&head).map_err(|_| not_whole())?;
        if header.tag != tag(layer.as_str()) {
            return Err(not_whole());
        }
        let damaged = |why: String| EngineError::Corrupt(any.clone(), why);
        let body_len = header
            .index_bytes()
            .filter(|index| {
                header.data_at <= MAX_INDEX
                    && index
                        .checked_add(BLOCK_U64)
                        .is_some_and(|end| end <= header.data_at)
            })
            .and_then(|_| usize::try_from(header.data_at - BLOCK_U64).ok())
            .ok_or_else(|| {
                damaged(format!(
                    "its index claims {} runs and {} bytes, ending at {}, which no index holds",
                    header.runs, header.data_bytes, header.data_at
                ))
            })?;
        let mut body = vec![0; body_len];
        layout
            .read(places, BLOCK_U64, &mut body)
            .map_err(|_| not_whole())?;
        let index = MemoryIndex::decode(&header, &body).map_err(|error| match error {
            FormatError::Invalid(why) => damaged(format!("its index: {why}")),
            _ => not_whole(),
        })?;
        check_pages(layer, &index.pages).map_err(|error| damaged(error.to_string()))?;
        let total = Runs::new(index.pages.clone())
            .ok_or_else(|| damaged("its index's runs add up to more than any memory".to_owned()))?
            .total;
        let end = header
            .data_at
            .checked_add(total)
            .ok_or_else(|| damaged("its index's runs end past any stream".to_owned()))?;
        if end > layout.held(places) {
            return Err(not_whole());
        }
        if total > 0 {
            let last = u32::try_from((end - 1) / layout.room()).map_err(|_| not_whole())?;
            if (0..=last).any(|ordinal| !places.contains_key(&ordinal)) {
                return Err(not_whole());
            }
        }
        Ok((header, index))
    }

    /// One try of a save. Whatever way it ends, every write it issued has
    /// answered first: the layer's places are given back only after it (by
    /// the cluster once this storage server no longer tells the layer kept,
    /// or by the worker for a point no one finishes), and nothing of the try
    /// reaches the pool then.
    fn save_memory_once(
        &self,
        layer: &MemoryLayerName,
        source: &dyn PageSource,
        begun: &mut BTreeMap<u32, PoolPlace>,
        strays: &mut Vec<PoolPlace>,
    ) -> Result<(), EngineError> {
        let started = Instant::now();
        let pages = source.pages();
        check_pages(layer, &pages)?;
        let sum = Saving::pages_sum(&pages);
        let too_much = || {
            EngineError::Invalid(format!(
                "layer of memory {layer} gives pages that add up to more than any memory"
            ))
        };
        let runs = Runs::new(pages).ok_or_else(too_much)?;
        let data_at = MemoryIndex::data_at(&runs.pages)
            .filter(|data_at| data_at.checked_add(runs.total).is_some())
            .ok_or_else(too_much)?;
        let layout = Stream {
            segment: self.shared.segment,
        };
        let any = AnyLayer::Memory(layer.clone());
        // A save carried on from its record goes on only in places the
        // cluster holds for the layer, each at the ordinal the record says:
        // otherwise it is saved again from the start in those it holds.
        let resumed = self.saving(layer, sum).and_then(|(done, recorded)| {
            let held = recorded.iter().all(|(ordinal, place)| {
                begun
                    .get(ordinal)
                    .is_some_and(|held| held.name == place.name && held.at == place.at)
            });
            if !held {
                tracing::warn!(%layer, "the record of how far a layer of memory was saved names places the cluster does not hold for it: it is saved again from the start");
            }
            held.then_some((done, begun.clone()))
        });
        let knows_all = resumed.is_none() && begun.is_empty();
        let (mut done, mut places) = resumed.unwrap_or_else(|| (0, begun.clone()));
        done = done.min(runs.total) / PIECE * PIECE;
        for ordinal in 0..layout.segments_for(data_at + runs.total) {
            if let std::collections::btree_map::Entry::Vacant(vacant) = places.entry(ordinal) {
                let place = match strays.pop() {
                    Some(stray) => {
                        match self.shared.pools.retake(
                            stray.clone(),
                            SegmentKind::Memory,
                            ordinal,
                            &any,
                        ) {
                            Ok(place) => place,
                            Err(error) => {
                                strays.push(stray);
                                return Err(error);
                            }
                        }
                    }
                    None => {
                        let segment = self.shared.segment_written_once(any.clone())?;
                        let granted = self.shared.pools.place(&segment)?;
                        match self
                            .shared
                            .take(segment, SegmentKind::Memory, ordinal, &any)
                        {
                            Ok(place) => place,
                            Err(error) => {
                                strays.push(granted);
                                return Err(error);
                            }
                        }
                    }
                };
                // Held for the layer from now on: a try after this one,
                // once a write failed, goes on in it from the record.
                begun.insert(ordinal, place.clone());
                vacant.insert(place);
                self.save_saving(layer, sum, done, &places)?;
            }
        }
        // Should this save fail from here on, what it wrote and did not make
        // safe is let go of in its places: a later flush never puts it in a
        // place the cluster may give another layer meanwhile.
        let mut unflushed = Unflushed {
            places: places.values().cloned().collect(),
            segment: self.shared.segment,
            armed: true,
        };
        let pieces = runs.total.div_ceil(PIECE);
        let mut crcs = vec![0u32; pieces as usize];
        let resumed = done / PIECE;
        let pieces_held = &self.shared.pieces;
        let stopped = || self.shared.is_stopped();
        if resumed > 0 {
            let mut buffer = pieces_held
                .take(PIECE as usize, &stopped)
                .ok_or(EngineError::Stopped)?;
            let mut summed = Ok(());
            for piece in 0..resumed {
                let len = runs.piece_len(piece) as usize;
                summed = layout.read(&places, data_at + piece * PIECE, &mut buffer[..len]);
                if summed.is_err() {
                    break;
                }
                crcs[piece as usize] = data_crc(&buffer[..len]);
            }
            pieces_held.give(buffer);
            summed?;
        }
        // As much in flight, and between flushes, as the pools the layer is
        // written to want: a pool far away (a bucket) wants more than a disk.
        let wanted = places
            .values()
            .map(|place| place.pool.writes_in_flight())
            .min()
            .unwrap_or(IN_FLIGHT as u64 * PIECE);
        let in_flight_most = usize::try_from(wanted / PIECE)
            .unwrap_or(usize::MAX)
            .max(IN_FLIGHT);
        let flush_every = wanted.max(FLUSH_EVERY);
        let (sender, receiver) = mpsc::channel();
        let mut in_flight = 0usize;
        let mut since_flush = 0u64;
        let (mut module, mut pool, mut buffers) = (Duration::ZERO, Duration::ZERO, Duration::ZERO);
        let mut mark = self.shared.pools.mark();
        let saving = |saved: u64| Told::Saving {
            layer: layer.clone(),
            saved: saved.min(runs.total),
            of: runs.total,
        };
        self.shared.tell(saving(resumed * PIECE));
        let mut told_at = Instant::now();
        // Every write issued is answered before the try returns, whatever
        // way it ends: nothing of it is on its way once it has.
        let mut written = || -> Result<(), EngineError> {
            for piece in resumed..pieces {
                let len = runs.piece_len(piece);
                let waited = Instant::now();
                let mut data = pieces_held
                    .take(len as usize, &stopped)
                    .ok_or(EngineError::Stopped)?;
                buffers += waited.elapsed();
                let reading = Instant::now();
                let read = runs.parts(piece * PIECE, len).into_iter().try_for_each(
                    |(from, offset, part)| {
                        source
                            .read(from, &mut data[offset..offset + part])
                            .map_err(|source| EngineError::Io {
                                what: format!(
                                    "reading {part} bytes at {from} of layer of memory {layer}"
                                ),
                                source,
                            })
                    },
                );
                module += reading.elapsed();
                if let Err(error) = read {
                    pieces_held.give(data);
                    return Err(error);
                }
                crcs[piece as usize] = data_crc(&data);
                let data = bytes::Bytes::from(data);
                let mut offset = 0usize;
                let mut issued = Ok(());
                for (ordinal, within, span) in layout.spans(data_at + piece * PIECE, len) {
                    let Some(place) = places.get(&ordinal) else {
                        issued = Err(EngineError::Invalid(format!(
                            "no segment {ordinal} for {any}"
                        )));
                        break;
                    };
                    let (sender, shared) = (sender.clone(), Arc::clone(&self.shared));
                    place.pool.write_bytes_then(
                        place.at + within,
                        data.slice(offset..offset + span as usize),
                        Box::new(move |written| {
                            let _ = sender.send(written);
                            shared.pieces.nudge();
                        }),
                    );
                    offset += span as usize;
                    in_flight += 1;
                }
                pieces_held.lend(data);
                issued?;
                let waited = Instant::now();
                while in_flight >= in_flight_most {
                    one_answer(&receiver, &mut in_flight)?;
                }
                pool += waited.elapsed();
                if told_at.elapsed() >= SAVING_EVERY {
                    told_at = Instant::now();
                    self.shared
                        .tell(saving((piece + 1).saturating_sub(in_flight as u64) * PIECE));
                }
                since_flush += len;
                if since_flush >= flush_every {
                    let waited = Instant::now();
                    while in_flight > 0 {
                        one_answer(&receiver, &mut in_flight)?;
                    }
                    flush_all(&places.values().collect::<Vec<_>>(), mark)?;
                    pool += waited.elapsed();
                    mark = self.shared.pools.mark();
                    since_flush = 0;
                    self.save_saving(layer, sum, (piece + 1) * PIECE, &places)?;
                }
                if self.shared.is_stopped() {
                    return Err(EngineError::Stopped);
                }
            }
            let waited = Instant::now();
            while in_flight > 0 {
                one_answer(&receiver, &mut in_flight)?;
            }
            flush_all(&places.values().collect::<Vec<_>>(), mark)?;
            pool += waited.elapsed();
            Ok(())
        };
        if let Err(error) = written() {
            let _ = super::place::every_answer(&receiver, in_flight);
            return Err(error);
        }
        let mark = self.shared.pools.mark();
        let index = MemoryIndex {
            tag: tag(layer.as_str()),
            pages: runs.pages.clone(),
            crcs,
        };
        let encoded = index.encode().ok_or_else(|| {
            EngineError::Invalid(format!(
                "layer of memory {layer} gives pages that add up to more than any memory"
            ))
        })?;
        layout.write(&places, 0, &encoded, SegmentKind::Memory)?;
        flush_all(&places.values().collect::<Vec<_>>(), mark)?;
        unflushed.armed = false;
        if let Err(error) = fs::remove_file(self.saving_path(layer)) {
            tracing::warn!(%layer, %error, "the record of a saved layer of memory was not removed");
        }
        tracing::info!(
            %layer,
            bytes = runs.total,
            runs = runs.pages.len(),
            resumed_at = resumed * PIECE,
            took = ?started.elapsed(),
            module_read_ms = ms(module),
            pool_wait_ms = ms(pool),
            buffers_wait_ms = ms(buffers),
            "a layer of memory is whole in the pool"
        );
        let asked = match self.shared.cluster.layer_to_write(layer) {
            Ok(segments) => Some(segments),
            Err(error) => {
                tracing::warn!(%layer, %error, "the places held for a saved layer of memory are not known again: only those its save did not use are given back");
                None
            }
        };
        self.give_back_unwritten(&any, asked, &places, &std::mem::take(strays));
        let of = knows_all.then(|| {
            places
                .values()
                .map(|place| (place.name.clone(), place.at))
                .collect()
        });
        self.shared.kept_gone_before(&any, "whole")?;
        self.shared.tell(Told::Whole { layer: any, of });
        Ok(())
    }

    pub fn bring_memory(
        &self,
        layer: &MemoryLayerName,
        sink: &dyn PageSink,
    ) -> Result<(), EngineError> {
        let _bringing = self.working_on(layer, InUse::Brought)?;
        let started = Instant::now();
        if let Some((places, (header, index))) = self.local_memory(layer) {
            match self.bring_from(
                layer,
                sink,
                &places,
                header,
                index,
                "this worker's disk",
                started,
            ) {
                Ok(()) => return Ok(()),
                // What the copy reads wrong, the pool may read right: a wake
                // the pool can serve never fails for the copy. What the
                // module refuses (an Io) it would refuse from the pool too.
                Err(
                    error @ (EngineError::Corrupt(..)
                    | EngineError::Pool(_)
                    | EngineError::NotWhole(_)),
                ) => {
                    tracing::warn!(%layer, %error, "a pinned layer of memory's copy here does not read right: it is let go of and fetched again, and the layer is brought from the pool");
                    self.copy_failed(layer);
                }
                Err(error) => return Err(error),
            }
        }
        let any = AnyLayer::Memory(layer.clone());
        let segments = self.shared.cluster.layer(layer)?;
        let places = self.shared.find(&any, &segments)?.memory;
        let (header, index) = self.whole_index(layer, &places)?;
        self.bring_from(layer, sink, &places, header, index, "the pool", started)
    }

    /// Brings `layer`, read from `places` with its `header` and `index`, into
    /// `sink`: from the pool, or from the copy a pin keeps here.
    #[allow(clippy::too_many_arguments)]
    fn bring_from(
        &self,
        layer: &MemoryLayerName,
        sink: &dyn PageSink,
        places: &BTreeMap<u32, PoolPlace>,
        header: MemoryHeader,
        index: MemoryIndex,
        from: &str,
        started: Instant,
    ) -> Result<(), EngineError> {
        let any = AnyLayer::Memory(layer.clone());
        let layout = Stream {
            segment: self.shared.segment,
        };
        let runs = Runs::new(index.pages).ok_or_else(|| {
            EngineError::Corrupt(
                any.clone(),
                "its index's runs add up to more than any memory".to_owned(),
            )
        })?;
        let pieces = runs.total.div_ceil(PIECE);
        let crcs = &index.crcs;
        let runs = &runs;
        let any = &any;
        let shared = &self.shared;
        let stopped = || shared.is_stopped();
        let (arrived, pending) = mpsc::channel::<(u64, Result<Vec<u8>, EngineError>)>();
        let pending = Mutex::new(pending);
        let (done, finished) = mpsc::channel::<Result<(), EngineError>>();
        let (pool, module, buffers) = (Spent::default(), Spent::default(), Spent::default());
        let (pool, module, buffers) = (&pool, &module, &buffers);
        // Set by the first write that fails: the other writers write
        // nothing more, and the bring fails as soon as what was issued is in.
        let given_up = std::sync::atomic::AtomicBool::new(false);
        let given_up = &given_up;
        let failure = thread::scope(|scope| {
            for _ in 0..BRING_WRITERS {
                let done = done.clone();
                let pending = &pending;
                scope.spawn(move || {
                    loop {
                        let waited = Instant::now();
                        let next = pending
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .recv();
                        pool.since(waited);
                        let Ok((piece, outcome)) = next else {
                            return;
                        };
                        let handing = Instant::now();
                        let written = outcome.and_then(|data| {
                            if given_up.load(std::sync::atomic::Ordering::Acquire) {
                                shared.pieces.give(data);
                                return Ok(());
                            }
                            let handed = if data_crc(&data) == crcs[piece as usize] {
                                runs.parts(piece * PIECE, data.len() as u64)
                                    .into_iter()
                                    .try_for_each(|(from, offset, part)| {
                                        sink.write(from, &data[offset..offset + part]).map_err(
                                            |source| EngineError::Io {
                                                what: format!(
                                                    "handing in {part} bytes at {from} of {any}"
                                                ),
                                                source,
                                            },
                                        )
                                    })
                            } else {
                                Err(EngineError::Corrupt(
                                    any.clone(),
                                    format!("its piece {piece} does not match its checksum"),
                                ))
                            };
                            shared.pieces.give(data);
                            handed
                        });
                        module.since(handing);
                        if written.is_err() {
                            given_up.store(true, std::sync::atomic::Ordering::Release);
                        }
                        if done.send(written).is_err() {
                            return;
                        }
                    }
                });
            }
            drop(done);
            let mut issued = 0u64;
            let mut landed = 0u64;
            let mut failure = None;
            loop {
                while failure.is_none() && issued < pieces && issued - landed < BRING_IN_FLIGHT {
                    let piece = issued;
                    let len = runs.piece_len(piece);
                    let spans = layout.spans(header.data_at + piece * PIECE, len);
                    if let [(ordinal, within, span)] = spans[..]
                        && let Some(place) = places.get(&ordinal)
                    {
                        let waited = Instant::now();
                        let taken = shared.pieces.take(span as usize, &stopped);
                        buffers.since(waited);
                        let Some(into) = taken else {
                            failure = Some(EngineError::Stopped);
                            break;
                        };
                        let (arrived, shared) = (arrived.clone(), Arc::clone(shared));
                        place.pool.read_into_then(
                            place.at + within,
                            into,
                            Box::new(move |read| {
                                if read.is_err() {
                                    shared.pieces.lost();
                                }
                                let _ = arrived.send((piece, read.map_err(EngineError::from)));
                            }),
                        );
                        issued += 1;
                        continue;
                    }
                    let waited = Instant::now();
                    let taken = shared.pieces.take(len as usize, &stopped);
                    buffers.since(waited);
                    let Some(whole) = taken else {
                        failure = Some(EngineError::Stopped);
                        break;
                    };
                    let gathering = Arc::new(Mutex::new(Gathering {
                        data: whole,
                        missing: spans.len(),
                        failed: false,
                    }));
                    let mut offset = 0usize;
                    for (ordinal, within, span) in spans {
                        let place = places.get(&ordinal).cloned();
                        let arrived = arrived.clone();
                        let gathering = Arc::clone(&gathering);
                        let at = offset;
                        let fail = |gathering: &Mutex<Gathering>, error: EngineError| {
                            let mut held = gathering.lock().unwrap_or_else(PoisonError::into_inner);
                            if held.failed {
                                return;
                            }
                            held.failed = true;
                            shared.pieces.give(std::mem::take(&mut held.data));
                            drop(held);
                            let _ = arrived.send((piece, Err(error)));
                        };
                        let Some(place) = place else {
                            fail(&gathering, EngineError::NotWhole(any.clone()));
                            continue;
                        };
                        let Some(into) = shared.pieces.take(span as usize, &stopped) else {
                            fail(&gathering, EngineError::Stopped);
                            continue;
                        };
                        let shared = Arc::clone(shared);
                        place.pool.read_into_then(
                            place.at + within,
                            into,
                            Box::new(move |read| {
                                let mut held =
                                    gathering.lock().unwrap_or_else(PoisonError::into_inner);
                                let outcome = match read {
                                    Ok(data) if held.failed => {
                                        shared.pieces.give(data);
                                        return;
                                    }
                                    Ok(data) => {
                                        held.data[at..at + data.len()].copy_from_slice(&data);
                                        shared.pieces.give(data);
                                        held.missing -= 1;
                                        if held.missing > 0 {
                                            return;
                                        }
                                        Ok(std::mem::take(&mut held.data))
                                    }
                                    Err(_) if held.failed => {
                                        shared.pieces.lost();
                                        return;
                                    }
                                    Err(failure) => {
                                        shared.pieces.lost();
                                        held.failed = true;
                                        shared.pieces.give(std::mem::take(&mut held.data));
                                        Err(failure.into())
                                    }
                                };
                                drop(held);
                                let _ = arrived.send((piece, outcome));
                            }),
                        );
                        offset += span as usize;
                    }
                    issued += 1;
                }
                if landed == issued {
                    break;
                }
                match finished.recv() {
                    Ok(Ok(())) => landed += 1,
                    Ok(Err(error)) => {
                        landed += 1;
                        failure.get_or_insert(error);
                    }
                    Err(_) => {
                        failure.get_or_insert(EngineError::Stopped);
                        break;
                    }
                }
            }
            drop(arrived);
            failure
        });
        if let Some(failure) = failure {
            return Err(failure);
        }
        let finishing = Instant::now();
        sink.finish().map_err(|source| EngineError::Io {
            what: format!("finishing layer of memory {layer}"),
            source,
        })?;
        tracing::info!(
            %layer,
            bytes = runs.total,
            took = ?started.elapsed(),
            pool_wait_ms = pool.ms(BRING_WRITERS),
            module_write_ms = module.ms(BRING_WRITERS),
            buffers_wait_ms = buffers.ms(1),
            finish_ms = ms(finishing.elapsed()),
            from,
            "a layer of memory was brought"
        );
        Ok(())
    }
}

/// How much of a pinned layer of memory is read from the pool at once.
const COPIED_AT_ONCE: u64 = 16 << 20;

impl Engine {
    pub(super) fn pinned_memory_file(&self, layer: &MemoryLayerName) -> std::path::PathBuf {
        self.pinned_memory_dir().join(escaped(layer.as_str()))
    }

    /// The copy of pinned `layer` read wrong: it is let go of, and the pin
    /// fetches it again.
    fn copy_failed(&self, layer: &MemoryLayerName) {
        self.unpin_memory(layer);
        self.pins.again(&AnyLayer::Memory(layer.clone()));
    }

    /// The copy a pin keeps on this worker of `layer`, when it is pinned and
    /// the copy is whole: its places, each segment of the pool whole in the
    /// copy at its ordinal's place, and its index. A copy is only ever there whole: it is written
    /// aside and renamed into place.
    fn local_memory(
        &self,
        layer: &MemoryLayerName,
    ) -> Option<(BTreeMap<u32, PoolPlace>, (MemoryHeader, MemoryIndex))> {
        if !self.pins.holds(&AnyLayer::Memory(layer.clone())) {
            return None;
        }
        // Opened as it is, for reading only: a copy removed meanwhile is not
        // made again, empty, in its place.
        let opened = FilePool::open_to_read(&self.pinned_memory_file(layer), 512).ok()?;
        let len = opened.size();
        let pool: Arc<dyn PoolIo> = Arc::new(opened);
        let name = PoolName::from("pinned");
        let segment = self.shared.segment;
        let places: BTreeMap<u32, PoolPlace> = (0..len.div_ceil(segment))
            .filter_map(|ordinal| {
                Some((
                    u32::try_from(ordinal).ok()?,
                    PoolPlace::local(Arc::clone(&pool), name.clone(), ordinal * segment),
                ))
            })
            .collect();
        match self.whole_index(layer, &places) {
            Ok(index) => Some((places, index)),
            Err(error) => {
                tracing::warn!(%layer, %error, "a pinned layer of memory's copy here does not read whole: it is read from the pool");
                None
            }
        }
    }

    /// Whether pinned `layer` is whole on this worker.
    pub(super) fn pinned_memory_here(&self, layer: &MemoryLayerName) -> bool {
        self.local_memory(layer).is_some()
    }

    /// Brings pinned `layer` from the pool to this worker's disk, unless the
    /// disk is tight; answers how far it is.
    pub(super) fn bring_pinned_memory(&self, layer: &MemoryLayerName) -> Said {
        if self.pinned_memory_here(layer) {
            return Said::WHOLE;
        }
        match self.copy_pinned_memory(layer) {
            Ok(said) => said,
            Err(error) => {
                tracing::info!(%layer, %error, "a pinned layer of memory did not come");
                Said::COMING
            }
        }
    }

    fn copy_pinned_memory(&self, layer: &MemoryLayerName) -> Result<Said, EngineError> {
        let any = AnyLayer::Memory(layer.clone());
        let segments = self.shared.cluster.layer(layer)?;
        let places = self.shared.find(&any, &segments)?.memory;
        self.whole_index(layer, &places)?;
        let segment = self.shared.segment;
        let len = places
            .keys()
            .next_back()
            .map_or(0, |last| (u64::from(*last) + 1) * segment);
        if !self.room_for(COPIED_AT_ONCE.min(len)) {
            return Ok(Said {
                whole: false,
                lacks: len,
            });
        }
        let file = self.pinned_memory_file(layer);
        let io = |what: &str| {
            let what = format!("{what} the pinned copy of {any} at {}", file.display());
            move |source| EngineError::Io { what, source }
        };
        let directory = file.parent().unwrap_or(&file).to_owned();
        std::fs::create_dir_all(&directory).map_err(io("making the directory of"))?;
        let making = directory.join(format!(".{}.making", escaped(layer.as_str())));
        let copied = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&making)
            .map_err(io("starting"))?;
        let written = (|| {
            let mut buffer = Vec::new();
            for (ordinal, place) in &places {
                let mut within = 0;
                while within < segment {
                    let step = COPIED_AT_ONCE.min(segment - within);
                    if self.shared.is_stopped() || !self.pins.holds(&any) || !self.room_for(step) {
                        return Ok(false);
                    }
                    buffer.resize(usize::try_from(step).unwrap_or(0), 0);
                    virtax_pool::in_background(|| place.pool.read(place.at + within, &mut buffer))?;
                    std::os::unix::fs::FileExt::write_all_at(
                        &copied,
                        &buffer,
                        u64::from(*ordinal) * segment + within,
                    )
                    .map_err(io("writing"))?;
                    within += step;
                }
            }
            copied.set_len(len).map_err(io("sizing"))?;
            copied.sync_all().map_err(io("syncing"))?;
            std::fs::rename(&making, &file).map_err(io("putting in place"))?;
            crate::durable::synced(&file);
            Ok::<bool, EngineError>(true)
        })();
        if !matches!(written, Ok(true)) {
            let _ = std::fs::remove_file(&making);
        }
        if !written? {
            return Ok(Said::COMING);
        }
        if !self.pins.holds(&any) {
            self.unpin_memory(layer);
            return Ok(Said::COMING);
        }
        if !self.pinned_memory_here(layer) {
            self.unpin_memory(layer);
            return Ok(Said::COMING);
        }
        tracing::info!(%layer, bytes = len, "a pinned layer of memory is whole on this worker");
        Ok(Said::WHOLE)
    }

    /// Lets go of the copy a pin kept here of `layer`. A bring reading it
    /// goes on: its file is gone only once the bring closes it.
    pub(super) fn unpin_memory(&self, layer: &MemoryLayerName) {
        let file = self.pinned_memory_file(layer);
        match std::fs::remove_file(&file) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(%layer, file = %file.display(), %error, "an unpinned layer of memory's copy was not removed")
            }
        }
    }
}

/// Takes the answer of one write of a save on its way: counted as answered
/// before its failure is said, so that what is left to drain is right.
fn one_answer(
    receiver: &mpsc::Receiver<Result<(), super::pool::PoolFailure>>,
    in_flight: &mut usize,
) -> Result<(), EngineError> {
    let answer = receiver.recv();
    *in_flight -= 1;
    match answer {
        Ok(answered) => answered.map_err(EngineError::from),
        Err(_) => {
            *in_flight = 0;
            Err(EngineError::Stopped)
        }
    }
}

/// The places of a save on its way: armed, when dropped, each lets go of
/// the writes into it that are not safe yet (a save that failed there).
struct Unflushed {
    places: Vec<PoolPlace>,
    segment: u64,
    armed: bool,
}

impl Drop for Unflushed {
    fn drop(&mut self) {
        if self.armed {
            for place in &self.places {
                place.pool.let_go_unwritten(place.at, self.segment);
            }
        }
    }
}

#[cfg(test)]
#[path = "memory/work_counted_tests.rs"]
mod work_counted_tests;
