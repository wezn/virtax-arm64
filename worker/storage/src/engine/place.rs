use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};

use super::EngineError;
use super::cluster::{AnyLayer, NodeName, PoolName, Segment, Use};
use super::format::{BLOCK, BLOCK_U64, PIECE, SegmentHeader, SegmentKind, tag};
use super::pool::{LetGo, PoolFailure, PoolIo};

#[derive(Clone)]
pub struct PoolPlace {
    pub pool: Arc<dyn PoolIo>,
    pub name: PoolName,
    pub at: u64,
    losses: Arc<AtomicU64>,
}

impl PoolPlace {
    /// A place in `pool`, a copy on this worker of what the cluster's pool
    /// holds, named `name`.
    pub(super) fn local(pool: Arc<dyn PoolIo>, name: PoolName, at: u64) -> Self {
        Self {
            pool,
            name,
            at,
            losses: Arc::default(),
        }
    }
}

impl std::fmt::Debug for PoolPlace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}@{}", self.name, self.at)
    }
}

pub struct Pools {
    pub node: NodeName,
    pub segment: u64,
    pools: HashMap<PoolName, Arc<dyn PoolIo>>,
    losses: Arc<AtomicU64>,
    read_again_at: HashMap<PoolName, AtomicU64>,
}

impl Found {
    /// Refuses a layer with two places for one of its checkpoint segments,
    /// naming both: a reader that is not the layer's writer never settles
    /// it, nor gives a place back (its writer may be writing there).
    pub fn refuse_checkpoint_twice(&self, layer: &AnyLayer) -> Result<(), EngineError> {
        let Some((ordinal, twice)) = self.checkpoint_twice.first() else {
            return Ok(());
        };
        let first = self.checkpoint.get(ordinal);
        Err(EngineError::Corrupt(
            layer.clone(),
            format!(
                "two segments are its Checkpoint segment {ordinal}: {} and {} at {}",
                first.map_or_else(String::new, |place| format!(
                    "{} at {}",
                    place.name, place.at
                )),
                twice.name,
                twice.at
            ),
        ))
    }

    /// The places sealed for the layer that hold another layer: said once,
    /// and known from then on as they are, not read at every follow.
    pub fn overwritten_places(&self) -> impl Iterator<Item = (PoolName, u64)> + '_ {
        self.overwritten
            .iter()
            .map(|(name, at, _)| (name.clone(), *at))
    }

    /// The places of [`Found::strays`], to be written as the layer's own.
    pub fn stray_places(&self, pools: &Pools) -> Result<Vec<PoolPlace>, EngineError> {
        self.strays
            .iter()
            .map(|(on, at)| {
                pools.place(&Segment {
                    on: on.clone(),
                    at: *at,
                    usage: Use::Free,
                })
            })
            .collect()
    }

    /// Refuses the layer when a place sealed for it holds another layer.
    pub fn refuse_overwritten(&self, layer: &AnyLayer) -> Result<(), EngineError> {
        match self.overwritten.first() {
            Some((on, at, other)) => Err(EngineError::Corrupt(
                layer.clone(),
                format!(
                    "its segment at {on}:{at}, sealed for it, holds layer {other}: the place in the pool was given twice ({} such segments)",
                    self.overwritten.len()
                ),
            )),
            None => Ok(()),
        }
    }
}

#[derive(Debug, Default)]
pub struct Found {
    pub log: BTreeMap<u32, PoolPlace>,
    pub map: BTreeMap<u32, PoolPlace>,
    pub memory: BTreeMap<u32, PoolPlace>,
    pub state: BTreeMap<u32, PoolPlace>,
    pub checkpoint: BTreeMap<u32, PoolPlace>,
    /// The node that wrote each segment of the log, as its header says.
    pub log_writers: BTreeMap<u32, String>,
    /// The node that wrote each segment of the map, as its header says.
    pub map_writers: BTreeMap<u32, String>,
    /// Segments the cluster sealed for this layer that hold another layer:
    /// where, and which layer.
    pub overwritten: Vec<(PoolName, u64, String)>,
    /// Every place whose header was read as the layer's, of any kind: what a
    /// reader knows of the layer. One read as nothing (its header not
    /// written yet) or as another layer's is not among them, and is read
    /// again.
    pub read: std::collections::BTreeSet<(PoolName, u64)>,
    /// A second place (or more) whose header says it is a checkpoint segment
    /// of the layer already found in `checkpoint`, by its ordinal: what a
    /// released build's take-over could leave. Only the layer's writer
    /// settles it ([`Pools::find_writing`]); every other reader refuses it.
    pub checkpoint_twice: Vec<(u32, PoolPlace)>,
    /// Places the cluster has held by this worker for the layer that hold no
    /// header of it: a grant whose header was never written, which still
    /// carries a former owner's header or none. They are not the layer's.
    pub strays: Vec<(PoolName, u64)>,
    /// Of `strays`, those whose header read as never written after the
    /// pool's patience: a grant whose header was never made safe, or one the
    /// store hides. This worker's own copy tells which it is.
    pub unread: Vec<(PoolName, u64)>,
    pub held_here: usize,
    pub held_elsewhere: usize,
    pub sealed: usize,
}

impl Pools {
    pub fn new(
        node: NodeName,
        segment: u64,
        pools: HashMap<PoolName, Arc<dyn PoolIo>>,
    ) -> Result<Self, EngineError> {
        for (name, pool) in &pools {
            let block = u64::from(pool.block());
            if block == 0 || !BLOCK_U64.is_multiple_of(block) {
                return Err(EngineError::Invalid(format!(
                    "pool volume {name} has blocks of {block} bytes; the engine needs a size that divides 4096"
                )));
            }
        }
        let read_again_at = pools
            .keys()
            .map(|name| (name.clone(), AtomicU64::new(u64::MAX)))
            .collect();
        Ok(Self {
            read_again_at,
            node,
            segment,
            pools,
            losses: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Lets each pool of `segments` go of it, before it is told given back:
    /// a pool that cannot is said, and the segment is given back all the
    /// same, as what is left of it is written over when it is used again.
    /// Answers the segments of `segments` a pool could not let go of yet,
    /// a write of them still on its way: kept, to be given back later.
    /// The life `segment` has in its pool now (see [`PoolIo::life`]).
    pub fn life(&self, segment: &(PoolName, u64)) -> u64 {
        self.pools
            .get(&segment.0)
            .map_or(0, |pool| pool.life(segment.1))
    }

    /// Begins a new life of `segment` in its pool (see [`PoolIo::new_life`]).
    pub fn new_life(&self, segment: &(PoolName, u64)) {
        if let Some(pool) = self.pools.get(&segment.0) {
            pool.new_life(segment.1, self.segment);
        }
    }

    /// Lets the pool of `segment`, given back in `life`, go of it: whether
    /// it did (or could not, said as in [`Pools::give_back`]), could not yet,
    /// or the place has begun another life since (None: nothing of it is let
    /// go of, and nothing is to be told).
    pub fn give_back_in(&self, segment: &(PoolName, u64), life: u64) -> Option<LetGo> {
        let Some(pool) = self.pools.get(&segment.0) else {
            return Some(LetGo::Done);
        };
        match pool.give_back_in(segment.1, self.segment, life) {
            Ok(answer) => answer,
            Err(failure) => {
                tracing::warn!(pool = %segment.0, at = segment.1, %failure, "a segment given back is not let go of in its pool: what is left of it is written over when it is used again");
                Some(LetGo::Done)
            }
        }
    }

    pub fn give_back(&self, segments: &[(PoolName, u64)]) -> Vec<(PoolName, u64)> {
        let mut kept = Vec::new();
        for (name, at) in segments {
            let Some(pool) = self.pools.get(name) else {
                continue;
            };
            match pool.give_back(*at, self.segment) {
                Ok(super::pool::LetGo::Done) => {}
                Ok(super::pool::LetGo::NotYet) => kept.push((name.clone(), *at)),
                Err(failure) => {
                    tracing::warn!(pool = %name, at, %failure, "a segment given back is not let go of in its pool: what is left of it is written over when it is used again");
                }
            }
        }
        kept
    }

    /// Lets go of the bytes of `segments`, given back by this worker and
    /// read by no worker any more, in each pool that does
    /// ([`PoolIo::deletes_given_back`]); a segment written to here since is
    /// left as it is, unless it was written for the layer the cluster freed it
    /// of, named with it. Says what it did, and what a pool could not do.
    pub fn delete(
        &self,
        segments: &[(PoolName, u64, Option<AnyLayer>)],
        unclaimed: &dyn Fn(&PoolName, u64, Option<&AnyLayer>) -> bool,
    ) {
        let (mut deleted, mut kept) = (0usize, 0usize);
        let mut undeleted: Vec<(PoolName, u64)> = Vec::new();
        let mut first = None;
        for (name, at, freed) in segments {
            let Some(pool) = self
                .pools
                .get(name)
                .filter(|pool| pool.deletes_given_back())
            else {
                continue;
            };
            // Asked of each place just before its own delete, not of every
            // segment first: the window to a grant elsewhere is this
            // segment's alone.
            if !unclaimed(name, *at, freed.as_ref()) {
                kept += 1;
                continue;
            }
            let freed = freed.as_ref().map(ToString::to_string);
            match pool.delete(*at, self.segment, freed.as_deref()) {
                Ok(true) => deleted += 1,
                Ok(false) => kept += 1,
                Err(failure) => {
                    first.get_or_insert(failure);
                    undeleted.push((name.clone(), *at));
                }
            }
        }
        if let Some(failure) = first {
            tracing::warn!(
                segments = ?undeleted,
                bytes = undeleted.len() as u64 * self.segment,
                %failure,
                "segments given back are not deleted from their pools, nor asked again: their bytes stay until written over"
            );
        }
        tracing::info!(
            deleted,
            written_since = kept,
            "segments given back that no worker reads are deleted from their pools"
        );
    }

    pub fn mark(&self) -> Mark {
        Mark(self.losses.load(Ordering::Acquire))
    }

    /// The least time apart a layer's checkpoints should be, by the pool
    /// that asks the longest; none where no pool asks.
    pub fn checkpoints_apart(&self) -> Option<std::time::Duration> {
        self.pools
            .values()
            .filter_map(|pool| pool.checkpoints_apart())
            .max()
    }

    /// Each pool volume, by name.
    pub fn each(&self) -> impl Iterator<Item = (&PoolName, &Arc<dyn PoolIo>)> {
        self.pools.iter()
    }

    pub fn place(&self, segment: &Segment) -> Result<PoolPlace, EngineError> {
        let pool = self
            .pools
            .get(&segment.on)
            .ok_or_else(|| EngineError::NoSuchPool(segment.on.clone()))?;
        let end = segment.at.checked_add(self.segment);
        let fits = end.is_some_and(|end| end <= pool.size() || self.larger(&segment.on, pool, end));
        if !fits || !segment.at.is_multiple_of(BLOCK_U64) {
            return Err(EngineError::Invalid(format!(
                "a segment at {} of {} is not a whole segment of {} bytes in it",
                segment.at, segment.on, self.segment
            )));
        }
        Ok(PoolPlace {
            pool: Arc::clone(pool),
            name: segment.on.clone(),
            at: segment.at,
            losses: Arc::clone(&self.losses),
        })
    }

    /// Whether the pool volume has grown to `end` since its size was last
    /// read: it is read again once for each size that falls short, never on
    /// every call, so a place that is really outside costs one question.
    fn larger(&self, name: &PoolName, pool: &Arc<dyn PoolIo>, end: u64) -> bool {
        let known = pool.size();
        let Some(read_at) = self.read_again_at.get(name) else {
            return false;
        };
        if read_at.swap(known, Ordering::AcqRel) == known {
            return false;
        }
        match pool.refresh() {
            Ok(size) => {
                if size != known {
                    tracing::info!(pool = %name, from = known, to = size, "the pool volume is larger");
                }
                end <= size
            }
            Err(failure) => {
                tracing::warn!(pool = %name, %failure, "cannot read the pool volume's size again");
                false
            }
        }
    }

    pub fn header(
        &self,
        kind: SegmentKind,
        ordinal: u32,
        layer: &AnyLayer,
        place: &PoolPlace,
    ) -> Result<Vec<u8>, EngineError> {
        SegmentHeader {
            kind,
            ordinal,
            segment: self.segment,
            at: place.at,
            layer: layer.as_str().to_owned(),
            node: self.node.as_str().to_owned(),
        }
        .encode()
        .map_err(|error| EngineError::Invalid(format!("{layer}: {error}")))
    }

    pub fn take(
        &self,
        segment: Segment,
        kind: SegmentKind,
        ordinal: u32,
        layer: &AnyLayer,
    ) -> Result<PoolPlace, EngineError> {
        match &segment.usage {
            Use::Held { by, layer: held } if *by == self.node && held == layer => {}
            other => {
                return Err(EngineError::Invalid(format!(
                    "the worker gave a segment for {layer} that this worker does not hold for it: {other:?}"
                )));
            }
        }
        let place = self.place(&segment)?;
        // Granted, it begins a new life for the layer: nothing the pool still
        // holds of the place's life before is read or kept.
        place.pool.fresh(place.at, self.segment);
        self.retake(place, kind, ordinal, layer)
    }

    /// Makes a place this worker holds for `layer` already, whose header is
    /// not the layer's, the layer's `kind` segment `ordinal`: its header is
    /// written anew before anything else is written there.
    pub fn retake(
        &self,
        place: PoolPlace,
        kind: SegmentKind,
        ordinal: u32,
        layer: &AnyLayer,
    ) -> Result<PoolPlace, EngineError> {
        place.pool.shaped(place.at, self.segment, shape_of(kind));
        let header = self.header(kind, ordinal, layer, &place)?;
        // The place is the layer's from its header on: what is written there
        // is the layer's, deleted with it once the cluster frees it.
        place
            .pool
            .owned_by(place.at, self.segment, &layer.to_string());
        let mut tries = 0;
        loop {
            let mark = self.mark();
            let written = place
                .pool
                .write(place.at, &header)
                .and_then(|()| flush_all(&[&place], mark));
            match written {
                Ok(()) => return Ok(place),
                Err(failure) if tries < 3 => {
                    tracing::warn!(%layer, ?place, %failure, "a segment's header was not made safe; writing it again");
                    tries += 1;
                }
                Err(failure) => return Err(failure.into()),
            }
        }
    }

    /// What the pool holds of `layer`, refusing a layer one of whose sealed
    /// places holds another layer.
    pub fn find(&self, layer: &AnyLayer, segments: &[Segment]) -> Result<Found, EngineError> {
        let found = self.find_all(layer, segments)?;
        found.refuse_overwritten(layer)?;
        found.refuse_checkpoint_twice(layer)?;
        Ok(found)
    }

    /// As [`Pools::find`], for the layer's writer as it opens the layer or
    /// takes it over: a checkpoint slot a released build left with two
    /// places for one of its segments is settled
    /// ([`super::layer::settle_checkpoint_slots`]): the places that lose are
    /// strays, given back once the layer is opened from the winner. Answers
    /// what it settled, to be said.
    pub fn find_writing(
        &self,
        layer: &AnyLayer,
        segments: &[Segment],
    ) -> Result<(Found, Vec<super::layer::Settled>), EngineError> {
        let mut found = self.find_all(layer, segments)?;
        found.refuse_overwritten(layer)?;
        let settled = super::layer::settle_checkpoint_slots(&mut found, self.segment, layer)?;
        Ok((found, settled))
    }

    /// What the pool holds of `layer`, with any sealed place that holds
    /// another layer named in `overwritten` rather than refused: a whole
    /// disk layer refuses only if its map reaches such a place.
    pub fn find_all(&self, layer: &AnyLayer, segments: &[Segment]) -> Result<Found, EngineError> {
        let mine: Vec<&Segment> = segments
            .iter()
            .filter(|segment| segment.layer() == Some(layer))
            .collect();
        let (sender, receiver) = mpsc::channel();
        let mut found = Found::default();
        let mut asked = 0;
        let held_here: std::collections::BTreeSet<(String, u64)> = mine
            .iter()
            .filter(|segment| matches!(&segment.usage, Use::Held { by, .. } if *by == self.node))
            .map(|segment| (segment.on.to_string(), segment.at))
            .collect();
        let sealed: std::collections::BTreeSet<(String, u64)> = mine
            .iter()
            .filter(|segment| matches!(segment.usage, Use::Sealed { .. }))
            .map(|segment| (segment.on.to_string(), segment.at))
            .collect();
        for segment in &mine {
            match &segment.usage {
                Use::Held { by, .. } if *by == self.node => found.held_here += 1,
                Use::Held { .. } => found.held_elsewhere += 1,
                Use::Sealed { .. } => found.sealed += 1,
                Use::Free => {}
            }
            let place = self.place(segment)?;
            let sender = sender.clone();
            let reading = place.clone();
            place.pool.read_then(
                place.at,
                BLOCK,
                Box::new(move |read| {
                    let _ = sender.send((reading, read));
                }),
            );
            asked += 1;
        }
        drop(sender);
        let mut read: Vec<(PoolPlace, Vec<u8>)> = Vec::with_capacity(asked);
        for _ in 0..asked {
            let (place, block) = receiver
                .recv()
                .map_err(|_| PoolFailure("a read of a segment header was dropped".to_owned()))?;
            read.push((place, block?));
        }
        // No header where the record holds the segment for this layer, its
        // bytes read as never written: a store that may answer that an
        // object is not there a while is asked again within its patience
        // before that is taken, every such place together, against one
        // deadline.
        let absent_here = |place: &PoolPlace, block: &[u8]| {
            let key = (place.name.to_string(), place.at);
            block.iter().all(|byte| *byte == 0)
                && (held_here.contains(&key) || sealed.contains(&key))
                && place.pool.patience().is_some()
        };
        let waited: Vec<usize> = (0..read.len())
            .filter(|index| absent_here(&read[*index].0, &read[*index].1))
            .collect();
        headers_again(&mut read, &waited)?;
        for (place, block) in read {
            let key = (place.name.to_string(), place.at);
            let absent = block.iter().all(|byte| *byte == 0);
            let patience = place.pool.patience();
            let header = match SegmentHeader::decode(&block) {
                Ok(header) => header,
                // A sealed segment was written whole: one with no header of
                // this layer is never taken as none.
                Err(error) if sealed.contains(&key) => {
                    return Err(EngineError::Corrupt(
                        layer.clone(),
                        format!(
                            "a segment the cluster has sealed for it, at {place:?}, has no header in the pool: {error}"
                        ),
                    ));
                }
                Err(error) => {
                    if held_here.contains(&key) && absent && patience.is_some() {
                        // What stands behind the header is this layer's (a
                        // batch, a map's or a checkpoint's head, a state's or
                        // a memory's): written, and never taken as nothing.
                        if holds_layer_after_header(&place, tag(layer.as_str()))? {
                            return Err(EngineError::Corrupt(
                                layer.clone(),
                                format!(
                                    "a segment the cluster holds for it here, at {place:?}, has no header in the pool, though what stands behind it is this layer's: {error}"
                                ),
                            ));
                        }
                        tracing::warn!(%layer, ?place, %error, "a segment the cluster holds for this layer here reads as never written in the pool after the pool's patience: taken as one whose header was never made safe");
                        found.unread.push((place.name.clone(), place.at));
                    } else {
                        tracing::debug!(%layer, ?place, %error, "a segment of the layer has no header of it yet");
                    }
                    if held_here.contains(&key) {
                        found.strays.push((place.name.clone(), place.at));
                    }
                    continue;
                }
            };
            if header.layer != layer.as_str() || header.at != place.at {
                if sealed.contains(&(place.name.to_string(), place.at)) {
                    tracing::error!(
                        %layer,
                        on = %place.name,
                        at = place.at,
                        other = header.layer,
                        kind = ?header.kind,
                        ordinal = header.ordinal,
                        writer = header.node,
                        "a segment the cluster has sealed for this layer holds another layer: the place in the pool was given twice, and this layer's data there is overwritten"
                    );
                    found
                        .overwritten
                        .push((place.name.clone(), place.at, header.layer.clone()));
                } else {
                    tracing::debug!(%layer, ?place, other = header.layer, "a segment's header names another layer or place");
                    if held_here.contains(&(place.name.to_string(), place.at)) {
                        found.strays.push((place.name.clone(), place.at));
                    }
                }
                continue;
            }
            if header.segment != self.segment {
                return Err(EngineError::Corrupt(
                    layer.clone(),
                    format!(
                        "its segment at {place:?} is {} bytes, and this worker's are {}",
                        header.segment, self.segment
                    ),
                ));
            }
            match header.kind {
                SegmentKind::Log => {
                    found
                        .log_writers
                        .insert(header.ordinal, header.node.clone());
                }
                SegmentKind::Map => {
                    found
                        .map_writers
                        .insert(header.ordinal, header.node.clone());
                }
                SegmentKind::Memory | SegmentKind::State | SegmentKind::Checkpoint => {}
            }
            let kind = match header.kind {
                SegmentKind::Log => &mut found.log,
                SegmentKind::Map => &mut found.map,
                SegmentKind::Memory => &mut found.memory,
                SegmentKind::State => &mut found.state,
                SegmentKind::Checkpoint => &mut found.checkpoint,
            };
            found.read.insert((place.name.clone(), place.at));
            // Its header was read, so it is in the pool: a write into its
            // first piece after a start (a checkpoint slot's, a map's, written
            // again in place) never takes that piece as empty.
            place.pool.written(place.at, BLOCK_U64);
            if header.kind == SegmentKind::Checkpoint && kind.contains_key(&header.ordinal) {
                found.checkpoint_twice.push((header.ordinal, place));
                continue;
            }
            if kind.insert(header.ordinal, place).is_some() {
                return Err(EngineError::Corrupt(
                    layer.clone(),
                    format!(
                        "two segments are its {:?} segment {}",
                        header.kind, header.ordinal
                    ),
                ));
            }
        }
        Ok(found)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Readability {
    Readable,
    Unreadable { why: String },
}

/// Whether the headers of `layer`'s segments, read from the pool, make one
/// layer: an unreadable layer stays so, however often it is read.
pub fn readability(
    node: NodeName,
    segment: u64,
    pools: HashMap<PoolName, Arc<dyn PoolIo>>,
    layer: &AnyLayer,
    segments: &[Segment],
) -> Result<Readability, EngineError> {
    match Pools::new(node, segment, pools)?.find(layer, segments) {
        Ok(_) => Ok(Readability::Readable),
        Err(EngineError::Corrupt(_, why)) => Ok(Readability::Unreadable { why }),
        Err(error) => Err(error),
    }
}

/// What becomes of the objects of a segment of `kind` in a pool whose store
/// appends: a log's grow; a checkpoint slot's is written whole again in place,
/// its readers taking the newer slot that reads whole; the others' are
/// written whole once.
pub fn shape_of(kind: SegmentKind) -> virtax_bucket::Shape {
    match kind {
        SegmentKind::Log => virtax_bucket::Shape::Grows,
        SegmentKind::Checkpoint => virtax_bucket::Shape::Slot,
        SegmentKind::Map | SegmentKind::Memory | SegmentKind::State => virtax_bucket::Shape::Whole,
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Stream {
    pub segment: u64,
}

impl Stream {
    pub fn room(&self) -> u64 {
        self.segment - BLOCK_U64
    }

    /// The most bytes a stream can have whole in `places`: each place one
    /// segment's room.
    pub fn held(&self, places: &BTreeMap<u32, PoolPlace>) -> u64 {
        u64::try_from(places.len())
            .unwrap_or(u64::MAX)
            .saturating_mul(self.room())
    }

    pub fn segments_for(&self, bytes: u64) -> u32 {
        u32::try_from(bytes.div_ceil(self.room()).max(1)).unwrap_or(u32::MAX)
    }

    pub fn spans(&self, from: u64, len: u64) -> Vec<(u32, u64, u64)> {
        let mut spans = Vec::new();
        let mut at = from;
        let end = from + len;
        while at < end {
            let ordinal = at / self.room();
            let within = at % self.room();
            let step = (self.room() - within).min(end - at).min(PIECE);
            spans.push((
                u32::try_from(ordinal).unwrap_or(u32::MAX),
                BLOCK_U64 + within,
                step,
            ));
            at += step;
        }
        spans
    }

    pub fn read(
        &self,
        places: &BTreeMap<u32, PoolPlace>,
        from: u64,
        into: &mut [u8],
    ) -> Result<(), EngineError> {
        let (sender, receiver) = mpsc::channel();
        let spans = self.spans(from, into.len() as u64);
        for (index, &(ordinal, within, len)) in spans.iter().enumerate() {
            let place = places.get(&ordinal).ok_or_else(|| {
                EngineError::Invalid(format!("no segment {ordinal} to read {len} bytes from"))
            })?;
            let sender = sender.clone();
            place.pool.read_then(
                place.at + within,
                len as usize,
                Box::new(move |read| {
                    let _ = sender.send((index, read));
                }),
            );
        }
        drop(sender);
        let mut offsets = Vec::with_capacity(spans.len());
        let mut offset = 0;
        for &(_, _, len) in &spans {
            offsets.push(offset);
            offset += len as usize;
        }
        for _ in 0..spans.len() {
            let (index, read) = receiver
                .recv()
                .map_err(|_| PoolFailure("a read was dropped".to_owned()))?;
            let data = read?;
            into[offsets[index]..offsets[index] + data.len()].copy_from_slice(&data);
        }
        Ok(())
    }

    /// Writes `data` at `from` of the stream of `kind` held in `places`.
    pub fn write(
        &self,
        places: &BTreeMap<u32, PoolPlace>,
        from: u64,
        data: &[u8],
        kind: SegmentKind,
    ) -> Result<(), EngineError> {
        let (sender, receiver) = mpsc::channel();
        let spans = self.spans(from, data.len() as u64);
        let mut offset = 0;
        let mut issued = 0;
        for &(ordinal, within, len) in &spans {
            let Some(place) = places.get(&ordinal) else {
                drop(sender);
                every_answer(&receiver, issued)?;
                return Err(EngineError::Invalid(format!(
                    "no segment {ordinal} to write {len} bytes into"
                )));
            };
            place.pool.shaped(place.at, self.segment, shape_of(kind));
            issued += 1;
            let piece: Arc<[u8]> = Arc::from(&data[offset..offset + len as usize]);
            offset += len as usize;
            let sender = sender.clone();
            place.pool.write_then(
                place.at + within,
                piece,
                Box::new(move |written| {
                    let _ = sender.send(written);
                }),
            );
        }
        drop(sender);
        every_answer(&receiver, issued)?;
        Ok(())
    }
}

/// Waits for the answer of every one of `issued` writes to the pool, then
/// answers the first that failed: none is on its way once this returns, so
/// that a place given back after is never written by one landing late.
pub fn every_answer(
    receiver: &mpsc::Receiver<Result<(), PoolFailure>>,
    issued: usize,
) -> Result<(), PoolFailure> {
    let mut first = None;
    for _ in 0..issued {
        match receiver.recv() {
            Ok(Ok(())) => {}
            Ok(Err(failure)) => {
                first.get_or_insert(failure);
            }
            // Every write's answer is dropped: none of them is left to land.
            Err(_) => {
                first.get_or_insert_with(|| PoolFailure("a write was dropped".to_owned()));
                break;
            }
        }
    }
    first.map_or(Ok(()), Err)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mark(u64);

pub fn flush_all(places: &[&PoolPlace], since: Mark) -> Result<(), PoolFailure> {
    let mut flushed: Vec<&PoolName> = Vec::new();
    for place in places {
        if !flushed.contains(&&place.name) {
            if let Err(failure) = place.pool.flush() {
                place.losses.fetch_add(1, Ordering::AcqRel);
                return Err(failure);
            }
            flushed.push(&place.name);
        }
    }
    match places.first() {
        Some(place) if place.losses.load(Ordering::Acquire) != since.0 => Err(PoolFailure(
            "a flush failed since these writes were made, so they may not be safe; they are written again".to_owned(),
        )),
        Some(_) | None => Ok(()),
    }
}

/// The header blocks of the places `waited` names in `read`, read again
/// together until each holds anything or the most patience of their pools
/// has passed, against one deadline: each block as last read.
fn headers_again(read: &mut [(PoolPlace, Vec<u8>)], waited: &[usize]) -> Result<(), EngineError> {
    let Some(patience) = waited
        .iter()
        .filter_map(|index| read[*index].0.pool.patience())
        .max()
    else {
        return Ok(());
    };
    let ends = std::time::Instant::now() + patience;
    let mut left: Vec<usize> = waited.to_vec();
    while !left.is_empty() && std::time::Instant::now() < ends {
        std::thread::sleep(HEADER_AGAIN_AFTER);
        for index in &left {
            let (place, block) = &mut read[*index];
            place.pool.read(place.at, block)?;
        }
        left.retain(|index| read[*index].1.iter().all(|byte| *byte == 0));
    }
    Ok(())
}

/// Whether the block after `place`'s header holds what `layer_tag`'s layer
/// writes there first: a batch of its log, a map's or a checkpoint's head,
/// a state's or a memory's header.
fn holds_layer_after_header(place: &PoolPlace, layer_tag: u64) -> Result<bool, EngineError> {
    let mut block = vec![0; BLOCK];
    place.pool.read(place.at + BLOCK_U64, &mut block)?;
    Ok(
        super::format::Descriptor::decode(&block).is_ok_and(|found| found.tag == layer_tag)
            || super::format::MapHeader::decode(&block).is_ok_and(|found| found.tag == layer_tag)
            || super::format::StateHeader::decode(&block).is_ok_and(|found| found.tag == layer_tag)
            || super::format::MemoryIndex::decode_header(&block)
                .is_ok_and(|found| found.tag == layer_tag),
    )
}

/// How long apart a header read as never written is read again.
const HEADER_AGAIN_AFTER: std::time::Duration = std::time::Duration::from_millis(200);

#[cfg(test)]
mod every_answer_tests {
    use super::*;

    /// Places whose headers read as never written are read again together,
    /// against one deadline: two that never come back cost one patience, not
    /// two.
    #[test]
    fn headers_read_again_wait_one_patience_together() {
        const MIB: u64 = 1 << 20;
        let objects = Arc::new(crate::bucket::MemoryObjects::default());
        let mut settings = crate::bucket::Settings::new("test/pool-a", 64 * MIB, 4 * MIB);
        settings.patience = std::time::Duration::from_secs(2);
        let pool: Arc<dyn PoolIo> = Arc::new(crate::bucket::BucketPool::new(
            Arc::new(Arc::clone(&objects)),
            settings,
        ));
        let mut read: Vec<(PoolPlace, Vec<u8>)> = (0..2u64)
            .map(|index| {
                let place =
                    PoolPlace::local(Arc::clone(&pool), PoolName::from("pool-a"), index * 4 * MIB);
                (place, vec![0; BLOCK])
            })
            .collect();
        let started = std::time::Instant::now();
        headers_again(&mut read, &[0, 1]).expect("read again");
        let took = started.elapsed();
        assert!(
            took < std::time::Duration::from_secs(3),
            "one patience for both: {took:?}"
        );
        assert!(
            read.iter()
                .all(|(_, block)| block.iter().all(|byte| *byte == 0))
        );
    }

    #[test]
    fn a_failed_write_is_answered_only_once_every_other_write_has_landed() {
        let (sender, receiver) = mpsc::channel();
        let landed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        sender
            .send(Err(PoolFailure("the first piece failed".to_owned())))
            .unwrap();
        let late = sender.clone();
        let landing = Arc::clone(&landed);
        let writing = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(200));
            landing.store(true, Ordering::SeqCst);
            late.send(Ok(())).unwrap();
        });
        drop(sender);
        let answered = every_answer(&receiver, 2);
        assert!(
            landed.load(Ordering::SeqCst),
            "answered with a write on its way"
        );
        assert_eq!(
            answered.unwrap_err().0,
            "the first piece failed",
            "the first failure is the one answered"
        );
        writing.join().unwrap();
    }
}
