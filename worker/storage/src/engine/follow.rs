//! A disk that is getting ready to be opened on this worker while another
//! worker still writes it: its frozen layers opened here, and its live
//! layer's log replayed read-only from the pool, as far as the pool has it,
//! so that at the switch only the little written since is left to read.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use super::super::EngineError;
use super::super::cluster::{AnyLayer, LayerName, NodeName, PoolName, Segment, Use, VolumeName};
use super::super::disk::{Chain, Disk};
use super::super::extents::ExtentMap;
use super::super::format::{BLOCK_U64, tag};
use super::super::layer::referenced;
use super::super::layer::{
    Layer, Log, LogBytes, NewestCheckpoint, Phase, ReleasedLog, Replay, Stopped,
    checkpoints_unread, newest_checkpoint,
};
use super::super::place::PoolPlace;

/// The segments of the log a replayed map reaches.
fn reached(map: &ExtentMap, segment: u64) -> BTreeSet<u32> {
    let mut extents = Vec::new();
    let mut cursor = (0, 0);
    loop {
        let (piece, next) = map.extents_placed_from(cursor, u64::MAX, 4096);
        extents.extend(piece);
        match next {
            Some(next) => cursor = next,
            None => return referenced(&extents, segment),
        }
    }
}
use super::super::store::{LayerStore, Opening, StoreError};
use super::Engine;

/// How far a disk followed ahead of a switch stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Followed {
    /// Where its live layer's log is read up to.
    pub at: u64,
    /// The sequence of the next batch of the log.
    pub seq: u64,
    /// Every frozen layer of the disk is open here.
    pub ready: bool,
}

/// A disk's live layer as the worker it leaves left it at the switch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tail {
    pub live: LayerName,
    pub end: u64,
    pub seq: u64,
    pub newest: Option<NewestCheckpoint>,
}

/// A disk's live layer let go for a switch on the worker it leaves: its
/// tail, and every place of the pool the layer holds there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Released {
    pub volume: VolumeName,
    pub tail: Tail,
    pub held: Vec<(PoolName, u64)>,
}

pub(in super::super) struct Follower {
    live: LayerName,
    frozen: Vec<LayerName>,
    state: Mutex<Following>,
}

struct Following {
    size: u64,
    frozen: Vec<Option<Arc<Layer>>>,
    replay: Replay,
    log: BTreeMap<u32, PoolPlace>,
    checkpoint: BTreeMap<u32, PoolPlace>,
    known: BTreeSet<(PoolName, u64)>,
    /// Places the worker that writes the live layer said its log holds as it
    /// let the layer go, that this worker's view of the cluster does not
    /// name yet: read as the layer's until the view names them, and then as
    /// the view says. Only what a place's own header says is taken from it.
    carried: BTreeSet<(PoolName, u64)>,
    /// Places of a checkpoint slot this worker, taking the layer over,
    /// settled against: known, never read again as the layer's, and given
    /// back once it carries the layer on.
    set_aside: BTreeSet<(PoolName, u64)>,
    /// The bound the last follow read short of, and how many follows in a
    /// row read short of it: the worker asks again for the same bound when
    /// a disk let go for a switch is not read up to where it was let go.
    short: Option<(u64, u32)>,
    /// Places the cluster names for the live layer whose headers read as
    /// nothing: given back and granted to it again for a later segment, and
    /// not written for it yet, as a pool that lets go of a place given back
    /// (a bucket) reads. A follower that lacks a segment while it knows one
    /// waits for it to be written, as for a place not granted yet.
    unwritten: BTreeSet<(PoolName, u64)>,
}

/// How a follow's read of a live layer's log went: what stopped it before
/// its bound, if anything, and how much of the log it read again from the
/// newest checkpoint, and for how long.
#[derive(Debug, Clone, Copy, Default)]
struct CaughtUp {
    /// What made it read the log again from the newest checkpoint.
    again_for: Option<Stopped>,
    /// What stopped it before its bound in the end.
    stopped: Option<Stopped>,
    /// Bytes of the log read again, and the time it took.
    again: Option<(u64, Duration)>,
}

impl Follower {
    fn state(&self) -> MutexGuard<'_, Following> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn frozen_layers(&self) -> Vec<Arc<Layer>> {
        self.state().frozen.iter().flatten().cloned().collect()
    }
}

impl Following {
    /// Takes up `places` the writer named, and lets go of every carried place
    /// the view now names, for this layer or another: the view decides those.
    fn carry(&mut self, places: &[(PoolName, u64)], segments: &[Segment]) {
        let named: BTreeSet<(&PoolName, u64)> = segments
            .iter()
            .filter(|segment| segment.layer().is_some())
            .map(|segment| (&segment.on, segment.at))
            .collect();
        self.carried.extend(places.iter().cloned());
        self.carried.retain(|(on, at)| !named.contains(&(on, *at)));
    }

    /// The view's segments, with each carried place as a segment of `live`
    /// held by `writer`.
    fn with_carried(
        &self,
        live: &LayerName,
        writer: &NodeName,
        segments: &[Segment],
    ) -> Vec<Segment> {
        let mut all = segments.to_vec();
        all.extend(self.carried.iter().map(|(on, at)| Segment {
            on: on.clone(),
            at: *at,
            usage: Use::Held {
                by: writer.clone(),
                layer: AnyLayer::Disk(live.clone()),
            },
        }));
        all
    }

    fn followed(&self) -> Followed {
        Followed {
            at: self.replay.at,
            seq: self.replay.seq,
            ready: self.frozen.iter().all(Option::is_some),
        }
    }
}

/// The most of a live layer's log a follower reads from the pool at once:
/// its batches are read from that, not each with reads of its own, which a
/// pool far away answers each only after a while.
const READ_AHEAD: u64 = 4 << 20;

/// The places of the pool a live layer's log is in, read straight from the
/// pool and kept only for one read on: another worker is still writing them.
pub(super) struct Pooled<'a> {
    places: &'a BTreeMap<u32, PoolPlace>,
    segment: u64,
    /// Where the pool has the log up to: what lies before it is written and
    /// never changes while it is read on, so it is read ahead up to there.
    /// None: only what is asked is read.
    through: Option<u64>,
    /// The bytes read ahead, and where they begin.
    ahead: std::cell::RefCell<Option<(u64, Vec<u8>)>>,
}

impl<'a> Pooled<'a> {
    pub(super) fn new(
        places: &'a BTreeMap<u32, PoolPlace>,
        segment: u64,
        through: Option<u64>,
    ) -> Self {
        Self {
            places,
            segment,
            through,
            ahead: std::cell::RefCell::new(None),
        }
    }
}

impl Pooled<'_> {
    /// Reads `into` at `at`, from the bytes read ahead when they hold it;
    /// otherwise from the pool, and when `ahead`, on ahead up to what the pool
    /// has and the segment's end.
    fn read_from(&self, at: u64, into: &mut [u8], ahead: bool) -> Result<(), StoreError> {
        let len = into.len() as u64;
        if let Some((from, bytes)) = self.ahead.borrow().as_ref()
            && at >= *from
            && at + len <= *from + bytes.len() as u64
        {
            let start = usize::try_from(at - from).unwrap_or(usize::MAX);
            into.copy_from_slice(&bytes[start..start + into.len()]);
            return Ok(());
        }
        let ordinal = u32::try_from(at / self.segment).unwrap_or(u32::MAX);
        let place = self.places.get(&ordinal).ok_or(StoreError::NoSegment(at))?;
        let segment_end = (u64::from(ordinal) + 1) * self.segment;
        let ahead = match (ahead, self.through) {
            (true, Some(through)) => {
                through
                    .min(segment_end)
                    .min(at + READ_AHEAD)
                    .saturating_sub(at)
                    / BLOCK_U64
                    * BLOCK_U64
            }
            _ => 0,
        };
        if ahead <= len {
            return Ok(place.pool.read(place.at + at % self.segment, into)?);
        }
        // The buffer of the last read ahead is read into again: the read
        // fills all of it or fails, so nothing of what it held is kept.
        let mut kept = self.ahead.borrow_mut();
        let mut bytes = kept.take().map(|(_, bytes)| bytes).unwrap_or_default();
        bytes.resize(usize::try_from(ahead).unwrap_or(usize::MAX), 0);
        place.pool.read(place.at + at % self.segment, &mut bytes)?;
        into.copy_from_slice(&bytes[..into.len()]);
        *kept = Some((at, bytes));
        Ok(())
    }
}

/// A batch's descriptor is read alone, unless read ahead already: where a
/// segment's batches end it finds none, and reading on there would read the
/// rest of the segment for nothing. Once it is a batch, its payload is read
/// with the batches after it.
impl LogBytes for Pooled<'_> {
    fn has(&self, ordinal: u32) -> Result<bool, StoreError> {
        Ok(self.places.contains_key(&ordinal))
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), StoreError> {
        self.read_from(at, into, false)
    }

    fn read_payload(&self, at: u64, into: &mut [u8]) -> Result<(), StoreError> {
        self.read_from(at, into, true)
    }
}

fn of_layer<'a>(layer: &'a AnyLayer, segments: &'a [Segment]) -> impl Iterator<Item = &'a Segment> {
    segments
        .iter()
        .filter(move |segment| segment.layer() == Some(layer))
}

impl Engine {
    /// Whether `volume` is followed here.
    pub(super) fn is_followed(&self, volume: &VolumeName) -> bool {
        self.followers().contains_key(volume)
    }

    fn followers(&self) -> MutexGuard<'_, std::collections::HashMap<VolumeName, Arc<Follower>>> {
        self.followers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The volumes open on another worker that this one follows, in order;
    /// none answered from a poisoned lock.
    pub fn followed_volumes(&self) -> Result<Vec<VolumeName>, crate::engine::Poisoned> {
        let mut followed: Vec<VolumeName> = self
            .followers
            .lock()
            .map_err(|_| crate::engine::Poisoned("followed volumes"))?
            .keys()
            .cloned()
            .collect();
        followed.sort();
        Ok(followed)
    }

    /// Lets go of the follow of `volume` if its frozen layers include any of
    /// `layers`, which the record has taken out of the volume's chain: the
    /// next follow is made from the record's chain as it is, as for any
    /// other change of it. Whether one was let go of.
    pub(super) fn unfollow_chain(&self, volume: &VolumeName, layers: &[LayerName]) -> bool {
        let mut followers = self.followers();
        let named = followers
            .get(volume)
            .is_some_and(|follower| follower.frozen.iter().any(|layer| layers.contains(layer)));
        if named {
            followers.remove(volume);
        }
        named
    }

    pub(super) fn followed_layers(&self) -> BTreeSet<LayerName> {
        self.followers()
            .values()
            .flat_map(|follower| follower.frozen_layers())
            .map(|layer| layer.name.clone())
            .collect()
    }

    /// Gets `volume`, open on another worker, ready to be opened here: its
    /// frozen layers opened, and its live layer's log read from the pool as
    /// far as the pool has it, or up to `through` and never past it.
    pub fn follow(
        &self,
        volume: &VolumeName,
        through: Option<u64>,
    ) -> Result<Followed, EngineError> {
        self.follow_carrying(volume, through, &[])
    }

    /// As [`Engine::follow`], with `carried`: the places the worker that
    /// writes the live layer said its log holds as it let the layer go, read
    /// for the layer's segments before this worker's view has their grants.
    /// A carried place is read only for what its own header says (a segment
    /// of another layer or place is passed over), and each batch is taken
    /// only when its tag, sequence and checksum are the layer's, as always.
    pub fn follow_carrying(
        &self,
        volume: &VolumeName,
        through: Option<u64>,
        carried: &[(PoolName, u64)],
    ) -> Result<Followed, EngineError> {
        if self.shared.is_stopped() {
            return Err(EngineError::Stopped);
        }
        let started = Instant::now();
        let ((record, segments), opening) = self.volume_then_opening(volume)?;
        if record.open.as_ref() == Some(&self.shared.pools.node) {
            return Err(EngineError::Invalid(format!(
                "volume {volume} is open here already, and is not followed"
            )));
        }
        let live = record
            .chain
            .live
            .clone()
            .ok_or_else(|| EngineError::NoLiveLayer(volume.clone()))?;
        let known = self.followers().get(volume).cloned();
        let (follower, fresh, replaced) = match known {
            Some(follower) if follower.live == live && follower.frozen == record.chain.frozen => {
                (follower, false, None)
            }
            _ => {
                let (replay, log, checkpoint, known) =
                    self.read_from_newest(&live, &segments, &BTreeSet::new())?;
                let follower = Arc::new(Follower {
                    live: live.clone(),
                    frozen: record.chain.frozen.clone(),
                    state: Mutex::new(Following {
                        size: record.size,
                        frozen: vec![None; record.chain.frozen.len()],
                        replay,
                        log,
                        checkpoint,
                        known,
                        carried: BTreeSet::new(),
                        set_aside: BTreeSet::new(),
                        short: None,
                        unwritten: BTreeSet::new(),
                    }),
                });
                tracing::info!(%volume, %live, frozen = record.chain.frozen.len(), "a volume open on another worker is followed here");
                let replaced = self
                    .followers()
                    .insert(volume.clone(), Arc::clone(&follower));
                (follower, true, replaced)
            }
        };
        let read = || -> Result<Followed, EngineError> {
            let mut guard = follower.state();
            let following: &mut Following = &mut guard;
            following.size = record.size;
            for (at, name) in follower.frozen.iter().enumerate() {
                if following.frozen[at].is_some() {
                    continue;
                }
                match self.frozen_layer(name, &segments, None, false) {
                    Ok(layer) => following.frozen[at] = Some(layer),
                    Err(EngineError::NotWhole(layer)) => {
                        tracing::info!(%volume, %layer, "a frozen layer of a followed volume is not whole in the pool yet");
                    }
                    Err(error) => return Err(error),
                }
            }
            following.carry(carried, &segments);
            let segments = match &record.open {
                Some(writer) if writer != &self.shared.pools.node => {
                    following.with_carried(&live, writer, &segments)
                }
                _ => segments,
            };
            self.learn(&live, following, &segments)?;
            let caught = self.catch_up(&live, following, through, &segments)?;
            let followed = following.followed();
            match through.filter(|through| followed.at < *through) {
                Some(through) => {
                    let tries = match following.short {
                        Some((bound, tries)) if bound == through => tries + 1,
                        _ => 1,
                    };
                    following.short = Some((through, tries));
                    tracing::info!(
                        %volume,
                        layer = %live,
                        through,
                        at = followed.at,
                        short_by = through - followed.at,
                        seq = followed.seq,
                        tries,
                        stopped = ?caught.stopped,
                        read_again_for = ?caught.again_for,
                        read_again_bytes = caught.again.map_or(0, |(bytes, _)| bytes),
                        read_again_ms = caught.again.map_or(0, |(_, took)| took.as_millis()),
                        took_ms = started.elapsed().as_millis(),
                        "a follow is answered short of where it was asked to read"
                    );
                }
                None => following.short = None,
            }
            Ok(followed)
        };
        let read = read();
        // Giving up layers takes the forgetting lock: the opening one goes
        // first.
        drop(opening);
        if read.is_err() && fresh {
            // Never told followed, the worker would never stop it: a follower
            // this follow made goes with its failure.
            self.drop_follower(volume, &follower);
        }
        if let Some(replaced) = replaced {
            // The follower of the volume's earlier chain: what it opened and
            // the new one does not use is given up, as an unfollow would, or
            // nothing would ever give it up.
            if let Err(error) = self.give_up_unused(&replaced.frozen_layers()) {
                tracing::warn!(%volume, %error, "the frozen layers of a follower replaced were not given up");
            }
        }
        let followed = read?;
        tracing::debug!(%volume, %live, at = followed.at, seq = followed.seq, ready = followed.ready, ?through, took = ?started.elapsed(), "a followed volume read on");
        Ok(followed)
    }

    /// Drops `follower` of `volume`, if it is still the one followed, as
    /// [`Engine::unfollow`] does.
    fn drop_follower(&self, volume: &VolumeName, follower: &Arc<Follower>) {
        {
            let mut followers = self.followers();
            if !followers
                .get(volume)
                .is_some_and(|known| Arc::ptr_eq(known, follower))
            {
                return;
            }
            followers.remove(volume);
        }
        if let Err(error) = self.give_up_unused(&follower.frozen_layers()) {
            tracing::warn!(%volume, %error, "the frozen layers of a volume whose follow failed were not given up");
        }
        tracing::info!(%volume, "a volume whose follow failed is not followed here");
    }

    /// Stops following `volume`: nothing of it is kept but what a volume open
    /// here uses.
    pub fn unfollow(&self, volume: &VolumeName) {
        let Some(follower) = self.followers().remove(volume) else {
            return;
        };
        if let Err(error) = self.give_up_unused(&follower.frozen_layers()) {
            tracing::warn!(%volume, %error, "the frozen layers of a volume no longer followed were not given up");
        }
        tracing::info!(%volume, "a volume is no longer followed here");
    }

    /// Opens `volume` here from where it was followed, its live layer still
    /// live: the log read on to the end the worker it left left it at, and
    /// written on from the next segment of the pool. Answered only when that
    /// end and its batches are exactly what the pool has. `until_resumed`, the
    /// live layer is held released: nothing of it is appended, relocated,
    /// cleaned, checkpointed or given back until [`Engine::resume`], and a
    /// write meanwhile waits.
    pub fn take_over(
        &self,
        volume: &VolumeName,
        tail: &Tail,
        until_resumed: bool,
    ) -> Result<Arc<Disk>, EngineError> {
        let taken = self.asking_again(
            volume,
            super::TAKEN_OVER_ASKED_AGAIN_MOST,
            |last, _frozen_again| self.take_over_once(volume, tail, until_resumed, last),
        );
        if taken.is_err() {
            self.forget_empty_slot(volume);
        }
        taken
    }

    fn take_over_once(
        &self,
        volume: &VolumeName,
        tail: &Tail,
        until_resumed: bool,
        last: bool,
    ) -> Result<Arc<Disk>, EngineError> {
        if self.shared.is_stopped() {
            return Err(EngineError::Stopped);
        }
        let started = Instant::now();
        let ((record, segments), _opening) = self.volume_then_opening(volume)?;
        let slot = self.slot(volume)?;
        let mut slot = slot.lock().map_err(|_| EngineError::Stopped)?;
        if let Some(disk) = slot.as_ref() {
            if disk
                .chain()
                .live
                .as_ref()
                .is_some_and(|live| live.name == tail.live)
            {
                return Ok(Arc::clone(disk));
            }
            return Err(EngineError::Invalid(format!(
                "volume {volume} is open here already"
            )));
        }
        self.refuse_while_held(volume, &tail.live)?;
        let follower =
            self.followers().get(volume).cloned().ok_or_else(|| {
                EngineError::Invalid(format!("volume {volume} is not followed here"))
            })?;
        if follower.live != tail.live {
            return Err(EngineError::Invalid(format!(
                "volume {volume} is followed with live layer {}, and was left with {}",
                follower.live, tail.live
            )));
        }
        // Taken over here, the layer is written again from now: a layer a
        // freeze of an older life of it made here follows nothing any more,
        // as at an open of it live. Forgotten before anything of it is
        // opened: a link that cannot be read fails the take-over with
        // nothing opened, to be tried again.
        self.shared
            .followers
            .forget(&self.shared.layers_root, &tail.live)?;
        let mut guard = follower.state();
        let following: &mut Following = &mut guard;
        following.carry(&[], &segments);
        let segments = match &record.open {
            Some(writer) if writer != &self.shared.pools.node => {
                following.with_carried(&tail.live, writer, &segments)
            }
            _ => segments,
        };
        for (at, name) in follower.frozen.iter().enumerate() {
            match &following.frozen[at] {
                None => {
                    following.frozen[at] = Some(self.frozen_layer(name, &segments, None, false)?)
                }
                // Opened while followed, maybe on a view behind: what it
                // lacked may be named now.
                Some(layer) if layer.phase() == Phase::Whole => {
                    self.learn_places(layer, &segments)?;
                }
                Some(_) => {}
            }
        }
        if !last {
            let frozen: Vec<Arc<Layer>> = following.frozen.iter().flatten().cloned().collect();
            super::refuse_frozen_unplaced(&frozen)?;
        }
        // Every place of the layer is read again, one header each: what the
        // follower read while another worker wrote the layer (a place
        // granted again since, read under its life before's header as a
        // segment of the log or another checkpoint slot) is taken as its
        // header says now, so that the layer carries on in the places and
        // slots the pool has. Of what the follower read before, nothing is
        // kept that is not read again: a place given back since, and free or
        // granted again for another segment, is not the layer's under the
        // ordinal it was read as, and carried on under it, it would be given
        // back for that ordinal once judged dead, freeing whatever segment
        // holds the place then.
        following.known.clear();
        following.unwritten.clear();
        following.checkpoint.clear();
        following.log.clear();
        let (settled, given_up) = self.learned(&tail.live, following, &segments, true)?;
        self.catch_up(&tail.live, following, Some(tail.end), &segments)?;
        if following.replay.seq != tail.seq || following.replay.at < tail.end {
            return Err(EngineError::Invalid(format!(
                "the pool has live layer {} of volume {volume} up to batch {} at {}, and the worker it left wrote up to batch {} at {}",
                tail.live, following.replay.seq, following.replay.at, tail.seq, tail.end
            )));
        }
        // Refused before anything of the follower is spent on it, so that it
        // can be tried again: a segment the map reaches with no place read
        // for it.
        let lost: Vec<u32> = reached(&following.replay.map, self.shared.segment)
            .into_iter()
            .filter(|ordinal| !following.log.contains_key(ordinal))
            .collect();
        if !lost.is_empty() {
            return Err(EngineError::Unplaced {
                layer: tail.live.clone(),
                segments: lost,
            });
        }
        let frozen: Vec<Arc<Layer>> = following.frozen.iter().flatten().cloned().collect();
        let live = self.carried_on(&tail.live, following, tail.newest, until_resumed)?;
        // Carried on from the checkpoint it took: the places of the slot it
        // did not take are given back.
        super::say_settled(&tail.live, &settled);
        if !given_up.is_empty() {
            self.shared.tell(super::super::cluster::Told::GivenBack {
                layer: AnyLayer::Disk(tail.live.clone()),
                segments: given_up,
            });
        }
        let extents: usize = frozen
            .iter()
            .chain(std::iter::once(&live))
            .map(|layer| layer.extents())
            .sum();
        let disk = Arc::new(Disk::new(
            volume.clone(),
            following.size,
            Chain::new(Some(live), frozen),
        ));
        drop(guard);
        self.followers().remove(volume);
        *slot = Some(Arc::clone(&disk));
        tracing::info!(
            %volume,
            live = %tail.live,
            end = tail.end,
            seq = tail.seq,
            layers = disk.layers().len(),
            extents,
            took = ?started.elapsed(),
            "a volume is taken over live from where it was followed"
        );
        Ok(disk)
    }

    /// Lets `volume`'s live layer go for a switch, still live: once the pool
    /// has its log through its end and nothing of it changes here any more,
    /// answers where it was left. A layer not let go within `within` is
    /// resumed.
    pub fn release(&self, volume: &VolumeName, within: Duration) -> Result<Released, EngineError> {
        let disk = self
            .disk(volume)
            .ok_or_else(|| EngineError::NotWarm(volume.clone()))?;
        let live = disk
            .chain()
            .live
            .clone()
            .ok_or_else(|| EngineError::NoLiveLayer(volume.clone()))?;
        let started = Instant::now();
        let unpushed = live.unpushed();
        let ReleasedLog {
            end,
            seq,
            newest,
            held,
        } = live.release(started + within).ok_or_else(|| {
            EngineError::Invalid(format!(
                "the live layer {} of volume {volume} did not reach the pool within {} ms",
                live.name,
                within.as_millis()
            ))
        })?;
        tracing::info!(%volume, live = %live.name, end, seq, unpushed, ?newest, took = ?started.elapsed(), "a volume's live layer is let go for a switch, still live and all of it in the pool");
        // Another worker writes it from here: what this worker keeps of its
        // places is let go of, so that if the layer comes back it reads them
        // as they are then.
        for place in &held {
            place.pool.forget(place.at, self.shared.segment);
        }
        Ok(Released {
            volume: volume.clone(),
            tail: Tail {
                live: live.name.clone(),
                end,
                seq,
                newest,
            },
            held: held
                .into_iter()
                .map(|place| (place.name, place.at))
                .collect(),
        })
    }

    /// Takes a released volume back: its live layer goes on here, as the
    /// switch did not happen.
    /// A volume not open here was never let go here: nothing to take back.
    pub fn resume(&self, volume: &VolumeName) -> Result<(), EngineError> {
        let Some(disk) = self.disk(volume) else {
            tracing::info!(%volume, "a volume not open here is taken back: nothing of it was let go here");
            return Ok(());
        };
        if let Some(live) = disk.chain().live.clone() {
            // Taken back by the worker it came from, with no one having
            // written it since: what lies past its end is no one's.
            live.unwritten_past_end();
            live.resume();
            tracing::info!(%volume, live = %live.name, "a released volume is taken back and goes on here");
        }
        self.give_back_held_strays(volume);
        Ok(())
    }

    /// Gives up a released volume once another worker has it: nothing of its
    /// live layer is pushed or given back from here any more, as the places
    /// it holds are that worker's now. A volume whose live layer is lost here
    /// is given up the same way, at its machine's removal.
    /// A volume not warm here is given up already: that is told at once.
    pub fn give_up_volume(&self, volume: &VolumeName) -> Result<(), EngineError> {
        let letting = self.letting_go_of(volume);
        self.give_up_here(volume)?;
        // As a drop: told only once none of its layers' give-backs is kept
        // for a put on its way (see `Engine::tell_dropped`).
        self.tell_dropped(volume, &letting)?;
        Ok(())
    }

    /// Gives `volume` up here as [`Self::give_up_volume`] does, telling
    /// nothing: a volume not warm here is given up already.
    pub(super) fn give_up_here(&self, volume: &VolumeName) -> Result<(), EngineError> {
        let opening = self.forgetting.read().map_err(|_| EngineError::Stopped)?;
        let Some(disk) = self.disk(volume) else {
            drop(opening);
            tracing::info!(%volume, "a volume to be given up is not warm here: it is given up already");
            self.forget_empty_slot(volume);
            self.forget_held_strays_of(volume);
            return Ok(());
        };
        self.forget_held_strays_of(volume);
        let chain = disk.chain();
        if let Some(live) = &chain.live
            && !live.is_released()
            && !chain.top_down().any(|layer| layer.lost().is_some())
        {
            return Err(EngineError::TakesWrites(volume.clone()));
        }
        let slot = self
            .volumes
            .lock()
            .map_err(|_| EngineError::Stopped)?
            .remove(volume);
        drop(slot.and_then(|slot| slot.lock().ok()?.take()));
        if let Some(live) = &chain.live {
            live.dropped();
            live.store.fetches_ended();
            if let Ok(mut layers) = self.layers.lock() {
                layers.remove(&live.name);
            }
            if let Ok(mut pushing) = self.pushing.lock() {
                pushing.retain(|held| !Arc::ptr_eq(held, live));
            }
            super::remove_layer_dir(live)?;
        }
        drop(opening);
        let frozen: Vec<Arc<Layer>> = chain.frozen.iter().rev().cloned().collect();
        self.give_up_unused(&frozen)?;
        self.whole_again_before_letting_go(volume, &frozen);
        tracing::info!(%volume, "a volume another worker has now, or one with a layer lost here, is let go here, its live layer still live");
        Ok(())
    }

    /// The live layer's log read from its newest checkpoint in the pool:
    /// the replay, the places of its log and of its checkpoints, and every
    /// place read as the layer's.
    #[allow(clippy::type_complexity)]
    fn read_from_newest(
        &self,
        live: &LayerName,
        segments: &[Segment],
        set_aside: &BTreeSet<(PoolName, u64)>,
    ) -> Result<
        (
            Replay,
            BTreeMap<u32, PoolPlace>,
            BTreeMap<u32, PoolPlace>,
            BTreeSet<(PoolName, u64)>,
        ),
        EngineError,
    > {
        let any = AnyLayer::Disk(live.clone());
        let mine: Vec<Segment> = of_layer(&any, segments)
            .filter(|segment| !set_aside.contains(&(segment.on.clone(), segment.at)))
            .cloned()
            .collect();
        let found = self.shared.find(&any, &mine)?;
        if let Some(by) = found.map_writers.values().next() {
            return Err(EngineError::FrozenInPool {
                layer: live.clone(),
                by: by.clone(),
            });
        }
        let layer_tag = tag(live.as_str());
        let newest = newest_checkpoint(None, &found.checkpoint, self.shared.segment, layer_tag)
            .map_err(|failure| checkpoints_unread(live, failure))?;
        let replay = Replay::starting(layer_tag, self.shared.segment, newest.as_ref());
        // Known: the places read as the layer's. One read before its header
        // was written, or still holding another life's, is read again at the
        // next follow and at the take-over.
        let overwritten: Vec<(PoolName, u64)> = found.overwritten_places().collect();
        let mut known = found.read;
        known.extend(overwritten);
        Ok((replay, found.log, found.checkpoint, known))
    }

    /// Takes up what the cluster has of the live layer that it did not have
    /// when last asked: places granted since, and places not read as the
    /// layer's yet (a header not written when last read), are read for which
    /// segment of the layer they are, and places given back are forgotten.
    fn learn(
        &self,
        live: &LayerName,
        following: &mut Following,
        segments: &[Segment],
    ) -> Result<(), EngineError> {
        self.learned(live, following, segments, false).map(|_| ())
    }

    /// As [`Self::learn`]; `writing`, as the worker that takes the layer
    /// over and writes it from now on, it settles a checkpoint slot a
    /// released build left with two places for one of its segments
    /// ([`super::super::layer::settle_checkpoint_slots`]), where a follower refuses
    /// it: answers what it settled, and the places it did not take, to be
    /// given back once the layer is carried on from what it took.
    #[allow(clippy::type_complexity)]
    fn learned(
        &self,
        live: &LayerName,
        following: &mut Following,
        segments: &[Segment],
        writing: bool,
    ) -> Result<(Vec<super::super::layer::Settled>, Vec<(PoolName, u64)>), EngineError> {
        let any = AnyLayer::Disk(live.clone());
        let now: BTreeSet<(PoolName, u64)> = of_layer(&any, segments)
            .map(|segment| (segment.on.clone(), segment.at))
            .collect();
        let gone: Vec<(PoolName, u64)> = following.known.difference(&now).cloned().collect();
        if !gone.is_empty() {
            let gone_set: BTreeSet<&(PoolName, u64)> = gone.iter().collect();
            let kept = |place: &PoolPlace| !gone_set.contains(&(place.name.clone(), place.at));
            following.log.retain(|_, place| kept(place));
            following.checkpoint.retain(|_, place| kept(place));
            for place in &gone {
                following.known.remove(place);
                following.unwritten.remove(place);
            }
        }
        let new: Vec<Segment> = of_layer(&any, segments)
            .filter(|segment| {
                let place = (segment.on.clone(), segment.at);
                !following.known.contains(&place) || following.unwritten.contains(&place)
            })
            .cloned()
            .collect();
        if new.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let (found, settled) = match writing {
            true => self.shared.find_writing(&any, &new)?,
            false => (self.shared.find(&any, &new)?, Vec::new()),
        };
        if let Some(by) = found.map_writers.values().next() {
            return Err(EngineError::FrozenInPool {
                layer: live.clone(),
                by: by.clone(),
            });
        }
        // Pools::find and find_writing refuse a sealed place that holds
        // another layer first: none reaches `unwritten` below.
        debug_assert!(found.overwritten.is_empty());
        let given_up: Vec<(PoolName, u64)> = settled
            .iter()
            .flat_map(|slot| {
                slot.places
                    .iter()
                    .filter(|place| !slot.took.contains(place))
            })
            .cloned()
            .collect();
        // Only where the pool reads a place given back as nothing: on the
        // others a place that reads as no segment of the layer is one never
        // written, and the follower reads again from the checkpoint. What was
        // read as the layer's is every place in `found.read`, a checkpoint
        // slot's place set aside included: a place set aside is never
        // unwritten, so it is never read again.
        following.unwritten.extend(
            new.iter()
                .filter(|segment| {
                    self.shared
                        .pools
                        .place(segment)
                        .is_ok_and(|place| place.pool.reads_given_back_empty())
                })
                .map(|segment| (segment.on.clone(), segment.at))
                .filter(|place| !found.read.contains(place) && !given_up.contains(place)),
        );
        for place in found.read.iter().chain(&given_up) {
            following.unwritten.remove(place);
        }
        following.known.extend(found.overwritten_places());
        following.log.extend(found.log);
        following.checkpoint.extend(found.checkpoint);
        following.known.extend(found.read);
        // Set aside: known, so never read again, and in no slot.
        following.known.extend(given_up.iter().cloned());
        following.set_aside.extend(given_up.iter().cloned());
        Ok((settled, given_up))
    }

    /// Reads the live layer's log on, from its newest checkpoint again once
    /// what it reads is not the layer's log any more: the worker writing it
    /// gave back segments a newer checkpoint no longer needs.
    fn catch_up(
        &self,
        live: &LayerName,
        following: &mut Following,
        through: Option<u64>,
        segments: &[Segment],
    ) -> Result<CaughtUp, EngineError> {
        let mut again = true;
        let mut relearned = false;
        let mut caught = CaughtUp::default();
        let mut reading_again: Option<(u64, Instant)> = None;
        let read_again = |reading_again: Option<(u64, Instant)>, at: u64| {
            reading_again.map(|(from, since)| (at.saturating_sub(from), since.elapsed()))
        };
        loop {
            let stopped = {
                let pooled = Pooled::new(&following.log, self.shared.segment, through);
                match through {
                    Some(through) => following.replay.up_to(&pooled, through)?,
                    None => {
                        following.replay.through_end(&pooled)?;
                        Stopped::Caught
                    }
                }
            };
            match stopped {
                Stopped::Lacks(ordinal) if !relearned => {
                    // The segment's place may be one the follower knows under
                    // an earlier segment: the writer gave it back, and it was
                    // granted to the layer again for a later one, between two
                    // follows, so the view lists the same place throughout.
                    // The places of the segments read already are read again
                    // for which segment they are now.
                    relearned = true;
                    let read: Vec<(PoolName, u64)> = following
                        .log
                        .range(..ordinal)
                        .map(|(_, place)| (place.name.clone(), place.at))
                        .collect();
                    following.log.retain(|at, _| *at >= ordinal);
                    for place in &read {
                        following.known.remove(place);
                    }
                    self.learn(live, following, segments)?;
                    let granted_again = following
                        .log
                        .range(ordinal..)
                        .filter(|(_, place)| read.contains(&(place.name.clone(), place.at)))
                        .count();
                    tracing::info!(layer = %live, lacked = ordinal, read_again = read.len(), granted_again, "the places of the segments read are read again for which segment they are");
                }
                Stopped::Caught => {
                    caught.again = read_again(reading_again, following.replay.at);
                    return Ok(caught);
                }
                Stopped::Lacks(ordinal) if !again || !following.unwritten.is_empty() => {
                    tracing::info!(layer = %live, ordinal, at = following.replay.at, ?through, "a followed live layer waits for its next segment's place");
                    caught.stopped = Some(stopped);
                    caught.again = read_again(reading_again, following.replay.at);
                    return Ok(caught);
                }
                Stopped::Broken(at) if !again => {
                    return Err(EngineError::Invalid(format!(
                        "live layer {live} read from its newest checkpoint holds no whole batch at {at}, before {through:?}"
                    )));
                }
                Stopped::Lacks(_) | Stopped::Broken(_) => {
                    tracing::info!(layer = %live, at = following.replay.at, ?stopped, "a followed live layer is read again from its newest checkpoint");
                    let since = Instant::now();
                    let (replay, log, checkpoint, mut known) =
                        self.read_from_newest(live, segments, &following.set_aside)?;
                    known.extend(following.set_aside.iter().cloned());
                    caught.again_for = Some(stopped);
                    reading_again = Some((replay.at, since));
                    following.replay = replay;
                    following.log = log;
                    following.checkpoint = checkpoint;
                    following.known = known;
                    following.unwritten.clear();
                    again = false;
                }
            }
        }
    }

    /// The live layer as this worker writes it on: read up to where it was
    /// left, its next write in the segment after the last the pool has.
    fn carried_on(
        &self,
        live: &LayerName,
        following: &mut Following,
        newest: Option<NewestCheckpoint>,
        until_resumed: bool,
    ) -> Result<Arc<Layer>, EngineError> {
        let segment = self.shared.segment;
        let layer_tag = tag(live.as_str());
        let replay = std::mem::replace(
            &mut following.replay,
            Replay::starting(layer_tag, segment, None),
        )
        .replayed();
        let layer = if following.log.is_empty() {
            self.fresh(live)?
        } else {
            let end = following
                .log
                .keys()
                .next_back()
                .map_or(0, |last| (u64::from(*last) + 1) * segment);
            self.shared.refuse_unread_store(live.as_str())?;
            let store = LayerStore::open(
                &self.shared.layers_root,
                live.as_str(),
                segment,
                self.shared.chunk,
                Opening::Fresh { local_from: end },
                self.shared.writer()?,
            )?
            .ok_or(EngineError::Stopped)?;
            for (ordinal, place) in &following.log {
                store.set_place(*ordinal, place.clone());
            }
            let mut ends = replay.ends;
            let last = u32::try_from(end / segment - 1).unwrap_or(u32::MAX);
            ends.insert(last, replay.end.min(end));
            let log = Log {
                end: end + BLOCK_U64,
                seq: replay.seq,
                phase: Phase::Live,
                ends,
                dirty: BTreeMap::new(),
                pushed: end + BLOCK_U64,
                failure: None,
                dropped: false,
                released: false,
                held: false,
                quiet: false,
            };
            let layer = Layer::new(live.clone(), store, replay.map, log);
            layer.set_newest_checkpoint(&following.checkpoint, newest, replay.from);
            layer
        };
        if until_resumed {
            layer.hold_released();
        }
        self.remember(&layer);
        // Told as a push would tell it, so that what this worker tells of the
        // layer is where it is, not where it was when it last wrote it.
        // `through` is where this worker writes the log on from: no byte of
        // the log before it is unread from the pool, though the pool holds
        // nothing of its segment yet. It is not bytes written: the worker it
        // left wrote up to the end it read up to, and the rest of that
        // segment is empty.
        let (through, end) = layer.pushed_and_end();
        self.shared.tell(super::super::cluster::Told::Pushed {
            layer: live.clone(),
            through,
            end,
        });
        self.start_pushing(&layer);
        Ok(layer)
    }
}
