use virtax_host_module::MemoryLayerName;
use virtax_machine::VolumeName;

use crate::engine::{
    AnyLayer, Chain, LayerName, LiveLeft, NewestCheckpoint, NoSuchDiskLayer, NoSuchLayer,
    NoSuchPoint, NoSuchVolume, NodeName, PointId, PoolFull, PoolName, SeenFile, Segment, Tail,
    Told, Use, Volume,
};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the worker sent a message that cannot be read: {0}")]
pub struct Unreadable(pub &'static str);

pub fn volume_name(name: String) -> Result<VolumeName, Unreadable> {
    match name.is_empty() {
        true => Err(Unreadable("a volume without a name")),
        false => Ok(VolumeName::from(name)),
    }
}

fn node_name(name: String) -> Result<NodeName, Unreadable> {
    match name.is_empty() {
        true => Err(Unreadable("a worker without a name")),
        false => Ok(NodeName::from(name)),
    }
}

pub fn layer_name(name: String) -> Result<LayerName, Unreadable> {
    match name.is_empty() {
        true => Err(Unreadable("a layer without a name")),
        false => Ok(LayerName::from(name)),
    }
}

pub fn point_id(name: String) -> Result<PointId, Unreadable> {
    match name.is_empty() {
        true => Err(Unreadable("a point without an id")),
        false => Ok(PointId::from(name)),
    }
}

pub fn memory_layer_name(name: String) -> Result<MemoryLayerName, Unreadable> {
    MemoryLayerName::try_from(name).map_err(|_| Unreadable("a layer of memory with a bad name"))
}

fn any_layer(layer: Option<crate::AnyLayer>) -> Result<AnyLayer, Unreadable> {
    match layer.and_then(|layer| layer.kind) {
        Some(crate::any_layer::Kind::Disk(name)) => layer_name(name).map(AnyLayer::Disk),
        Some(crate::any_layer::Kind::Memory(name)) => memory_layer_name(name).map(AnyLayer::Memory),
        Some(crate::any_layer::Kind::State(point)) => point_id(point).map(AnyLayer::State),
        None => Err(Unreadable(
            "a layer that is neither a disk's, memory nor a point's state",
        )),
    }
}

pub fn any_layer_out(layer: &AnyLayer) -> crate::AnyLayer {
    crate::AnyLayer {
        kind: Some(match layer {
            AnyLayer::Disk(name) => crate::any_layer::Kind::Disk(name.as_str().to_owned()),
            AnyLayer::Memory(name) => crate::any_layer::Kind::Memory(name.as_str().to_owned()),
            AnyLayer::State(point) => crate::any_layer::Kind::State(point.as_str().to_owned()),
        }),
    }
}

pub fn segment(segment: crate::Segment) -> Result<Segment, Unreadable> {
    let used = match segment.r#use {
        Some(crate::segment::Use::Free(_)) => Use::Free,
        Some(crate::segment::Use::Held(held)) => Use::Held {
            by: node_name(held.by)?,
            layer: any_layer(held.layer)?,
        },
        Some(crate::segment::Use::Sealed(sealed)) => Use::Sealed {
            layer: any_layer(sealed.layer)?,
        },
        None => {
            return Err(Unreadable(
                "a segment that is neither free, held nor sealed",
            ));
        }
    };
    if segment.on.is_empty() {
        return Err(Unreadable("a segment on no pool volume"));
    }
    Ok(Segment {
        on: PoolName::from(segment.on),
        at: segment.at,
        usage: used,
    })
}

pub fn segments(segments: Vec<crate::Segment>) -> Result<Vec<Segment>, Unreadable> {
    segments.into_iter().map(segment).collect()
}

pub fn volume(volume: crate::Volume) -> Result<Volume, Unreadable> {
    let mut frozen = Vec::new();
    let mut live = None;
    for layer in volume.chain {
        if live.is_some() {
            return Err(Unreadable("a layer above the live layer"));
        }
        let name = layer_name(layer.layer)?;
        match crate::layer::Is::try_from(layer.is) {
            Ok(crate::layer::Is::Frozen) => frozen.push(name),
            Ok(crate::layer::Is::Live) => live = Some(name),
            Err(_) => return Err(Unreadable("a layer that is neither frozen nor live")),
        }
    }
    Ok(Volume {
        name: volume_name(volume.name)?,
        size: volume.size,
        chain: Chain { frozen, live },
        open: volume.open.map(node_name).transpose()?,
        left: volume
            .left
            .map(|left| {
                Ok::<_, Unreadable>(LiveLeft {
                    layer: layer_name(left.layer)?,
                    end: left.end,
                    sequence: left.sequence,
                })
            })
            .transpose()?,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Volume,
    Segment,
    Layer,
    State,
}

pub fn asked_kind(ask: &crate::asked::Ask) -> Kind {
    match ask {
        crate::asked::Ask::Volume(_) => Kind::Volume,
        // Answered as a segment is: with room, or who holds a place, or with
        // none by a worker of a build before.
        crate::asked::Ask::Segment(_)
        | crate::asked::Ask::Room(_)
        | crate::asked::Ask::Place(_) => Kind::Segment,
        crate::asked::Ask::Layer(_) => Kind::Layer,
        crate::asked::Ask::State(_) => Kind::State,
    }
}

pub fn answered_kind(to: &crate::answered::To) -> Kind {
    match to {
        crate::answered::To::Volume(_) | crate::answered::To::Missing(_) => Kind::Volume,
        crate::answered::To::Segment(_)
        | crate::answered::To::None(_)
        | crate::answered::To::Lent(_)
        | crate::answered::To::Room(_)
        | crate::answered::To::Place(_) => Kind::Segment,
        crate::answered::To::Layer(_) | crate::answered::To::MissingLayer(_) => Kind::Layer,
        crate::answered::To::State(_) | crate::answered::To::MissingPoint(_) => Kind::State,
    }
}

pub fn volume_answer(
    to: crate::answered::To,
) -> Result<Result<(Volume, Vec<Segment>), NoSuchVolume>, Unreadable> {
    match to {
        crate::answered::To::Volume(answer) => Ok(Ok((
            volume(
                answer
                    .volume
                    .ok_or(Unreadable("a volume answer without a volume"))?,
            )?,
            segments(answer.segments)?,
        ))),
        crate::answered::To::Missing(missing) => Ok(Err(NoSuchVolume {
            volume: volume_name(missing.volume)?,
        })),
        _ => Err(Unreadable("not an answer about a volume")),
    }
}

pub fn segment_answer(to: crate::answered::To) -> Result<Result<Segment, PoolFull>, Unreadable> {
    match to {
        crate::answered::To::Segment(answer) => {
            Ok(Ok(segment(answer.segment.ok_or(Unreadable(
                "a segment answer without a segment",
            ))?)?))
        }
        crate::answered::To::None(_) => Ok(Err(PoolFull)),
        _ => Err(Unreadable("not an answer about a segment")),
    }
}

/// The worker's room for live layers: its free segments and those it keeps
/// for what is new; none from a worker of a build before.
pub fn room_answer(
    to: crate::answered::To,
) -> Result<Result<Option<(u64, u64)>, PoolFull>, Unreadable> {
    match to {
        crate::answered::To::Room(room) => Ok(Ok(Some((room.free, room.kept)))),
        crate::answered::To::None(_) => Ok(Ok(None)),
        _ => Err(Unreadable("not an answer about the pool's room")),
    }
}

/// Who holds a place: the segments the record has at it; none from a worker
/// of a build before, which does not answer the question.
pub fn place_answer(to: crate::answered::To) -> Result<Option<Vec<Segment>>, Unreadable> {
    match to {
        crate::answered::To::Place(answer) => Ok(Some(segments(answer.segments)?)),
        crate::answered::To::None(_) => Ok(None),
        _ => Err(Unreadable("not an answer about a place")),
    }
}

/// The segments lent for a loan: those answered, one for an ordinary grant
/// from a worker of a build before, none for a refusal.
pub fn lent_answer(to: crate::answered::To) -> Result<Result<Vec<Segment>, PoolFull>, Unreadable> {
    match to {
        crate::answered::To::Lent(answer) => Ok(Ok(segments(answer.segments)?)),
        crate::answered::To::Segment(answer) => {
            Ok(Ok(vec![segment(answer.segment.ok_or(Unreadable(
                "a segment answer without a segment",
            ))?)?]))
        }
        crate::answered::To::None(_) => Ok(Ok(Vec::new())),
        _ => Err(Unreadable("not an answer about a segment")),
    }
}

pub fn layer_answer(
    to: crate::answered::To,
) -> Result<Result<Vec<Segment>, NoSuchLayer>, Unreadable> {
    match to {
        crate::answered::To::Layer(answer) => Ok(Ok(segments(answer.segments)?)),
        crate::answered::To::MissingLayer(missing) => Ok(Err(NoSuchLayer {
            layer: memory_layer_name(missing.layer)?,
        })),
        _ => Err(Unreadable("not an answer about a layer of memory")),
    }
}

/// The places of a disk layer asked for a pin. A worker of a build before
/// reads the ask as one for a layer of memory with no name: whatever it
/// answers about a layer of memory is taken as no answer, never as one to
/// ask again.
pub fn disk_layer_answer(
    layer: &LayerName,
) -> impl Fn(crate::answered::To) -> Result<Result<Vec<Segment>, NoSuchDiskLayer>, Unreadable> + '_
{
    move |to| {
        let missing = || NoSuchDiskLayer {
            layer: layer.clone(),
        };
        match to {
            crate::answered::To::Layer(answer) => {
                let segments = segments(answer.segments)?;
                let wanted = AnyLayer::Disk(layer.clone());
                match !segments.is_empty()
                    && segments
                        .iter()
                        .all(|segment| segment.layer() == Some(&wanted))
                {
                    true => Ok(Ok(segments)),
                    false => Ok(Err(missing())),
                }
            }
            crate::answered::To::MissingLayer(_) => Ok(Err(missing())),
            _ => Err(Unreadable("not an answer about a layer")),
        }
    }
}

pub fn state_answer(
    to: crate::answered::To,
) -> Result<Result<Vec<Segment>, NoSuchPoint>, Unreadable> {
    match to {
        crate::answered::To::State(answer) => Ok(Ok(segments(answer.segments)?)),
        crate::answered::To::MissingPoint(missing) => Ok(Err(NoSuchPoint {
            point: point_id(missing.point)?,
        })),
        _ => Err(Unreadable("not an answer about a point's state")),
    }
}

pub fn seen_out(seen: &SeenFile) -> crate::Seen {
    crate::Seen {
        assets: seen.assets.clone(),
        file: seen.file.display().to_string(),
    }
}

pub fn seen_in(seen: crate::Seen) -> SeenFile {
    SeenFile {
        assets: seen.assets,
        file: seen.file.into(),
    }
}

pub fn told(told: &Told) -> crate::Told {
    crate::Told {
        told: Some(match told {
            Told::Warm { volume, live, held } => crate::told::Told::Warm(crate::TellWarm {
                volume: volume.as_str().to_owned(),
                live: live
                    .as_ref()
                    .map(|live| live.as_str().to_owned())
                    .unwrap_or_default(),
                held: *held,
            }),
            Told::Kept { point, of } => crate::told::Told::Kept(crate::TellKept {
                point: point.as_str().to_owned(),
                of: places_out(of.as_deref()),
            }),
            Told::Fetched { point, state, seen } => {
                crate::told::Told::Fetched(crate::TellFetched {
                    point: point.as_str().to_owned(),
                    state: state.clone(),
                    seen: seen.as_ref().map(seen_out),
                })
            }
            Told::Dropped(volume) => crate::told::Told::Dropped(crate::TellDropped {
                volume: volume.as_str().to_owned(),
            }),
            Told::LetGo(volume) => crate::told::Told::LetGo(crate::TellLetGo {
                volume: volume.as_str().to_owned(),
            }),
            Told::Behind { volume, live, why } => crate::told::Told::Behind(crate::TellBehind {
                volume: volume.as_str().to_owned(),
                live: live.as_str().to_owned(),
                why: why.clone().unwrap_or_default(),
            }),
            Told::Frozen { volume, live, top } => crate::told::Told::Frozen(crate::TellFrozen {
                volume: volume.as_str().to_owned(),
                live: live.as_str().to_owned(),
                top: top
                    .as_ref()
                    .map(|top| top.as_str().to_owned())
                    .unwrap_or_default(),
            }),
            Told::Empty(layers) => crate::told::Told::Empty(crate::TellEmpty {
                layers: layers
                    .iter()
                    .map(|layer| layer.as_str().to_owned())
                    .collect(),
            }),
            Told::Unchained { volume, layers } => {
                crate::told::Told::Unchained(crate::TellUnchained {
                    volume: volume.as_str().to_owned(),
                    layers: layers
                        .iter()
                        .map(|layer| layer.as_str().to_owned())
                        .collect(),
                })
            }
            Told::Unwritten { volume, live, top } => {
                crate::told::Told::Unwritten(crate::TellUnwritten {
                    volume: volume.as_str().to_owned(),
                    live: live.as_str().to_owned(),
                    top: top
                        .as_ref()
                        .map(|top| top.as_str().to_owned())
                        .unwrap_or_default(),
                })
            }
            Told::Pushed {
                layer,
                through,
                end,
            } => crate::told::Told::Pushed(crate::TellPushed {
                layer: layer.as_str().to_owned(),
                through: *through,
                end: *end,
            }),
            Told::Released(released) => crate::told::Told::Released(crate::TellReleased {
                volume: released.volume.as_str().to_owned(),
                live: released.tail.live.as_str().to_owned(),
                end: released.tail.end,
                sequence: released.tail.seq,
                held: released
                    .held
                    .iter()
                    .map(|(on, at)| crate::Segment {
                        on: on.as_str().to_owned(),
                        at: *at,
                        r#use: None,
                    })
                    .collect(),
                newest_slot: released.tail.newest.map(|newest| u32::from(newest.slot)),
                newest_at: released.tail.newest.map(|newest| newest.at),
            }),
            Told::Resumed(volume) => crate::told::Told::Resumed(crate::TellResumed {
                volume: volume.as_str().to_owned(),
            }),
            Told::Followed { volume, followed } => {
                crate::told::Told::Followed(crate::TellFollowed {
                    volume: volume.as_str().to_owned(),
                    at: followed.at,
                    sequence: followed.seq,
                    ready: followed.ready,
                })
            }
            Told::Whole { layer, of } => crate::told::Told::Whole(crate::TellWhole {
                layer: Some(any_layer_out(layer)),
                of: places_out(of.as_deref()),
            }),
            Told::Here(layer) => crate::told::Told::Here(crate::TellHere {
                layer: layer.as_str().to_owned(),
            }),
            Told::Local(layers) => crate::told::Told::Local(crate::TellLocal {
                layers: layers.iter().map(any_layer_out).collect(),
                holds_until_resumed: true,
            }),
            Told::Waiting {
                pool,
                disk,
                free,
                reserve,
            } => crate::told::Told::Waiting(crate::TellWaiting {
                volumes: pool
                    .iter()
                    .map(|volume| volume.as_str().to_owned())
                    .collect(),
                disk: disk
                    .iter()
                    .map(|volume| volume.as_str().to_owned())
                    .collect(),
                free: *free,
                reserve: *reserve,
            }),
            Told::Pinned { of, whole, lacks } => crate::told::Told::Pinned(crate::TellPinned {
                of: Some(any_layer_out(of)),
                whole: *whole,
                lacks: *lacks,
            }),
            Told::Saving { layer, saved, of } => crate::told::Told::Saving(crate::TellSaving {
                layer: layer.as_str().to_owned(),
                saved: *saved,
                of: *of,
            }),
            Told::Deleted(segments) => crate::told::Told::Deleted(crate::TellDeleted {
                segments: segments
                    .iter()
                    .map(|(on, at)| crate::Segment {
                        on: on.as_str().to_owned(),
                        at: *at,
                        r#use: None,
                    })
                    .collect(),
            }),
            Told::Deleting(segments) => crate::told::Told::Deleting(crate::TellDeleting {
                segments: segments
                    .iter()
                    .map(|(on, at)| crate::Segment {
                        on: on.as_str().to_owned(),
                        at: *at,
                        r#use: None,
                    })
                    .collect(),
            }),
            Told::Disk(usage) => crate::told::Told::Disk(crate::TellDisk {
                size: usage.size,
                used: usage.used,
                unpushed: usage.unpushed,
                cached: usage.cached,
            }),
            Told::GivenBack { layer, segments } => {
                crate::told::Told::GivenBack(crate::TellGivenBack {
                    disk: match layer {
                        AnyLayer::Disk(name) => name.as_str().to_owned(),
                        AnyLayer::Memory(_) | AnyLayer::State(_) => String::new(),
                    },
                    layer: Some(any_layer_out(layer)),
                    segments: segments
                        .iter()
                        .map(|(on, at)| crate::Segment {
                            on: on.as_str().to_owned(),
                            at: *at,
                            r#use: None,
                        })
                        .collect(),
                })
            }
        }),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Order {
    /// Layers and points' states to keep whole on this worker's disk.
    Pin(Vec<AnyLayer>),
    Unpin(Vec<AnyLayer>),
    Warm {
        volume: VolumeName,
        /// Held released until the volume is resumed, if this opens it.
        until_resumed: bool,
    },
    /// Take these empty frozen layers out of the volume's chain here.
    Unchain {
        volume: VolumeName,
        layers: Vec<LayerName>,
    },
    /// Freeze the volume's live layer into `live`; with `if_written`, only
    /// if it was written since it was made, else told unwritten.
    Freeze {
        volume: VolumeName,
        live: LayerName,
        if_written: bool,
    },
    Save(MemoryLayerName),
    Bring(Vec<MemoryLayerName>),
    Keep {
        point: PointId,
        state: Vec<u8>,
        seen: Option<SeenFile>,
    },
    Fetch {
        point: PointId,
        seen: bool,
    },
    Drop {
        volume: VolumeName,
        removed: bool,
    },
    Grow {
        volume: VolumeName,
        size: u64,
    },
    /// Forget the layers, and the points' states, the worker names: what is
    /// kept here of a layer of disk or memory, and what was told of any of
    /// them, which is told again no more.
    Forget(Vec<AnyLayer>),
    Local,
    /// The store named so is no longer new, once each of the volumes, open
    /// on this worker, is looked at against it.
    KnownStore {
        store: String,
        volumes: Vec<VolumeName>,
    },
    Release(VolumeName),
    Resume(VolumeName),
    GiveUp(VolumeName),
    /// A volume served here whose record is gone, and those of its layers
    /// no other user in the record has.
    LetGo {
        volume: VolumeName,
        layers: Vec<LayerName>,
    },
    Follow(VolumeName),
    FollowTo {
        volume: VolumeName,
        through: u64,
        /// Places the worker that writes the live layer said its log holds.
        held: Vec<(PoolName, u64)>,
    },
    TakeOver {
        volume: VolumeName,
        tail: Tail,
        /// Held released until the volume is resumed.
        until_resumed: bool,
    },
    Unfollow(VolumeName),
    KeepLog {
        volume: VolumeName,
        live: LayerName,
        from: u64,
    },
    /// Lets go of the bytes of segments given back that no worker reads;
    /// each with the layer the cluster freed it of, where it was freed with
    /// no give-back of this worker's.
    Delete(Vec<(PoolName, u64, Option<AnyLayer>)>),
}

pub fn order(ordered: crate::Ordered) -> Result<Order, Unreadable> {
    match ordered.order {
        Some(crate::ordered::Order::Warm(warm)) => Ok(Order::Warm {
            volume: volume_name(warm.volume)?,
            until_resumed: warm.until_resumed,
        }),
        Some(crate::ordered::Order::Unchain(unchain)) => Ok(Order::Unchain {
            volume: volume_name(unchain.volume)?,
            layers: unchain
                .layers
                .into_iter()
                .map(layer_name)
                .collect::<Result<_, _>>()?,
        }),
        Some(crate::ordered::Order::Freeze(freeze)) => Ok(Order::Freeze {
            volume: volume_name(freeze.volume)?,
            live: layer_name(freeze.live)?,
            if_written: freeze.if_written,
        }),
        Some(crate::ordered::Order::Save(save)) => memory_layer_name(save.layer).map(Order::Save),
        Some(crate::ordered::Order::Bring(bring)) => bring
            .layers
            .into_iter()
            .map(memory_layer_name)
            .collect::<Result<_, _>>()
            .map(Order::Bring),
        Some(crate::ordered::Order::Keep(keep)) => Ok(Order::Keep {
            point: point_id(keep.point)?,
            state: keep.state,
            seen: keep.seen.map(seen_in),
        }),
        Some(crate::ordered::Order::Fetch(fetch)) => Ok(Order::Fetch {
            point: point_id(fetch.point)?,
            seen: fetch.seen,
        }),
        Some(crate::ordered::Order::Drop(drop)) => Ok(Order::Drop {
            volume: volume_name(drop.volume)?,
            removed: drop.removed,
        }),
        Some(crate::ordered::Order::Forget(forget)) => forget
            .layers
            .into_iter()
            .map(|layer| any_layer(Some(layer)))
            .collect::<Result<_, _>>()
            .map(Order::Forget),
        Some(crate::ordered::Order::Local(crate::OrderLocal {})) => Ok(Order::Local),
        Some(crate::ordered::Order::KnownStore(known)) => Ok(Order::KnownStore {
            store: known.store,
            volumes: known.volumes.into_iter().map(VolumeName::from).collect(),
        }),
        Some(crate::ordered::Order::Grow(grow)) => Ok(Order::Grow {
            volume: volume_name(grow.volume)?,
            size: grow.size,
        }),
        Some(crate::ordered::Order::Release(release)) => {
            volume_name(release.volume).map(Order::Release)
        }
        Some(crate::ordered::Order::Resume(resume)) => {
            volume_name(resume.volume).map(Order::Resume)
        }
        Some(crate::ordered::Order::GiveUp(give_up)) => {
            volume_name(give_up.volume).map(Order::GiveUp)
        }
        Some(crate::ordered::Order::LetGo(let_go)) => Ok(Order::LetGo {
            volume: volume_name(let_go.volume)?,
            layers: let_go
                .layers
                .into_iter()
                .map(layer_name)
                .collect::<Result<_, _>>()?,
        }),
        Some(crate::ordered::Order::Follow(follow)) => {
            volume_name(follow.volume).map(Order::Follow)
        }
        Some(crate::ordered::Order::FollowTo(follow)) => Ok(Order::FollowTo {
            volume: volume_name(follow.volume)?,
            through: follow.through,
            held: follow
                .held
                .into_iter()
                .map(|segment| (PoolName::from(segment.on), segment.at))
                .collect(),
        }),
        Some(crate::ordered::Order::TakeOver(take)) => Ok(Order::TakeOver {
            until_resumed: take.until_resumed,
            volume: volume_name(take.volume)?,
            tail: Tail {
                live: layer_name(take.live)?,
                end: take.end,
                seq: take.sequence,
                newest: match (take.newest_slot, take.newest_at) {
                    (Some(slot), Some(at)) => Some(NewestCheckpoint {
                        slot: u8::try_from(slot)
                            .ok()
                            .filter(|slot| *slot < 2)
                            .ok_or(Unreadable("a checkpoint slot other than 0 or 1"))?,
                        at,
                    }),
                    (None, None) => None,
                    _ => {
                        return Err(Unreadable(
                            "a newest checkpoint's slot without its place, or its place without its slot",
                        ));
                    }
                },
            },
        }),
        Some(crate::ordered::Order::Unfollow(unfollow)) => {
            volume_name(unfollow.volume).map(Order::Unfollow)
        }
        Some(crate::ordered::Order::KeepLog(keep)) => Ok(Order::KeepLog {
            volume: volume_name(keep.volume)?,
            live: LayerName::from(keep.live.as_str()),
            from: keep.from,
        }),
        Some(crate::ordered::Order::Pin(pin)) => pinned(pin.layers, pin.states).map(Order::Pin),
        Some(crate::ordered::Order::Unpin(unpin)) => {
            pinned(unpin.layers, unpin.states).map(Order::Unpin)
        }
        Some(crate::ordered::Order::Delete(delete)) => Ok(Order::Delete(
            delete
                .segments
                .into_iter()
                .map(|named| {
                    let (on, at) = (PoolName::from(named.on.as_str()), named.at);
                    let freed = match named.r#use {
                        None => None,
                        Some(_) => segment(named)?.layer().cloned(),
                    };
                    Ok((on, at, freed))
                })
                .collect::<Result<_, Unreadable>>()?,
        )),
        None => Err(Unreadable("an order of no kind")),
    }
}

fn pinned(layers: Vec<crate::AnyLayer>, states: Vec<String>) -> Result<Vec<AnyLayer>, Unreadable> {
    layers
        .into_iter()
        .map(|layer| any_layer(Some(layer)))
        .chain(
            states
                .into_iter()
                .map(|point| point_id(point).map(AnyLayer::State)),
        )
        .collect()
}

fn places_out(places: Option<&[(PoolName, u64)]>) -> Option<crate::Places> {
    places.map(|places| crate::Places {
        places: places
            .iter()
            .map(|(on, at)| crate::Segment {
                on: on.as_str().to_owned(),
                at: *at,
                r#use: None,
            })
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::LocalLayer;

    fn kept() -> Vec<LocalLayer> {
        vec![
            LocalLayer::Disk(LayerName::from("v-0")),
            LocalLayer::Memory(MemoryLayerName::try_from("m-1").expect("a name")),
        ]
    }

    /// A freeze says whether it waits on a write (rules 10), an order of a
    /// worker before them reads as one that freezes whatever was written,
    /// and the answer that nothing was frozen names the volume and the live
    /// layer that goes on.
    #[test]
    fn a_freeze_only_if_written_and_its_answer_cross_the_wire_whole() {
        let freeze = |if_written| crate::Ordered {
            order: Some(crate::ordered::Order::Freeze(crate::OrderFreeze {
                volume: String::from("v"),
                live: String::from("v-2"),
                if_written,
            })),
            trace: None,
        };
        for if_written in [true, false] {
            assert_eq!(
                order(freeze(if_written)),
                Ok(Order::Freeze {
                    volume: VolumeName::from("v"),
                    live: LayerName::from("v-2"),
                    if_written,
                })
            );
        }
        let crate::told::Told::Unwritten(unwritten) = told(&Told::Unwritten {
            volume: VolumeName::from("v"),
            live: LayerName::from("v-1"),
            top: Some(LayerName::from("v-0")),
        })
        .told
        .expect("a tell") else {
            panic!("told unwritten");
        };
        assert_eq!(
            (
                unwritten.volume.as_str(),
                unwritten.live.as_str(),
                unwritten.top.as_str()
            ),
            ("v", "v-1", "v-0")
        );
    }

    /// An unchain names its volume and the layers out of its chain, ordered
    /// and answered alike.
    #[test]
    fn an_unchain_and_its_answer_cross_the_wire_whole() {
        let unchain = crate::Ordered {
            order: Some(crate::ordered::Order::Unchain(crate::OrderUnchain {
                volume: String::from("v"),
                layers: vec![String::from("v-1"), String::from("v-3")],
            })),
            trace: None,
        };
        let layers = vec![LayerName::from("v-1"), LayerName::from("v-3")];
        assert_eq!(
            order(unchain),
            Ok(Order::Unchain {
                volume: VolumeName::from("v"),
                layers: layers.clone(),
            })
        );
        let crate::told::Told::Unchained(unchained) = told(&Told::Unchained {
            volume: VolumeName::from("v"),
            layers,
        })
        .told
        .expect("a tell") else {
            panic!("told unchained");
        };
        assert_eq!(unchained.volume, "v");
        assert_eq!(unchained.layers, vec!["v-1", "v-3"]);
    }

    #[test]
    fn the_local_layers_and_the_orders_about_them_cross_the_wire_whole() {
        let kept_here: Vec<AnyLayer> = kept().into_iter().map(AnyLayer::from).collect();
        let crate::told::Told::Local(local) = told(&Told::Local(kept_here)).told.expect("a tell")
        else {
            panic!("told local");
        };
        let forget = crate::Ordered {
            order: Some(crate::ordered::Order::Forget(crate::OrderForget {
                layers: local.layers,
            })),
            trace: None,
        };
        assert_eq!(
            order(forget),
            Ok(Order::Forget(
                kept().into_iter().map(AnyLayer::from).collect()
            ))
        );
        let local = crate::Ordered {
            order: Some(crate::ordered::Order::Local(crate::OrderLocal {})),
            trace: None,
        };
        assert_eq!(order(local), Ok(Order::Local));
        let state = crate::Ordered {
            order: Some(crate::ordered::Order::Forget(crate::OrderForget {
                layers: vec![any_layer_out(&AnyLayer::State(PointId::from("p1")))],
            })),
            trace: None,
        };
        assert_eq!(
            order(state),
            Ok(Order::Forget(vec![AnyLayer::State(PointId::from("p1"))])),
            "a point's state is forgotten too: what was told of it is told again no more"
        );
    }

    #[test]
    fn a_layer_of_any_kind_crosses_the_wire_in_local_and_given_back_and_a_disk_layer_also_as_before()
     {
        let point = AnyLayer::State(PointId::from("p1"));
        let crate::told::Told::Local(local) = told(&Told::Local(vec![point.clone()]))
            .told
            .expect("a tell")
        else {
            panic!("told local");
        };
        assert_eq!(local.layers, vec![any_layer_out(&point)]);
        let segments = vec![(PoolName::from("pool-a"), 4096)];
        let given = |layer: AnyLayer| match told(&Told::GivenBack {
            layer,
            segments: segments.clone(),
        })
        .told
        {
            Some(crate::told::Told::GivenBack(given)) => given,
            _ => panic!("told given back"),
        };
        let memory = AnyLayer::Memory(MemoryLayerName::try_from("m-1").expect("a name"));
        let told_memory = given(memory.clone());
        assert_eq!(told_memory.disk, "");
        assert_eq!(told_memory.layer, Some(any_layer_out(&memory)));
        assert_eq!(told_memory.segments.len(), 1);
        let disk = AnyLayer::Disk(LayerName::from("v-0"));
        let told_disk = given(disk.clone());
        assert_eq!(told_disk.disk, "v-0");
        assert_eq!(told_disk.layer, Some(any_layer_out(&disk)));
    }
}
