//! The pin, from the ninth rules: a disk or a point the cluster keeps whole
//! on the own disk of every worker it is pinned to, which are those named
//! or else every worker of its architecture.

use std::collections::BTreeSet;

use virtax_machine::proto::Architecture;

use super::architecture::{has_of, of, point_needs_of};
use super::{
    Answer, Applied, Refusal, State, disk_at, malformed, member_name, model, noted, point_of,
    proto, worker_at,
};
use crate::state::places::LayerKey;
use crate::state::{Disks, Members, PinsHeld, Points, Pools, Taken, Volumes, is_worker};
use proto::chain_layer::Is;
use proto::stored_layer_name::Name;

/// What a pin names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Thing<'a> {
    Disk(&'a str),
    Point(&'a str),
}

impl<'a> Thing<'a> {
    fn of(pin: &'a proto::Pin) -> Option<Self> {
        match pin.thing.as_ref()? {
            proto::pin::Thing::Disk(disk) => Some(Self::Disk(disk)),
            proto::pin::Thing::Point(point) => Some(Self::Point(point)),
        }
    }

    fn not_ready(self) -> Refusal {
        let what = match self {
            Self::Disk(id) => model::not_ready::What::Disk(String::from(id)),
            Self::Point(id) => model::not_ready::What::Point(String::from(id)),
        };
        model::NotReady { what: Some(what) }.into()
    }
}

/// Which workers a pinned thing is kept on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keepers<'a> {
    /// Every worker of its architecture, those that join later among them;
    /// every worker of the cluster for a thing of no architecture.
    All(Option<Architecture>),
    /// The workers named.
    Named(&'a [String]),
}

impl Keepers<'_> {
    /// Whether the member `member` keeps what is pinned so.
    pub fn take(self, member: &proto::Member) -> bool {
        match self {
            Self::All(None) => is_worker(member),
            Self::All(Some(architecture)) => {
                is_worker(member) && of(has_of(member).architecture) == architecture
            }
            Self::Named(names) => {
                member_name(member).is_some_and(|name| names.iter().any(|named| named == name))
            }
        }
    }
}

/// The pin of `thing` as the record holds it: none while it is not pinned.
pub fn pin_of<'s>(state: &'s State, thing: Thing<'_>) -> Option<&'s model::Pinned> {
    match thing {
        Thing::Disk(id) => state
            .table::<Disks>()
            .get(&String::from(id))?
            .pinned
            .as_ref(),
        Thing::Point(id) => state
            .table::<Points>()
            .get(&String::from(id))?
            .pinned
            .as_ref(),
    }
}

/// The workers `thing` is kept on while it is pinned as `pinned` says.
pub fn keepers<'p>(state: &State, thing: Thing<'_>, pinned: &'p model::Pinned) -> Keepers<'p> {
    match pinned.to.is_empty() {
        true => Keepers::All(architecture_of(state, thing)),
        false => Keepers::Named(&pinned.to),
    }
}

pub fn pin(state: &mut State, change: proto::Pin) -> Applied {
    let Some(thing) = Thing::of(&change) else {
        return Err(malformed("a pin names a disk or a point"));
    };
    let ready = match thing {
        Thing::Disk(id) => disk_at(state, id)?.ready,
        Thing::Point(id) => point_of(state, id)?.ready,
    };
    let mark = match change.pinned {
        true => {
            let mut to = change.to.clone();
            to.sort_unstable();
            to.dedup();
            Some(model::Pinned {
                to,
                ..Default::default()
            })
        }
        false => None,
    };
    let unchanged = pin_of(state, thing) == mark.as_ref();
    if let Some(pinned) = mark.as_ref().filter(|_| !unchanged) {
        if !ready {
            return Err(thing.not_ready());
        }
        named_fit(state, thing, &pinned.to)?;
        room_for(state, thing, keepers(state, thing, pinned))?;
    }
    if !unchanged {
        set(state, thing, mark);
    }
    let answer = match thing {
        Thing::Disk(id) => state
            .table::<Disks>()
            .get(&String::from(id))
            .map(Answer::of),
        Thing::Point(id) => state
            .table::<Points>()
            .get(&String::from(id))
            .map(Answer::of),
    };
    answer.ok_or_else(|| malformed("the pinned thing is gone"))
}

fn set(state: &mut State, thing: Thing<'_>, mark: Option<model::Pinned>) {
    match thing {
        Thing::Disk(id) => {
            state.update::<Disks, _>(&String::from(id), |disk| disk.pinned = mark);
        }
        Thing::Point(id) => {
            state.update::<Points, _>(&String::from(id), |point| point.pinned = mark);
        }
    }
}

/// Refuses a pin to a named node that is not a worker of the thing's
/// architecture: the first, in the order named.
fn named_fit(state: &State, thing: Thing<'_>, named: &[String]) -> Result<(), Refusal> {
    let architecture = architecture_of(state, thing);
    for name in named {
        let member = worker_at(state, name)?;
        let has = of(has_of(member).architecture);
        if let Some(pinned) = architecture.filter(|pinned| *pinned != has) {
            return Err(model::WorkerOtherArchitecture {
                worker: name.clone(),
                architecture: has as i32,
                pinned: pinned as i32,
            }
            .into());
        }
    }
    Ok(())
}

/// A worker has left the cluster: it drops out of every pin that names it.
/// A pin whose every named worker has left keeps nothing anywhere, and is
/// taken away.
pub fn worker_left(state: &mut State, worker: &str) {
    forget_worker(state, worker);
    let named = |pinned: Option<&model::Pinned>| {
        pinned.is_some_and(|pinned| pinned.to.iter().any(|name| name == worker))
    };
    let drop_out = |pinned: &mut Option<model::Pinned>| {
        if let Some(kept) = pinned.as_mut() {
            kept.to.retain(|name| name != worker);
            if kept.to.is_empty() {
                *pinned = None;
            }
        }
    };
    let disks: Vec<String> = state
        .table::<Disks>()
        .in_order()
        .filter(|disk| named(disk.pinned.as_ref()))
        .map(|disk| disk.id.clone())
        .collect();
    for id in disks {
        state.update::<Disks, _>(&id, |disk| drop_out(&mut disk.pinned));
    }
    let points: Vec<String> = state
        .table::<Points>()
        .in_order()
        .filter(|point| named(point.pinned.as_ref()))
        .map(|point| point.id.clone())
        .collect();
    for id in points {
        state.update::<Points, _>(&id, |point| drop_out(&mut point.pinned));
    }
}

/// The architecture of the workers `thing` is kept on when it is pinned to
/// all: a disk's own, and none for one that says none, which every worker
/// keeps; a point's, what its machine needed.
pub fn architecture_of(state: &State, thing: Thing<'_>) -> Option<Architecture> {
    match thing {
        Thing::Disk(id) => state
            .table::<Disks>()
            .get(&String::from(id))
            .and_then(|disk| disk.architecture)
            .map(of),
        Thing::Point(id) => Some(
            state
                .table::<Points>()
                .get(&String::from(id))
                .map_or(Architecture::X8664, |point| {
                    of(point_needs_of(point).architecture)
                }),
        ),
    }
}

/// Every layer a worker keeps of `thing` while it is pinned: of a disk,
/// every frozen layer of its chain, so of a disk that is not frozen only
/// what no longer changes; of a point, the frozen layers of each of its
/// disks, each layer of its memory, and its state: from the fourteenth
/// rules, of a point that carries another, that one's memory and state.
pub fn layers_of(state: &State, thing: Thing<'_>) -> BTreeSet<LayerKey> {
    let mut layers = BTreeSet::new();
    let of_disk = |layers: &mut BTreeSet<LayerKey>, disk: &str| {
        if let Some(volume) = state.table::<Volumes>().get(&String::from(disk)) {
            layers.extend(
                volume
                    .chain
                    .iter()
                    .filter(|layer| layer.is() == Is::Frozen)
                    .map(|layer| LayerKey::Disk(layer.layer.clone())),
            );
        }
    };
    match thing {
        Thing::Disk(id) => of_disk(&mut layers, id),
        Thing::Point(id) => {
            let key = String::from(id);
            // From the fourteenth rules a point captured from a hibernated
            // machine keeps the memory and state of the point it carries,
            // which is what a machine made from it reads; its disks are its
            // own.
            let carrier = match crate::rules::fourteenth(state) {
                true => super::carrier(state, id),
                false => key.clone(),
            };
            if let Some(point) = state.table::<Points>().get(&key) {
                for disk in &point.disks {
                    of_disk(&mut layers, &disk.disk);
                }
                layers.insert(LayerKey::State(carrier.clone()));
            } else if crate::rules::fourteenth(state)
                && state
                    .table::<crate::state::Carried>()
                    .count::<crate::state::ByHidden>(&key)
                    > 0
            {
                // A hidden point some point carries, as a machine made from
                // that point names it once placed: its own state, and its
                // memory below.
                layers.insert(LayerKey::State(key.clone()));
            }
            if let Some(taken) = state.table::<Taken>().get(&carrier) {
                layers.extend(
                    taken
                        .taken
                        .iter()
                        .flat_map(|made| &made.memory)
                        .flat_map(|region| &region.layers)
                        .map(|layer| LayerKey::Memory(layer.clone())),
                );
            }
        }
    }
    layers
}

/// Every pinned thing, with how it is pinned.
fn pinned_things(state: &State) -> impl Iterator<Item = (Thing<'_>, &model::Pinned)> {
    let disks = state
        .table::<Disks>()
        .in_order()
        .filter_map(|disk| Some((Thing::Disk(&disk.id), disk.pinned.as_ref()?)));
    let points = state
        .table::<Points>()
        .in_order()
        .filter_map(|point| Some((Thing::Point(&point.id), point.pinned.as_ref()?)));
    disks.chain(points)
}

/// Every layer the worker `member` keeps for what is pinned to it, each
/// once however many pinned things read from it. A point's state is one of
/// them, as [`LayerKey::State`].
pub fn pinned_layers(state: &State, member: &proto::Member) -> BTreeSet<LayerKey> {
    pinned_things(state)
        .filter(|(thing, pinned)| keepers(state, *thing, pinned).take(member))
        .flat_map(|(thing, _)| layers_of(state, thing))
        .collect()
}

/// A disk or a point pinned to a worker, by its id.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum PinnedTo {
    Disk(String),
    Point(String),
}

/// Every disk and point pinned to the worker `worker`, in the order the
/// state holds them: those pinned to it by name, and those pinned to every
/// worker of its architecture. None for a node that is not a worker.
pub fn pinned_to(state: &State, worker: &str) -> Vec<PinnedTo> {
    let Some(member) = state
        .table::<Members>()
        .get(&String::from(worker))
        .filter(|member| is_worker(member))
    else {
        return Vec::new();
    };
    pinned_things(state)
        .filter(|(thing, pinned)| keepers(state, *thing, pinned).take(member))
        .map(|(thing, _)| match thing {
            Thing::Disk(id) => PinnedTo::Disk(String::from(id)),
            Thing::Point(id) => PinnedTo::Point(String::from(id)),
        })
        .collect()
}

/// How much of the pool `layers` take: each place held or sealed for one of
/// them, at `segment` bytes a place.
pub fn size_of(state: &State, layers: &BTreeSet<LayerKey>, segment: u64) -> u64 {
    let segments = state.segments();
    layers
        .iter()
        .map(|layer| {
            let places = u64::try_from(segments.on_key(layer).count()).unwrap_or(u64::MAX);
            places.saturating_mul(segment)
        })
        .fold(0, u64::saturating_add)
}

/// The members `keepers` takes, in the order they joined.
pub fn workers_keeping<'s>(
    state: &'s State,
    keepers: Keepers<'s>,
) -> impl Iterator<Item = &'s proto::Member> + 's {
    state
        .table::<Members>()
        .in_order()
        .filter(move |member| keepers.take(member))
}

/// Refuses a pin of `thing` to `keepers` where one of them, whose own disk
/// the state knows, has not the room for everything pinned to it with this:
/// the first such worker, by the order they joined, and what it lacks.
fn room_for(state: &State, thing: Thing<'_>, keepers: Keepers<'_>) -> Result<(), Refusal> {
    let added = layers_of(state, thing);
    for member in state
        .table::<Members>()
        .in_order()
        .filter(|member| keepers.take(member))
    {
        let (Some(name), Some(disk)) = (member_name(member), member.disk) else {
            continue;
        };
        let mut layers = pinned_layers(state, member);
        layers.extend(added.iter().cloned());
        let segment = match state.table::<Pools>().get(&String::from(name)) {
            Some(pool) => super::segment_of(state, pool.pool()),
            None => super::segment_of(state, &proto::WorkerPool::default()),
        };
        let needs = size_of(state, &layers, segment);
        if needs > disk {
            return Err(model::NoRoomToPin {
                worker: String::from(name),
                lacks: needs - disk,
            }
            .into());
        }
    }
    Ok(())
}

/// What a worker said it has of what is pinned to it: kept as it said it,
/// and taken out when it says it has nothing of any of it.
pub fn pinned_said(state: &mut State, said: proto::PinnedSaid) -> Applied {
    worker_at(state, &said.node)?;
    match said.whole.is_empty() && said.lacking.is_empty() {
        true => {
            state.delete::<PinsHeld>(&said.node);
        }
        false => {
            let Ok(_) = state.put::<PinsHeld>(said);
        }
    }
    noted()
}

/// How far the cluster has got with keeping `thing` on every worker it is
/// pinned to, from what each of them last said; none while it is not
/// pinned.
pub fn answered(state: &State, thing: Thing<'_>) -> Option<model::Pinned> {
    let pinned = pin_of(state, thing)?;
    let layers = layers_of(state, thing);
    let (mut on, mut workers) = (Vec::new(), 0_u32);
    let mut lacking: Vec<(&str, Lacking)> = Vec::new();
    for member in workers_keeping(state, keepers(state, thing, pinned)) {
        let Some(name) = member_name(member) else {
            continue;
        };
        workers = workers.saturating_add(1);
        let held = state.table::<PinsHeld>().get(&String::from(name));
        let whole: BTreeSet<LayerKey> = held
            .into_iter()
            .flat_map(|held| &held.whole)
            .map(LayerKey::of)
            .collect();
        if layers.is_subset(&whole) {
            on.push(String::from(name));
            continue;
        }
        let short: u64 = held
            .into_iter()
            .flat_map(|held| &held.lacking)
            .filter(|lacking| {
                lacking
                    .layer
                    .as_ref()
                    .is_some_and(|layer| layers.contains(&LayerKey::of(layer)))
            })
            .filter_map(|lacking| lacking.lacks)
            .fold(0, u64::saturating_add);
        let why = match (short, member.disk) {
            (0, None) => Lacking::RoomUnsaid,
            (0, Some(_)) => Lacking::Fetching,
            (short, _) => Lacking::Short(short),
        };
        lacking.push((name, why));
    }
    Some(model::Pinned {
        on,
        workers,
        waiting: waiting(&lacking),
        to: pinned.to.clone(),
    })
}

/// Why a worker has not all of a pinned thing, the worst first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lacking {
    Short(u64),
    RoomUnsaid,
    Fetching,
}

impl Lacking {
    fn rank(self) -> u8 {
        match self {
            Self::Short(_) => 0,
            Self::RoomUnsaid => 1,
            Self::Fetching => 2,
        }
    }
}

/// One line for the whole pin: the worst reason a worker has not all of it,
/// the first worker, in the order they joined, with that reason, and how
/// many share it.
fn waiting(lacking: &[(&str, Lacking)]) -> Option<String> {
    let rank = lacking.iter().map(|(_, why)| why.rank()).min()?;
    let mut sharing = lacking.iter().filter(|(_, why)| why.rank() == rank);
    let (first, why) = *sharing.next()?;
    let others = sharing.count();
    Some(match (why, others) {
        (Lacking::Short(short), 0) => format!(
            "{first}'s own disk has no room for all of it: {} short",
            in_words(short)
        ),
        (Lacking::Short(short), others) => format!(
            "{} workers' own disks have no room for all of it, {first}'s by {}",
            others + 1,
            in_words(short)
        ),
        (Lacking::RoomUnsaid, 0) => format!("{first} has not said its room"),
        (Lacking::RoomUnsaid, others) => format!(
            "{} workers have not said their room, {first} among them",
            others + 1
        ),
        (Lacking::Fetching, 0) => format!("{first} is fetching it"),
        (Lacking::Fetching, others) => {
            format!("{} workers are fetching it, {first} among them", others + 1)
        }
    })
}

/// `bytes` as a person reads them: in GiB from one GiB, in MiB below.
fn in_words(bytes: u64) -> String {
    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;
    match bytes >= GIB {
        true => format!("{}.{} GiB", bytes / GIB, (bytes % GIB) * 10 / GIB),
        false => format!("{} MiB", bytes.div_ceil(MIB)),
    }
}

/// A worker has left the cluster under the ninth rules: what it said it
/// has of what is pinned goes with it.
pub fn forget_worker(state: &mut State, worker: &str) {
    state.delete::<PinsHeld>(&String::from(worker));
}

/// What of all that is pinned a machine made from `point` and with `disks`
/// reads: the layers placement looks for whole on a worker. None below the
/// ninth rules.
pub fn pinned_read_by(state: &State, point: Option<&str>, disks: &[String]) -> BTreeSet<LayerKey> {
    read_of(state, &pinned_all(state), point, disks)
}

/// Every layer pinned, of every disk and point pinned: none below the ninth
/// rules.
pub fn pinned_all(state: &State) -> BTreeSet<LayerKey> {
    if !crate::rules::ninth(state) {
        return BTreeSet::new();
    }
    pinned_things(state)
        .flat_map(|(thing, _)| layers_of(state, thing))
        .collect()
}

/// [`pinned_read_by`], with every layer pinned already reckoned.
pub fn read_of(
    state: &State,
    pinned: &BTreeSet<LayerKey>,
    point: Option<&str>,
    disks: &[String],
) -> BTreeSet<LayerKey> {
    if pinned.is_empty() {
        return BTreeSet::new();
    }
    let mut reads: BTreeSet<LayerKey> = disks
        .iter()
        .flat_map(|disk| layers_of(state, Thing::Disk(disk)))
        .collect();
    if let Some(point) = point {
        reads.extend(layers_of(state, Thing::Point(point)));
    }
    reads.intersection(pinned).cloned().collect()
}

/// Whether the worker `member` said it has every one of `layers` whole,
/// counting only what a pin keeps on it: a worker a pin named before and
/// names no longer does not hold it from the moment the pin is changed,
/// though its copy may be there until it unpins. A copy of a disk a machine
/// wrote freezes that disk's live layer into both chains: the new layer is
/// pinned and whole on no worker yet, so no worker holds what the copy reads
/// until the workers have fetched it.
pub fn holds(state: &State, member: &proto::Member, layers: &BTreeSet<LayerKey>) -> bool {
    let Some(name) = member_name(member) else {
        return false;
    };
    let Some(held) = state.table::<PinsHeld>().get(&String::from(name)) else {
        return layers.is_empty();
    };
    let kept = pinned_layers(state, member);
    let whole: BTreeSet<LayerKey> = held
        .whole
        .iter()
        .map(LayerKey::of)
        .filter(|layer| kept.contains(layer))
        .collect();
    layers.is_subset(&whole)
}

impl LayerKey {
    /// The layer's name as the pool knows it; none for a layer named
    /// without a name.
    pub fn name(&self) -> Option<proto::StoredLayerName> {
        let name = match self {
            Self::Unnamed => return None,
            Self::Disk(layer) => Name::Disk(layer.clone()),
            Self::Memory(layer) => Name::Memory(layer.clone()),
            Self::State(point) => Name::State(point.clone()),
        };
        Some(proto::StoredLayerName { name: Some(name) })
    }
}

#[cfg(test)]
mod tests;
