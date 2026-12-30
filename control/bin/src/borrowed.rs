//! A point that holds another machine's memory: one taken of a machine whose
//! record, after its host module was loaded anew, named a region the module
//! had made since for another machine. The record keeps two
//! signs of it that a sound point never has:
//! - two regions of the point that overlap: the borrowed region lies where
//!   one of the machine's own does (both machines' first region starts at
//!   0), at the first point taken on it and at every later one, since the
//!   machine's record kept the region;
//! - a region whose newest layer was made as another machine's own: the
//!   first freeze of the borrowed region leaves that machine's live layer
//!   newest. The worker makes every own layer as the machine's id, a dot and
//!   a stamp, so a sound point's every region has its own machine's layer
//!   newest, whatever points of other machines lie under it.
//!
//! A third sign may also be a copy of a point since removed, and is said as
//! only "may be": a region with a layer made for another machine that no
//! point of that machine lists. The leader says each; it changes nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use virtax_cluster::proto::PointTaken;
use virtax_cluster::state::{Machines, Points, Regions, State, Taken};
use virtax_machine::proto::Phase;

/// How sure the record is that a point holds another machine's memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sure {
    /// Two of its regions overlap, or a region's newest layer is another
    /// machine's own: no sound point is so.
    Certain,
    /// A region has a layer of another machine's that no point of that
    /// machine lists: so is a copy of a point that has been removed since.
    MayBe,
}

/// A point some region of whose memory is, or may be, another machine's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Borrowed {
    pub point: String,
    pub machine: String,
    /// The other machine, as a layer names it.
    pub other: String,
    pub sure: Sure,
    /// The point is its machine's hibernation: a wake of it would hand the
    /// other machine's memory to it.
    pub hibernation: bool,
}

/// The machine an own layer named `layer` was made for, as the worker names
/// every own layer: a machine's id (`mch_` and twenty hex digits), a dot and
/// a stamp in hex. None for any other name.
fn made_for(layer: &str) -> Option<&str> {
    let (machine, stamp) = layer.split_once('.')?;
    let id = machine.strip_prefix("mch_")?;
    let hex = |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_hexdigit());
    (id.len() == 20 && hex(id) && hex(stamp)).then_some(machine)
}

/// The machine `taken` is a point of: its own word, else its point's.
fn machine_of(state: &State, taken: &PointTaken) -> Option<String> {
    match taken.machine.is_empty() {
        false => Some(taken.machine.clone()),
        true => state
            .table::<Points>()
            .get(&taken.point)
            .map(|point| point.of.clone()),
    }
}

/// Every point of the record that holds, or may hold, another machine's
/// memory: by point.
pub fn borrowed(state: &State) -> Vec<Borrowed> {
    // Every layer some point of each machine lists: what a copy of a point
    // of that machine may lie on.
    let mut listed: BTreeMap<String, BTreeSet<&str>> = BTreeMap::new();
    for taken in state.table::<Taken>().in_order() {
        let Some(machine) = machine_of(state, taken) else {
            continue;
        };
        let layers = listed.entry(machine).or_default();
        for region in taken.taken.iter().flat_map(|of| &of.memory) {
            layers.extend(region.layers.iter().map(String::as_str));
        }
    }
    let mut found = Vec::new();
    for taken in state.table::<Taken>().in_order() {
        let Some(machine) = machine_of(state, taken) else {
            continue;
        };
        let regions: Vec<_> = taken.taken.iter().flat_map(|of| &of.memory).collect();
        let others = |layers: &mut dyn Iterator<Item = &String>| -> Option<String> {
            layers
                .filter_map(|layer| made_for(layer))
                .find(|other| *other != machine)
                .map(String::from)
        };
        let newest_other = others(&mut regions.iter().filter_map(|region| region.layers.last()));
        let overlap = regions.iter().enumerate().find_map(|(at, one)| {
            regions[at + 1..]
                .iter()
                .find(|other| one.at < other.at + other.size && other.at < one.at + one.size)
                .map(|other| [*one, *other])
        });
        let unlisted_other = regions
            .iter()
            .flat_map(|region| &region.layers)
            .filter_map(|layer| made_for(layer).map(|other| (other, layer)))
            .find(|(other, layer)| {
                *other != machine
                    && !listed
                        .get(*other)
                        .is_some_and(|layers| layers.contains(layer.as_str()))
            })
            .map(|(other, _)| String::from(other));
        // An overlap is another machine's memory only where the pair holds
        // a layer made for another machine: one of the machine's own layers
        // alone is not, whatever else is wrong with it.
        let overlap_other =
            overlap.and_then(|pair| others(&mut pair.iter().flat_map(|region| &region.layers)));
        let (sure, other): (Sure, String) = match (newest_other, overlap_other, unlisted_other) {
            (Some(other), _, _) | (None, Some(other), _) => (Sure::Certain, other),
            (None, None, Some(other)) => (Sure::MayBe, other),
            (None, None, None) => continue,
        };
        let hibernation = state
            .table::<Machines>()
            .get(&machine)
            .is_some_and(|known| {
                known.from.as_deref() == Some(taken.point.as_str())
                    && known.wanted() == Phase::Hibernated
            });
        found.push(Borrowed {
            point: taken.point.clone(),
            machine,
            other,
            sure,
            hibernation,
        });
    }
    found
}

/// Says, at warn, each point [`borrowed`] finds: once when it is first seen,
/// and once every [`virtax_cluster::proposer::SAID_AGAIN`] while it is there.
pub fn say(said: &mut BTreeMap<String, Instant>, found: &[Borrowed], now: Instant) {
    said.retain(|point, _| found.iter().any(|found| found.point == *point));
    for found in found {
        if said.get(&found.point).is_some_and(|at| {
            now.saturating_duration_since(*at) < virtax_cluster::proposer::SAID_AGAIN
        }) {
            continue;
        }
        let other = found.other.as_str();
        match (found.sure, found.hibernation) {
            (Sure::Certain, true) => tracing::warn!(
                point = found.point,
                machine = found.machine,
                other,
                "this point, the machine's hibernation, holds memory of another machine, taken with it after a host restart: do not wake the machine; stop it, which boots it from its disks, and remove the point"
            ),
            (Sure::Certain, false) => tracing::warn!(
                point = found.point,
                machine = found.machine,
                other,
                "this point holds memory of another machine, taken with it after a host restart: whoever can start from it can read that memory; remove the point"
            ),
            (Sure::MayBe, _) => tracing::warn!(
                point = found.point,
                machine = found.machine,
                other,
                "this point may hold memory of another machine, taken with it after a host restart: it lies on a layer of that machine's that no point of it lists; that is also so when the machine was started from a point of the other one since removed: if it was not, remove the point"
            ),
        }
        said.insert(found.point.clone(), now);
    }
}

/// What a machine that runs, or is paused, is to another machine's memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// It runs on memory of the other machine: it is to be stopped.
    RunsOnOthers,
    /// The other machine holds a copy of its memory; it runs on its own.
    Copied,
    /// It and the other machine have one newest layer in their rows: which
    /// of the two the region was made for is not in the record.
    Shares,
}

/// A machine that runs, or is paused, and whose memory and another's are
/// mixed, read from the machines' current regions and their points: what a
/// host restart under an older build could leave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Running {
    pub machine: String,
    /// The other machines: whose memory it runs on, or which hold a copy of
    /// its own; every one, in id order.
    pub others: Vec<String>,
    pub role: Role,
}

/// The machine other than `machine` an own layer named `layer` was made
/// for; none for `machine`'s own and for a name no own layer has.
fn other_than<'a>(layer: &'a str, machine: &str) -> Option<&'a str> {
    made_for(layer).filter(|other| *other != machine)
}

/// Every machine that runs, or is paused, and whose memory is mixed with
/// another's, by machine. Read over every chain of layers, oldest first, of
/// the machines' current regions and of their points:
/// - a layer made for one machine above one of another's own, in a chain of
///   that other's: the first froze into the other's memory, and runs, and
///   anything made from its points since runs, on it. No sound chain is so:
///   a copy's own layers lie above its source's, never under them;
/// - a layer under a machine's newest that another machine's newest is now,
///   a layer that other runs on, and that no point of that other lists: a
///   copy lies only on a point's frozen layers, and a point and the row of
///   the region it froze come in two changes. Found by the layer's name,
///   whatever the name.
///
/// A machine that runs on another's memory is said so; one only another
/// runs on is said to run on its own; and a newest layer two machines' rows
/// both have makes neither role, but has both said to share it.
pub fn running_over(state: &State) -> Vec<Running> {
    let mut chains: Vec<(&str, &[String])> = Vec::new();
    let mut current: BTreeMap<&str, Vec<&[String]>> = BTreeMap::new();
    for row in state.table::<Regions>().in_order() {
        let machine = row.region.machine.as_str();
        chains.push((machine, &row.region.layers));
        current.entry(machine).or_default().push(&row.region.layers);
    }
    let owners: Vec<(String, &PointTaken)> = state
        .table::<Taken>()
        .in_order()
        .filter_map(|taken| machine_of(state, taken).map(|machine| (machine, taken)))
        .collect();
    for (machine, taken) in &owners {
        for region in taken.taken.iter().flat_map(|of| &of.memory) {
            chains.push((machine.as_str(), &region.layers));
        }
    }
    // Who runs on whose memory: (the one on it, the one whose it is).
    let mut on: BTreeSet<(String, String)> = BTreeSet::new();
    // A newest layer two machines' rows both have: the region of one of
    // them in the other's record too, as a worker of an older build keeps
    // it; whose it is cannot be read from the rows, and no role is drawn
    // through it.
    let mut newest_in: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for (machine, regions) in &current {
        for newest in regions.iter().filter_map(|layers| layers.last()) {
            newest_in
                .entry(newest.as_str())
                .or_default()
                .insert(*machine);
        }
    }
    let shared: BTreeMap<&str, &BTreeSet<&str>> = newest_in
        .iter()
        .filter(|(_, machines)| machines.len() > 1)
        .map(|(layer, machines)| (*layer, machines))
        .collect();
    for (owner, layers) in &chains {
        let Some(lowest_own) = layers
            .iter()
            .position(|layer| made_for(layer) == Some(*owner))
        else {
            continue;
        };
        for layer in &layers[lowest_own..] {
            if shared.contains_key(layer.as_str()) {
                continue;
            }
            if let Some(other) = other_than(layer, owner) {
                on.insert((other.to_owned(), (*owner).to_owned()));
            }
        }
    }
    // The layers each machine's points list: frozen, what a copy lies on.
    let mut frozen: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for (machine, taken) in &owners {
        let layers = frozen.entry(machine.as_str()).or_default();
        for region in taken.taken.iter().flat_map(|of| &of.memory) {
            layers.extend(region.layers.iter().map(String::as_str));
        }
    }
    let runs_on: BTreeMap<&str, &str> = newest_in
        .iter()
        .filter_map(|(layer, machines)| match machines.len() {
            1 => machines.first().map(|machine| (*layer, *machine)),
            _ => None,
        })
        .collect();
    for (machine, regions) in &current {
        for layers in regions {
            let under = layers.split_last().map_or(&[][..], |(_, under)| under);
            for layer in under {
                if let Some(runner) = runs_on.get(layer.as_str()).filter(|runner| {
                    *runner != machine
                        && !frozen
                            .get(**runner)
                            .is_some_and(|layers| layers.contains(layer.as_str()))
                }) {
                    on.insert(((*machine).to_owned(), (*runner).to_owned()));
                }
            }
        }
    }
    let mut found = Vec::new();
    for machine in current.keys() {
        let whose: Vec<String> = on
            .iter()
            .filter(|(runner, _)| runner == machine)
            .map(|(_, whose)| whose.clone())
            .collect();
        let holders: Vec<String> = on
            .iter()
            .filter(|(_, whose)| whose == machine)
            .map(|(runner, _)| runner.clone())
            .collect();
        let sharing: Vec<String> = shared
            .values()
            .filter(|machines| machines.contains(machine))
            .flat_map(|machines| machines.iter())
            .filter(|other| *other != machine)
            .map(|other| (*other).to_owned())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let (role, others) = match (whose.is_empty(), holders.is_empty(), sharing.is_empty()) {
            (false, _, _) => (Role::RunsOnOthers, whose),
            (true, false, _) => (Role::Copied, holders),
            (true, true, false) => (Role::Shares, sharing),
            (true, true, true) => continue,
        };
        found.push(Running {
            machine: (*machine).to_owned(),
            others,
            role,
        });
    }
    found
}

/// Says, at warn, each machine [`running_over`] finds: once when it is
/// first seen, and once every [`virtax_cluster::proposer::SAID_AGAIN`]
/// while it is there.
pub fn say_running(said: &mut BTreeMap<String, Instant>, found: &[Running], now: Instant) {
    said.retain(|machine, _| found.iter().any(|found| found.machine == *machine));
    for found in found {
        if said.get(&found.machine).is_some_and(|at| {
            now.saturating_duration_since(*at) < virtax_cluster::proposer::SAID_AGAIN
        }) {
            continue;
        }
        let others = found.others.join(", ");
        match found.role {
            Role::RunsOnOthers => tracing::warn!(
                machine = found.machine,
                others,
                "this machine runs on memory of other machines, taken with it after a host restart: stop it, which boots it from its disks"
            ),
            Role::Shares => tracing::warn!(
                machine = found.machine,
                others,
                "this machine and another share one region of memory in the record, left by a host restart under an older build: which of the two it belongs to cannot be told here. Take no point of either until their worker runs this release, which lets go of the region that is not the machine's own"
            ),
            Role::Copied => tracing::warn!(
                machine = found.machine,
                others,
                "other machines hold a copy of this machine's memory, taken with it after a host restart: stop them and remove their points that list this machine's layers; this machine runs on its own memory"
            ),
        }
        said.insert(found.machine.clone(), now);
    }
}

#[cfg(test)]
mod tests;
