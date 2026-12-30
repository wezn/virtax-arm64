use std::collections::HashSet;

use super::{Answer, Outcome, Phase, State, blocks, machine_of, member_name, memory_layer, proto};
use crate::state::{MemberByMembership, Members};
use proto::reported::Reported;

/// What applying a report answers, when it is certain that applying it
/// changes nothing but the reporter's last told sequence; `None` whenever it
/// might change anything else.
pub(crate) fn by(state: &State, reported: &proto::Reported) -> Option<Outcome> {
    if !reported.by.is_empty() {
        let told = (reported.incarnation, reported.sequence);
        if state
            .table::<crate::state::ReportedUpTo>()
            .told(&reported.by)
            .is_some_and(|known| known >= told)
        {
            return Some(Outcome::Done(Answer::of(&proto::Noted {})));
        }
        if let Err(refusal) = super::order::its_worker(state, reported) {
            return Some(Outcome::Refused(refusal));
        }
    }
    let answer = match reported.reported.as_ref()? {
        Reported::Transition(transition) => self::transition(state, transition),
        Reported::Waiting(waiting) => self::waiting(state, waiting),
        Reported::DiskWaiting(waiting) => disk_waiting(state, waiting),
        Reported::Here(here) => self::here(state, here),
        Reported::Gone(gone) => self::gone(state, gone),
        Reported::Regions(regions) => self::regions(state, regions),
        _ => None,
    }?;
    Some(Outcome::Done(answer))
}

fn transition(state: &State, transition: &proto::Transition) -> Option<Answer> {
    let to = transition.to();
    if !matches!(to, Phase::Running | Phase::Paused) || transition.to != to as i32 {
        return None;
    }
    let machine = machine_of(state, &transition.machine)?;
    if machine.phase != transition.to || machine.wanted != transition.to {
        return None;
    }
    if machine.arriving.is_some() {
        return None;
    }
    let on = machine.on.as_ref()?;
    if !transition.on.is_empty() && transition.on != *on {
        return None;
    }
    if machine.moving.as_ref() == Some(on) {
        return None;
    }
    if to == Phase::Running && machine.from.is_some() {
        return None;
    }
    let disks: HashSet<&str> = blocks(machine.shape.as_ref())
        .map(|block| block.disk.as_str())
        .collect();
    let opened = disks.iter().all(|disk| {
        super::volume(state, disk).is_none_or(|volume| {
            volume.open.as_ref() == Some(on) && volume.held.as_ref() == Some(on)
        })
    });
    (opened && !drains_settle(state)).then(|| Answer::of(machine))
}

fn drains_settle(state: &State) -> bool {
    let draining: Vec<&str> = state
        .table::<Members>()
        .on::<MemberByMembership>(&proto::Membership::Draining)
        .filter_map(member_name)
        .collect();
    if draining.is_empty() {
        return false;
    }
    let machines = state.table::<crate::state::Machines>();
    draining
        .iter()
        .any(|name| machines.count::<crate::state::MachineOn>(&String::from(*name)) == 0)
}

fn waiting(state: &State, waiting: &proto::reported::Waiting) -> Option<Answer> {
    let machine = machine_of(state, &waiting.machine)?;
    // From the fourteenth rules what each worker says while it arrives is
    // kept apart, so its words are never taken as said already.
    if crate::rules::fourteenth(state) && machine.arriving.is_some() {
        return None;
    }
    let why = waiting.why.as_ref().filter(|why| !why.is_empty());
    (machine.waiting.as_ref() == why).then(|| Answer::of(machine))
}

fn disk_waiting(
    state: &crate::state::State,
    waiting: &proto::reported::DiskWaiting,
) -> Option<Answer> {
    let disk = state.table::<crate::state::Disks>().get(&waiting.disk)?;
    let why = waiting
        .why
        .as_ref()
        .filter(|why| !why.is_empty() && !disk.ready);
    (disk.waiting.as_ref() == why).then(|| Answer::of(disk))
}

fn layer<'a>(state: &'a crate::state::State, name: &str) -> Option<&'a proto::StoredLayer> {
    super::stored_layer(state, &memory_layer(name))
}

fn here(state: &crate::state::State, here: &proto::reported::Here) -> Option<Answer> {
    layer(state, &here.here)?
        .here
        .contains(&here.on)
        .then(|| Answer::of(&proto::Noted {}))
}

fn gone(state: &crate::state::State, gone: &proto::reported::Gone) -> Option<Answer> {
    layer(state, &gone.gone)
        .is_none_or(|known| !known.here.contains(&gone.on))
        .then(|| Answer::of(&proto::Noted {}))
}

/// A report of `regions` that would leave the state as it is. From the
/// fifth rules a machine's regions are the rows under its keys, in key
/// order, wherever its group stands: the report changes nothing when they
/// are its regions. Below them the group must also stand last of all, as a
/// report writes it. A report that says what changed is never judged so: its
/// `are` is empty, and would read as a machine with no regions.
pub(super) fn regions(state: &State, regions: &proto::Regions) -> Option<Answer> {
    if regions.changed {
        return None;
    }
    machine_of(state, &regions.machine)?;
    let table = state.table::<crate::state::Regions>();
    let reported = |region: &proto::MemoryRegion| proto::MachineRegion {
        machine: regions.machine.clone(),
        at: region.at,
        size: region.size,
        layers: region.layers.clone(),
    };
    let mut mine = table.of_machine(&regions.machine);
    let same = regions
        .are
        .iter()
        .all(|region| mine.next().is_some_and(|known| *known == reported(region)))
        && mine.next().is_none();
    same.then(|| Answer::of(&proto::Noted {}))
}
