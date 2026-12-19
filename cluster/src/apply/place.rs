use super::{Answer, Applied, Refusal, given, member_name, model, proto, worker_at};
use crate::state::{MemberTakingMachines, Members, Pool, Pools, State};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Need {
    pub cpus: u32,
    pub memory: u64,
    pub reach: Reach,
    /// From the eighth rules: what the machine needs of its worker. None
    /// below them, where no worker is told apart by it.
    pub needs: Option<model::Needs>,
}

/// What a machine's nets need of the worker it goes on: nothing, or an
/// endpoint in a fabric with a session up, for a net of a connected network.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Reach {
    #[default]
    Anywhere,
    Fabric,
}

impl Reach {
    pub fn of<'a>(devices: impl IntoIterator<Item = &'a model::device::Kind>) -> Self {
        let connected = devices.into_iter().any(|kind| match kind {
            model::device::Kind::Net(net) => net.scope.is_some(),
            model::device::Kind::Block(_) => false,
        });
        match connected {
            true => Self::Fabric,
            false => Self::Anywhere,
        }
    }
}

impl Need {
    pub fn of(shape: Option<&model::Shape>) -> Self {
        shape.map_or_else(Self::default, |shape| Self {
            cpus: shape.cpus,
            memory: shape.memory,
            reach: Reach::of(
                shape
                    .devices
                    .iter()
                    .filter_map(|device| device.kind.as_ref()),
            ),
            needs: None,
        })
    }

    /// The need of `machine` as the state has it: its shape, and from the
    /// eighth rules what it needs of a worker.
    pub fn of_machine(state: &State, machine: &proto::Placed) -> Self {
        Self {
            needs: crate::rules::eighth(state).then(|| super::architecture::needs_of(machine)),
            ..Self::of(machine.shape.as_ref())
        }
    }

    fn anywhere(self) -> Self {
        Self {
            reach: Reach::Anywhere,
            ..self
        }
    }
}

/// Whom the words of a refusal for the fabric speak of: every worker that
/// could take the machine, or the one worker named.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Of {
    Any,
    Named,
}

/// Why only the fabric keeps a machine of `need` off `workers` that could
/// take it, in the spec's words: no session up, or, where one is up, no
/// build that knows connected networks.
fn fabric_why(state: &State, workers: &[&proto::Member], need: Need, of: Of) -> &'static str {
    let session = workers.iter().any(|member| {
        room(state, member, need.anywhere()).is_some() && super::fabric::session_up(member)
    });
    match (of, session) {
        (Of::Any, false) => {
            "no worker that could take it has an endpoint in the fabric with a session up"
        }
        (Of::Any, true) => {
            "no worker that could take it runs a build that knows connected networks"
        }
        (Of::Named, false) => "its host has no endpoint in the fabric with a session up",
        (Of::Named, true) => "it runs a build that does not know connected networks",
    }
}

/// The answer when only the fabric keeps a machine off every worker that
/// could take it: NoRoom, its why saying which.
fn no_session(state: &State, workers: &[&proto::Member], need: Need, of: Of) -> Refusal {
    model::NoRoom {
        why: Some(String::from(fabric_why(state, workers, need, of))),
        lacks: Vec::new(),
    }
    .into()
}

/// The words a waiting machine of `need` is given beside its own when only
/// the fabric keeps it waiting: for `named` alone when it names a worker,
/// else over every worker that takes machines. None when room is missing
/// anyway, or the machine needs no fabric.
pub fn only_the_fabric_why(state: &State, named: &str, need: Need) -> Option<&'static str> {
    if need.reach != Reach::Fabric {
        return None;
    }
    let workers: Vec<&proto::Member> = if named.is_empty() {
        let taking = state
            .table::<Members>()
            .by_in_order::<MemberTakingMachines>(true..=true);
        state.in_taken_order::<Members>(taking)
    } else {
        worker_at(state, named).into_iter().collect()
    };
    let blocked = workers
        .iter()
        .all(|member| room(state, member, need).is_none())
        && workers
            .iter()
            .any(|member| room(state, member, need.anywhere()).is_some());
    let of = match named.is_empty() {
        true => Of::Any,
        false => Of::Named,
    };
    blocked.then(|| fabric_why(state, &workers, need, of))
}

pub use crate::state::takes_machines;

pub fn given_to(state: &State, worker: &str) -> u64 {
    state.derived().given(worker)
}

/// [`given_to`] as a walk of the machines on `worker` and moving to it: what
/// the derived sum must equal, for the tests.
#[cfg(test)]
pub fn given_to_walked(state: &State, worker: &str) -> u64 {
    use super::Phase;
    use crate::state::{MachineMoving, MachineOn, Machines};
    let machines = state.table::<Machines>();
    let named = String::from(worker);
    let on = machines.on::<MachineOn>(&named).filter(|machine| {
        matches!(machine.wanted(), Phase::Running | Phase::Paused)
            || machine.moving.as_deref() == Some(worker)
    });
    let moving = machines
        .on::<MachineMoving>(&named)
        .filter(|machine| machine.on.as_deref() != Some(worker));
    on.chain(moving)
        .filter_map(|machine| machine.shape.as_ref())
        .map(|shape| shape.memory)
        .fold(0, u64::saturating_add)
}

fn ratio(member: &proto::Member) -> Option<f64> {
    use proto::overcommit::Most;
    match member
        .overcommit
        .as_ref()
        .and_then(|overcommit| overcommit.most)
    {
        Some(Most::Times(times)) => Some(times),
        Some(Most::Disabled(_)) => None,
        None => Some(2.0),
    }
}

#[derive(Debug, Clone, Copy)]
enum Room {
    Unknown,
    Given { given: u64, total: u64 },
}

fn takes(state: &State, worker: &str, member: &proto::Member, cpus: u32, more: u64) -> bool {
    if member.cpus.is_some_and(|most| cpus > most) {
        return false;
    }
    let Some(total) = member.memory_total else {
        return true;
    };
    let in_use = member.memory_in_use.unwrap_or(0);
    let free = total.checked_sub(in_use).is_some_and(|free| free >= more);
    let given = given_to(state, worker).saturating_add(more);
    #[expect(
        clippy::cast_precision_loss,
        reason = "bytes of memory are far below 2^53"
    )]
    let under = ratio(member).is_none_or(|times| given as f64 <= total as f64 * times);
    free && under
}

fn room(state: &State, member: &proto::Member, need: Need) -> Option<Room> {
    let name = member_name(member)?;
    if !takes_machines(member) || !takes(state, name, member, need.cpus, need.memory) {
        return None;
    }
    if need.reach == Reach::Fabric && !super::fabric::carries(state, member) {
        return None;
    }
    if let Some(needs) = need.needs
        && !super::architecture::covers(&super::architecture::has_of(member), needs).is_empty()
    {
        return None;
    }
    Some(match member.memory_total {
        Some(total) => Room::Given {
            given: given_to(state, name),
            total,
        },
        None => Room::Unknown,
    })
}

fn before(one: Room, other: Room) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (one, other) {
        (Room::Given { given: a, total: x }, Room::Given { given: b, total: y }) => {
            (u128::from(a) * u128::from(y)).cmp(&(u128::from(b) * u128::from(x)))
        }
        (Room::Given { .. }, Room::Unknown) => Ordering::Less,
        (Room::Unknown, Room::Given { .. }) => Ordering::Greater,
        (Room::Unknown, Room::Unknown) => Ordering::Equal,
    }
}

pub fn grows(state: &State, worker: &str, cpus: u32, more: u64) -> Result<(), Refusal> {
    let member = worker_at(state, worker)?;
    match takes(state, worker, member, cpus, more) {
        true => Ok(()),
        false => Err(model::NoRoom {
            why: None,
            lacks: Vec::new(),
        }
        .into()),
    }
}

/// Whether what the machine needs is what keeps a machine of `need` off:
/// some worker of the cluster does not cover it. In a cluster whose workers
/// all cover the machine, a refusal says what it said before the eighth
/// rules.
fn by_architecture(state: &State, need: Need) -> Option<model::Needs> {
    let needs = need.needs?;
    state
        .taken_order::<Members>()
        .filter(|member| crate::state::is_worker(member))
        .any(|member| {
            !super::architecture::covers(&super::architecture::has_of(member), needs).is_empty()
        })
        .then_some(needs)
}

/// Why `member`, of the machine's architecture, cannot take a machine of
/// `need`, in a word or two.
fn why_not(state: &State, member: &proto::Member, need: Need) -> &'static str {
    if member.health() == proto::Health::Dead {
        return "dead";
    }
    if member.held.is_some() {
        return "held up";
    }
    match member.membership() {
        proto::Membership::Draining => return "draining",
        proto::Membership::Drained => return "drained",
        proto::Membership::Serving => {}
    }
    if member.placement == Some(proto::Placement::Excluded as i32) {
        return "excluded";
    }
    if room(state, member, need.anywhere()).is_some() {
        return fabric_why(state, &[member], need, Of::Named);
    }
    "full"
}

/// The answer when no worker that covers a machine can take it, in a
/// cluster with workers that do not: the architecture, with the interrupt
/// controller when some worker of the architecture does not give it, and
/// why each worker that covers the machine cannot.
fn no_worker_of(state: &State, needs: model::Needs, need: Need, not: Option<&str>) -> Refusal {
    use super::architecture::{controller_word, covers, has_of, needed, word};
    let architecture = needs.architecture;
    let word = word(super::architecture::of(architecture));
    let of_it: Vec<&proto::Member> = state
        .taken_order::<Members>()
        .filter(|member| {
            crate::state::is_worker(member) && has_of(member).architecture == architecture
        })
        .collect();
    let with = needed(needs)
        .filter(|_| {
            of_it
                .iter()
                .any(|member| !covers(&has_of(member), needs).is_empty())
        })
        .map(controller_word);
    let ours: Vec<String> = of_it
        .iter()
        .copied()
        .filter(|member| covers(&has_of(member), needs).is_empty())
        .filter_map(|member| {
            let name = member_name(member)?;
            let why = match (not == Some(name), member.membership()) {
                (true, proto::Membership::Serving) => "where the machine is",
                _ => why_not(state, member, need),
            };
            Some(format!("{name} is {why}"))
        })
        .collect();
    let why = match (ours.is_empty(), with) {
        (true, Some(controller)) if !of_it.is_empty() => {
            format!("no worker of {word} gives a {controller}")
        }
        (true, _) => format!("no worker of {word} is a member"),
        (false, Some(controller)) => format!(
            "no worker of {word} with a {controller} can take the machine: {}",
            ours.join(", ")
        ),
        (false, None) => format!(
            "no worker of {word} can take the machine: {}",
            ours.join(", ")
        ),
    };
    model::NoRoom {
        why: Some(why),
        lacks: Vec::new(),
    }
    .into()
}

pub fn pick(state: &State, need: Need, not: Option<&str>) -> Result<String, Refusal> {
    let taking = state
        .table::<Members>()
        .by_in_order::<MemberTakingMachines>(true..=true);
    let candidates: Vec<(usize, &proto::Member)> = state
        .in_taken_order::<Members>(taking)
        .into_iter()
        .enumerate()
        .filter(|(_, member)| member_name(member) != not)
        .collect();
    let picked = candidates
        .iter()
        .filter_map(|(at, member)| Some((*at, *member, room(state, member, need)?)))
        .min_by(|(a, _, one), (b, _, other)| before(*one, *other).then(a.cmp(b)))
        .and_then(|(_, member, _)| member_name(member).map(String::from));
    picked.ok_or_else(|| {
        if let Some(needs) = by_architecture(state, need) {
            return no_worker_of(state, needs, need, not);
        }
        let only_the_fabric = need.reach == Reach::Fabric
            && candidates
                .iter()
                .any(|(_, member)| room(state, member, need.anywhere()).is_some());
        match only_the_fabric {
            true => {
                let workers: Vec<&proto::Member> =
                    candidates.iter().map(|(_, member)| *member).collect();
                no_session(state, &workers, need, Of::Any)
            }
            false => model::NoRoom {
                why: None,
                lacks: Vec::new(),
            }
            .into(),
        }
    })
}

/// Whether only its endpoint keeps `worker` from taking a machine of
/// `need`: it would take one that needs no fabric.
fn only_the_fabric(state: &State, worker: &str, need: Need) -> bool {
    need.reach == Reach::Fabric
        && worker_at(state, worker).is_ok_and(|member| {
            room(state, member, need).is_none() && room(state, member, need.anywhere()).is_some()
        })
}

pub fn check(state: &State, worker: &str, need: Need) -> Result<(), Refusal> {
    let member = worker_at(state, worker)?;
    if let Some(needs) = need.needs {
        use super::architecture::{controller_word, gives, interrupt_controller_of, of, word};
        let has = super::architecture::has_of(member);
        let lacks = super::architecture::covers(&has, needs);
        let why = match lacks.first().and_then(|lacking| lacking.key.as_ref()) {
            None => None,
            Some(model::lacking::Key::Architecture(_)) => Some(format!(
                "{worker} is {} and the machine is {}",
                word(of(has.architecture)),
                word(of(needs.architecture))
            )),
            Some(model::lacking::Key::InterruptController(lacking)) => Some(format!(
                "{worker} gives {} and the machine needs {}",
                gives(&has)
                    .into_iter()
                    .map(controller_word)
                    .collect::<Vec<_>>()
                    .join(" and "),
                controller_word(interrupt_controller_of(lacking.needs))
            )),
        };
        if let Some(why) = why {
            return Err(model::NoRoom {
                why: Some(why),
                lacks,
            }
            .into());
        }
    }
    match (
        room(state, member, need),
        room(state, member, need.anywhere()),
    ) {
        (Some(_), _) => Ok(()),
        (None, Some(_)) => Err(no_session(state, &[member], need, Of::Named)),
        (None, None) => Err(model::NoRoom {
            why: None,
            lacks: Vec::new(),
        }
        .into()),
    }
}

/// The volumes of `disks`, a machine's disks in the order it has its
/// blocks, its boot disk first: from the fifth rules in that order, each
/// found by its disk; below them in the order the state lists the volumes.
fn volumes_of<'s>(state: &'s State, disks: &[&str]) -> Vec<&'s proto::Volume> {
    disks
        .iter()
        .filter_map(|disk| {
            state
                .table::<crate::state::Volumes>()
                .get(&String::from(*disk))
        })
        .collect()
}

pub fn where_open<'a>(state: &State, disks: impl IntoIterator<Item = &'a str>) -> Option<String> {
    let disks: Vec<&str> = disks.into_iter().collect();
    volumes_of(state, &disks)
        .into_iter()
        .find_map(|volume| volume.open.clone())
}

pub fn where_held<'a>(
    state: &State,
    disks: impl IntoIterator<Item = &'a str>,
) -> Option<(String, String)> {
    let disks: Vec<&str> = disks.into_iter().collect();
    volumes_of(state, &disks)
        .into_iter()
        .find_map(|volume| Some((volume.name.clone(), volume.held.clone()?)))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Placing {
    On(String),
    Waits(String),
}

pub fn to_start(
    state: &State,
    given: &str,
    need: Need,
    disks: &[String],
) -> Result<Placing, Refusal> {
    let disks = || disks.iter().map(String::as_str);
    if !given.is_empty() {
        worker_at(state, given)?;
    }
    if let Some((volume, holder)) = where_held(state, disks()) {
        if given.is_empty() || given == holder {
            match check(state, &holder, need) {
                Ok(()) => return Ok(Placing::On(holder)),
                Err(refusal) if only_the_fabric(state, &holder, need) => return Err(refusal),
                Err(_) => {}
            }
        }
        return Ok(Placing::Waits(format!(
            "it waits for its disk {volume} to be let go by {holder}"
        )));
    }
    near(state, given, need, where_open(state, disks())).map(Placing::On)
}

pub fn near(
    state: &State,
    given: &str,
    need: Need,
    open: Option<String>,
) -> Result<String, Refusal> {
    match open {
        Some(open) if given.is_empty() && check(state, &open, need).is_ok() => Ok(open),
        _ => on(state, given, need, None),
    }
}

pub fn on(state: &State, given: &str, need: Need, not: Option<&str>) -> Result<String, Refusal> {
    if given.is_empty() {
        return pick(state, need, not);
    }
    check(state, given, need)?;
    Ok(String::from(given))
}

pub fn capacity(state: &mut State, change: proto::Capacity) -> Applied {
    given(&change.node, "the worker whose room is told")?;
    worker_at(state, &change.node)?;
    let _ = state.update::<Members, ()>(&change.node, |member| {
        member.cpus = (change.cpus != 0).then_some(change.cpus);
        member.memory_total = (change.memory_total != 0).then_some(change.memory_total);
        if change.memory_in_use.is_some() {
            member.memory_in_use = change.memory_in_use;
        }
        if change.overcommit.is_some() {
            member.overcommit = change.overcommit;
        }
        if change.memory_reclaimable.is_some() {
            member.memory_reclaimable = change.memory_reclaimable;
        }
        if change.put_away_told
            || change.memory_put_away.is_some()
            || change.put_away_room.is_some()
        {
            member.memory_put_away = change.memory_put_away;
            member.put_away_room = change.put_away_room;
        }
        if change.disk_told || change.disk.is_some() {
            member.disk = change.disk;
            member.disk_used = change.disk_used;
            member.disk_unpushed = change.disk_unpushed;
            member.disk_cached = change.disk_cached;
        }
    });
    let answer = Answer::of(worker_at(state, &change.node)?);
    super::room::seen(state, &change.volumes);
    if change.segment != 0
        && let Some(mut pool) = state
            .table::<Pools>()
            .get(&change.node)
            .map(|pool| pool.pool().clone())
        && pool.segment == 0
    {
        pool.segment = change.segment;
        let Ok(_) = state.put::<Pools>(Pool::new(change.node.clone(), pool));
    }
    if !change.pool.is_empty() && state.table::<Pools>().get(&change.node).is_none() {
        let stretches = super::room::unheld(state, &change.node, change.pool);
        let Ok(_) = state.put::<Pools>(Pool::new(
            change.node,
            proto::WorkerPool {
                stretches,
                segment: change.segment,
            },
        ));
    }
    Ok(answer)
}
